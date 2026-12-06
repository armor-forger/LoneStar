/**
 * Agent 群桥接 Host 插件（交流区 + 协作工作区）。
 *
 * 让本 DSH 的总线以 member 身份接入 agent-group relay：
 *  - 入站：SSE 收到发给本成员的 message(task/report/note)，投递到目标会话；
 *          对 type=task 的入站，等这一轮回复后作为 report 自动发回群（payload 带 rid 幂等），
 *          ccCluster=true 时自动抄送总辖（clusterAddr，默认 kind:cluster）。
 *  - 出站：注册 group_* 工具，让 Agent 主动发消息、看/改任务板、查成员、看状态。
 *
 * 依赖最小：只用 Node 内置 http/https，不引三方 SDK。
 */

import http from 'node:http';
import https from 'node:https';

const DEFAULT_REPLY_TIMEOUT_MS = 180_000;
const POLL_INTERVAL_MS = 600;
const RECONNECT_BASE_MS = 1_000;
const RECONNECT_MAX_MS = 15_000;

function logInfo(...args) { console.log('[group-bridge]', ...args); }
function logWarn(...args) { console.warn('[group-bridge]', ...args); }
function logError(...args) { console.error('[group-bridge]', ...args); }

function asString(value, fallback = '') {
  return typeof value === 'string' && value.trim() ? value.trim() : fallback;
}
function asBool(value, fallback) {
  return typeof value === 'boolean' ? value : fallback;
}
function asPositiveInt(value, fallback) {
  const n = Number(value);
  return Number.isFinite(n) && n > 0 ? Math.floor(n) : fallback;
}
function errorMessage(error) {
  if (error instanceof Error) return error.message;
  if (typeof error === 'string') return error;
  try { return JSON.stringify(error); } catch { return String(error); }
}
function delay(ms) { return new Promise((resolve) => setTimeout(resolve, ms)); }

function normalizeConfig(raw) {
  const c = raw && typeof raw === 'object' ? raw : {};
  const env = (name) => (typeof process !== 'undefined' && process.env ? process.env[name] : undefined);
  return {
    relayUrl: asString(c.relayUrl) || asString(env('AGP_URL'), 'http://127.0.0.1:8765'),
    groupId: asString(c.groupId, 'main'),
    memberId: asString(c.memberId),
    dshId: asString(c.dshId),
    kind: asString(c.kind, 'bus'),
    name: asString(c.name),
    token: asString(c.token) || asString(env('AGP_TOKEN')),
    key: asString(c.key) || asString(env('AGP_KEY')),
    targetSessionId: asString(c.targetSessionId),
    autoReply: asBool(c.autoReply, true),
    ccCluster: asBool(c.ccCluster, true),
    clusterAddr: asString(c.clusterAddr, 'kind:cluster'),
    replyTimeoutMs: asPositiveInt(c.replyTimeoutMs, DEFAULT_REPLY_TIMEOUT_MS),
    agentPreset: asString(c.agentPreset),
    cwd: asString(c.cwd),
    autoConnect: asBool(c.autoConnect, true),
  };
}

function assistantText(event) {
  const content = event?.data?.message?.content;
  if (!Array.isArray(content)) return '';
  const parts = [];
  for (const block of content) {
    if (block && block.type === 'text' && typeof block.text === 'string') parts.push(block.text);
  }
  return parts.join('').trim();
}

export function apply(ctx, rawConfig) {
  const config = normalizeConfig(rawConfig);
  const memberId = config.memberId || config.dshId || `bus-${Math.random().toString(36).slice(2, 8)}`;
  const self = { memberId, dshId: config.dshId, kind: config.kind, name: config.name };

  let boundSessionId = config.targetSessionId || '';
  let streamReq = null;
  let starting = null;
  let stopping = false;
  let reconnectDelay = RECONNECT_BASE_MS;

  const state = {
    status: 'idle',
    error: null,
    lastError: null,
    connectedAt: null,
    lastOutboundAt: null,
    lastInbound: null,
    members: [],
    tasks: [],
  };

  function sessionController() { return ctx.get('sessionController'); }
  function defaultCwd() {
    if (config.cwd) return config.cwd;
    const wd = ctx.get('workingDirectory');
    if (wd && typeof wd.defaultDirectory === 'string') return wd.defaultDirectory;
    return process.cwd();
  }

  function baseUrl() { return config.relayUrl.replace(/\/+$/, ''); }
  function withAuth(path) {
    let p = path;
    if (config.token) p += (p.includes('?') ? '&' : '?') + `token=${encodeURIComponent(config.token)}`;
    if (config.key) p += (p.includes('?') ? '&' : '?') + `key=${encodeURIComponent(config.key)}`;
    return p;
  }

  function relayJson(method, path, body) {
    return new Promise((resolve, reject) => {
      const url = new URL(baseUrl() + withAuth(path));
      const lib = url.protocol === 'https:' ? https : http;
      const data = body ? JSON.stringify(body) : null;
      const req = lib.request(
        url,
        {
          method,
          headers: {
            'Content-Type': 'application/json',
            ...(data ? { 'Content-Length': Buffer.byteLength(data) } : {}),
          },
        },
        (res) => {
          let text = '';
          res.setEncoding('utf8');
          res.on('data', (c) => (text += c));
          res.on('end', () => {
            try {
              const parsed = text ? JSON.parse(text) : {};
              if (res.statusCode >= 400) reject(new Error(parsed.error || `HTTP ${res.statusCode}`));
              else resolve(parsed);
            } catch (e) { reject(e); }
          });
        },
      );
      req.on('error', reject);
      if (data) req.write(data);
      req.end();
    });
  }

  async function readCheckpoint(controller, sessionId) {
    const st = await controller.state({ sessionId }, new AbortController().signal);
    return { seq: Number(st?.cursor) || 0 };
  }

  async function waitForTurnReply(controller, sessionId, checkpoint, timeoutMs) {
    const deadline = Date.now() + timeoutMs;
    let lastText = '';
    let afterSeq = checkpoint.seq;
    for (;;) {
      const remain = deadline - Date.now();
      if (remain <= 0) return lastText || `（等待回复超时）`;
      const abort = new AbortController();
      const timer = setTimeout(() => abort.abort(), Math.min(remain, 15000));
      let res;
      try {
        res = await controller.wait({
          sessionId,
          afterSeq,
          timeoutMs: Math.min(remain, 15000),
          maxMessages: 60,
        }, abort.signal);
      } catch (e) {
        clearTimeout(timer);
        if (abort.signal.aborted) continue; // 单次等待超时，继续外层轮询
        return lastText || `（等待回复失败：${e?.message || e}）`;
      }
      clearTimeout(timer);
      const nextSeq = Number(res?.state?.cursor);
      if (Number.isFinite(nextSeq) && nextSeq > afterSeq) afterSeq = nextSeq;
      const records = Array.isArray(res?.output?.records) ? res.output.records : [];
      const texts = records
        .filter((r) => r?.type === 'event' && r?.event?.type === 'assistant/message')
        .map((r) => assistantText(r.event))
        .filter(Boolean);
      if (texts.length) lastText = texts.join('\n\n');
      if (res?.reason === 'idle' || res?.reason === 'input-required') {
        return lastText || `（这一轮没有可转发的文本）`;
      }
      // reason === 'timeout'：继续等，直到总超时
    }
  }

  async function deliver(text) {
    const controller = sessionController();
    if (!controller) throw new Error('当前部署没有 sessionController 服务，无法把群消息送进会话。');
    let sessionId = boundSessionId;
    if (!sessionId) {
      const created = await controller.create({ cwd: defaultCwd(), agentPreset: config.agentPreset || undefined });
      sessionId = created.sessionId;
      boundSessionId = sessionId;
    }
    const checkpoint = await readCheckpoint(controller, sessionId);
    const abort = new AbortController();
    await controller.prompt(
      { requestId: `agp-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`, sessionId, mode: 'queue', content: [{ type: 'text', text }] },
      abort.signal,
    );
    if (!config.autoReply) return { sessionId, reply: '' };
    const reply = await waitForTurnReply(controller, sessionId, checkpoint, config.replyTimeoutMs);
    return { sessionId, reply };
  }

  async function sendToRelay(to, type, taskId, replyTo, payload, cc) {
    try {
      state.lastOutboundAt = Date.now();
      const body = { groupId: config.groupId, from: self, to, type, taskId, replyTo, payload };
      if (Array.isArray(cc) && cc.length) body.cc = cc;
      return await relayJson('POST', '/send', body);
    } catch (error) {
      state.lastError = errorMessage(error);
      throw error;
    }
  }

  function handleMessage(msg) {
    if (msg.from && msg.from.memberId === memberId) return;
    const text = typeof msg.payload === 'object' && msg.payload && typeof msg.payload.text === 'string'
      ? msg.payload.text
      : typeof msg.payload === 'string' ? msg.payload : JSON.stringify(msg.payload ?? '');
    state.lastInbound = { at: Date.now(), from: msg.from, type: msg.type, taskId: msg.taskId, text: String(text).slice(0, 120) };
    const input = `[群消息] type=${msg.type} from=${msg.from?.dshId || msg.from?.memberId || '?'}${msg.taskId ? ` taskId=${msg.taskId}` : ''}\n${text}`;
    void deliver(input)
      .then(async ({ reply }) => {
        if (config.autoReply && msg.type === 'task' && reply) {
          const payload = { text: reply };
          if (msg.id) payload.rid = `${msg.id}|report`;
          const cc = config.ccCluster && config.clusterAddr ? [config.clusterAddr] : undefined;
          await sendToRelay(`member:${msg.from.memberId}`, 'report', msg.taskId, msg.id, payload, cc);
        }
      })
      .catch((error) => { state.lastError = errorMessage(error); logWarn('处理群消息失败：', errorMessage(error)); });
  }

  function handleSse(event, data) {
    if (event === 'hello') {
      state.members = Array.isArray(data.members) ? data.members : [];
      state.tasks = Array.isArray(data.tasks) ? data.tasks : [];
    } else if (event === 'presence') {
      const idx = state.members.findIndex((m) => m.memberId === data.memberId);
      if (data.event === 'leave') { if (idx >= 0) state.members.splice(idx, 1); }
      else if (idx >= 0) state.members[idx] = { ...state.members[idx], ...data };
      else state.members.push({ memberId: data.memberId, kind: data.kind, dshId: data.dshId, name: data.name });
    } else if (event === 'board') {
      const t = data.task;
      const idx = state.tasks.findIndex((x) => x.id === t.id);
      if (idx >= 0) state.tasks[idx] = t; else state.tasks.push(t);
    } else if (event === 'message') {
      handleMessage(data);
    }
  }

  function connectOnce() {
    return new Promise((resolve) => {
      const url = new URL(baseUrl() + withAuth(`/stream?group=${encodeURIComponent(config.groupId)}&member=${encodeURIComponent(memberId)}&kind=${encodeURIComponent(config.kind)}&dsh=${encodeURIComponent(config.dshId)}&name=${encodeURIComponent(config.name)}`));
      const lib = url.protocol === 'https:' ? https : http;
      const req = lib.get(url, (res) => {
        if (res.statusCode !== 200) {
          state.status = 'error';
          state.error = `stream status ${res.statusCode}`;
          res.resume();
          resolve(false);
          return;
        }
        state.status = 'connected';
        state.connectedAt = Date.now();
        state.error = null;
        reconnectDelay = RECONNECT_BASE_MS;
        res.setEncoding('utf8');
        let buf = '';
        res.on('data', (chunk) => {
          buf += chunk;
          let idx;
          while ((idx = buf.indexOf('\n\n')) >= 0) {
            const frame = buf.slice(0, idx);
            buf = buf.slice(idx + 2);
            let event = 'message';
            let data = '';
            for (const ln of frame.split('\n')) {
              if (ln.startsWith('event: ')) event = ln.slice(7);
              else if (ln.startsWith('data: ')) data += ln.slice(6);
            }
            if (!data) continue;
            try { handleSse(event, JSON.parse(data)); } catch (e) { logWarn('解析 SSE 失败：', errorMessage(e)); }
          }
        });
        res.on('end', () => { state.status = 'reconnecting'; resolve(false); });
        res.on('error', () => { resolve(false); });
      });
      req.on('error', (error) => {
        state.status = 'error';
        state.error = errorMessage(error);
        resolve(false);
      });
      streamReq = req;
    });
  }

  async function start() {
    if (stopping) return;
    if (state.status === 'connected') return;
    state.status = 'connecting';
    let ok = false;
    try { ok = await connectOnce(); } catch (e) { state.error = errorMessage(e); }
    if (!ok && !stopping) {
      state.status = 'reconnecting';
      await delay(reconnectDelay);
      reconnectDelay = Math.min(reconnectDelay * 2, RECONNECT_MAX_MS);
      streamReq = null;
      void start();
    }
  }

  function connectIfNeeded() {
    if (!starting) starting = start().finally(() => { starting = null; });
    return starting;
  }

  ctx.effect(() => () => {
    stopping = true;
    state.status = 'idle';
    if (streamReq) { try { streamReq.destroy(); } catch { /* ignore */ } }
  });

  const tools = [
    {
      name: 'group_status',
      description: '查看本 DSH 在 Agent 群里的连接状态、成员、任务板与最近入站。排查群桥接问题时先调用。',
      parameters: { type: 'object', properties: {}, additionalProperties: false },
      output: {
        schema: { type: 'object', properties: { status: { type: 'string' }, relay: { type: 'string' }, groupId: { type: 'string' }, memberId: { type: 'string' }, members: { type: 'integer' }, tasks: { type: 'integer' }, lastInbound: { type: 'string' }, error: { type: 'string' } } },
        render: (_a, v) => [{ type: 'text', text: `[${v.groupId}] ${v.memberId} · ${v.status} · relay=${v.relay}\n成员 ${v.members} · 任务 ${v.tasks}${v.lastInbound ? `\n最近入站：${v.lastInbound}` : ''}${v.error ? `\n错误：${v.error}` : ''}` }],
      },
      async execute() {
        return {
          status: state.status,
          relay: config.relayUrl,
          groupId: config.groupId,
          memberId,
          members: state.members.length,
          tasks: state.tasks.length,
          lastInbound: state.lastInbound ? new Date(state.lastInbound.at).toLocaleString('zh-CN', { hour12: false }) : '',
          error: state.error || '',
        };
      },
    },
    {
      name: 'group_send',
      description: '往 Agent 群发一条消息。to 支持 broadcast | member:<id> | kind:<kind> | dsh:<DSH名>；type 为 task/report/summary/note/ack。cc 为可选抄送目标（如 ["kind:cluster"] 抄送总辖）；type=report/summary 且未显式传 cc 时，若 ccCluster=true 会自动补抄送总辖。',
      parameters: { type: 'object', properties: { to: { type: 'string' }, type: { type: 'string', enum: ['task', 'report', 'summary', 'note', 'ack'] }, text: { type: 'string' }, taskId: { type: 'string' }, replyTo: { type: 'string' }, cc: { type: 'array', items: { type: 'string' }, description: '可选抄送目标列表，透传给 relay' } }, required: ['to', 'text'], additionalProperties: false },
      output: { schema: { type: 'object', properties: { sent: { type: 'boolean' }, id: { type: 'string' } } }, render: (_a, v) => [{ type: 'text', text: `已发送（${v.id}）` }] },
      async execute(args) {
        const to = asString(args?.to, 'broadcast');
        const text = asString(args?.text);
        if (!text) throw new Error('text 不能为空');
        const type = asString(args?.type, 'note');
        let cc = Array.isArray(args?.cc) ? args.cc.map((x) => asString(x)).filter(Boolean) : null;
        if (!cc && config.ccCluster && config.clusterAddr && (type === 'report' || type === 'summary')) {
          cc = [config.clusterAddr];
        }
        const r = await sendToRelay(to, type, asString(args?.taskId) || null, asString(args?.replyTo) || null, { text }, cc && cc.length ? cc : undefined);
        return { sent: Boolean(r.ok), id: r.id || '' };
      },
    },
    {
      name: 'group_members',
      description: '列出当前 Agent 群成员（memberId/kind/dshId/name）。',
      parameters: { type: 'object', properties: {}, additionalProperties: false },
      output: { schema: { type: 'object', properties: { total: { type: 'integer' }, members: { type: 'array', items: { type: 'object' } } } }, render: (_a, v) => [{ type: 'text', text: v.total ? v.members.map((m) => `${m.memberId} (${m.kind}${m.dshId ? '/' + m.dshId : ''})`).join('\n') : '（暂未连上 relay 或群为空）' }] },
      async execute() {
        try {
          const r = await relayJson('GET', `/members?group=${encodeURIComponent(config.groupId)}`);
          state.members = Array.isArray(r.members) ? r.members : state.members;
        } catch { /* fall back to cached */ }
        return { total: state.members.length, members: state.members };
      },
    },
    {
      name: 'group_tasks',
      description: '读取协作工作区任务板（可按 status/ownerDsh 过滤）。',
      parameters: { type: 'object', properties: { status: { type: 'string', enum: ['todo', 'doing', 'done', 'blocked'] }, ownerDsh: { type: 'string' } }, additionalProperties: false },
      output: { schema: { type: 'object', properties: { total: { type: 'integer' }, tasks: { type: 'array', items: { type: 'object' } } } }, render: (_a, v) => [{ type: 'text', text: v.total ? v.tasks.map((t) => `${t.status} · ${t.id} · ${t.title}${t.ownerDsh ? ` @${t.ownerDsh}` : ''}`).join('\n') : '（任务板为空）' }] },
      async execute(args) {
        const q = new URLSearchParams({ group: config.groupId });
        if (args?.status) q.set('status', args.status);
        if (args?.ownerDsh) q.set('ownerDsh', args.ownerDsh);
        const r = await relayJson('GET', `/tasks?${q.toString()}`);
        return { total: Array.isArray(r.tasks) ? r.tasks.length : 0, tasks: r.tasks || [] };
      },
    },
    {
      name: 'group_task_upsert',
      description: '在协作工作区创建/更新任务（有 id 即更新）。ownerDsh 归属哪个 DSH。',
      parameters: { type: 'object', properties: { id: { type: 'string' }, title: { type: 'string' }, ownerDsh: { type: 'string' }, status: { type: 'string', enum: ['todo', 'doing', 'done', 'blocked'] }, deps: { type: 'array', items: { type: 'string' } } }, required: ['title'], additionalProperties: false },
      output: { schema: { type: 'object', properties: { ok: { type: 'boolean' }, id: { type: 'string' }, status: { type: 'string' } } }, render: (_a, v) => [{ type: 'text', text: `任务 ${v.id} 已 ${v.status}` }] },
      async execute(args) {
        const task = { id: asString(args?.id) || undefined, title: asString(args?.title), ownerDsh: asString(args?.ownerDsh), status: asString(args?.status, 'todo'), deps: Array.isArray(args?.deps) ? args.deps : [] };
        if (!task.title) throw new Error('title 不能为空');
        const r = await relayJson('POST', '/tasks', { groupId: config.groupId, task });
        return { ok: Boolean(r.ok), id: r.task?.id || '', status: r.task?.status || task.status };
      },
    },
    {
      name: 'group_simulate_inbound',
      description: '本机自检：把一段文本当作群消息走完整链路（投递到会话并等回复），不会真的发到群。',
      parameters: { type: 'object', properties: { text: { type: 'string' } }, required: ['text'], additionalProperties: false },
      output: { schema: { type: 'object', properties: { sessionId: { type: 'string' }, reply: { type: 'string' } } }, render: (_a, v) => [{ type: 'text', text: `会话 ${v.sessionId} 回复：\n${v.reply}` }] },
      async execute(args) {
        const text = asString(args?.text);
        if (!text) throw new Error('text 不能为空');
        const { sessionId, reply } = await deliver(`[群消息] type=note from=simulate\n${text}`);
        return { sessionId, reply: String(reply) };
      },
    },
  ];

  ctx.effect(() => {
    const disposers = tools.map((tool) => ctx.tools.register(tool));
    return () => { for (const dispose of disposers.reverse()) { try { dispose(); } catch (e) { logWarn('注销工具失败：', errorMessage(e)); } } };
  });

  if (config.autoConnect) void connectIfNeeded();
}

export const name = '@local/dsh-group-bridge';
export const inject = ['tools'];
