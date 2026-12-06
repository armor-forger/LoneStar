#!/usr/bin/env node
// agent-group/relay.mjs
// 零依赖的 Agent 协作平台（AGP v0.3）：交流区(消息) + 协作工作区(共享任务板)。
// 成员靠 /stream 建立下行通道，/send 发消息，/tasks 维护以 DSH 为最小单位的任务板。
//
// v0.3 新增：
//  1. 地址+Key 鉴权：AGP_KEYS_FILE 或同目录 keys.jsonl（每行 {key,member,dshId,kind,createdAt}）。
//     配置后 /stream /send /tasks 必须带 ?key=ak-... 或 X-AGP-Key 头；AGP_TOKEN 旧机制兼容（任一通过即可）。
//     未配置任何 key 文件 = 开放模式，行为与旧版一致。
//  2. 持久化：data/messages.jsonl（追加）、data/board.jsonl（全量重写）、data/ledger.jsonl（投递台账）、
//     data/subscriptions.jsonl（订阅，全量重写）。
//     启动时加载 history/tasks；写失败只告警不崩。AGP_DATA_DIR 可覆盖数据目录（默认同目录 data/）。
//  3. rid 幂等：/send 带 payload.rid 时同 groupId 只入账一次，重复返回 {ok,id,delivered:0,duplicate:true}。
//  4. cc 抄送台账：cc 命中的成员按 cc 地址各记一行台账。
//
// v0.4 新增：
//  5. topic 订阅：/send 可带 topics:[...] 登记发送方在该群的订阅；POST/GET /subscribe
//     管理/查询订阅（与 /send 同 key 鉴权）。带 topic 的消息在 hitTo/cc 之外额外 fan-out
//     给订阅该 topic 的在线成员（已命中者不重复投），台账按命中成员各记一行。
//     订阅全量落盘 data/subscriptions.jsonl，启动时读回。
//
// v0.5 新增：
//  6. B7 掉线补拉：GET /messages?group=&since=<ts毫秒>&limit=<n>（key 鉴权端点），
//     返回 {ok, items:[按 ts 升序，仅 ts>since], nextCursor, hasMore}；limit 默认 200、上限 500。
//  7. B18 任务板幂等：POST /tasks 可带 task.payload.sourceEventId（字符串），同 groupId 下
//     已存在相同 sourceEventId 的任务时直接返回 {ok, task, duplicate:true}，不新建；
//     sourceEventId 随任务对象持久化进 board.jsonl，重启读回并重建幂等表。

import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { randomUUID } from 'node:crypto';

const MODULE_DIR = path.dirname(fileURLToPath(import.meta.url));
const PORT = Number(process.env.AGP_PORT || 8765);
const HOST = process.env.AGP_HOST || '0.0.0.0';
const TOKEN = process.env.AGP_TOKEN || '';
const HISTORY_LIMIT = Number(process.env.AGP_HISTORY || 500);

// ---- 持久化路径 ----
const DATA_DIR = process.env.AGP_DATA_DIR || path.join(MODULE_DIR, 'data');
const MESSAGES_FILE = path.join(DATA_DIR, 'messages.jsonl');
const BOARD_FILE = path.join(DATA_DIR, 'board.jsonl');
const LEDGER_FILE = path.join(DATA_DIR, 'ledger.jsonl');
const SUBS_FILE = path.join(DATA_DIR, 'subscriptions.jsonl');

// ---- Key 鉴权 ----
const KEYS_FILE_ENV = process.env.AGP_KEYS_FILE || '';
const KEYS_PATH = KEYS_FILE_ENV || path.join(MODULE_DIR, 'keys.jsonl');
const KEY_ENDPOINTS = new Set(['/stream', '/send', '/tasks', '/subscribe', '/messages']); // key 模式只守这几个端点
const keys = new Map(); // key -> 记录
let keysMtime = 0;

const groups = new Map(); // groupId -> { id, members: Map, history: [], tasks: Map, rids: Map, srcIds: Map }

function getGroup(id) {
  let g = groups.get(id);
  if (!g) { g = { id, members: new Map(), history: [], tasks: new Map(), rids: new Map(), srcIds: new Map() }; groups.set(id, g); }
  return g;
}

// ---- topic 订阅：groupId -> Map<memberId, Set<topic>> ----
const subscriptions = new Map();
function getSubGroup(groupId) {
  let g = subscriptions.get(groupId);
  if (!g) { g = new Map(); subscriptions.set(groupId, g); }
  return g;
}
function subsOf(groupId, memberId) {
  const g = subscriptions.get(groupId);
  return g ? g.get(memberId) : undefined;
}
// 空集合 = 无订阅，顺手清掉空壳，避免落盘冗余行
function setSubs(groupId, memberId, set) {
  if (!set || set.size === 0) {
    const g = subscriptions.get(groupId);
    if (g) { g.delete(memberId); if (!g.size) subscriptions.delete(groupId); }
    return;
  }
  getSubGroup(groupId).set(memberId, set);
}

function cors() {
  return {
    'Access-Control-Allow-Origin': '*',
    'Access-Control-Allow-Methods': 'GET,POST,OPTIONS',
    'Access-Control-Allow-Headers': 'Content-Type, X-AGP-Token, X-AGP-Key',
  };
}
function sendJson(res, code, obj) {
  res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', ...cors() });
  res.end(JSON.stringify(obj));
}
function sse(res, event, data) {
  res.write(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`);
}
function readBody(req, cap = 1 << 20) {
  return new Promise((resolve, reject) => {
    let n = 0; const chunks = [];
    req.on('data', (c) => {
      n += c.length;
      if (n > cap) { reject(new Error('body too large')); req.destroy(); return; }
      chunks.push(c);
    });
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.on('error', reject);
  });
}

// ---- Key 文件加载（按 mtime 热加载；文件消失则回到开放模式）----
function loadKeysFromFile(mtimeMs) {
  keys.clear();
  keysMtime = mtimeMs;
  let text = '';
  try { text = fs.readFileSync(KEYS_PATH, 'utf8'); } catch (e) { console.warn('[agp] keys read failed:', e.message); return; }
  for (const line of text.split('\n')) {
    const s = line.trim();
    if (!s) continue;
    try {
      const o = JSON.parse(s);
      if (o && typeof o.key === 'string' && o.key) keys.set(o.key, o);
    } catch { /* 跳过坏行 */ }
  }
}
function ensureKeys() {
  let st = null;
  try { st = fs.statSync(KEYS_PATH); } catch { /* 不存在 */ }
  if (!st) {
    if (keys.size) { keys.clear(); keysMtime = 0; }
    return;
  }
  if (st.mtimeMs !== keysMtime) loadKeysFromFile(st.mtimeMs);
}
function keyValid(req, url) {
  if (!keys.size) return false;
  const k = url.searchParams.get('key') || req.headers['x-agp-key'];
  return !!k && keys.has(k);
}
// 鉴权：开放模式（无 TOKEN 无 keys）全通过；TOKEN 旧机制全端点校验；
// key 模式下 /stream /send /tasks 必须有效 key，其余端点开放；两者任一通过即可。
function authorized(req, url, p) {
  ensureKeys();
  const tokenOk = !!TOKEN && (url.searchParams.get('token') || req.headers['x-agp-token']) === TOKEN;
  if (!TOKEN && !keys.size) return true;
  if (tokenOk) return true;
  if (keys.size && keyValid(req, url)) return true;
  if (keys.size && !TOKEN && !KEY_ENDPOINTS.has(p)) return true;
  return false;
}

// ---- 持久化（失败只告警）----
function appendJsonl(file, obj) {
  try { fs.appendFileSync(file, JSON.stringify(obj) + '\n'); }
  catch (e) { console.warn('[agp] persist failed:', file, e.message); }
}
function persistBoard() {
  try {
    const lines = [];
    for (const g of groups.values()) for (const t of g.tasks.values()) lines.push(JSON.stringify(t));
    fs.writeFileSync(BOARD_FILE, lines.length ? lines.join('\n') + '\n' : '');
  } catch (e) { console.warn('[agp] board persist failed:', e.message); }
}
function persistSubscriptions() {
  try {
    const lines = [];
    for (const [gid, members] of subscriptions) {
      for (const [mid, set] of members) lines.push(JSON.stringify({ groupId: gid, memberId: mid, topics: [...set] }));
    }
    fs.writeFileSync(SUBS_FILE, lines.length ? lines.join('\n') + '\n' : '');
  } catch (e) { console.warn('[agp] subscriptions persist failed:', e.message); }
}
function loadPersisted() {
  try { fs.mkdirSync(DATA_DIR, { recursive: true }); }
  catch (e) { console.warn('[agp] mkdir data failed:', e.message); }
  // 任务板：全量读回内存 Map
  try {
    if (fs.existsSync(BOARD_FILE)) {
      for (const line of fs.readFileSync(BOARD_FILE, 'utf8').split('\n')) {
        const s = line.trim();
        if (!s) continue;
        try {
          const raw = JSON.parse(s);
          if (raw && raw.id) {
            const g = getGroup(String(raw.groupId || 'main'));
            const t = normalizeTask(raw, g.id);
            t.createdAt = Number(raw.createdAt || Date.now());
            t.updatedAt = Number(raw.updatedAt || t.createdAt);
            g.tasks.set(t.id, t);
            if (t.sourceEventId) g.srcIds.set(t.sourceEventId, t.id); // B18：重启读回 sourceEventId 幂等表
          }
        } catch { /* 跳过坏行 */ }
      }
    }
  } catch (e) { console.warn('[agp] board load failed:', e.message); }
  // 消息：从尾部加载，上限 AGP_HISTORY；顺带重建 rid 幂等表
  try {
    if (fs.existsSync(MESSAGES_FILE)) {
      const lines = fs.readFileSync(MESSAGES_FILE, 'utf8').split('\n').filter((s) => s.trim());
      for (const line of lines) {
        try {
          const m = JSON.parse(line);
          if (m && m.id) {
            const g = getGroup(String(m.groupId || 'main'));
            g.history.push(m);
            if (g.history.length > HISTORY_LIMIT) g.history.shift();
            const rid = m.payload && typeof m.payload === 'object' && typeof m.payload.rid === 'string' ? m.payload.rid : null;
            if (rid) g.rids.set(rid, m.id);
          }
        } catch { /* 跳过坏行 */ }
      }
      for (const g of groups.values()) capRids(g);
    }
  } catch (e) { console.warn('[agp] messages load failed:', e.message); }
  // 订阅：全量读回 subscriptions.jsonl
  try {
    if (fs.existsSync(SUBS_FILE)) {
      for (const line of fs.readFileSync(SUBS_FILE, 'utf8').split('\n')) {
        const s = line.trim();
        if (!s) continue;
        try {
          const raw = JSON.parse(s);
          if (raw && raw.groupId && raw.memberId && Array.isArray(raw.topics)) {
            getSubGroup(String(raw.groupId)).set(String(raw.memberId), new Set(raw.topics.map(String)));
          }
        } catch { /* 跳过坏行 */ }
      }
    }
  } catch (e) { console.warn('[agp] subscriptions load failed:', e.message); }
}
const RID_CAP = 20000;
function capRids(g) {
  let excess = g.rids.size - RID_CAP;
  for (const k of g.rids.keys()) { if (excess-- <= 0) break; g.rids.delete(k); }
}

function matchTo(to, m, from) {
  if (!to || to === 'broadcast' || to === '*') return m.memberId !== from.memberId;
  if (to.startsWith('kind:')) return m.kind === to.slice(5);
  if (to.startsWith('dsh:')) return m.dshId === to.slice(4);
  if (to.startsWith('member:')) return m.memberId === to.slice(7);
  return m.memberId === to;
}
function normalizeMsg(raw) {
  const groupId = String(raw.groupId || 'main');
  const from = raw.from && typeof raw.from === 'object'
    ? { memberId: String(raw.from.memberId || 'anon'), dshId: raw.from.dshId ? String(raw.from.dshId) : '', kind: String(raw.from.kind || 'bus'), name: raw.from.name ? String(raw.from.name) : '' }
    : { memberId: String(raw.from || 'anon'), dshId: '', kind: 'bus', name: '' };
  return {
    id: String(raw.id || `m-${randomUUID()}`),
    groupId,
    from,
    to: typeof raw.to === 'string' ? raw.to : 'broadcast',
    cc: Array.isArray(raw.cc) ? raw.cc.map(String) : [],
    topic: typeof raw.topic === 'string' ? raw.topic : null,
    type: String(raw.type || 'note'),
    taskId: raw.taskId ? String(raw.taskId) : null,
    replyTo: raw.replyTo ? String(raw.replyTo) : null,
    payload: raw.payload ?? null,
    ts: Number(raw.ts || Date.now()),
  };
}
function normalizeTask(raw, groupId) {
  const t = raw && typeof raw === 'object' ? raw : {};
  const status = ['todo', 'doing', 'done', 'blocked'].includes(t.status) ? t.status : 'todo';
  return {
    id: String(t.id || `task-${randomUUID().slice(0, 8)}`),
    groupId,
    title: String(t.title || ''),
    description: t.description ? String(t.description) : '',
    ownerDsh: t.ownerDsh ? String(t.ownerDsh) : '',
    status,
    deps: Array.isArray(t.deps) ? t.deps.map(String) : [],
    artifacts: t.artifacts ?? [],
    payload: t.payload ?? null,
    sourceEventId: typeof t.sourceEventId === 'string' && t.sourceEventId ? t.sourceEventId : null, // B18：随任务持久化
    createdAt: Number(t.createdAt || Date.now()),
    updatedAt: Date.now(),
  };
}
function presence(g, info) {
  for (const m of g.members.values()) {
    try { sse(m.res, 'presence', info); } catch { /* ignore */ }
  }
}
function broadcastBoard(g, event, task) {
  for (const m of g.members.values()) {
    try { sse(m.res, 'board', { event, task }); } catch { /* ignore */ }
  }
}

loadPersisted();
ensureKeys();

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  const p = url.pathname;
  try {
    if (req.method === 'OPTIONS') { res.writeHead(204, cors()); res.end(); return; }
    if (!authorized(req, url, p)) { sendJson(res, 401, { ok: false, error: 'unauthorized' }); return; }

    if (req.method === 'GET' && p === '/health') {
      const members = [...groups.values()].reduce((n, g) => n + g.members.size, 0);
      const tasks = [...groups.values()].reduce((n, g) => n + g.tasks.size, 0);
      sendJson(res, 200, { ok: true, groups: groups.size, members, tasks });
      return;
    }

    if (req.method === 'GET' && p === '/stream') {
      const groupId = url.searchParams.get('group') || 'main';
      const m = {
        memberId: url.searchParams.get('member') || `m-${randomUUID().slice(0, 8)}`,
        kind: url.searchParams.get('kind') || 'bus',
        dshId: url.searchParams.get('dsh') || '',
        name: url.searchParams.get('name') || '',
      };
      const g = getGroup(groupId);
      res.writeHead(200, {
        'Content-Type': 'text/event-stream; charset=utf-8',
        'Cache-Control': 'no-cache',
        Connection: 'keep-alive',
        ...cors(),
      });
      res.write(': connected\n\n');
      g.members.set(m.memberId, { ...m, res, lastSeen: Date.now() });
      sse(res, 'hello', {
        memberId: m.memberId,
        groupId,
        members: [...g.members.values()].map((x) => ({ memberId: x.memberId, kind: x.kind, dshId: x.dshId, name: x.name })),
        tasks: [...g.tasks.values()],
        history: g.history.slice(-50),
      });
      presence(g, { memberId: m.memberId, kind: m.kind, dshId: m.dshId, name: m.name, event: 'join' });
      const hb = setInterval(() => { try { res.write(': ping\n\n'); } catch { /* ignore */ } }, 15000);
      req.on('close', () => {
        clearInterval(hb);
        g.members.delete(m.memberId);
        presence(g, { memberId: m.memberId, event: 'leave' });
      });
      return;
    }

    if (req.method === 'POST' && p === '/send') {
      const raw = JSON.parse(await readBody(req));
      const msg = normalizeMsg(raw);
      const g = getGroup(msg.groupId);
      // rid 幂等：同 groupId 下相同 rid 只入账一次
      const rid = msg.payload && typeof msg.payload === 'object' && typeof msg.payload.rid === 'string' ? msg.payload.rid : null;
      if (rid && g.rids.has(rid)) {
        sendJson(res, 200, { ok: true, id: g.rids.get(rid), delivered: 0, duplicate: true });
        return;
      }
      g.history.push(msg);
      if (g.history.length > HISTORY_LIMIT) g.history.shift();
      if (rid) { g.rids.set(rid, msg.id); capRids(g); }
      appendJsonl(MESSAGES_FILE, msg);
      let delivered = 0;
      let toHits = 0;
      const ccHits = new Map(); // cc 地址 -> 命中成员数
      const topicHits = []; // topic fan-out 命中的成员（已按 to/cc 去重）
      for (const m of g.members.values()) {
        const hitTo = matchTo(msg.to, m, msg.from);
        if (hitTo) toHits++;
        let hitCc = false;
        for (const addr of msg.cc) {
          if (matchTo(addr, m, msg.from)) { hitCc = true; ccHits.set(addr, (ccHits.get(addr) || 0) + 1); }
        }
        // topic fan-out：除 hitTo/cc 外，额外投给订阅了该 topic 的在线成员（去重：已命中者不重复投）
        const hitTopic = !!msg.topic && m.memberId !== msg.from.memberId && !hitTo && !hitCc
          && !!subsOf(g.id, m.memberId) && subsOf(g.id, m.memberId).has(msg.topic);
        if (hitTopic) topicHits.push(m.memberId);
        if (hitTo || hitCc || hitTopic) {
          try { sse(m.res, 'message', msg); delivered++; } catch { /* ignore */ }
        }
      }
      // 投递台账：to 一行；cc 命中的地址各一行；topic fan-out 命中的成员各一行
      const ts = Date.now();
      appendJsonl(LEDGER_FILE, { ts, msgId: msg.id, to: msg.to, delivered: toHits, ok: true });
      for (const [addr, hits] of ccHits) appendJsonl(LEDGER_FILE, { ts, msgId: msg.id, to: addr, delivered: hits, ok: true });
      for (const mid of topicHits) appendJsonl(LEDGER_FILE, { ts, msgId: msg.id, to: `member:${mid}`, delivered: 1, ok: true });
      // topics 订阅登记：投递成功后把发送方在该 group 的订阅记入内存并落盘
      if (Array.isArray(raw.topics) && raw.topics.length) {
        const set = subsOf(g.id, msg.from.memberId) ? new Set(subsOf(g.id, msg.from.memberId)) : new Set();
        for (const t of raw.topics) if (typeof t === 'string' && t) set.add(t);
        setSubs(g.id, msg.from.memberId, set);
        persistSubscriptions();
      }
      sendJson(res, 200, { ok: true, id: msg.id, groupId: msg.groupId, delivered });
      return;
    }

    // ---- topic 订阅：登记/查询（与 /send 同 key 鉴权）----
    if (req.method === 'POST' && p === '/subscribe') {
      const raw = JSON.parse(await readBody(req));
      const groupId = String(raw.groupId || 'main');
      const memberId = raw.memberId ? String(raw.memberId) : '';
      if (!memberId) { sendJson(res, 400, { ok: false, error: 'memberId required' }); return; }
      const mode = raw.mode === undefined || raw.mode === null ? 'add' : String(raw.mode);
      if (!['add', 'remove', 'set'].includes(mode)) { sendJson(res, 400, { ok: false, error: 'mode must be add|remove|set' }); return; }
      if (!Array.isArray(raw.topics)) { sendJson(res, 400, { ok: false, error: 'topics must be an array of strings' }); return; }
      const topics = [...new Set(raw.topics.map(String))];
      getGroup(groupId);
      const prev = subsOf(groupId, memberId);
      let set = prev ? new Set(prev) : new Set();
      if (mode === 'set') set = new Set(topics);
      else if (mode === 'add') { for (const t of topics) set.add(t); }
      else { for (const t of topics) set.delete(t); }
      setSubs(groupId, memberId, set);
      persistSubscriptions();
      sendJson(res, 200, { ok: true, groupId, memberId, mode, topics: [...set] });
      return;
    }
    if (req.method === 'GET' && p === '/subscribe') {
      const groupId = url.searchParams.get('groupId') || url.searchParams.get('group') || 'main';
      const memberId = url.searchParams.get('memberId') || url.searchParams.get('member') || '';
      const set = subsOf(groupId, memberId);
      sendJson(res, 200, { ok: true, groupId, memberId, topics: set ? [...set] : [] });
      return;
    }

    if (req.method === 'GET' && p === '/members') {
      const g = getGroup(url.searchParams.get('group') || 'main');
      sendJson(res, 200, { ok: true, members: [...g.members.values()].map((x) => ({ memberId: x.memberId, kind: x.kind, dshId: x.dshId, name: x.name })) });
      return;
    }

    if (req.method === 'GET' && p === '/history') {
      const g = getGroup(url.searchParams.get('group') || 'main');
      const limit = Math.min(Number(url.searchParams.get('limit') || 50), HISTORY_LIMIT);
      sendJson(res, 200, { ok: true, messages: g.history.slice(-limit) });
      return;
    }

    // ---- B7 掉线补拉：按 ts 游标取增量消息（与 /history 同级的只读端点，key 模式需 key）----
    if (req.method === 'GET' && p === '/messages') {
      const g = getGroup(url.searchParams.get('group') || 'main');
      const sinceRaw = Number(url.searchParams.get('since'));
      const since = Number.isFinite(sinceRaw) && sinceRaw > 0 ? sinceRaw : 0; // since 缺省/非法 = 0（全量尾部）
      const limitRaw = Number(url.searchParams.get('limit'));
      const limit = Math.min(Number.isFinite(limitRaw) && limitRaw > 0 ? Math.floor(limitRaw) : 200, 500); // 默认 200、上限 500
      const items = g.history.filter((m) => m.ts > since).sort((a, b) => a.ts - b.ts);
      const hasMore = items.length > limit;
      const page = hasMore ? items.slice(0, limit) : items;
      const nextCursor = page.length ? page[page.length - 1].ts : since;
      sendJson(res, 200, { ok: true, items: page, nextCursor, hasMore });
      return;
    }

    // ---- 协作工作区：共享任务板（最小单位 = DSH）----
    if (req.method === 'POST' && p === '/tasks') {
      const raw = JSON.parse(await readBody(req));
      const groupId = String(raw.groupId || 'main');
      const g = getGroup(groupId);
      const t = normalizeTask(raw.task || raw, groupId);
      // ---- B18 任务板幂等：sourceEventId 同 groupId 唯一 ----
      // 取自任务对象 payload.sourceEventId（兼容请求体顶层 sourceEventId）；无则行为与旧版完全一致。
      const srcTask = raw.task && typeof raw.task === 'object' ? raw.task : raw;
      const srcPayload = srcTask.payload;
      const sourceEventId = srcPayload && typeof srcPayload === 'object' && typeof srcPayload.sourceEventId === 'string' && srcPayload.sourceEventId
        ? srcPayload.sourceEventId
        : (typeof raw.sourceEventId === 'string' && raw.sourceEventId ? raw.sourceEventId : null);
      if (sourceEventId) {
        const existingId = g.srcIds.get(sourceEventId);
        if (existingId && g.tasks.has(existingId)) {
          sendJson(res, 200, { ok: true, task: g.tasks.get(existingId), duplicate: true }); // 不新建、不广播、不落盘
          return;
        }
        t.sourceEventId = sourceEventId;
      }
      const existed = g.tasks.has(t.id);
      if (existed) t.createdAt = g.tasks.get(t.id).createdAt;
      g.tasks.set(t.id, t);
      if (sourceEventId) g.srcIds.set(sourceEventId, t.id);
      persistBoard(); // 全量重写 board.jsonl（sourceEventId 照写）
      broadcastBoard(g, existed ? 'task.updated' : 'task.created', t);
      sendJson(res, existed ? 200 : 201, { ok: true, task: t });
      return;
    }
    if (req.method === 'GET' && p === '/tasks') {
      const g = getGroup(url.searchParams.get('group') || 'main');
      const id = url.searchParams.get('id');
      if (id) {
        const t = g.tasks.get(id);
        if (!t) { sendJson(res, 404, { ok: false, error: 'task not found' }); return; }
        sendJson(res, 200, { ok: true, task: t });
        return;
      }
      const status = url.searchParams.get('status');
      const ownerDsh = url.searchParams.get('ownerDsh');
      let list = [...g.tasks.values()];
      if (status) list = list.filter((t) => t.status === status);
      if (ownerDsh) list = list.filter((t) => t.ownerDsh === ownerDsh);
      list.sort((a, b) => a.createdAt - b.createdAt);
      sendJson(res, 200, { ok: true, tasks: list });
      return;
    }

    sendJson(res, 404, { ok: false, error: 'not found' });
  } catch (e) {
    sendJson(res, 400, { ok: false, error: String((e && e.message) || e) });
  }
});

server.listen(PORT, HOST, () => {
  const actual = server.address().port; // AGP_PORT=0 时 OS 分配真实端口
  console.log(`[agp] relay on http://${HOST}:${actual} (token:${TOKEN ? 'on' : 'off'} keys:${keys.size ? 'on' : 'off'} persist:${DATA_DIR})`);
});