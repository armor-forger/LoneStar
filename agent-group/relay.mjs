#!/usr/bin/env node
// agent-group/relay.mjs
// 零依赖的 Agent 协作平台（AGP v0.8）：交流区(消息) + 协作工作区(共享任务板)。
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
//
// v0.6 新增（任务健壮性协议；全部字段/动作可选，向后兼容——不带 action 的 POST /tasks 维持旧行为）：
//  8. 任务新字段：revision（CAS 版本号，默认 0，每次变更 +1）、claimedAt/leaseExpiresAt（租约，默认 0）、
//     progress（阶段性汇报，默认 null）、reassignReason（改派原因）。
//  9. POST /tasks 带顶层 action 分发：claim / heartbeat / release / complete / reassign / progress。
//     都按 id 找任务（找不到 404），都校验 expectedRevision（不符 409 revision_conflict）。
//     claim 在租约未过期且被他人持有时 409 lease_held；heartbeat 非持有者 409 not_holder。
//     租约时长 LEASE_TTL = AGP_LEASE_TTL（毫秒）默认 600000。
// 10. 失租兜底 sweeper：sweepExpiredLeases() 把过期 doing 任务自动回 todo（可被接手），
//     启动时扫一次，之后每 AGP_SWEEP_INTERVAL（默认 60000ms）扫一次（timer unref）；
//     释放的任务 broadcast 'task.released'。仅直接运行（main 模块）时启动 HTTP 与定时器；
//     被 import（如 selftest）时只导出函数。
// 11. 失租查询：GET /tasks?stale=true 返回 leaseExpiresAt>0 且已过期 的任务（可与 status/ownerDsh 叠加）。
//
// v0.7 新增（任务板归档 + 激活；活动板只留进行中，归档库轻量摘要，可激活续上）：
// 12. 新存储 data/archive.jsonl（仿 board.jsonl：启动全量读回、变更全量重写）。
//     归档条目 = 全量任务对象 + summary（一句话摘要）+ doneAt + archivedAt。
// 13. 新动作 archive {id, expectedRevision, summary?}：把任务从活动板移入归档库
//     （从 groups.tasks + board.jsonl 移除；summary 没给就自动从 title 截一句，或 title+最后 progress）；
//     CAS 防并发归档（不符 409 revision_conflict）；广播 task.archived。
// 14. complete 扩展：置 status=done 后立即自动归档（summary 取请求可选 summary 字段，没给自动截）；
//     即 complete 即归档，活动板永远只剩进行中。CAS 同 complete。
// 15. 新动作 unarchive {id, expectedRevision?}：从归档库恢复全量任务回活动板——
//     status='todo'、ownerDsh=''、claimedAt=0、leaseExpiresAt=0（可重新认领继续），
//     保留 deps/artifacts/progress/summary 历史；id 已在活动板 → 409 already_active；
//     expectedRevision 给了就对照归档条目 revision 校验（不符 409 revision_conflict）；
//     广播 task.unarchived。
// 16. GET /tasks/archived（与 /tasks 同 key 鉴权）：归档列表，每条只回一句话摘要
//     {id,title,summary,ownerDsh,doneAt,archivedAt}，不回全量；支持 ?group=&limit=
//     （limit 默认 200、上限 500，按 archivedAt 降序）。
//
// v0.8 新增（地址簿：成员自登记档案，拉取式查询）：
// 17. GET/POST /addressbook（与 /tasks 同 key 鉴权，keys 守 /addressbook 与 /tasks/archived）：
//     POST 增量合并 raw.X ?? prev.X ?? 默认（只带 memberId 的局部更新不冲掉既有字段）；
//     新字段 bio/substrate（白名单 server|pc|vm|cloud，非法值忽略保留旧值）/pstatus/friends；
//     bio/substrate/pstatus 为拉取式个人档案，不进公告（公告只含 name/kind/role/status/addr/note）；
//     friends 控制是否进好友列表；写权限 = 本人或 kind=cluster（代写他人）；
//     持久化 data/addressbook.jsonl（全量重写）；GET 每条附 online 布尔（按当前 /stream 在线成员）。

import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { randomUUID } from 'node:crypto';

const MODULE_DIR = path.dirname(fileURLToPath(import.meta.url));
const PORT = Number(process.env.AGP_PORT || 8765);
const HOST = process.env.AGP_HOST || '0.0.0.0';
const TOKEN = process.env.AGP_TOKEN || '';
const HISTORY_LIMIT = Number(process.env.AGP_HISTORY || 500);
// ---- v0.6 任务健壮性：租约与 sweeper 周期 ----
const LEASE_TTL = (() => { const v = Number(process.env.AGP_LEASE_TTL); return Number.isFinite(v) && v > 0 ? v : 600000; })(); // 默认 10min
const SWEEP_INTERVAL = (() => { const v = Number(process.env.AGP_SWEEP_INTERVAL); return Number.isFinite(v) && v >= 0 ? v : 60000; })(); // 0 = 不自动周期扫（仅手动调用，selftest 用）

// ---- 持久化路径 ----
const DATA_DIR = process.env.AGP_DATA_DIR || path.join(MODULE_DIR, 'data');
const MESSAGES_FILE = path.join(DATA_DIR, 'messages.jsonl');
const BOARD_FILE = path.join(DATA_DIR, 'board.jsonl');
const LEDGER_FILE = path.join(DATA_DIR, 'ledger.jsonl');
const SUBS_FILE = path.join(DATA_DIR, 'subscriptions.jsonl');
const ADDRESS_FILE = path.join(DATA_DIR, 'addressbook.jsonl');
const ARCHIVE_FILE = path.join(DATA_DIR, 'archive.jsonl'); // v0.7 归档库（全量重写，仿 board.jsonl）

// ---- Key 鉴权 ----
const KEYS_FILE_ENV = process.env.AGP_KEYS_FILE || '';
const KEYS_PATH = KEYS_FILE_ENV || path.join(MODULE_DIR, 'keys.jsonl');
const KEY_ENDPOINTS = new Set(['/stream', '/send', '/tasks', '/tasks/archived', '/subscribe', '/messages', '/addressbook']); // key 模式只守这几个端点（v0.7：/tasks/archived 与 /tasks 同 key 鉴权）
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
// ---- v0.7 归档库：archive.jsonl 全量重写（仿 board.jsonl；归档条目=全量任务+summary+doneAt+archivedAt）----
const archive = new Map(); // `${groupId}|${taskId}` -> 归档条目
function archiveKey(groupId, id) { return `${groupId}|${id}`; }
function persistArchive() {
  try {
    const lines = [...archive.values()].map((e) => JSON.stringify(e));
    fs.writeFileSync(ARCHIVE_FILE, lines.length ? lines.join('\n') + '\n' : '');
  } catch (e) { console.warn('[agp] archive persist failed:', e.message); }
}
// 一句话摘要：显式 summary 优先；否则从 title 截一句（可附最后 progress 的字符串/note/text/step）
function autoSummary(t) {
  const title = (t.title || '').trim() || String(t.id || '');
  let prog = '';
  if (typeof t.progress === 'string') prog = t.progress.trim();
  else if (t.progress && typeof t.progress === 'object') prog = String(t.progress.note ?? t.progress.text ?? t.progress.step ?? '').trim();
  let s = prog ? `${title}（${prog}）` : title;
  if (s.length > 80) s = s.slice(0, 77) + '…';
  return s;
}
// 把任务从活动板移入归档库（调用方已完成 CAS/校验）；返回归档条目。同时落盘 board+archive。
function moveTaskToArchive(g, t, summary, now) {
  const doneAt = t.status === 'done' ? (Number(t.updatedAt) || now) : now;
  const entry = { ...t, summary, doneAt, archivedAt: now };
  archive.set(archiveKey(g.id, t.id), entry);
  g.tasks.delete(t.id);
  if (t.sourceEventId) g.srcIds.delete(t.sourceEventId); // B18 幂等表随任务离开活动板
  persistBoard();
  persistArchive();
  return entry;
}
// 从归档库恢复全量任务回活动板（可重新认领继续）；返回新任务对象。同时落盘 board+archive。
function restoreFromArchive(g, entry) {
  const t = normalizeTask(entry, g.id); // 全量字段（deps/artifacts/progress/payload/sourceEventId）照读
  t.createdAt = Number(entry.createdAt || Date.now());
  t.status = 'todo'; t.ownerDsh = ''; t.claimedAt = 0; t.leaseExpiresAt = 0;
  t.revision = (Number(entry.revision) || 0) + 1; // 激活是一次变更：revision 再 +1
  t.summary = typeof entry.summary === 'string' && entry.summary ? entry.summary : autoSummary(t);
  t.updatedAt = Date.now();
  g.tasks.set(t.id, t);
  if (t.sourceEventId) g.srcIds.set(t.sourceEventId, t.id); // B18 幂等表恢复
  archive.delete(archiveKey(g.id, t.id));
  persistBoard();
  persistArchive();
  return t;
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
  // v0.7 归档库：全量读回 archive.jsonl（不进活动板 tasks，也不进 srcIds 幂等表）
  try {
    if (fs.existsSync(ARCHIVE_FILE)) {
      for (const line of fs.readFileSync(ARCHIVE_FILE, 'utf8').split('\n')) {
        const s = line.trim();
        if (!s) continue;
        try {
          const raw = JSON.parse(s);
          if (raw && raw.id) {
            const gid = String(raw.groupId || 'main');
            const t = normalizeTask(raw, gid);
            t.createdAt = Number(raw.createdAt || Date.now());
            t.updatedAt = Number(raw.updatedAt || t.createdAt);
            t.summary = typeof raw.summary === 'string' && raw.summary ? raw.summary : autoSummary(t);
            archive.set(archiveKey(gid, t.id), { ...t, doneAt: Number(raw.doneAt) || t.updatedAt, archivedAt: Number(raw.archivedAt) || t.updatedAt });
          }
        } catch { /* 跳过坏行 */ }
      }
    }
  } catch (e) { console.warn('[agp] archive load failed:', e.message); }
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
    payload: raw.payload ?? (typeof raw.text === 'string' ? { text: raw.text } : null), // 顶层 text 自动并入 payload.text（bridge 读 payload.text）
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
    // ---- v0.6 任务健壮性字段（全部带默认值，老任务读回自动补齐）----
    revision: Number.isFinite(Number(t.revision)) && Number(t.revision) >= 0 ? Math.floor(Number(t.revision)) : 0, // CAS 版本号
    claimedAt: Number(t.claimedAt) > 0 ? Number(t.claimedAt) : 0, // 认领时间戳
    leaseExpiresAt: Number(t.leaseExpiresAt) > 0 ? Number(t.leaseExpiresAt) : 0, // 租约到期时间戳
    progress: t.progress ?? null, // 阶段性汇报（string|object|null）
    reassignReason: typeof t.reassignReason === 'string' ? t.reassignReason : '', // 总辖改派原因
    summary: typeof t.summary === 'string' ? t.summary : '', // v0.7：一句话摘要（unarchive 恢复后随 board.jsonl 持久保留）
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

// ---- 地址本：成员自登记 addr/role/status，更新即向群里发公告 ----
const addressbook = new Map(); // memberId -> entry
function loadAddressbook() {
  addressbook.clear();
  try {
    for (const line of fs.readFileSync(ADDRESS_FILE, 'utf8').split('\n')) {
      if (!line.trim()) continue;
      try { const e = JSON.parse(line); if (e && e.memberId) addressbook.set(e.memberId, e); } catch { /* skip bad line */ }
    }
  } catch { /* 文件不存在 */ }
}
function persistAddressbook() {
  const lines = [...addressbook.values()].map((e) => JSON.stringify(e));
  try { fs.writeFileSync(ADDRESS_FILE, lines.length ? lines.join('\n') + '\n' : ''); } catch (e) { console.warn('[agp] addressbook write failed:', e.message); }
}
// 公告：向指定 group 广播一条 note，全员实时可读 + 入历史
function announce(groupId, from, text) {
  const g = getGroup(groupId);
  const msg = {
    id: 'm-' + randomUUID(),
    ts: Date.now(),
    groupId,
    type: 'note',
    from: { memberId: from.memberId, kind: from.kind || '', dshId: from.dshId || '', name: from.name || '' },
    to: 'broadcast',
    cc: [],
    topic: null,
    payload: { text },
    sourceEventId: null,
  };
  g.history.push(msg);
  if (g.history.length > HISTORY_LIMIT) g.history.shift();
  appendJsonl(MESSAGES_FILE, msg);
  for (const m of g.members.values()) { try { sse(m.res, 'message', msg); } catch { /* ignore */ } }
  return msg;
}

loadPersisted();
loadAddressbook();
ensureKeys();

// ---- 图形界面：GET / 或 /ui 直接 serve ui.html（同目录；缺失时回退提示页）----
let UI_HTML = '';
try {
  UI_HTML = fs.readFileSync(fileURLToPath(new URL('./ui.html', import.meta.url)), 'utf8');
} catch {
  UI_HTML = '<!doctype html><meta charset="utf-8"><body style="background:#0f1420;color:#dce3f2;font-family:sans-serif;padding:40px"><h2>孤星协作台</h2><p>ui.html 缺失：请把 ui.html 放在 relay.mjs 同目录后重启。</p></body>';
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  const p = url.pathname;
  try {
    if (req.method === 'OPTIONS') { res.writeHead(204, cors()); res.end(); return; }
    if (req.method === 'GET' && (p === '/' || p === '/ui')) {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache', ...cors() });
      res.end(UI_HTML);
      return;
    }
    if (!authorized(req, url, p)) { sendJson(res, 401, { ok: false, error: 'unauthorized' }); return; }

    if (req.method === 'GET' && p === '/health') {
      const members = [...groups.values()].reduce((n, g) => n + g.members.size, 0);
      const tasks = [...groups.values()].reduce((n, g) => n + g.tasks.size, 0);
      sendJson(res, 200, { ok: true, groups: groups.size, members, tasks });
      return;
    }

    // ---- 地址本：GET 列出（带在线标记）；POST 自更新（cluster 可改全员），更新即发公告 ----
    if (req.method === 'GET' && p === '/addressbook') {
      const online = new Set();
      for (const g of groups.values()) for (const m of g.members.values()) online.add(m.memberId);
      const entries = [...addressbook.values()].map((e) => ({ ...e, online: online.has(e.memberId) }));
      sendJson(res, 200, { ok: true, entries });
      return;
    }
    if (req.method === 'POST' && p === '/addressbook') {
      const raw = JSON.parse(await readBody(req));
      const k = url.searchParams.get('key') || req.headers['x-agp-key'];
      const caller = keys.get(k);
      if (!caller) { sendJson(res, 401, { ok: false, error: 'unauthorized' }); return; }
      const selfId = String(caller.member || caller.dshId || '');
      const memberId = String(raw.memberId || selfId);
      if (memberId !== selfId && caller.kind !== 'cluster') {
        sendJson(res, 403, { ok: false, error: 'forbidden: only self or cluster coordinator' });
        return;
      }
      // v0.8：增量合并——只带 memberId 的局部更新（如好友星标取反）不冲掉既有字段；
      // 新增个人档案字段 bio/substrate/pstatus（个人状态，拉取式，不进公告）/friends。
      const prev = addressbook.get(memberId) || {};
      const SUBSTRATES = new Set(['server', 'pc', 'vm', 'cloud']);
      const entry = {
        memberId,
        dshId: String(raw.dshId ?? prev.dshId ?? caller.dshId ?? ''),
        name: String(raw.name ?? prev.name ?? caller.name ?? memberId),
        kind: String(raw.kind ?? prev.kind ?? caller.kind ?? ''),
        role: String(raw.role ?? prev.role ?? ''),
        addr: String(raw.addr ?? prev.addr ?? ''),
        status: String(raw.status ?? prev.status ?? 'online'), // 在线状态（旧语义不变）
        note: String(raw.note ?? prev.note ?? ''),
        bio: String(raw.bio ?? prev.bio ?? ''), // 自我介绍
        substrate: SUBSTRATES.has(raw.substrate) ? String(raw.substrate) : (SUBSTRATES.has(prev.substrate) ? String(prev.substrate) : ''), // 物理凭依 server|pc|vm|cloud
        pstatus: String(raw.pstatus ?? prev.pstatus ?? ''), // 个人状态一句话（personal status；与在线 status 分键，只在查询/浏览展示，不公告）
        friends: typeof raw.friends === 'boolean' ? raw.friends : (prev.friends === true), // 是否进好友列表
        updatedAt: Date.now(),
      };
      addressbook.set(memberId, entry);
      persistAddressbook();
      announce('main', entry, `【地址本更新】${entry.name}（${entry.kind}${entry.role ? '/' + entry.role : ''}）status=${entry.status} addr=${entry.addr || '-'}${entry.note ? ' 备注=' + entry.note : ''}`);
      sendJson(res, 200, { ok: true, entry });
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
      g.members.set(m.memberId, { ...m, res });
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
      // ---- v0.6 任务健壮性：顶层 action 分发（无 action = 旧行为，老客户端不受影响）----
      const action = raw && typeof raw.action === 'string' ? raw.action : '';
      if (action) {
        const gid = String(raw.groupId || 'main');
        const g = getGroup(gid);
        const id = raw.id ? String(raw.id) : '';
        const task = id ? g.tasks.get(id) : undefined;
        // v0.7：unarchive 作用于归档库中的任务，允许其不在活动板；其余 action 维持 v0.6（找不到 404）
        if (!task && action !== 'unarchive') { sendJson(res, 404, { ok: false, error: 'task not found' }); return; }
        if (!['claim', 'heartbeat', 'release', 'complete', 'reassign', 'progress', 'archive', 'unarchive'].includes(action)) {
          sendJson(res, 400, { ok: false, error: `unknown action: ${action}` }); return;
        }
        const now = Date.now();
        const by = raw.by ? String(raw.by) : '';
        // ---- v0.7 unarchive：从归档库恢复全量任务回活动板（可重新认领继续）----
        if (action === 'unarchive') {
          if (task) { sendJson(res, 409, { ok: false, error: 'already_active' }); return; } // 防重复激活
          const entry = id ? archive.get(archiveKey(gid, id)) : undefined;
          if (!entry) { sendJson(res, 404, { ok: false, error: 'task not found' }); return; }
          // expectedRevision 可选：给了就对照归档条目 revision 做 CAS
          const expRevU = Number(raw.expectedRevision);
          if (Number.isFinite(expRevU) && expRevU !== entry.revision) {
            sendJson(res, 409, { ok: false, error: 'revision_conflict', currentRevision: entry.revision }); return;
          }
          const t = restoreFromArchive(g, entry);
          broadcastBoard(g, 'task.unarchived', t);
          sendJson(res, 200, { ok: true, task: t });
          return;
        }
        // ---- v0.7 archive：把任务从活动板移入归档库（CAS 防并发归档）----
        if (action === 'archive') {
          const expRevA = Number(raw.expectedRevision);
          if (!Number.isFinite(expRevA)) { sendJson(res, 400, { ok: false, error: 'expectedRevision required' }); return; }
          if (expRevA !== task.revision) { sendJson(res, 409, { ok: false, error: 'revision_conflict', currentRevision: task.revision }); return; }
          task.revision++; task.updatedAt = now; // 归档是一次变更
          const summary = typeof raw.summary === 'string' && raw.summary.trim() ? raw.summary.trim() : autoSummary(task);
          const entry = moveTaskToArchive(g, task, summary, now);
          broadcastBoard(g, 'task.archived', entry);
          sendJson(res, 200, { ok: true, task: entry, summary });
          return;
        }
        // CAS：expectedRevision 必须与当前 revision 一致（防抢提交）
        const expRev = Number(raw.expectedRevision);
        if (!Number.isFinite(expRev)) { sendJson(res, 400, { ok: false, error: 'expectedRevision required' }); return; }
        if (expRev !== task.revision) { sendJson(res, 409, { ok: false, error: 'revision_conflict', currentRevision: task.revision }); return; }
        if (action === 'claim') {
          if (!by) { sendJson(res, 400, { ok: false, error: 'by required' }); return; }
          // 租约未过期且被他人持有 → 拒绝（防抢）
          if (task.leaseExpiresAt > now && task.ownerDsh && task.ownerDsh !== by) {
            sendJson(res, 409, { ok: false, error: 'lease_held', holder: task.ownerDsh, leaseExpiresAt: task.leaseExpiresAt }); return;
          }
          const ttlRaw = Number(raw.leaseTtl);
          const ttl = Number.isFinite(ttlRaw) && ttlRaw > 0 ? ttlRaw : LEASE_TTL;
          task.ownerDsh = by; task.status = 'doing'; task.claimedAt = now; task.leaseExpiresAt = now + ttl; task.revision++; task.updatedAt = now;
        } else if (action === 'heartbeat') {
          if (!by || task.ownerDsh !== by) { sendJson(res, 409, { ok: false, error: 'not_holder' }); return; }
          task.leaseExpiresAt = now + LEASE_TTL; task.revision++; task.updatedAt = now;
        } else if (action === 'release') {
          task.status = 'todo'; task.ownerDsh = ''; task.claimedAt = 0; task.leaseExpiresAt = 0; task.revision++; task.updatedAt = now;
        } else if (action === 'complete') {
          task.status = 'done'; task.revision++; task.updatedAt = now;
          // ---- v0.7：complete 即归档——置 done 后立即移入归档库（summary 取请求可选字段，没给自动截）----
          const summaryC = typeof raw.summary === 'string' && raw.summary.trim() ? raw.summary.trim() : autoSummary(task);
          moveTaskToArchive(g, task, summaryC, now);
          broadcastBoard(g, 'task.archived', archive.get(archiveKey(gid, task.id)));
          sendJson(res, 200, { ok: true, task }); // task 对象保持 status=done（已不在活动板）
          return;
        } else if (action === 'reassign') {
          const to = raw.to ? String(raw.to) : '';
          if (!to) { sendJson(res, 400, { ok: false, error: 'to required' }); return; }
          // 总辖改派：给新 owner 起新租约
          task.ownerDsh = to; task.status = 'doing'; task.claimedAt = now; task.leaseExpiresAt = now + LEASE_TTL; task.revision++; task.updatedAt = now;
          if (typeof raw.reason === 'string') task.reassignReason = raw.reason;
        } else if (action === 'progress') {
          // 阶段性汇报：不改 status/owner
          task.progress = raw.progress ?? null; task.revision++; task.updatedAt = now;
        }
        persistBoard();
        broadcastBoard(g, 'task.updated', task);
        sendJson(res, 200, { ok: true, task });
        return;
      }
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
    // ---- v0.7 归档查询：GET /tasks/archived（与 /tasks 同 key 鉴权；每条只回一句话摘要，不回全量）----
    if (req.method === 'GET' && p === '/tasks/archived') {
      const groupId = url.searchParams.get('group') || 'main';
      const limitRaw = Number(url.searchParams.get('limit'));
      const limit = Math.min(Number.isFinite(limitRaw) && limitRaw > 0 ? Math.floor(limitRaw) : 200, 500);
      const items = [...archive.values()]
        .filter((e) => e.groupId === groupId)
        .sort((a, b) => b.archivedAt - a.archivedAt) // 最新归档在前
        .slice(0, limit)
        .map((e) => ({ id: e.id, title: e.title, summary: e.summary, ownerDsh: e.ownerDsh, doneAt: e.doneAt, archivedAt: e.archivedAt }));
      sendJson(res, 200, { ok: true, items });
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
      const stale = url.searchParams.get('stale'); // v0.6：stale=true 只看失租任务（可与 status/ownerDsh 叠加）
      let list = [...g.tasks.values()];
      if (status) list = list.filter((t) => t.status === status);
      if (ownerDsh) list = list.filter((t) => t.ownerDsh === ownerDsh);
      if (stale === 'true' || stale === '1') list = list.filter((t) => t.leaseExpiresAt > 0 && t.leaseExpiresAt < Date.now());
      list.sort((a, b) => a.createdAt - b.createdAt);
      sendJson(res, 200, { ok: true, tasks: list });
      return;
    }

    sendJson(res, 404, { ok: false, error: 'not found' });
  } catch (e) {
    sendJson(res, 400, { ok: false, error: String((e && e.message) || e) });
  }
});

// ---- v0.6 失租兜底 sweeper：领了任务就挂/卡死 → 自动回 todo 可被接手 ----
// 导出供 selftest 直接调用；返回被释放的任务列表。
export function sweepExpiredLeases() {
  const now = Date.now();
  const released = [];
  for (const g of groups.values()) {
    for (const t of g.tasks.values()) {
      if (t.status === 'doing' && t.leaseExpiresAt > 0 && t.leaseExpiresAt < now) {
        t.status = 'todo'; t.ownerDsh = ''; t.claimedAt = 0; t.leaseExpiresAt = 0; t.revision++; t.updatedAt = now;
        released.push({ g, t });
      }
    }
  }
  if (released.length) {
    persistBoard(); // 收集后只落盘一次
    for (const { g, t } of released) broadcastBoard(g, 'task.released', t);
  }
  return released.map((x) => x.t);
}

// 仅作为主模块直接运行（node relay.mjs）时启动 HTTP 服务与周期 sweeper；
// 被 import（如 selftest 直接调 sweepExpiredLeases）时不监听、不起定时器，避免误碰真实数据。
const IS_MAIN = !!process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;
if (IS_MAIN) {
  sweepExpiredLeases(); // 启动时先扫一次（重启后失租任务立即回 todo）
  if (SWEEP_INTERVAL > 0) {
    const sweepTimer = setInterval(sweepExpiredLeases, SWEEP_INTERVAL);
    if (sweepTimer.unref) sweepTimer.unref(); // 不阻止进程退出（selftest 友好）
  }
  server.listen(PORT, HOST, () => {
    const actual = server.address().port; // AGP_PORT=0 时 OS 分配真实端口
    console.log(`[agp] relay on http://${HOST}:${actual} (token:${TOKEN ? 'on' : 'off'} keys:${keys.size ? 'on' : 'off'} persist:${DATA_DIR})`);
  });
}