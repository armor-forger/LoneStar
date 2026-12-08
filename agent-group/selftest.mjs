#!/usr/bin/env node
// agent-group/selftest.mjs — AGP relay 自测（v0.3）。
// 阶段1 开放模式（AGP_PORT 上运行中的 relay，无 key 文件）：旧端点兼容
//   /send /tasks /stream /members /history + cc 抄送；若目标 relay 已启用 key 鉴权则跳过本阶段。
// 阶段2 子进程 relay（agent-group/tmp/ 下临时 keys.jsonl + data/，AGP_PORT=0 自动取端口）：
//   key 鉴权（带/不带/错 key）、rid 幂等、投递台账（to+cc）、持久化（杀进程重启后
//   history/tasks/rid 去重仍在，并直接读 messages/board/ledger 文件验证）。
// 阶段3 topic 订阅（子进程 relay）：/subscribe 无 key 401、add/remove/set 与查回、
//   /send topics 登记、带 topic 消息 fan-out 给订阅者（未订阅者不因 topic 收到）、
//   台账 topic 行、subscriptions.jsonl 落盘、杀进程重启后订阅仍在且 fan-out 仍生效。
// 阶段4 B7 掉线补拉 + B18 任务板幂等（子进程 relay）：/messages 无 key 401、
//   since=0 全量尾部、发两条消息后 since=第一条ts 只补第二条、limit 截断 hasMore+nextCursor
//   续拉、杀进程重启后补拉仍工作；同 sourceEventId 建两次任务返回同一 id + duplicate:true、
//   不同 sourceEventId 正常新建、无 sourceEventId 行为不变、board.jsonl 持久化、重启后仍幂等。
// 阶段5 v0.6 任务健壮性（子进程 relay + 直接 import sweepExpiredLeases）：
//   向后兼容旧式建单/改单、CAS 认领（revision 冲突 409）、租约持有（lease_held 409）、
//   heartbeat 续租/非持有者 not_holder、release 回 todo、complete→done（v0.7 起即归档，
//   完成后任务离开活动板）、reassign 改派新租约、progress 阶段性汇报、
//   失租 sweeper 自动回 todo（周期触发 + 直接调用两种）、?stale=true 失租查询、
//   404/未知 action/缺 expectedRevision 边界。
// 阶段6 v0.7 归档+激活（子进程 relay）：complete 即归档（带/不带 summary）、显式 archive、
//   自动一句话摘要、/tasks/archived 只回摘要字段+limit、unarchive 恢复（todo/清租约/可重新认领/
//   deps+progress+summary 历史保留）、防重复激活 409 already_active、archive/unarchive CAS 409、
//   杀进程重启后归档库与活动板分别读回、重启后仍可激活。
// 阶段7 v0.8 地址簿（子进程 relay）：bus 身份 POST 全套字段 200、只带 memberId 的局部更新
//   保留 bio/substrate/pstatus、非法 substrate 忽略保留旧值、bus 代写他人 403、cluster 代写他人 200、
//   GET /addressbook 每条带 online 布尔（在线成员 true、离线 false）+ addressbook.jsonl 落盘。
// 临时文件测完自动删除。
import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const HERE = path.dirname(fileURLToPath(import.meta.url));
const RELAY = path.join(HERE, 'relay.mjs');
const HOST = process.env.AGP_HOST || '127.0.0.1';
const PORT = Number(process.env.AGP_PORT || 8765);
const GROUP = `selftest-${Date.now()}`;
const KGROUP = `selftest-keys-${Date.now()}`;
const TMP = path.join(HERE, 'tmp', `selftest-${Date.now()}`);
const KEYS_FILE = path.join(TMP, 'keys.jsonl');
const DATA_DIR = path.join(TMP, 'data');

const results = [];
const children = [];
function check(name, ok, extra = '') {
  results.push({ name, ok: !!ok });
  console.log(`[selftest] ${ok ? 'PASS' : 'FAIL'} ${name}${extra ? ' | ' + extra : ''}`);
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function httpReq(port, method, p, body, headers = {}) {
  return new Promise((resolve, reject) => {
    const data = body === undefined ? null : JSON.stringify(body);
    const hdrs = { ...headers };
    if (data !== null) { hdrs['Content-Type'] = 'application/json'; hdrs['Content-Length'] = Buffer.byteLength(data); }
    const req = http.request({ host: HOST, port, path: p, method, headers: hdrs }, (res) => {
      let b = ''; res.on('data', (c) => (b += c)); res.on('end', () => resolve({ status: res.statusCode, body: b }));
    });
    req.on('error', reject);
    if (data !== null) req.write(data);
    req.end();
  });
}
const post = (port, p, obj, headers) => httpReq(port, 'POST', p, obj, headers);
const get = (port, p, headers) => httpReq(port, 'GET', p, undefined, headers);

function openStream(port, qs, onEvent) {
  return new Promise((resolve, reject) => {
    const req = http.get({ host: HOST, port, path: `/stream?${qs}` }, (res) => {
      if (res.statusCode !== 200) { res.resume(); reject(new Error(`stream status ${res.statusCode}`)); return; }
      res.setEncoding('utf8');
      let buf = '';
      res.on('data', (chunk) => {
        buf += chunk;
        let idx;
        while ((idx = buf.indexOf('\n\n')) >= 0) {
          const frame = buf.slice(0, idx); buf = buf.slice(idx + 2);
          let event = 'message'; let data = '';
          for (const ln of frame.split('\n')) {
            if (ln.startsWith('event: ')) event = ln.slice(7);
            else if (ln.startsWith('data: ')) data += ln.slice(6);
          }
          if (data) { try { const obj = JSON.parse(data); onEvent(event, obj); } catch { /* ignore */ } }
        }
      });
      resolve({ req, res });
    });
    req.on('error', reject);
  });
}

// AGP_PORT=0 起子 relay，从 stdout 解析实际端口
function startRelay(env, tag) {
  const child = spawn(process.execPath, [RELAY], {
    env: { ...process.env, ...env },
    stdio: ['ignore', 'pipe', 'pipe'],
    windowsHide: true,
  });
  children.push(child);
  let out = '';
  child.stdout.setEncoding('utf8'); child.stdout.on('data', (c) => { out += c; });
  child.stderr.setEncoding('utf8'); child.stderr.on('data', (c) => { out += c; });
  return new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error(`relay ${tag} start timeout: ${out.slice(-300)}`)), 10000);
    const iv = setInterval(() => {
      const m = out.match(/relay on http:\/\/[^\s:]+:(\d+)/);
      if (m) { clearTimeout(t); clearInterval(iv); resolve({ child, port: Number(m[1]) }); return; }
      if (child.exitCode !== null) { clearTimeout(t); clearInterval(iv); reject(new Error(`relay ${tag} exited early: ${out.slice(-300)}`)); }
    }, 50);
  });
}

function readJsonl(file) {
  if (!fs.existsSync(file)) return [];
  return fs.readFileSync(file, 'utf8').split('\n').filter((s) => s.trim())
    .map((s) => { try { return JSON.parse(s); } catch { return null; } }).filter(Boolean);
}

// ---- 阶段1：开放模式旧行为 ----
async function phase1() {
  const msgsB = [];
  const msgsM = [];
  let helloB; let helloM;
  const pB = new Promise((r) => (helloB = r));
  const pM = new Promise((r) => (helloM = r));
  let b; let m;
  try {
    b = await openStream(PORT, `group=${encodeURIComponent(GROUP)}&member=B&kind=bus&dsh=B-DSH`, (e, o) => {
      if (e === 'hello') helloB(o);
      if (e === 'message') msgsB.push(o);
    });
  } catch (e) {
    if (/status 401/.test(String((e && e.message) || e))) {
      console.log('[selftest] SKIP 开放模式阶段：目标 relay 已启用 key 鉴权（key 鉴权由阶段2子进程覆盖）');
      return true;
    }
    throw e;
  }
  m = await openStream(PORT, `group=${encodeURIComponent(GROUP)}&member=M&kind=cluster&dsh=${encodeURIComponent('总辖')}`, (e, o) => {
    if (e === 'hello') helloM(o);
    if (e === 'message') msgsM.push(o);
  });
  await Promise.all([pB, pM]);

  // 交流区：task / report / cc 抄送
  await post(PORT, '/send', { groupId: GROUP, from: { memberId: 'A', kind: 'bus', dshId: 'A-DSH' }, to: 'member:B', type: 'task', taskId: 't1', payload: { do: 'ping' } });
  await post(PORT, '/send', { groupId: GROUP, from: { memberId: 'A', kind: 'bus', dshId: 'A-DSH' }, to: 'broadcast', type: 'report', taskId: 't1', payload: { result: 'pong' } });
  await post(PORT, '/send', { groupId: GROUP, from: { memberId: 'A', kind: 'bus', dshId: 'A-DSH' }, to: 'member:B', type: 'summary', taskId: 't1', cc: ['kind:cluster'], payload: { text: '摘要：ping 已完成' } });
  await sleep(400);

  const msgOk = msgsB.some((x) => x.type === 'task' && x.taskId === 't1')
    && msgsB.some((x) => x.type === 'report' && x.taskId === 't1')
    && msgsB.some((x) => x.type === 'summary' && x.taskId === 't1');
  const ccOk = msgsM.some((x) => x.type === 'summary' && x.taskId === 't1') && !msgsM.some((x) => x.type === 'task');
  check('开放模式 交流区投递', msgOk, `B收到${msgsB.length} M收到${msgsM.length}`);
  check('开放模式 cc抄送', ccOk);

  // 协作工作区
  const c1 = await post(PORT, '/tasks', { groupId: GROUP, task: { id: 'task-alpha', title: '跨DSH任务A', ownerDsh: 'A-DSH', status: 'doing' } });
  const c2 = await post(PORT, '/tasks', { groupId: GROUP, task: { title: '跨DSH任务B', ownerDsh: 'B-DSH', status: 'todo' } });
  const g1 = await get(PORT, `/tasks?group=${encodeURIComponent(GROUP)}`);
  await post(PORT, '/tasks', { groupId: GROUP, task: { id: 'task-alpha', title: '跨DSH任务A', ownerDsh: 'A-DSH', status: 'done' } });
  const g2 = await get(PORT, `/tasks?group=${encodeURIComponent(GROUP)}&status=done`);
  const boardOk = c1.status === 201 && c2.status === 201 && JSON.parse(g1.body).tasks.length === 2 && JSON.parse(g2.body).tasks.length === 1;
  check('开放模式 任务板', boardOk, `${c1.status}/${c2.status}`);

  // 旧端点兼容：/members /history /health
  const mem = await get(PORT, `/members?group=${encodeURIComponent(GROUP)}`);
  const memIds = JSON.parse(mem.body).members.map((x) => x.memberId);
  const hist = await get(PORT, `/history?group=${encodeURIComponent(GROUP)}&limit=10`);
  const histLen = JSON.parse(hist.body).messages.length;
  const health = await get(PORT, '/health');
  check('开放模式 /members /history /health', mem.status === 200 && memIds.includes('B') && memIds.includes('M') && hist.status === 200 && histLen === 3 && health.status === 200);

  b.req.destroy(); m.req.destroy();
  return true;
}

// ---- 阶段2：key 鉴权 + rid 幂等 + 台账 + 持久化 ----
async function phase2() {
  fs.mkdirSync(TMP, { recursive: true });
  fs.writeFileSync(KEYS_FILE, [
    { key: 'ak-selftest-1', member: 'SELFTEST', dshId: 'ST-DSH', kind: 'bus', createdAt: Date.now() },
    { key: 'ak-selftest-2', member: 'OTHER', dshId: 'OTHER-DSH', kind: 'cluster', createdAt: Date.now() },
  ].map((o) => JSON.stringify(o)).join('\n') + '\n');

  const env = { AGP_PORT: '0', AGP_HOST: '127.0.0.1', AGP_KEYS_FILE: KEYS_FILE, AGP_DATA_DIR: DATA_DIR };
  const KEY = 'ak-selftest-1';
  const KEY2 = 'ak-selftest-2';
  const KG = encodeURIComponent(KGROUP);

  const c1 = await startRelay(env, 'c1');
  const P1 = c1.port;

  // key 鉴权：不带/错误 key → 401；/health 开放
  check('key模式 /health 开放', (await get(P1, '/health')).status === 200);
  check('key模式 /stream 无key 401', (await get(P1, `/stream?group=${KG}&member=X`)).status === 401);
  check('key模式 /send 无key 401', (await post(P1, '/send', { groupId: KGROUP, to: 'broadcast' })).status === 401);
  check('key模式 /tasks 无key 401', (await get(P1, `/tasks?group=${KG}`)).status === 401);
  check('key模式 /send 错key 401', (await post(P1, '/send?key=ak-bad', { groupId: KGROUP, to: 'broadcast' })).status === 401);

  // 带 key 的 stream
  const msgsS = []; const msgsO = [];
  let helloS; const pS = new Promise((r) => (helloS = r));
  const s1 = await openStream(P1, `group=${KG}&member=SELFTEST&kind=bus&key=${KEY}`, (e, o) => { if (e === 'hello') helloS(o); if (e === 'message') msgsS.push(o); });
  const s2 = await openStream(P1, `group=${KG}&member=OTHER&kind=cluster&key=${KEY2}`, (e, o) => { if (e === 'message') msgsO.push(o); });
  const helloObj = await pS;
  check('key模式 /stream 带key 200+hello', helloObj && helloObj.memberId === 'SELFTEST', `memberId=${helloObj && helloObj.memberId}`);

  // 带 key 的 /send + rid 幂等
  const send1 = await post(P1, `/send?key=${KEY}`, { groupId: KGROUP, from: { memberId: 'A' }, to: 'member:SELFTEST', type: 'task', taskId: 'tk1', payload: { rid: 'rid-1', do: 'ping' } });
  const j1 = JSON.parse(send1.body);
  check('key模式 /send 带key 200 delivered=1', send1.status === 200 && j1.delivered === 1);
  const send2 = await post(P1, `/send?key=${KEY}`, { groupId: KGROUP, from: { memberId: 'A' }, to: 'member:SELFTEST', type: 'task', taskId: 'tk1', payload: { rid: 'rid-1', do: 'ping' } });
  const j2 = JSON.parse(send2.body);
  check('rid幂等 duplicate', send2.status === 200 && j2.duplicate === true && j2.delivered === 0 && j2.id === j1.id, `id=${j2.id}`);

  // cc 抄送 + 台账
  const send3 = await post(P1, `/send?key=${KEY}`, { groupId: KGROUP, from: { memberId: 'A' }, to: 'member:SELFTEST', type: 'summary', taskId: 'tk1', cc: ['kind:cluster'], payload: { text: '摘要' } });
  const j3 = JSON.parse(send3.body);
  await sleep(300);
  check('cc抄送 delivered=2', send3.status === 200 && j3.delivered === 2 && msgsS.some((x) => x.type === 'summary') && msgsO.some((x) => x.type === 'summary'));

  // 带 key 的任务板
  const t1 = await post(P1, `/tasks?key=${KEY}`, { groupId: KGROUP, task: { id: 'task-selftest', title: '自测任务', ownerDsh: 'ST-DSH', status: 'doing' } });
  check('key模式 /tasks 带key 201', t1.status === 201);

  // 文件级验证：台账 to+cc 各一行；messages/board 落盘
  const ledger = readJsonl(path.join(DATA_DIR, 'ledger.jsonl'));
  const toLine = ledger.find((l) => l.msgId === j3.id && l.to === 'member:SELFTEST');
  const ccLine = ledger.find((l) => l.msgId === j3.id && l.to === 'kind:cluster');
  check('台账 to行+cc行', !!toLine && toLine.delivered === 1 && !!ccLine && ccLine.delivered === 1, `to=${toLine && toLine.delivered} cc=${ccLine && ccLine.delivered}`);
  check('messages.jsonl 落盘', fs.readFileSync(path.join(DATA_DIR, 'messages.jsonl'), 'utf8').includes(j1.id));
  check('board.jsonl 落盘', fs.readFileSync(path.join(DATA_DIR, 'board.jsonl'), 'utf8').includes('task-selftest'));

  s1.req.destroy(); s2.req.destroy();
  c1.child.kill();
  await sleep(300);

  // 重启：同数据目录+同 key 文件，验证 history/tasks/rid 仍在
  const c2 = await startRelay(env, 'c2');
  const P2 = c2.port;
  const h1 = await get(P2, `/history?group=${KG}&limit=50`);
  const hist = JSON.parse(h1.body).messages;
  check('重启后 history 还在', h1.status === 200 && hist.some((x) => x.id === j1.id), `条数=${hist.length}`);
  const t2 = await get(P2, `/tasks?group=${KG}&key=${KEY}`);
  check('重启后 tasks 还在', t2.status === 200 && JSON.parse(t2.body).tasks.some((x) => x.id === 'task-selftest'));
  const send4 = await post(P2, `/send?key=${KEY}`, { groupId: KGROUP, from: { memberId: 'A' }, to: 'member:SELFTEST', type: 'task', payload: { rid: 'rid-1' } });
  const j4 = JSON.parse(send4.body);
  check('重启后 rid 仍去重', j4.duplicate === true && j4.id === j1.id);
  c2.child.kill();
}

// ---- 阶段3：topic 订阅（子进程 relay：登记/查询/fan-out/持久化）----
async function phase3() {
  const SDIR = path.join(TMP, `subs-${Date.now()}`);
  fs.mkdirSync(SDIR, { recursive: true });
  const KFILE = path.join(SDIR, 'keys.jsonl');
  fs.writeFileSync(KFILE, JSON.stringify({ key: 'ak-selftest-3', member: 'ST3', dshId: 'ST3-DSH', kind: 'bus', createdAt: Date.now() }) + '\n');
  const env = { AGP_PORT: '0', AGP_HOST: '127.0.0.1', AGP_KEYS_FILE: KFILE, AGP_DATA_DIR: SDIR };
  const K = 'ak-selftest-3';
  const SG = `selftest-subs-${Date.now()}`;
  const SGE = encodeURIComponent(SG);
  const subsUrl = (mid) => `/subscribe?groupId=${SGE}&memberId=${encodeURIComponent(mid)}&key=${K}`;

  const c1 = await startRelay(env, 's1');
  const P1 = c1.port;

  // 无 key → 401（与 /send 同 key 鉴权）
  check('key模式 /subscribe 无key 401', (await get(P1, `/subscribe?groupId=${SGE}&memberId=A`)).status === 401);
  check('key模式 /subscribe 错key 401', (await get(P1, `/subscribe?groupId=${SGE}&memberId=A&key=ak-bad`)).status === 401);

  // A 通过 /subscribe add 订阅 ops；查回验证
  const subA = await post(P1, `/subscribe?key=${K}`, { groupId: SG, memberId: 'A', topics: ['ops'], mode: 'add' });
  check('/subscribe add 200', subA.status === 200 && JSON.parse(subA.body).topics.includes('ops'), subA.body);
  const qA = await get(P1, subsUrl('A'));
  check('/subscribe 查回订阅', qA.status === 200 && JSON.parse(qA.body).topics.includes('ops'), qA.body);

  // /send 带 topics 登记发送方（C）订阅；再 remove 掉，保证 C 未订阅
  const regC = await post(P1, `/send?key=${K}`, { groupId: SG, from: { memberId: 'C' }, to: 'broadcast', type: 'note', topics: ['ops'], payload: { text: 'register' } });
  const qC = await get(P1, subsUrl('C'));
  check('/send topics 登记订阅', regC.status === 200 && JSON.parse(qC.body).topics.includes('ops'), qC.body);
  const rmC = await post(P1, `/subscribe?key=${K}`, { groupId: SG, memberId: 'C', topics: ['ops'], mode: 'remove' });
  const qC2 = await get(P1, subsUrl('C'));
  check('/subscribe remove', rmC.status === 200 && JSON.parse(qC2.body).topics.length === 0, qC2.body);
  // 参数校验
  check('/subscribe 缺memberId 400', (await post(P1, `/subscribe?key=${K}`, { groupId: SG, topics: ['x'] })).status === 400);
  check('/subscribe 坏mode 400', (await post(P1, `/subscribe?key=${K}`, { groupId: SG, memberId: 'A', topics: ['x'], mode: 'force' })).status === 400);

  // SSE：A（订阅 ops）与 C（未订阅）在线；B 发消息（to 不命中他们）
  const msgsA = []; const msgsC = [];
  let helloA; const pA = new Promise((r) => (helloA = r));
  const sA = await openStream(P1, `group=${SGE}&member=A&kind=bus&key=${K}`, (e, o) => { if (e === 'hello') helloA(o); if (e === 'message') msgsA.push(o); });
  const sC = await openStream(P1, `group=${SGE}&member=C&kind=bus&key=${K}`, (e, o) => { if (e === 'message') msgsC.push(o); });
  await pA; await sleep(150);

  const sendT = await post(P1, `/send?key=${K}`, { groupId: SG, from: { memberId: 'B' }, to: 'member:B', type: 'note', topic: 'ops', payload: { text: 'ops 事件' } });
  const jT = JSON.parse(sendT.body);
  await sleep(300);
  check('topic fan-out A 收到', sendT.status === 200 && jT.delivered === 1 && msgsA.some((x) => x.id === jT.id && x.topic === 'ops'), `delivered=${jT.delivered}`);
  check('未订阅 C 不因 topic 收到', !msgsC.some((x) => x.id === jT.id), `C收到${msgsC.length}条`);
  // 不带 topic 的消息：行为与现在一致（C 不因订阅关系收到）
  const sendN = await post(P1, `/send?key=${K}`, { groupId: SG, from: { memberId: 'B' }, to: 'member:B', type: 'note', payload: { text: '普通消息' } });
  const jN = JSON.parse(sendN.body);
  await sleep(300);
  check('无topic 行为不变', sendN.status === 200 && jN.delivered === 0 && !msgsA.some((x) => x.id === jN.id) && !msgsC.some((x) => x.id === jN.id));
  // 台账：to 一行 + topic fan-out 命中成员各一行
  const ledger3 = readJsonl(path.join(SDIR, 'ledger.jsonl'));
  const toT = ledger3.find((l) => l.msgId === jT.id && l.to === 'member:B');
  const topicT = ledger3.find((l) => l.msgId === jT.id && l.to === 'member:A');
  check('台账 topic 行', !!toT && toT.delivered === 0 && !!topicT && topicT.delivered === 1, `to=${toT && toT.delivered} topicA=${topicT && topicT.delivered}`);
  check('subscriptions.jsonl 落盘', fs.readFileSync(path.join(SDIR, 'subscriptions.jsonl'), 'utf8').includes('"ops"'));

  sA.req.destroy(); sC.req.destroy();
  c1.child.kill();
  await sleep(300);

  // 重启：同数据目录，订阅应读回且 fan-out 仍生效
  const c2 = await startRelay(env, 's2');
  const P2 = c2.port;
  const qA2 = await get(P2, subsUrl('A'));
  check('重启后订阅还在', qA2.status === 200 && JSON.parse(qA2.body).topics.includes('ops'), qA2.body);
  const msgsA2 = [];
  let helloA2; const pA2 = new Promise((r) => (helloA2 = r));
  const sA2 = await openStream(P2, `group=${SGE}&member=A&kind=bus&key=${K}`, (e, o) => { if (e === 'hello') helloA2(o); if (e === 'message') msgsA2.push(o); });
  await pA2;
  const sendT2 = await post(P2, `/send?key=${K}`, { groupId: SG, from: { memberId: 'B' }, to: 'member:B', type: 'note', topic: 'ops', payload: { text: 'ops 事件2' } });
  const jT2 = JSON.parse(sendT2.body);
  await sleep(300);
  check('重启后 topic fan-out 仍生效', jT2.delivered === 1 && msgsA2.some((x) => x.id === jT2.id), `delivered=${jT2.delivered}`);
  sA2.req.destroy();
  c2.child.kill();
}

// ---- 阶段4：B7 since 游标补拉 + B18 sourceEventId 幂等（子进程 relay）----
async function phase4() {
  const SDIR = path.join(TMP, `b7b18-${Date.now()}`);
  fs.mkdirSync(SDIR, { recursive: true });
  const KFILE = path.join(SDIR, 'keys.jsonl');
  fs.writeFileSync(KFILE, JSON.stringify({ key: 'ak-selftest-4', member: 'ST4', dshId: 'ST4-DSH', kind: 'bus', createdAt: Date.now() }) + '\n');
  const env = { AGP_PORT: '0', AGP_HOST: '127.0.0.1', AGP_KEYS_FILE: KFILE, AGP_DATA_DIR: SDIR };
  const K = 'ak-selftest-4';
  const BG = `selftest-b7b18-${Date.now()}`;
  const BGE = encodeURIComponent(BG);

  const c1 = await startRelay(env, 'b7-1');
  const P1 = c1.port;

  // B7 鉴权：/messages 在 key 端点列表内，无 key → 401
  check('key模式 /messages 无key 401', (await get(P1, `/messages?group=${BGE}`)).status === 401);

  // 发第一条消息，取回其 ts 作为游标
  const s1 = await post(P1, `/send?key=${K}`, { groupId: BG, from: { memberId: 'A' }, to: 'broadcast', type: 'note', payload: { text: '第一条' } });
  const first = await get(P1, `/messages?group=${BGE}&since=0&key=${K}`);
  const firstJ = JSON.parse(first.body);
  const t1 = firstJ.items && firstJ.items[0] && firstJ.items[0].ts;
  check('B7 /messages since=0 返回首条', s1.status === 200 && first.status === 200 && firstJ.ok === true && firstJ.items.length === 1 && !!t1, `items=${firstJ.items && firstJ.items.length}`);
  await sleep(15); // 保证第二条 ts 严格大于第一条（Date.now() 毫秒级）

  // 发第二条 → since=第一条ts 只补第二条
  const s2 = await post(P1, `/send?key=${K}`, { groupId: BG, from: { memberId: 'A' }, to: 'broadcast', type: 'note', payload: { text: '第二条' } });
  const j2 = JSON.parse(s2.body);
  const catch1 = await get(P1, `/messages?group=${BGE}&since=${t1}&key=${K}`);
  const c1J = JSON.parse(catch1.body);
  check('B7 since=第一条ts 只补第二条', catch1.status === 200 && c1J.items.length === 1 && c1J.items[0].id === j2.id && c1J.hasMore === false && c1J.nextCursor === c1J.items[0].ts, `items=${c1J.items.length} hasMore=${c1J.hasMore}`);

  // limit 截断：再发两条，limit=1 → hasMore=true，按 nextCursor 续拉补齐
  await sleep(15); // 保证每条消息 ts 严格递增，避免同毫秒并列
  const s3 = await post(P1, `/send?key=${K}`, { groupId: BG, from: { memberId: 'A' }, to: 'broadcast', type: 'note', payload: { text: '第三条' } });
  await sleep(15);
  const s4 = await post(P1, `/send?key=${K}`, { groupId: BG, from: { memberId: 'A' }, to: 'broadcast', type: 'note', payload: { text: '第四条' } });
  const j4 = JSON.parse(s4.body);
  const page1 = await get(P1, `/messages?group=${BGE}&since=${t1}&limit=1&key=${K}`);
  const p1J = JSON.parse(page1.body);
  check('B7 limit 截断 hasMore', p1J.items.length === 1 && p1J.hasMore === true && p1J.nextCursor === p1J.items[0].ts, `items=${p1J.items.length} hasMore=${p1J.hasMore}`);
  const page2 = await get(P1, `/messages?group=${BGE}&since=${p1J.nextCursor}&limit=1&key=${K}`);
  const p2J = JSON.parse(page2.body);
  const page3 = await get(P1, `/messages?group=${BGE}&since=${p2J.nextCursor}&limit=1&key=${K}`);
  const p3J = JSON.parse(page3.body);
  const chained = [p1J.items[0], p2J.items[0], p3J.items[0]].map((x) => x.id);
  check('B7 nextCursor 续拉补齐', chained.includes(j4.id) && p3J.items.length === 1 && p3J.hasMore === false, `chained=${chained.length}`);

  // B18：同 sourceEventId 建两次任务 → 同一 id + duplicate:true
  const ev = `evt-${Date.now()}`;
  const ev2 = `evt2-${Date.now()}`;
  const b1 = await post(P1, `/tasks?key=${K}`, { groupId: BG, task: { title: '事件任务', ownerDsh: 'ST4-DSH', payload: { sourceEventId: ev } } });
  const jb1 = JSON.parse(b1.body);
  check('B18 首次建单 201+sourceEventId', b1.status === 201 && jb1.task && jb1.task.sourceEventId === ev, b1.body.slice(0, 120));
  const b2 = await post(P1, `/tasks?key=${K}`, { groupId: BG, task: { title: '事件任务(重试)', ownerDsh: 'ST4-DSH', payload: { sourceEventId: ev } } });
  const jb2 = JSON.parse(b2.body);
  check('B18 同sourceEventId duplicate 同id', b2.status === 200 && jb2.duplicate === true && jb2.task && jb2.task.id === jb1.task.id, `id=${jb2.task && jb2.task.id}`);
  const b3 = await post(P1, `/tasks?key=${K}`, { groupId: BG, task: { title: '另一事件', payload: { sourceEventId: ev2 } } });
  const jb3 = JSON.parse(b3.body);
  check('B18 不同sourceEventId 正常新建', b3.status === 201 && jb3.duplicate === undefined && jb3.task.id !== jb1.task.id);
  // 无 sourceEventId：行为与旧版一致（新建 201、按 id 更新 200、无 duplicate）
  const b4 = await post(P1, `/tasks?key=${K}`, { groupId: BG, task: { id: 'task-nosrc', title: '无源任务' } });
  const b5 = await post(P1, `/tasks?key=${K}`, { groupId: BG, task: { id: 'task-nosrc', title: '无源任务改' } });
  const jb5 = JSON.parse(b5.body);
  check('B18 无sourceEventId 行为不变', b4.status === 201 && b5.status === 200 && jb5.duplicate === undefined && jb5.task.title === '无源任务改');
  // board.jsonl 持久化 sourceEventId
  const boardTxt = fs.readFileSync(path.join(SDIR, 'board.jsonl'), 'utf8');
  check('B18 board.jsonl 持久化 sourceEventId', boardTxt.includes(ev) && boardTxt.includes('"sourceEventId"'));

  // 杀进程重启：补拉与幂等表都应从持久化恢复
  c1.child.kill();
  await sleep(300);
  const c2 = await startRelay(env, 'b7-2');
  const P2 = c2.port;
  const after = await get(P2, `/messages?group=${BGE}&since=${t1}&key=${K}`);
  const afterJ = JSON.parse(after.body);
  check('重启后 B7 补拉仍工作', after.status === 200 && afterJ.items.length >= 3 && afterJ.items.every((m) => m.ts > t1), `items=${afterJ.items.length}`);
  const b6 = await post(P2, `/tasks?key=${K}`, { groupId: BG, task: { title: '事件任务(重启重试)', payload: { sourceEventId: ev } } });
  const jb6 = JSON.parse(b6.body);
  check('重启后 B18 仍幂等', b6.status === 200 && jb6.duplicate === true && jb6.task.id === jb1.task.id, `id=${jb6.task && jb6.task.id}`);
  c2.child.kill();
}

// ---- 阶段5：v0.6 任务健壮性协议（CAS 认领/租约/heartbeat/release/complete/reassign/progress/sweeper/stale）----
async function phase5() {
  const SDIR = path.join(TMP, `robust-${Date.now()}`);
  fs.mkdirSync(SDIR, { recursive: true });
  const KFILE = path.join(SDIR, 'keys.jsonl');
  fs.writeFileSync(KFILE, JSON.stringify({ key: 'ak-selftest-5', member: 'ST5', dshId: 'ST5-DSH', kind: 'bus', createdAt: Date.now() }) + '\n');
  const RG = `selftest-robust-${Date.now()}`;
  const RGE = encodeURIComponent(RG);
  const K = 'ak-selftest-5';
  const KQ = `key=${K}`;

  // R1：自动 sweeper 开（周期 150ms），跑全部 action 用例 + sweeper 周期触发
  const env1 = { AGP_PORT: '0', AGP_HOST: '127.0.0.1', AGP_KEYS_FILE: KFILE, AGP_DATA_DIR: SDIR, AGP_SWEEP_INTERVAL: '150' };
  const c1 = await startRelay(env1, 'r1');
  const P1 = c1.port;
  const act = (obj) => post(P1, `/tasks?${KQ}`, { groupId: RG, ...obj });
  const getT = (id) => get(P1, `/tasks?${KQ}&group=${RGE}&id=${encodeURIComponent(id)}`);

  // SSE 观察 board 事件（task.updated / task.released）
  const boardEvts = [];
  let hello1; const pH1 = new Promise((r) => (hello1 = r));
  const s1 = await openStream(P1, `group=${RGE}&member=SSE&kind=bus&${KQ}`, (e, o) => { if (e === 'hello') hello1(o); if (e === 'board') boardEvts.push(o); });
  await pH1;

  // 向后兼容基线：旧式建单（无 action）+ 旧式改单（last-write-wins）
  const c0 = await post(P1, `/tasks?${KQ}`, { groupId: RG, task: { id: 'rt-cas', title: '健壮性测试任务' } });
  const t0 = JSON.parse(c0.body).task;
  check('v0.6 向后兼容 旧式建单201+新字段默认值', c0.status === 201 && t0.revision === 0 && t0.progress === null && t0.claimedAt === 0 && t0.leaseExpiresAt === 0, `rev=${t0.revision}`);
  const c0b = await post(P1, `/tasks?${KQ}`, { groupId: RG, task: { id: 'rt-cas', title: '健壮性测试任务(改)' } });
  check('v0.6 向后兼容 旧式改单200', c0b.status === 200 && JSON.parse(c0b.body).task.title === '健壮性测试任务(改)');

  // CAS 认领：expectedRevision=0 成功 revision=1；再用 0 认领 → 409 revision_conflict
  const cl1 = await act({ action: 'claim', id: 'rt-cas', by: 'A-DSH', expectedRevision: 0 });
  const t1 = JSON.parse(cl1.body).task;
  check('v0.6 CAS认领成功 revision=1', cl1.status === 200 && t1.revision === 1 && t1.status === 'doing' && t1.ownerDsh === 'A-DSH' && t1.claimedAt > 0 && t1.leaseExpiresAt > Date.now(), `rev=${t1.revision}`);
  const cl2 = await act({ action: 'claim', id: 'rt-cas', by: 'B-DSH', expectedRevision: 0 });
  const j2 = JSON.parse(cl2.body);
  check('v0.6 CAS冲突 409 revision_conflict', cl2.status === 409 && j2.error === 'revision_conflict' && j2.currentRevision === 1, cl2.body);

  // 租约持有：A 认领后（租约未过期）B claim → 409 lease_held
  const cl3 = await act({ action: 'claim', id: 'rt-cas', by: 'B-DSH', expectedRevision: 1 });
  const j3 = JSON.parse(cl3.body);
  check('v0.6 租约持有 409 lease_held', cl3.status === 409 && j3.error === 'lease_held' && j3.holder === 'A-DSH' && j3.leaseExpiresAt > 0, cl3.body);

  // heartbeat 续租：leaseExpiresAt 变大；非持有者 → 409 not_holder
  await sleep(10);
  const hb = await act({ action: 'heartbeat', id: 'rt-cas', by: 'A-DSH', expectedRevision: 1 });
  const t2 = JSON.parse(hb.body).task;
  check('v0.6 heartbeat续租 leaseExpiresAt变大', hb.status === 200 && t2.leaseExpiresAt > t1.leaseExpiresAt && t2.revision === 2, `before=${t1.leaseExpiresAt} after=${t2.leaseExpiresAt}`);
  const hb2 = await act({ action: 'heartbeat', id: 'rt-cas', by: 'B-DSH', expectedRevision: 2 });
  check('v0.6 heartbeat非持有者 409 not_holder', hb2.status === 409 && JSON.parse(hb2.body).error === 'not_holder');

  // progress 阶段性汇报：progress 字段变、revision++，status/owner 不变
  const pr = await act({ action: 'progress', id: 'rt-cas', by: 'A-DSH', expectedRevision: 2, progress: { step: 2, note: '过半' } });
  const t3 = JSON.parse(pr.body).task;
  check('v0.6 progress更新 revision++且不改status/owner', pr.status === 200 && t3.progress && t3.progress.step === 2 && t3.revision === 3 && t3.status === 'doing' && t3.ownerDsh === 'A-DSH');

  // reassign 总辖改派：owner=新、新租约、reason 落任务
  const ra = await act({ action: 'reassign', id: 'rt-cas', to: 'B-DSH', reason: 'A卡死转B', expectedRevision: 3 });
  const t4 = JSON.parse(ra.body).task;
  check('v0.6 reassign改派新owner+新租约+reason', ra.status === 200 && t4.ownerDsh === 'B-DSH' && t4.status === 'doing' && t4.revision === 4 && t4.leaseExpiresAt > Date.now() && t4.reassignReason === 'A卡死转B');

  // release 释放 → status=todo、owner 清空、租约清零
  const rel = await act({ action: 'release', id: 'rt-cas', by: 'B-DSH', expectedRevision: 4 });
  const t5 = JSON.parse(rel.body).task;
  check('v0.6 release回todo清owner/租约', rel.status === 200 && t5.status === 'todo' && t5.ownerDsh === '' && t5.claimedAt === 0 && t5.leaseExpiresAt === 0 && t5.revision === 5);

  // complete → done（v0.7 起 complete 即归档：响应仍带 status=done 的全量任务）
  const cl4 = await act({ action: 'claim', id: 'rt-cas', by: 'A-DSH', expectedRevision: 5 });
  const comp = await act({ action: 'complete', id: 'rt-cas', by: 'A-DSH', expectedRevision: 6 });
  const t6 = JSON.parse(comp.body).task;
  check('v0.6 complete→done revision++', cl4.status === 200 && comp.status === 200 && t6.status === 'done' && t6.revision === 7);
  check('v0.7 complete即归档 完成后任务离开活动板', (await getT('rt-cas')).status === 404, `getT=${(await getT('rt-cas')).status}`);

  // v0.7 起 rt-cas 已归档不在活动板；边界/sweeper 用例换用新任务 rt-fly（语义与 v0.6 完全一致）
  await post(P1, `/tasks?${KQ}`, { groupId: RG, task: { id: 'rt-fly', title: '边界与清扫测试任务' } });
  // 边界：不存在的任务 404、未知 action 400、缺 expectedRevision 400
  check('v0.6 action不存在任务 404', (await act({ action: 'claim', id: 'no-such-task', by: 'A', expectedRevision: 0 })).status === 404);
  check('v0.6 未知action 400', (await act({ action: 'fly', id: 'rt-fly', expectedRevision: 0 })).status === 400);
  check('v0.6 缺expectedRevision 400', (await act({ action: 'claim', id: 'rt-fly', by: 'A' })).status === 400);

  // sweeper 周期触发：claim 极短租约(60ms) → 过期后自动回 todo + 广播 task.released
  const cl5 = await act({ action: 'claim', id: 'rt-fly', by: 'A-DSH', expectedRevision: 0, leaseTtl: 60 });
  check('v0.6 claim短leaseTtl成功', cl5.status === 200 && JSON.parse(cl5.body).task.leaseExpiresAt > Date.now());
  await sleep(700); // sweep 周期 150ms、租约 60ms → 必被扫到
  const t7 = JSON.parse((await getT('rt-fly')).body).task;
  check('v0.6 sweeper周期自动释放失租任务', t7.status === 'todo' && t7.ownerDsh === '' && t7.leaseExpiresAt === 0 && t7.revision === 2, `status=${t7.status} rev=${t7.revision}`); // claim(0→1) + sweeper 释放(1→2)
  check('v0.6 sweeper广播task.released', boardEvts.some((x) => x.event === 'task.released' && x.task && x.task.id === 'rt-fly'), `board事件=${boardEvts.length}`);
  // board.jsonl 已落盘释放后的状态
  const boardTxt5 = fs.readFileSync(path.join(SDIR, 'board.jsonl'), 'utf8');
  const sweptLine = boardTxt5.split('\n').filter((s) => s.trim()).map((s) => { try { return JSON.parse(s); } catch { return null; } }).find((x) => x && x.id === 'rt-fly');
  check('v0.6 sweeper释放落盘board.jsonl', !!sweptLine && sweptLine.status === 'todo' && sweptLine.revision === 2);
  // v0.7：rt-cas 归档后 board.jsonl 里也不再有它（已移入 archive.jsonl）
  check('v0.7 归档任务不在board.jsonl', !boardTxt5.includes('rt-cas'));
  s1.req.destroy();
  c1.child.kill();
  await sleep(300);

  // R2：关自动 sweeper（AGP_SWEEP_INTERVAL=0），专测 ?stale=true 失租查询（租约过期但未被扫）
  const env2 = { AGP_PORT: '0', AGP_HOST: '127.0.0.1', AGP_KEYS_FILE: KFILE, AGP_DATA_DIR: path.join(SDIR, `stale-${Date.now()}`), AGP_SWEEP_INTERVAL: '0' };
  fs.mkdirSync(env2.AGP_DATA_DIR, { recursive: true });
  const c2 = await startRelay(env2, 'r2');
  const P2 = c2.port;
  await post(P2, `/tasks?${KQ}`, { groupId: RG, task: { id: 'rt-stale', title: '失租查询任务' } });
  await post(P2, `/tasks?${KQ}`, { groupId: RG, task: { id: 'rt-fresh', title: '健康租约任务' } });
  const act2 = (obj) => post(P2, `/tasks?${KQ}`, { groupId: RG, ...obj });
  const clS = await act2({ action: 'claim', id: 'rt-stale', by: 'GHOST-DSH', expectedRevision: 0, leaseTtl: 100 });
  const clF = await act2({ action: 'claim', id: 'rt-fresh', by: 'OK-DSH', expectedRevision: 0, leaseTtl: 600000 });
  await sleep(300); // rt-stale 租约(100ms)过期，rt-fresh(600s)未过期；sweeper 已关不会被释放
  const staleQ = await get(P2, `/tasks?group=${RGE}&stale=true&${KQ}`);
  const staleJ = JSON.parse(staleQ.body);
  check('v0.6 ?stale=true 查出失租任务', staleQ.status === 200 && staleJ.tasks.length === 1 && staleJ.tasks[0].id === 'rt-stale' && staleJ.tasks[0].ownerDsh === 'GHOST-DSH', `count=${staleJ.tasks.length}`);
  const staleQ2 = await get(P2, `/tasks?group=${RGE}&stale=true&status=doing&${KQ}`);
  check('v0.6 stale与status过滤叠加', JSON.parse(staleQ2.body).tasks.length === 1 && JSON.parse(staleQ2.body).tasks[0].id === 'rt-stale');
  c2.child.kill();

  // 5b：直接 import relay.mjs（AGP_DATA_DIR 指向临时目录、预置失租任务），手动调 sweepExpiredLeases()
  const BDIR = path.join(SDIR, `sweepfn-${Date.now()}`);
  fs.mkdirSync(BDIR, { recursive: true });
  const ghost = { id: 'rt-sweepfn', groupId: RG, title: '挂掉的智能体的任务', status: 'doing', ownerDsh: 'GHOST-DSH', revision: 3, claimedAt: Date.now() - 10000, leaseExpiresAt: Date.now() - 1000, progress: null };
  fs.writeFileSync(path.join(BDIR, 'board.jsonl'), JSON.stringify(ghost) + '\n');
  const prevData = process.env.AGP_DATA_DIR;
  process.env.AGP_DATA_DIR = BDIR;
  try {
    const relayMod = await import(new URL('./relay.mjs', import.meta.url).href);
    const released = relayMod.sweepExpiredLeases();
    check('v0.6 sweepExpiredLeases()直接调用释放失租任务', Array.isArray(released) && released.length === 1 && released[0].id === 'rt-sweepfn' && released[0].status === 'todo' && released[0].ownerDsh === '' && released[0].revision === 4, `released=${released.length}`);
    const lineB = JSON.parse(fs.readFileSync(path.join(BDIR, 'board.jsonl'), 'utf8').trim());
    check('v0.6 sweepExpiredLeases释放后落盘', lineB.status === 'todo' && lineB.ownerDsh === '' && lineB.revision === 4);
    const none = relayMod.sweepExpiredLeases();
    check('v0.6 无失租任务时sweep返回空', Array.isArray(none) && none.length === 0);
  } finally {
    if (prevData === undefined) delete process.env.AGP_DATA_DIR; else process.env.AGP_DATA_DIR = prevData;
  }
}

// ---- 阶段6：v0.7 归档+激活（子进程 relay：complete即归档/显式archive/一句话摘要/unarchive/CAS/重启恢复）----
async function phase6() {
  const SDIR = path.join(TMP, `archive-${Date.now()}`);
  fs.mkdirSync(SDIR, { recursive: true });
  const KFILE = path.join(SDIR, 'keys.jsonl');
  fs.writeFileSync(KFILE, JSON.stringify({ key: 'ak-selftest-6', member: 'ST6', dshId: 'ST6-DSH', kind: 'bus', createdAt: Date.now() }) + '\n');
  const AG = `selftest-archive-${Date.now()}`;
  const AGE = encodeURIComponent(AG);
  const K = 'ak-selftest-6';
  const KQ = `key=${K}`;
  const env = { AGP_PORT: '0', AGP_HOST: '127.0.0.1', AGP_KEYS_FILE: KFILE, AGP_DATA_DIR: SDIR, AGP_SWEEP_INTERVAL: '0' };

  const c1 = await startRelay(env, 'a1');
  const P1 = c1.port;
  const act = (obj) => post(P1, `/tasks?${KQ}`, { groupId: AG, ...obj });
  const listActive = async () => JSON.parse((await get(P1, `/tasks?group=${AGE}&${KQ}`)).body).tasks;
  const listArchived = async () => JSON.parse((await get(P1, `/tasks/archived?group=${AGE}&${KQ}`)).body).items;

  // key 鉴权：/tasks/archived 与 /tasks 同 key 鉴权，无 key → 401
  check('v0.7 /tasks/archived 无key 401', (await get(P1, `/tasks/archived?group=${AGE}`)).status === 401);

  // SSE 观察 task.archived / task.unarchived
  const boardEvts = [];
  let hello1; const pH1 = new Promise((r) => (hello1 = r));
  const s1 = await openStream(P1, `group=${AGE}&member=SSE&kind=bus&${KQ}`, (e, o) => { if (e === 'hello') hello1(o); if (e === 'board') boardEvts.push(o); });
  await pH1;

  // ---- complete 即归档（带 summary）----
  await post(P1, `/tasks?${KQ}`, { groupId: AG, task: { id: 'arc-done', title: '完成即归档任务', ownerDsh: 'ST6-DSH', deps: ['task-x'] } });
  await act({ action: 'claim', id: 'arc-done', by: 'ST6-DSH', expectedRevision: 0 });
  await act({ action: 'progress', id: 'arc-done', by: 'ST6-DSH', expectedRevision: 1, progress: '核心逻辑已写完' });
  const compA = await act({ action: 'complete', id: 'arc-done', by: 'ST6-DSH', expectedRevision: 2, summary: '核心完成，测试通过' });
  const tDone = JSON.parse(compA.body).task;
  check('v0.7 complete带summary 200+status=done', compA.status === 200 && tDone.status === 'done' && tDone.revision === 3, `rev=${tDone.revision}`);
  let active = await listActive();
  check('v0.7 complete后不在活动板', !active.some((t) => t.id === 'arc-done'), `活动板=${active.map((t) => t.id).join(',')}`);
  let arch = await listArchived();
  const archDone = arch.find((x) => x.id === 'arc-done');
  check('v0.7 complete后在归档列表(带summary)', !!archDone && archDone.summary === '核心完成，测试通过' && archDone.doneAt > 0 && archDone.archivedAt > 0);
  // archive.jsonl 落盘：全量条目（deps/progress 历史都在）
  const archLines = readJsonl(path.join(SDIR, 'archive.jsonl'));
  const archFull = archLines.find((x) => x.id === 'arc-done');
  check('v0.7 archive.jsonl落盘全量条目', !!archFull && archFull.summary === '核心完成，测试通过' && Array.isArray(archFull.deps) && archFull.deps[0] === 'task-x' && archFull.progress === '核心逻辑已写完' && archFull.doneAt > 0 && archFull.archivedAt > 0);
  check('v0.7 归档任务不在board.jsonl', !fs.readFileSync(path.join(SDIR, 'board.jsonl'), 'utf8').includes('arc-done'));
  check('v0.7 complete广播task.archived', boardEvts.some((x) => x.event === 'task.archived' && x.task && x.task.id === 'arc-done'), `board事件=${boardEvts.length}`);

  // ---- 显式 archive（带 summary）----
  await post(P1, `/tasks?${KQ}`, { groupId: AG, task: { id: 'arc-man', title: '手动归档任务' } });
  const manA = await act({ action: 'archive', id: 'arc-man', expectedRevision: 0, summary: '手动归档：需求取消' });
  check('v0.7 显式archive 200', manA.status === 200 && JSON.parse(manA.body).summary === '手动归档：需求取消');
  active = await listActive();
  check('v0.7 archive后移出活动板', !active.some((t) => t.id === 'arc-man'));
  arch = await listArchived();
  check('v0.7 archive后进入归档列表', arch.some((x) => x.id === 'arc-man' && x.summary === '手动归档：需求取消'));
  check('v0.7 archive广播task.archived', boardEvts.some((x) => x.event === 'task.archived' && x.task && x.task.id === 'arc-man'));

  // ---- summary 没给 → 自动从 title 截一句（附最后 progress）----
  await post(P1, `/tasks?${KQ}`, { groupId: AG, task: { id: 'arc-auto', title: '自动摘要任务' } });
  await act({ action: 'progress', id: 'arc-auto', expectedRevision: 0, progress: '进行到一半' });
  const autoA = await act({ action: 'archive', id: 'arc-auto', expectedRevision: 1 });
  const autoSummaryVal = JSON.parse(autoA.body).summary;
  check('v0.7 无summary自动从title截', autoA.status === 200 && autoSummaryVal.includes('自动摘要任务') && autoSummaryVal.includes('进行到一半'), `summary=${autoSummaryVal}`);

  // ---- 一句话摘要查询：只回 {id,title,summary,ownerDsh,doneAt,archivedAt}，不回全量 ----
  arch = await listArchived();
  const keys6 = ['id', 'title', 'summary', 'ownerDsh', 'doneAt', 'archivedAt'];
  const shapeOk = arch.length >= 3 && arch.every((x) => {
    const ks = Object.keys(x);
    return ks.length === keys6.length && keys6.every((k) => ks.includes(k));
  });
  check('v0.7 /tasks/archived 只回一句话摘要字段', shapeOk, `字段=${arch[0] && Object.keys(arch[0]).join(',')} 条数=${arch.length}`);
  const limJ = JSON.parse((await get(P1, `/tasks/archived?group=${AGE}&limit=1&${KQ}`)).body);
  check('v0.7 /tasks/archived limit截断', limJ.items.length === 1);

  // ---- unarchive 激活：回活动板、todo、清 owner/租约、可重新认领、历史保留 ----
  const un1 = await act({ action: 'unarchive', id: 'arc-man', expectedRevision: 1 }); // 归档条目 revision=1（archive 0→1）
  const tUn = JSON.parse(un1.body).task;
  check('v0.7 unarchive 200+status=todo+清owner/租约', un1.status === 200 && tUn.status === 'todo' && tUn.ownerDsh === '' && tUn.claimedAt === 0 && tUn.leaseExpiresAt === 0 && tUn.revision === 2, `rev=${tUn.revision}`);
  active = await listActive();
  check('v0.7 unarchive后回到活动板', active.some((t) => t.id === 'arc-man'));
  arch = await listArchived();
  check('v0.7 unarchive后移出归档列表', !arch.some((x) => x.id === 'arc-man'));
  check('v0.7 unarchive广播task.unarchived', boardEvts.some((x) => x.event === 'task.unarchived' && x.task && x.task.id === 'arc-man'));
  const clU = await act({ action: 'claim', id: 'arc-man', by: 'NEW-DSH', expectedRevision: 2 });
  const tClU = JSON.parse(clU.body).task;
  check('v0.7 激活后可重新认领起新租约', clU.status === 200 && tClU.status === 'doing' && tClU.ownerDsh === 'NEW-DSH' && tClU.leaseExpiresAt > Date.now());
  check('v0.7 恢复任务保留summary历史', tClU.summary === '手动归档：需求取消', `summary=${tClU.summary}`);

  // ---- deps/progress 历史保留：arc-done 激活 ----
  const un2 = await act({ action: 'unarchive', id: 'arc-done' }); // expectedRevision 可选
  const tUn2 = JSON.parse(un2.body).task;
  check('v0.7 unarchive保留deps/progress历史', un2.status === 200 && Array.isArray(tUn2.deps) && tUn2.deps[0] === 'task-x' && tUn2.progress === '核心逻辑已写完' && tUn2.status === 'todo', `deps=${JSON.stringify(tUn2.deps)}`);
  const reA = await act({ action: 'archive', id: 'arc-done', expectedRevision: tUn2.revision, summary: '再次归档' });
  check('v0.7 再归档成功', reA.status === 200 && JSON.parse(reA.body).summary === '再次归档');

  // ---- 防重复激活：已在活动板再 unarchive → 409 already_active ----
  const dupU = await act({ action: 'unarchive', id: 'arc-man' }); // arc-man 已激活且 doing
  check('v0.7 已激活再unarchive 409 already_active', dupU.status === 409 && JSON.parse(dupU.body).error === 'already_active', dupU.body);

  // ---- CAS：archive/unarchive expectedRevision 冲突 → 409 ----
  const casA = await act({ action: 'archive', id: 'arc-man', expectedRevision: 0 }); // 当前 revision 已不是 0
  check('v0.7 archive CAS冲突 409 revision_conflict', casA.status === 409 && JSON.parse(casA.body).error === 'revision_conflict', casA.body);
  const casU1 = await act({ action: 'unarchive', id: 'arc-auto', expectedRevision: 0 }); // 归档条目 revision=2
  const casU1J = JSON.parse(casU1.body);
  check('v0.7 unarchive CAS冲突 409 revision_conflict', casU1.status === 409 && casU1J.error === 'revision_conflict' && casU1J.currentRevision === 2, casU1.body);
  const casU2 = await act({ action: 'unarchive', id: 'arc-auto', expectedRevision: 2 });
  check('v0.7 unarchive CAS正确rev 200', casU2.status === 200 && JSON.parse(casU2.body).task.status === 'todo');
  check('v0.7 unarchive不存在任务 404', (await act({ action: 'unarchive', id: 'no-such-arc' })).status === 404);

  // ---- 杀进程重启：归档库与活动板分别读回 ----
  s1.req.destroy();
  c1.child.kill();
  await sleep(300);
  const c2 = await startRelay(env, 'a2');
  const P2 = c2.port;
  const arch2 = JSON.parse((await get(P2, `/tasks/archived?group=${AGE}&${KQ}`)).body).items;
  check('重启后归档库读回', arch2.some((x) => x.id === 'arc-done' && x.summary === '再次归档'), `归档=${arch2.map((x) => x.id).join(',')}`);
  const act2List = JSON.parse((await get(P2, `/tasks?group=${AGE}&${KQ}`)).body).tasks;
  check('重启后活动板读回', act2List.some((t) => t.id === 'arc-man' && t.status === 'doing') && act2List.some((t) => t.id === 'arc-auto' && t.status === 'todo'), `活动板=${act2List.map((t) => t.id).join(',')}`);
  check('重启后归档任务不在活动板', !act2List.some((t) => t.id === 'arc-done'));
  const un3 = await post(P2, `/tasks?${KQ}`, { groupId: AG, action: 'unarchive', id: 'arc-done' });
  const tUn3 = JSON.parse(un3.body).task;
  check('重启后仍可激活归档任务', un3.status === 200 && tUn3.status === 'todo' && tUn3.summary === '再次归档' && Array.isArray(tUn3.deps) && tUn3.deps[0] === 'task-x');
  c2.child.kill();
}

// ---- 阶段7：v0.8 地址簿（子进程 relay：bus 自登记/增量合并/substrate 白名单/写权限/online 标记/落盘）----
async function phase7() {
  const SDIR = path.join(TMP, `addr-${Date.now()}`);
  fs.mkdirSync(SDIR, { recursive: true });
  const KFILE = path.join(SDIR, 'keys.jsonl');
  fs.writeFileSync(KFILE, [
    { key: 'ak-selftest-7', member: 'ST7', dshId: 'ST7-DSH', kind: 'bus', createdAt: Date.now() },
    { key: 'ak-selftest-7c', member: 'ST7C', dshId: 'ST7C-DSH', kind: 'cluster', createdAt: Date.now() },
  ].map((x) => JSON.stringify(x)).join('\n') + '\n');
  const KB = 'ak-selftest-7'; // bus，member=ST7
  const KC = 'ak-selftest-7c'; // cluster，member=ST7C
  const QB = `key=${KB}`;
  const QC = `key=${KC}`;
  const env = { AGP_PORT: '0', AGP_HOST: '127.0.0.1', AGP_KEYS_FILE: KFILE, AGP_DATA_DIR: SDIR, AGP_SWEEP_INTERVAL: '0' };
  const c = await startRelay(env, 'addr');
  const P = c.port;

  // a) bus 身份 POST 全套字段 → 200，字段齐全
  const rA = await post(P, `/addressbook?${QB}`, {
    memberId: 'ST7', dshId: 'ST7-DSH', name: '测试七', kind: 'bus', role: 'qa', addr: '127.0.0.1:9',
    bio: '我是 ST7 的自我介绍', substrate: 'pc', pstatus: '在跑自测', friends: true,
  });
  const eA = rA.status === 200 ? JSON.parse(rA.body).entry : {};
  check('v0.8 bus自登记全套字段 200', rA.status === 200 && eA.bio === '我是 ST7 的自我介绍' && eA.substrate === 'pc' && eA.pstatus === '在跑自测' && eA.friends === true && eA.updatedAt > 0, `status=${rA.status}`);

  // b) 只发 {memberId, friends:false} 局部更新 → bio/substrate/pstatus 保留
  const rB = await post(P, `/addressbook?${QB}`, { memberId: 'ST7', friends: false });
  const eB = rB.status === 200 ? JSON.parse(rB.body).entry : {};
  check('v0.8 局部更新保留bio/substrate/pstatus', rB.status === 200 && eB.bio === '我是 ST7 的自我介绍' && eB.substrate === 'pc' && eB.pstatus === '在跑自测' && eB.friends === false, `status=${rB.status}`);

  // c) substrate 非法值（"gpu"）→ 被忽略，保留旧值 pc
  const rC = await post(P, `/addressbook?${QB}`, { memberId: 'ST7', substrate: 'gpu' });
  const eC = rC.status === 200 ? JSON.parse(rC.body).entry : {};
  check('v0.8 非法substrate被忽略保留旧值', rC.status === 200 && eC.substrate === 'pc', `substrate=${eC.substrate}`);

  // d) bus 代写他人（memberId=ST7C）→ 403
  const rD = await post(P, `/addressbook?${QB}`, { memberId: 'ST7C', bio: 'bus代写' });
  check('v0.8 bus代写他人 403', rD.status === 403 && JSON.parse(rD.body).ok === false, `status=${rD.status}`);

  // e) cluster 代写他人（memberId=ST7）→ 200
  const rE = await post(P, `/addressbook?${QC}`, { memberId: 'ST7', pstatus: '总辖代写' });
  const eE = rE.status === 200 ? JSON.parse(rE.body).entry : {};
  check('v0.8 cluster代写他人 200', rE.status === 200 && eE.memberId === 'ST7' && eE.pstatus === '总辖代写', `status=${rE.status}`);

  // f) GET /addressbook 每条带 online 布尔：ST7 在线（挂 /stream）、ST7C 离线
  await post(P, `/addressbook?${QC}`, { memberId: 'ST7C', dshId: 'ST7C-DSH', name: '测试七C', kind: 'cluster', bio: '总辖档案' });
  let hello7; const pH7 = new Promise((r) => (hello7 = r));
  const s7 = await openStream(P, `group=selftest-addr&member=ST7&kind=bus&${QB}`, (ev) => { if (ev === 'hello') hello7(); });
  await pH7;
  const rF = await get(P, `/addressbook?${QB}`);
  const entriesF = rF.status === 200 ? JSON.parse(rF.body).entries : [];
  const st7 = entriesF.find((x) => x.memberId === 'ST7');
  const st7c = entriesF.find((x) => x.memberId === 'ST7C');
  check('v0.8 GET /addressbook 每条带online布尔', rF.status === 200 && entriesF.length >= 2
    && entriesF.every((x) => typeof x.online === 'boolean')
    && st7 && st7.online === true && st7c && st7c.online === false, `条数=${entriesF.length}`);
  s7.req.destroy();

  // 落盘：addressbook.jsonl 全量重写（两条都在）
  const lines = readJsonl(path.join(SDIR, 'addressbook.jsonl'));
  check('v0.8 addressbook.jsonl落盘', lines.length === 2 && lines.some((x) => x.memberId === 'ST7' && x.pstatus === '总辖代写') && lines.some((x) => x.memberId === 'ST7C' && x.bio === '总辖档案'), `行数=${lines.length}`);
  c.child.kill();
}

const cleanup = () => {
  for (const c of children) { try { c.kill(); } catch { /* ignore */ } }
  try { fs.rmSync(TMP, { recursive: true, force: true }); } catch { /* ignore */ }
};

const main = async () => {
  let p1ok;
  try {
    p1ok = await phase1();
    await phase2();
    await phase3();
    await phase4();
    await phase5();
    await phase6();
    await phase7();
  } finally {
    cleanup();
  }
  const ok = p1ok && results.length > 0 && results.every((r) => r.ok);
  console.log(ok ? '[selftest] PASS' : '[selftest] FAIL');
  process.exit(ok ? 0 : 1);
};

main().catch((e) => { cleanup(); console.error('[selftest] ERROR', e); process.exit(2); });