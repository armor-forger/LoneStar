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
  } finally {
    cleanup();
  }
  const ok = p1ok && results.length > 0 && results.every((r) => r.ok);
  console.log(ok ? '[selftest] PASS' : '[selftest] FAIL');
  process.exit(ok ? 0 : 1);
};

main().catch((e) => { cleanup(); console.error('[selftest] ERROR', e); process.exit(2); });