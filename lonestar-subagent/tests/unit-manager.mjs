import { createLonestarManager } from '../lonestar-subagent/lib/lonestar-manager.js';
import fs from 'node:fs';
import path from 'node:path';
import os from 'node:os';

const assert = (cond, msg) => { if (!cond) { console.error('FAIL: ' + msg); process.exit(1); } console.log('PASS: ' + msg); };

// 隔离 stateDir + archiveRoot（证明沙箱计数/归档不与 desktop 共享）
const stateDir = fs.mkdtempSync(path.join(os.tmpdir(), 'lonestar-state-'));
const archiveRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'lonestar-arch-'));
const mgr = createLonestarManager({ stateDir, archiveRoot, visibility: 'proc', proc: true, archive: true, sessionsRoot: stateDir });

// ① 过程号递增 + registry 落行（隔离计数器从 01 起）
const a = mgr.assignProc({ childSessionId: 'sess-A', childName: 'A', depth: 1, provider: 'spawn', label: 'unit-A' });
const b = mgr.assignProc({ childSessionId: 'sess-B', childName: 'B', depth: 2, provider: 'fork', label: 'unit-B' });
assert(/PROC-\d{8}-01$/.test(a.proc), 'assignProc#1 = PROC-...-01 (isolated counter)');
assert(/PROC-\d{8}-02$/.test(b.proc), 'assignProc#2 = PROC-...-02 (increment)');
const reg = fs.readFileSync(mgr.paths.registryPath, 'utf8').trim().split('\n').map((l) => JSON.parse(l));
assert(reg.length === 2 && reg[0].status === 'running' && reg[1].depth === 2, 'registry rows written (running, depth)');

// ② onChildEnd：契约 + 归档（无会话文件→回退 lastAssistantMessage）
const end = mgr.onChildEnd({ id: 'sess-A', stopReason: 'completed', lastAssistantMessage: [{ type: 'text', text: '任务完成，产物 X 已交付' }] });
assert(end.proc === a.proc, 'onChildEnd matches proc');
assert(end.archived === true && end.archivePath && fs.existsSync(end.archivePath), 'archived via fallback (transcript file written)');
assert(end.contract && end.contract.summary.includes('任务完成') && end.contract.status === 'completed', 'contract generated');
assert(mgr.procOf('sess-A').status === 'archived', 'registry status -> archived');

// ③ filterListAgents：depth>=2 只露过程号+摘要（结束的 child 用归档摘要替代 label）
mgr.onChildEnd({ id: 'sess-B', stopReason: 'completed', lastAssistantMessage: [{ type: 'text', text: 'B完成-归档摘要ZZZ' }] });
const ctx = {
  agents: new Map([['root', { status: 'running' }], ['sess-B', { status: 'inactive' }]]),
  subagents: {
    rootOf: () => ({ id: 'root' }),
    listDescendants: async () => ([
      { id: 'child1', kind: 'subagent', mode: 'continuable', path: 'child1', depth: 1, label: 'L1-direct' },
      { id: 'sess-B', kind: 'subagent', mode: 'continuable', path: 'child1/grand', depth: 2, label: 'L2-secret' },
    ]),
  },
};
const out = await mgr.filterListAgents(ctx, { agent: 'root', signal: {} }, 'lead');
const text = out[0].text;
const lines = text.split('\n');
const l1 = lines.find((l) => l.startsWith('child1 '));
const l2 = lines.find((l) => l.includes('child1/grand'));
assert(text.includes('lead [running]'), 'root shown');
assert(l1 && !l1.includes('proc:') && l1.includes('L1-direct'), 'depth1 shown with label, no proc');
assert(l2 && /proc:PROC-\d{8}-02/.test(l2), 'depth>=2 shows proc number');
assert(l2 && l2.includes('B完成-归档摘要ZZZ') && !l2.includes('L2-secret'), 'depth>=2 shows archived summary, raw label hidden');

console.log('\n--- filtered list_agents output ---\n' + text);
console.log('\nALL UNIT TESTS PASS');
fs.rmSync(stateDir, { recursive: true, force: true });
fs.rmSync(archiveRoot, { recursive: true, force: true });