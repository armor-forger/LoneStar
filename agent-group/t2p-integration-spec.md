# T2P 小纸条 · 集成规格（供 agent-group relay / group-bridge 整合）

> 来源：远端主机只读侦察（2026-12-06）。所有字段/公式/行为均抄自线上源码，非转述。
> 本规格不含任何真实会话 sid 与业务正文；示例一律用 `<SID>` 占位。

## 0. 源文件与版本锚（引用时须带 md5）

| 文件 | 规模 | md5 | 角色 |
|---|---|---|---|
| `/data/dsh-bridge/send-paper.py` | 811 行 / 40709 B | `62c3dd14e5f5b177a7033b8e1f59f4dd` | 信封封装（核心入口） |
| `/data/dsh-bridge/feishu_inject.py` | 472 行 / 23103 B | `aef338a248e93bfd126211f790bc33c1` | 注入执行器（RPC 原语） |
| `/data/dsh-workspace/webui/apca-paper/lib/host.js` | 228 行 / 8218 B | `318bf476eb09036c994882d00c8885d2` | DSH 插件宿主侧（登记+只读接口） |
| `/data/dsh-workspace/webui/apca-paper/lib/client.js` | 290 行 / 13443 B | `53a8f3bcaeaa1c46796d4bc83666747a` | DSH 插件网页侧（三态 UI） |
| `/data/dsh-bridge/t2p-window-init.py` | — | — | 存活判定 v2（probe_verdict） |
| `小纸条-源码-20261016/docs/小纸条第一批设计-祀-20261016.md` | 301 行 / 36367 B | `483ac2615091715d0bd736d2c9a13967` | 设计文档（v6 封版） |
| 快照 `/data/dsh-workspace/小纸条-源码-20261016/` | 14 件 | 见其 MANIFEST.md | **已遮蔽 6 处会话标识符，≠线上现值；以 `/data/dsh-bridge/` 原件为准** |

⚠ 设计文档里的行号/账本字段与现版代码有漂移（文档 v6 自己已标注）。**本规格一律以代码现值为真值**，差异处明确标出。

---

## 1. 【信封】paper 字段全集 + 幂等键公式

### 1.1 CLI 入参（send-paper.py 即信封定义）

| 参数 | 类型 | 含义 | 备注 |
|---|---|---|---|
| `--to` | string | 目标：sid（`session-`/`cloud-` 前缀）或别名 | 见 §2 解析顺序 |
| `--instance` | `3080`\|`3099` | 目标 DSH 实例（默认 3080） | 3099=.dsh-acptest |
| `--tag` | string | 纸条标签 | **进幂等键与日志**；必填 |
| `--text-file` | path | 正文文件 | **必填**；正文只从文件读（argv 有 128 KiB 单参数硬上限，实测 131072 B 即 `Argument list too long`）；空正文拒发 |
| `--mode` | `steer`\|`auto`\|`queue` | 投递模式（默认 **steer**） | auto/queue 会打警告；见 §3.4 |
| `--deadline` | int(分钟) | 倒计时 | 仅当 `to≠SELF_SID` 且投递成功后登记；不带绝不登记 |
| `--from` | string | 发件人 sid/别名（回信透传） | `to==SELF` 且带 `from` ⇒ 清该发件人名下倒计时；与 `$DSH_SESSION_ID` 不符只告警不拦截（`--from` 无鉴权、可伪造，已坐实） |
| `--reply-to` | rid | 精确销账 | 只清这一笔 rid；不填=该 peer 名下全清 |
| `--cc` / `--cc-only` / `--no-cc` | flag | 抄送「记事本」会话 | **默认不抄送**（2026-10-12 令「小纸条就是进度库」）；`--no-cc` 与 `--cc-only` 互斥 |
| `--paper-id` | string | 指定信件号 `T2P-YYYYMMDD-NN` | 与 `--assign-number` 互斥 |
| `--assign-number` | flag | 自动分配当日新号 | flock 防重号 |
| `--attach` | path(可重复) | 附件登记到公共池 | 引用行追加正文尾部，不影响幂等键 base |
| `--note` | string | 信纸正面短句 | 发信人自写，系统绝不代写；不传显示 tag |
| `--points` / `--actor-role` / `--actor-team` / `--void` | int/string/flag | 积分（只加分不扣分；作废=新增 `voided:true` 行） | 写 `var/team-points.jsonl` |
| `--dry-run` | flag | 预览 | 不碰任何台账 |
| `--no-footer` | flag | 去掉自动落款 | 默认附「发件人+回信快捷命令」 |
| 查询命令 | — | `--list-deadlines` / `--list-peers` / `--list-papers` / `--clear-deadline`(+`--reason` 必填，代撤他人需 `--override`) | 在 argparse 前裸 argv 短路 |

### 1.2 运行时派生字段

| 字段 | 公式（精确） | 说明 |
|---|---|---|
| `base` | `sha256_hex(f"{tag}\|{to_raw}\|{body}")[:32]` | `to_raw`=**原始 `--to` 值**（别名解析前；缺省 `-`）；`body`=文件读出的**原始正文**（不含附件引用行、不含落款） |
| `rid(目标)` | `sha256_hex(f"{base}\|to\|{mode}")[:32]` | deliver() 内 `sha256(f"{base_arg}\|{m}")[:32]`，`base_arg=base+"|to"` |
| `rid(抄送)` | `sha256_hex(f"{base}\|cc\|{mode}")[:32]` | 抄送与目标是两个不同键（steer/queue 也各是不同键） |
| `requestId` | = 上述 rid | 传给 DSH `session/prompt`；**宿主按 requestId 去重**（`dsh-api-session-controller` `hasPromptRequest→{accepted:true}`），确定性 rid ⇒ 重试/重启不重复入账 |
| `paper_id` | `f"{PREFIX}-{YYYYMMDD}-{NN:0≥2}"`，PREFIX 默认 `T2P`（env `T2P_PAPER_PREFIX`/`T2P_PAPER_WIDTH`） | NN=当日 max(seq)+1（UTC），flock 排他锁防并发 |
| 退出码 | `0`=成功；`1`=目标失败（此时**不抄送**，避免记事本记下没发生的事）；`2`=目标成功但抄送失败（半成功，须人工） | |

### 1.3 「状态」的承载方式

paper **没有持久化 status 字段**。状态分布在：
- `papers.log`：`TO ... ok=True/False`（投递结果）；
- `deadlines.jsonl`：`cleared`/`cleared_utc`（倒计时销账）；
- `var/papers-read.jsonl`：已读（读方追加，首条即已读）；
- 会话日志 `turn/end`：窗口存活（§4）。

---

## 2. 【路由】peers.jsonl 与别名解析

### 2.1 peers.jsonl 记录结构（代码现值，12 字段 + 撤销扩展）

`/data/dsh-bridge/peers.jsonl`，每行一条 JSON（只追加；改状态=追加新行语义）：

```json
{"sid": "<SID>", "formal_name": "<正式名|null>", "nick": "<昵称|null>",
 "aliases": ["<别名>", "..."], "workspace": "<cwd|null>", "instance": null,
 "role": null, "registered_by": "<SID|注册者标识>", "registered_utc": "2026-10-15T06:39:47Z",
 "updated_utc": "2026-10-15T06:58:07Z", "revoked": false, "transfer_note": "<可 null>"}
```

撤销行另含 `revoked_utc`、`revoked_reason`（软删除，**不物理删**）。
host.js 自动登记时写入的中性记录：`formal_name/nick/role/instance/transfer_note=null`、`aliases=[]`、`workspace=header.cwd`、`registered_by=sid` 自身。
**无 `team` 字段**（v1 曾留 null，v2 裁定删除；跨团队语义在第二批）。

### 2.2 别名→sid 解析顺序（resolve_to()，2026-10-16 §3 新规）

1. **已是 sid**（`session-`/`cloud-` 前缀）⇒ 原样返回。
2. **读 `peers.jsonl`（唯一路由真值）**：逐行解析，**跳过 `revoked:true`**；`v ∈ aliases` 或 `v == nick` 或 `v == formal_name` ⇒ 返回 `sid`。
3. **未命中 ⇒ 兜底内置 `PEER_ALIAS` 字典**，并打印 `[路由] 正在用兜底表（peers.jsonl 未命中）`。
4. 仍未命中 ⇒ `SystemExit` 报错。

新规要点：`PEER_ALIAS` 已**降级为 ledger 不存在时的兜底**（治「硬编码字典与 peers.jsonl 双真值」硬伤）；设计判据要求兜底命中数最终为 **0**。改名走新行+`updated_utc`，不改他人行。

### 2.3 自动登记（两条路）

- **插件路**（host.js）：订阅 cordis `session/created` 事件（dsh-session 在 `announce(session)` 时同步发射）⇒ 同 sid 已存在则跳过，否则追加中性记录；订阅状态写 `peers.jsonl.subscribed` 标记文件（失败必须 console.warn 留痕，不许静默）。
- **脚本路**（t2p-window-init.py）：新窗口判据通过后注册/更新 peers.jsonl，`registered_by` 取 `--from`。

---

## 3. 【注入】feishu_inject.py 的 RPC 原语

### 3.1 鉴权：token → cookie

- **token 来源**：env `DSH_WEB_TOKEN` 优先；否则 `journalctl -u dsh-web --no-pager -n 200` 里正则 `token=([A-Za-z0-9_-]{16,})` 取**最后一条**。dsh-web 重启会轮换 token（失败报「令牌被拒，需重新取」）。
- **换 cookie**：`GET {WEB}/?token=<t>`（`WEB` 默认 `http://127.0.0.1:3080`，env `T2P_WEB` 覆盖），UA=`apca-injector`，**禁止自动跟随 30x**（cookie 就在 303 的 `Set-Cookie` 里，跟随会吞掉）；取全部 `Set-Cookie` 拼成 `"k=v; k2=v2"`。

### 3.2 两条 RPC 通道（rpc() 默认走 HTTP）

**HTTP unary（默认，`stream=False`）**：
```
POST {WEB}/api/<endpoint>
Headers: content-type: application/json; Cookie: <cookie>
Body: {"type":"client-request","rpcId":<uuid4hex>,"method":"<endpoint>",
       "payload":{"args":{<argKey>:<payload>}}}
Resp: {"type":"server-response","rpcId":<同>,"result":{"ok":true,"value":<值>}
                                   |{"ok":false,"error":{"code":...,"message":...}}}
```
- **argKey 自适应**（跨版本不碎）：`gateway/arguments-invalid` 且 `missing "X"` ⇒ 换 X 重试；`unexpected "_request"` ⇒ 改空 args 重试；最多 3 次。学到的 argKey 缓存到 `rundir/rpc-argkeys.json`（env `APCA_RPC_ARGKEYS`）。已知：`session/list→"_request"`、`session/prompt/rename/selectModel/search→"request"`、`session/modelCatalog`、`pluginInventory/list→无参`。
- `flat=True`：多位置参数方法（如 `credentials/set(ref,value)`）payload 即 args 本身，不自适应、不落盘学。

**WS 流式（`stream=True`）**：
```
WS {WS}（默认 ws://127.0.0.1:3080/api/remote.mux，env T2P_WS 覆盖），Header: Cookie
发送: {"type":"open","streamId":<uuid4hex[:12]>,"endpoint":"<endpoint>",
       "payload":{"args":{"_request":<payload>}}}
等待: streamId 匹配（或 None）且 type/kind ∈ {result,rejected,error} 或含 outcome 的帧；30s 超时
```

### 3.3 session/prompt payload（注入一条用户消息）

```python
prompt(session_id, text, *, mode="queue", token=None, dry_run=False, request_id=None)
payload = {
  "requestId": request_id or uuid4().hex,   # 幂等键；宿主按它去重
  "sessionId": session_id,
  "mode":      "queue" | "steer",
  "content":   [{"type": "text", "text": text}],
}
```
成功判据：`result.value` 含 `"accepted": true`（send-paper 在子进程 stdout 里查 `'"accepted": true'`）。
`prompt_prefer_steer()`：先 steer，异常退回 queue（**共用同一 requestId**——steer 已入账只是响应丢失时，queue 会被去重，这是想要的；要两条不同消息必须传不同 id，t2p 侧按 `<纸条id>|steer` / `<纸条id>|queue` 派生）。

### 3.4 steer 与 queue 的确切差异 + 失败行为

| | `queue` | `steer` |
|---|---|---|
| 放置 | **next-turn**：排到下一轮队尾（日志形态 `agent/inbox/spliced target='next-turn'`） | **steering**：下一个步骤边界即达（秒~分钟级） |
| 风险 | 会话被自主轮次占满时迟到数小时（实测 2h10m 先例） | 空闲会话可能报 `session/steer-unavailable` |
| send-paper 默认 | — | **严格 steer**：`order=["steer"]`，失败即报错退出（码 1），**不退回排队**（丁然令「以后发只能发插入」）；`--mode auto` 才 steer→queue（打警告） |

### 3.5 send-paper 的投递包装（send()）

- `env_for(instance)`：设 `T2P_WEB`/`T2P_WS`/`DSH_WEB_TOKEN`；3099 的 token 从 `/home/<user>/.dsh-acptest/ENTRY-URL.txt` 正则 `token=([A-Za-z0-9_-]+)` 提取。**先清掉继承的实例变量再设**（防拿 3099 token 认 3080 ⇒ CC-FAIL）。
- 正文经 `tempfile` → `--text-file` 传子进程（治 argv 128 KiB 上限）；子进程超时 120s。
- 动态选目标（可选）：`pick_target()` 过滤 `cwd==workspace` → 优先 `running` → `updatedAt` 最新 → `blank` 降级；注意 **`session/list` 的 `updatedAt` 实测不可信**；`resolve_target_session()` 优先取「与飞书镜像同会话」锚点。

---

## 4. 【存活】投纸探针（判定 v2，t2p-window-init.py `probe_verdict`）

**旧判据已弃用**：`session.lock mtime ≤15min`——会话被加载、被塞纸都会刷新锁，死窗口会误判活跃（实测把 2 个死窗口算成活跃）。

**真凭据 = 纸有没有被吃掉**。原理：DSH 往没人在的窗口塞纸，会立刻起一个 turn 并以 `turn/end reason.kind=blocked` 结束（纸被吞、没人读）；活窗口会把 turn 跑完（`completed`）或被人停掉（`aborted`）。**`blocked` 是「窗口关着」的铁证，比任何时间戳都硬。**

算法（全只读，不发任何东西）：
1. `last_deliveries()`：解析 `papers.log` 末 6000 行，正则 `^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)Z TO tag=(\S*) target=(\S+?)@\S+ ...` 且 `ok=True`、排除 `out=dry` ⇒ `{sid: 最后一次真投的 UTC 秒}`（spl_ts）。
2. `session_log(sid)`：`~/.dsh/sessions/<ws-slug>/<sid>/` 下 `session.v*.jsonl.zstd`（**版本无关**，取 mtime 最新；勿写死 v3/v4）。
3. `tail_events()`：只解压日志尾部 256 KB、从倒数第 8 个 zstd frame 起解（容忍半帧），逐行解析 JSON 事件。
4. 扫描事件：
   - `step/start` / `assistant/message` / `tool/call`（OWN_ACTIVITY，只有模型真跑过才有）⇒ `model_ts = max`；
   - `agent/inbox/spliced` 且 `data.inserted` ⇒ 更新 `spl_ts`；
   - `turn/end` ⇒ `end_ts` + `end_kind = data.reason.kind`。
5. 判定：`end_ts ≥ spl_ts` 时 ⇒ `end_kind=="blocked"` → **✗ 纸被吞**（窗口关着）；否则 → **✓ 在窗**（completed/aborted）。无投递记录或投了还没跑出结果 → **？未探**；找不到日志 → **⚠ 无日志**。

---

## 5. 【台账】目录与字段结构（代码现值）

| 台账 | 路径 | 写入时机 | 字段/格式 |
|---|---|---|---|
| 投递日志 | `/data/dsh-bridge/papers.log` | 每次投递/归档/销账 | 行 = `<UTC秒 ISO>Z <事件>`。**best-effort：写失败只 stderr，绝不让纸条发不出去**（同伴沙箱常把该目录判只读，裸 open 会卡死投递）。事件：`TO tag=.. target=..@inst mode=.. ok=.. rid=.. out=<140字>`、`CC`、`NOCC`、`AUTO-NOCC`（目标即记事本）、`ARCHIVE tag=.. -> path`、`DEADLINE tag/peer/rid/due`、`DEADLINE-CLEARED`、`DEADLINE-MANUAL-CLEAR peer/reason/ok`、`DEADLINE-CLEAR-OVERRIDE`、`DEADLINE-CLEAR-UNVERIFIED`、`DUPLICATE-TAG tag/prior=N`、`POINTS`、`POINTS-VOID`、`ATTACH-FAIL`、`PAPER-IDX-*` |
| 倒计时 | `/data/dsh-bridge/deadlines.jsonl` | `--deadline` 且投递成功且 `to≠SELF` | `{peer_sid, tag, created_utc, due_utc, rid, cleared:false, cleared_utc:null}`；销账=**标记 cleared 不物理删**；`--reply-to <rid>` 精确清一笔。**到点不改状态**，「是否已过」读时算。UI 颜色（host.js `computeStatus` 纯函数）：cleared→绿「已清」；已过→红「已过X分钟」；剩≤`PAPER_COLOR_MIN`(默认5)→红「剩X分钟」；否则黄 |
| 正文归档 | `/data/dsh-workspace/var/papers-archive/<YYYY-MM-DD>/<HHMMSS>-<safe-tag>.md` | 每张纸条（tag 过滤为 `alnum-_-+`，空则 `paper`） | 正文全文。失败不影响投递（记 `ARCHIVE-FAIL`） |
| 归档索引 | `…/papers-archive/index.jsonl` | 同上，只追加 | **代码现值** `{paper_id, tag, to, from, created_utc, path, source}`，`source∈{assigned,auto}`。（设计文档 §3 曾定 `{paper_id,path,date_utc,tag,from_sid,to_sid,attachments[],note}` —— **以代码为准**）。读方：`send-paper.py --list-papers` |
| 信件号 | `/data/dsh-bridge/papers-idx.jsonl` | `--assign-number`，flock 排他 | **代码现值** `{paper_id, seq, date, tag, to, created_utc}`。（设计 §2 的 `{date_utc,to_sid,rid,archive_path,...}` 未实现，以代码为准） |
| 已读 | `/data/dsh-workspace/var/papers-read.jsonl` | 读方（UI 点开） | `{paper_id, reader_sid, read_utc}`，只追加，首条即已读 |
| 附件池 | `/data/dsh-workspace/var/pool/<YYYY-MM-DD>/<paper_id>/<原文件名>` | `--attach` | paper_id 缺省时用 `base`(32hex) 占位；池内已存在则只登记引用不复制；正文尾部引用行 `附件: <相对路径> · <字节> B · sha256:<前16>`。选池理由：`/`→`var` 每级可 traverse（跨工作区天然共享）；`/home/<user>` 750 不可达 |
| 积分 | `/data/dsh-workspace/var/team-points.jsonl` | `--points`/`--void` | **代码现值** `{points, actor_role, actor_team, tag, to, created_utc, voided:false[, void_reason]}`，只追加不删。（设计 §6 的 `{team,event,delta,points_credited,...}` 是另一套口径，未在本文件实现） |
| 插件数据接口 | `GET /api/apca.paper`（host.js 注册） | 只读 | 鉴权走 `ctx.connection.requestRejection(req)`；返回 `{papersRead, deadlines, config:{animationDurationMs(默认600), colorThresholdMin(5), grayDotEnabled(false), noteDefaultDisplay}}`；页面另用已鉴权 `GET /api/file?path=…` 读归档索引 ⇒ **改数据不用重启** |

环境变量配置点（唯一配置处，send-paper 侧镜像）：`T2P_POOL_DIR`、`T2P_PAPER_IDX`、`T2P_ARCHIVE_IDX`、`T2P_PAPER_PREFIX`、`T2P_PAPER_WIDTH`、`T2P_WEB`、`T2P_WS`、`DSH_WEB_TOKEN`、`T2P_SELF_SID`、`T2P_SELF_NAME`、`APCA_RPC_ARGKEYS`、`T2P_TEAM_POINTS`。

---

## 6. 【可移植性】Node relay / group-bridge 对应关系

### 6.1 可直接搬进 Node（协议与算法，无 Python 依赖）

| T2P 资产 | 搬法 |
|---|---|
| **注入协议**（§3：token→cookie→`POST /api/session/prompt`） | Node 18+ `fetch` 即可（cookie 手动解析 `set-cookie` 头；不跟随重定向用 `redirect:'manual'`）。**relay 不需要 WS**——HTTP unary 是默认路径，`session/prompt` 一次成功 |
| **幂等键公式**（§1.2） | `crypto.createHash('sha256')` 逐字照搬；relay 的 `msg.id` 可直接当 `requestId`，DSH 宿主侧天然去重 |
| **信封语义**（tag/to/body/rid/paper_id/deadline/note/attach 引用行） | 映射到 AGP 消息信封：`tag→type/payload.tag`、`to→to`、`body→payload.text`、`rid→payload.rid`、`paper_id→msg.id 前缀`、`deadline→payload.deadlineMin` |
| **路由解析顺序**（§2.2）+ peers 记录 schema（§2.1） | group-bridge 成员表照抄字段；解析函数 20 行 JS |
| **存活探针**（§4） | 纯只读解析：papers.log 正则 + 会话日志尾部 zstd + `turn/end.reason.kind`。zstd 解压需 Node ≥ v23.8（`zlib` 内建 zstd；侦察机的 node v24.22.3 可用）或加依赖；relay 若跑在别机、读不到会话日志，则此功能放 DSH 侧 bridge |
| **倒计时颜色纯函数**（computeStatus） | 逐字照搬（host.js 已是 JS） |
| **文件队列通道**（inbox.jsonl + move 即领取 exactly-once，peer_outbox_relay） | 与 relay 的 HTTP+SSE 同构，作为**沙箱内无权 RPC 成员的兜底通道**直接保留：写临时名→mv 原子追加→消费方 move 到 done/ |
| **t2p-gateway 入口范式**（loopback-only + Bearer 常量时间比较 + 限流 20/min + 8KB 正文上限 + 子进程超时 kill 进程组） | relay 已有 TOKEN 机制，按此收紧即可 |

### 6.2 必须留 Python / 需替换实现

| T2P 资产 | 原因 | 替代 |
|---|---|---|
| `allocate_paper_id` 的 `fcntl.flock` | POSIX 文件锁 | Node 用 `proper-lockfile`，或单进程 relay 内存 seq + 追加写盘 + 启动时恢复 max(seq) |
| `journalctl` 取 token | Linux systemd 专属 | relay 侧直接注入 `DSH_WEB_TOKEN` env（照 3099 的 ENTRY-URL.txt 模式：token 落一个受保护文件，运行时读） |
| `feishu_inject` 的 asyncio+websockets WS 路径 | Python 异步栈 | 不用 WS，走 HTTP unary（§3.2）；确需流式再上 Node `ws` |
| `send-paper.py` 811 行封装本身 | 与本机台账/别名/落款深度耦合 | **二选一**：(a) relay 自己实现信封（照 §1/§5 规格），不再调 Python 原件；(b) relay 仅 `spawn` 原件做投递（保留其全部不变量）。推荐 (a)，台账落 relay 自己的持久层 |
| zstd 会话日志尾解析 | Python 有 zstd 二进制 | Node ≥23.8 内建 zstd；低版本加依赖或跳过（存活判定降级为「未探」） |

### 6.3 整合落点建议（照做顺序）

1. **group-bridge（DSH 侧插件/脚本）**：实现 §3.2 HTTP unary 注入——`GET /?token=` 取 cookie（`redirect:'manual'` 读 `set-cookie`）→ `POST /api/session/prompt`，`payload.args.request` 为 `{requestId, sessionId, mode:"steer", content:[{type:"text",text}]}`，argKey 若变按 `missing "X"` 自适应。token 用 env 注入，勿抄 journalctl。
2. **relay（AGP）**：消息加 `payload.rid`（= msg.id 或内容派生 sha256 前 32），经 group-bridge 投 DSH 时作 `requestId`；投递失败回 `type:"ack"` 负确认。
3. **抄送**：AGP `cc:["kind:cluster"]` 语义对应 T2P「抄送记事本」——总辖会话即收件方，注入方式同上。
4. **存活**：DSH 侧 bridge 周期跑 §4 探针（只读），结果写 presence；不要用锁 mtime。
5. **低权限成员兜底**：保留 inbox.jsonl 文件队列语义（原子写+move 领取），relay 起 watcher 消费。
6. **台账**：relay 侧至少持久化三样——投递日志（ok/rid）、倒计时（cleared 标记不物理删）、归档索引（paper_id→path）；格式照 §5 可互换。

### 6.4 纪律（设计文档 §9/§10 入册条，整合时同样适用）

- 凭据类字段**一律不进账本**；引用外部凭据只记名字+长度+指纹前 16。
- 不加 `force`/`*_ALLOW` 开关；新开关默认关（不带 ⇒ 与旧行为逐字节一致）。
- 判「插件是否注册/改动是否生效」**不许用 401 当证据**（栅栏早于路由，不存在的路径也回 401）；只认结构面（`--dump-config`）或正向 200 且内容符合预期。
- 正文只经文件/临时文件传递，绝不进 argv 与日志正文。