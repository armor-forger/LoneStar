# SANITIZE-NOTES（脱敏替换记录）

发布包由开发树 `agent-group/`、`group-bridge/`、`bus-mode/`、`role-presets/` 复制而来，做了以下脱敏处理。

## 一、排除未发布的文件（运行时产物/凭据）

| 文件 | 处理 | 原因 |
|---|---|---|
| `agent-group/keys.jsonl` | **不发布** | 含真实成员 key，属部署时自生成物 |
| `agent-group/data/`（ledger.jsonl、messages.jsonl 等） | **不发布** | 运行时产物（消息/台账持久化） |
| `agent-group/relay.err.log`、`relay.out.log` | **不发布** | 运行日志 |
| 各目录 `tmp/` | **不发布** | 临时产物 |

## 二、内容替换

| 文件 | 位置 | 原内容（类别） | 替换为 |
|---|---|---|---|
| `group-bridge/cordis.patch.yml` | `key:` 行 | 真实成员 key（ak- 前缀 32hex） | `ak-REPLACE_WITH_YOUR_KEY` |
| `agent-group/t2p-integration-spec.md` | 首行来源注 | 内网 IP（私有网段实值） | 「远端主机」 |
| `agent-group/t2p-integration-spec.md` | §3.5 env_for 段 | 个人用户主目录路径（`/home/<用户名>/...`） | `/home/<user>/.dsh-acptest/ENTRY-URL.txt` |
| `agent-group/t2p-integration-spec.md` | §5 附件池行 | 同上个人主目录路径 | `/home/<user>` |
| `agent-group/t2p-integration-spec.md` | §6.1 存活探针行 | 内网机简写（IP 末段指代） | 「侦察机」 |
| `agent-group/README.md` | 「与…T2P 小纸条的关系」标题 | 同上内网机简写 | 去掉简写 |

## 三、确认保留的内容

- `group-bridge/cordis.patch.yml` 的 `relayUrl: http://127.0.0.1:8765`：示例默认值，保留。
- `agent-group/selftest.mjs` 中的 `ak-selftest-1/2/3`、`ak-bad`：测试用假 key，非真实凭据，保留。
- `agent-group/README.md`、`protocol.md` 中的 `ak-xxxx`：本就是占位符，保留。
- `t2p-integration-spec.md` 中源文件 md5 校验值：按任务要求保留（仅为文件指纹，非凭据）。
- `bus-mode/`、`role-presets/` 全目录：扫描（key/token/密码/IP/内网主机名/会话 sid/邮箱/手机号模式）无敏感内容，原样复制。
- `relay.mjs`、`selftest.mjs`、`protocol.md`、`group-bridge/index.js`、各 `package.json`、`locale/`、`icon.svg`：扫描无真实凭据/内网地址/sid，原样复制。
- `bus-mode/README.md` 中一处本机安装路径示例（`D:\...\bus-mode`）：非凭据非内网地址，保留；如需更彻底可改为相对路径。
- `t2p-integration-spec.md` §3.4 中一处历史决策人名指代：非凭据，保留。

## 四、复查

对 `public-release/` 全目录 grep 复查：真实 key 前缀、指定数字串、私有网段地址、内网主机名、`session-` 开头的长串 sid —— 均无命中（结果见交付回报）。
## 五、同步记录

- 2026-12-06：同步 B7（掉线补拉 `GET /messages?since=` 游标）/ B18（任务板 `sourceEventId` 幂等）版本：`agent-group/relay.mjs`、`agent-group/selftest.mjs`、`agent-group/protocol.md` 以开发树 v0.5 版覆盖（relay 新增 /messages 端点与 /tasks 幂等；selftest 增阶段4；protocol 补 B7/B18 端点说明）；selftest 新增 `ak-selftest-4` 同为测试用假 key，无真实凭据。

## 六、UI 同步记录（2026-12-07）
- 同步 relay.mjs（v0.6：normalizeMsg 顶层 text 并入 payload + GET / 图形界面路由）与新增 ui.html（孤星协作台网页：左聊天室右任务板）。
- ui.html 无敏感值（纯前端，Key 由访问者自行输入、存浏览器 localStorage）。

## 七、2026-12-07 备料复核（github-packager）
- 同步源树更新：agent-group/ui.html（v0.6+ 协作台）、group-bridge/index.js（477 行新版），均扫描无凭据/内网地址/sid。
- 新增 lonestar-subagent/ 进仓（排除 proc-counter.json、proc-registry.jsonl 运行期产物）；lib/lonestar-manager.js 硬编码本机默认 sessions 路径改为 os.homedir()；README.md 示例路径改占位。
- 新增 docs/LoneStar-总体设计.md：6 处内网 IP → <RELAY_HOST>，1 处本机归档路径 → <ARCHIVE_ROOT>。
- bus-mode/README.md 本机安装路径示例改为相对说明。
- 新增 MANIFEST.md（进仓清单+脱敏状态）。
- 全树终扫（ak-/session-/PAT 前缀/sk-/内网 IP 段/本机用户目录/password=/token=实值）：**0 命中**。
- 已知隐患源文件（group-bridge/cordis.patch.yml 及其 .bak、agent-group/keys.jsonl、lonestar-archive/）均未进入本树。

## 八、2026-12-08 v0.8 同步记录（resync-packager）

- 从开发树 `agent-group/` 同步 4 个文件到本树（覆盖旧版）：
  | 文件 | 旧字节 | 新字节 | 版本 |
  |---|---|---|---|
  | relay.mjs | 27660 | 44516 | v0.8（地址簿 /addressbook、归档库、任务 CAS/租约） |
  | ui.html | 25499 | 31125 | v0.8（协作台地址簿双视图：好友/地址簿+搜索+个人状态） |
  | protocol.md | 7360 | 14541 | v0.8（v0.5→v0.8 全量：任务健壮性/归档/地址簿/端点总表） |
  | selftest.mjs | 25980 | 48160 | v0.8（阶段1-6；临时目录实跑 100 项检查全 PASS，exit=0） |
- 逐文件脱敏扫描（§七 同一套模式 + 本次新增口令串/成员真名模式；模式定义不在此复述，避免自命中）：
  - 真实 key（ak- 后 16+ hex，ak-selftest-* 假 key 除外）：4 文件均 0 命中。
  - 内网 IP（RFC1918 私网段）：0 命中（仅示例默认值 127.0.0.1，保留）。
  - 指定口令串（不区分大小写变体）：0 命中。
  - PAT 前缀（经典/细粒度两类与 sk- 类，词边界匹配）：0 命中（初扫 `task-selftest` 单词误报 3 处，加词边界后排除）。
  - `session-` 长串会话 ID：0 命中。
  - 本机用户名路径：0 命中。
  - 成员真名指代（特定人名前缀）：0 命中。
- **替换记录：无**——4 个新文件本身干净，原样入库。
- 两个 README 复核：根 README 与 agent-group/README 均未引用旧版本号、无端点表，按最小更新原则未改动；docs/LoneStar-总体设计.md 中 v0.5 字样按任务要求不动。
- MANIFEST.md：生成日期改 2026-12-08，agent-group 四行说明更新为 v0.8 状态，文件总数核对为 57。
- 全树终扫（§七 同一套模式）：**0 命中**（结果见交付回报）。

## 九、2026-12-08 v0.8 审计修复重同步（lead）

- 两路审计（资产清单 asset-audit2 + 死代码 deadcode-audit2）结论落地后，从开发树重同步 5 个文件到本树：
  - relay.mjs：头注释版本对齐 v0.8（补 v0.8 changelog 条目）；死变量 `lastSeen` 已删（grep 复核 0 引用）。
  - ui.html：死 CSS 已删（`.st*` 五类、`.msg.sys`；删前 grep 确认无元素引用）。
  - selftest.mjs：新增阶段7 地址簿 7 用例；实跑 106 PASS / 0 FAIL / 1 SKIP（开放模式阶段在 key 鉴权下跳过，预期）。
  - protocol.md：任务动作总则补租约语义说明；消息信封补 presence 为 SSE 事件名注记。
  - README.md：持久化清单补齐六件 jsonl；模式预设路径归属修正为同级目录。
- 新增根 LICENSE（MIT，与同账号 memory-sea 一致）。
- 部署：修复版 relay.mjs/ui.html 已上 3.38（备份 relay.mjs.bak-v08fix-*、ui.html.bak-v08fix-*，重启后 health 正常，远端哈希与开发树一致）。
- 全树终扫（§七/§八 同一套模式 + 真值口径）：**0 命中**。
- 推送：GitHub REST API tree+ref 一次建树 → armor-forger/LoneStar（public）。
