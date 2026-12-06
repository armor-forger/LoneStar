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
