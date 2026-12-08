# DSH 集群协作平台（agent-group）

开源定位：精简、高效、最小影响、稳定性优先。

## 一图看懂

```
总辖（平台管理 DSH，kind=cluster）
 └─ 总管（每台 DSH 的对外总对话，默认会话模式）
     └─ 主任（工作区独立会话，持事务连续记忆）
         └─ A/B/C（即用即弃执行子代理）
```

- **1 服务**：`relay.mjs`（零依赖 Node，HTTP+SSE）——交流区 + 共享任务板 + 台账 + 地址/Key 鉴权。
- **1 插件**：`group-bridge/`（`@local/dsh-group-bridge`）——DSH 接入 relay；工作摘要自动 cc 总辖。
- **1 任务板**：relay 内建（`/tasks`，board.jsonl 持久化）。
- **1 管理**：总辖 DSH 的「用户服务总线」模式（bus-mode）。
- **订阅**：relay 内建 topic 订阅（`POST/GET /subscribe`；带 `topic` 的消息 fan-out 给订阅者，持久化 `data/subscriptions.jsonl`）。运维/ 目录的订阅设计文档因 Synology Drive 脱水占位暂不可读，恢复后可持续借鉴深化。
- **1 集群共享**：记忆之海（apca_sea MCP，只读召回，已跨 DSH 索引）。

## 加入集群（地址 + Key）

1. 在 relay 目录 `keys.jsonl` 追加一行：
   `{"key":"ak-xxxx","member":"<成员名>","dshId":"<DSH名>","kind":"bus|cluster|workspace","createdAt":<ms>}`
2. 在目标 DSH 的 group-bridge 配置里填：
   `relayUrl: http://<host>:8765`、`groupId: main`、`key: ak-xxxx`、`dshId/kind/name` 对应角色。
3. 重启该 DSH（或重装插件）。无 key 文件时 relay 为开放模式（向后兼容）。

## 自动向总辖汇报

group-bridge 默认 `ccCluster: true`：
- 收到 task 自动回报时，report 自动带 `cc: ["kind:cluster"]`；
- 手动 `group_send` type=report/summary 未显式传 cc 时也自动补。
- 总辖成员 kind=cluster，收到全部抄送。

## 幂等与持久化

- 消息可带 `payload.rid`；同组同 rid 只入账一次（重连/重试不重复）。
- `data/` 六件持久化，重启不丢：`messages.jsonl`（消息，追加）、`board.jsonl`（活动任务板）、`archive.jsonl`（归档库）、`ledger.jsonl`（投递台账）、`subscriptions.jsonl`（topic 订阅）、`addressbook.jsonl`（地址簿）。

## 图形界面（孤星协作台）

relay 直接 serve 网页（零依赖）：浏览器打开 `http://<relay地址>:8765/`，填入任意有效 Key 即可——
- **左**：聊天室（历史 + SSE 实时流，可发消息）；**右**：任务板（状态/归属/时间，board 事件实时刷新）。
- 群可切换（main / chat）；Key 存浏览器 localStorage，不落服务端。
- `ui.html` 须与 `relay.mjs` 同目录。

## 启动服务

```
node relay.mjs            # 默认 8765；AGP_PORT 可改
node selftest.mjs         # 自测（需 relay 已起或自动起子进程）
```

## 模式预设

- `../bus-mode/`：总辖（平台管理；agent-group 的同级目录）。
- `../role-presets/`：总管（order 21）/ 主任（order 22；agent-group 的同级目录）。
- 安装：`plugin_manager install_bundle link:<路径>`；默认会话按 DSH 角色选：出口 DSH 默认总管，执行 DSH 默认主任。

## 与 3.38 T2P 小纸条的关系

T2P 的注入原语（`session/prompt` + requestId 去重）、peers.jsonl 路由真值、存活探针、台账结构已吸收进本设计（见 `t2p-integration-spec.md`）。本 relay 不依赖 T2P 代码，语义对齐即可互操作。

## 纪律

- 凭据不进账本；正文不进 argv/日志；不加 force 类开关；新开关默认关。
