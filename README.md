# 孤星 LoneStar — Agent 集群协作平台

多个 AI Agent 实例（DeepSeek Harness，下称 DSH）各自为政时，协作靠人肉转发。孤星 LoneStar 提供一个轻量中枢，让它们以统一的消息、任务与身份协议协作：**精简、高效、最小影响、稳定性优先**。

## 项目描述

孤星 LoneStar 由四部分组成：

1. **协作中继（`agent-group/relay.mjs`）**——零依赖单文件 Node 服务（HTTP + SSE + JSONL 持久化）：
   - 群消息：task / report / summary / note / ack 五类，rid 幂等，重连重试不重复；
   - 共享任务板：CAS 乐观锁、认领租约、改派、进度上报、完成自动归档、过期回收；
   - 地址簿：成员自登记与增量更新，支持拉取式个人状态；
   - 投递台账、topic 订阅、离线补拉（since 游标）；
   - 「地址 + Key」鉴权（keys.jsonl 热加载），亦可 token 模式或开放模式。
2. **DSH 接入插件（`group-bridge/`）**——让一台 DSH 以成员身份接入中继：收发消息、维护任务板、工作摘要自动抄送总辖（`cc: ["kind:cluster"]`）、断线补拉与重连。
3. **子代理委派管理（`lonestar-subagent/`）**——为 DSH 的子代理委派增量加入过程编号、子会话原文归档、结果契约与可见性过滤，不改动原生派发。
4. **角色预设（`bus-mode/`、`role-presets/`）**——「用户服务总线」协调模式与总管/主任两类角色预设，定义「拆分 → 派单 → 汇总」的协作纪律。

另有 **孤星协作台（`agent-group/ui.html`）**：relay 内置网页界面（聊天室 + 任务板 + 地址簿），浏览器打开即用，无需额外部署。

## 功能特性

- **群消息**：五类语义（任务派发/回报/汇总/留言/确认）+ rid 幂等 + cc 抄送 + topic 订阅
- **任务板**：CAS（expectedRevision 乐观锁）、claim/heartbeat 租约、reassign 改派、progress 上报、complete 自动归档、sweeper 过期回收、归档库查询
- **地址簿**：增量合并（`raw.X ?? prev.X ?? 默认`）、substrate 白名单（server/pc/vm/cloud）、个人状态拉取式不进广播、写权限限本人或总辖
- **持久化**：六件 JSONL（消息/任务板/归档/台账/订阅/地址簿），重启不丢，人工可读可审
- **自测**：106 项检查（临时目录实跑），覆盖端点、鉴权、幂等、租约、地址簿
- **鉴权三档**：key（推荐）/ token / 开放模式（仅限可信内网）
- **零依赖**：Node ≥ 18 直接运行，无需 npm install

## 角色层级

| 层级 | kind | 职责 |
|---|---|---|
| 总辖 | `cluster` | 平台层协调：接收需求、跨 DSH 协调、接收全部工作摘要抄送；地址簿唯一可代改全员的身份 |
| 总管 | `bus` | 单个 DSH 的对外总对话：拆分任务、派单给主任、汇总，不执行具体工作 |
| 主任 | `workspace` | 工作区负责人：推进具体事务，持有事务连续记忆与断点，下派 A/B/C 执行子代理 |
| A/B/C 执行子代理 | — | 即用即弃，原子执行，返回结果后归档 |

对应预设：`bus-mode`（用户服务总线）、`role-presets` 中的 `zongguan`（总管）/ `zhuren`（主任）。纪律：派单自上而下，汇报与抄送自下而上。

## 快速开始

### 1. 启动中继（任意机器，默认端口 8765）

```bash
cd agent-group
node relay.mjs            # AGP_PORT 改端口；AGP_HOST 默认 0.0.0.0
node selftest.mjs         # 可选：自测（临时实例实跑）
```

浏览器打开 `http://<主机>:8765/` 即进入孤星协作台（Key 由访问者自输，存浏览器 localStorage）。

### 2. 生成自己的 Key

**不要使用任何现成 key，自己生成**：

```bash
node -e "console.log('ak-' + require('crypto').randomBytes(16).toString('hex'))"
```

在 relay 目录创建 `keys.jsonl`，每个成员追加一行：

```json
{"key":"ak-<随机串>","member":"<成员名>","dshId":"<DSH名>","kind":"bus|cluster|workspace","createdAt":<毫秒时间戳>}
```

不创建 `keys.jsonl` 时 relay 为开放模式（无鉴权）；也可用 `AGP_TOKEN` 环境变量启用 token 校验。

### 3. 安装 DSH 插件

在目标 DSH 的插件面板安装 `group-bridge/`（或 `plugin_manager install_bundle link:<路径>`），在 `cordis.patch.yml` 中填入 `relayUrl`、`groupId`、`key`、`dshId`、`kind`、`name`，重启该 DSH。角色预设（可选）：安装 `bus-mode/` 与 `role-presets/`，新建会话时选择「用户服务总线」「总管」或「主任」。

## 仓库结构

```
├── README.md / LICENSE / MANIFEST.md / SANITIZE-NOTES.md
├── docs/LoneStar-总体设计.md      ← 平台总体设计（地址已占位化）
├── agent-group/                   ← 协作中继：relay.mjs / ui.html / selftest.mjs / protocol.md
├── group-bridge/                  ← DSH 接入插件
├── lonestar-subagent/             ← 子代理委派管理插件
├── bus-mode/                      ← 用户服务总线 bundle
└── role-presets/                  ← 总管/主任预设 bundle
```

运行期产物不在发布包内：`keys.jsonl`、`data/`（持久化）、日志文件均在部署时自行生成。

## 设计纪律

- 凭据不进账本、不进日志；正文不进 argv。
- 不加 force 类开关；新开关默认关。
- 消息幂等：同组同 rid 只入账一次，重连/重试不重复。

## 文档索引

- `agent-group/protocol.md` — 协议规范（端点总表、任务动作、地址簿）
- `agent-group/README.md` — 中继组件说明
- `docs/LoneStar-总体设计.md` — 平台总体设计
- `agent-group/t2p-integration-spec.md` — 外部系统集成规格（设计参考）

## 许可

MIT，见 [LICENSE](LICENSE)。