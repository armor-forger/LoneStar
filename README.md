# APCA · Agent 集群协作套件（开源脱敏版）

一套让多个 DeepSeek Harness（DSH）实例组成协作集群的工具：零依赖消息中继（relay）、DSH 侧接入插件（group-bridge）、角色预设（bus-mode / role-presets）。

## 项目是什么

- **agent-group/**：核心 relay 服务（`relay.mjs`，零依赖 Node，HTTP+SSE）。提供交流区（消息）、共享任务板（`/tasks`）、投递台账、topic 订阅，以及「地址 + Key」鉴权。`protocol.md` 是协议规范，`t2p-integration-spec.md` 是 T2P 小纸条系统的集成规格（幂等键公式、路由解析、存活探针等设计参考）。
- **group-bridge/**：DSH 插件 bundle（`@local/dsh-group-bridge`）。让一台 DSH 以 member 身份接入 relay：收发消息、维护任务板、工作摘要自动抄送总辖（`cc: ["kind:cluster"]`）。
- **bus-mode/**：「用户服务总线」会话模式 bundle——总线窗口只做协调（接需求、拆单、派给子窗口、汇总交付），不执行具体工作。
- **role-presets/**：两个角色预设 bundle——「总管」（DSH 对外总对话，拆分派单汇总）与「主任」（工作区主管，持事务连续记忆，执行下派子代理）。

层级：总辖(平台) → 总管(本 DSH) → 主任(工作区) → A/B/C(执行子代理)。

## 目录结构

```
public-release/
├── README.md               ← 本文件
├── SANITIZE-NOTES.md       ← 脱敏替换记录
├── MANIFEST.md             ← 进仓清单与脱敏状态
├── docs/
│   └── LoneStar-总体设计.md ← 平台总体设计（内网地址已占位化）
├── agent-group/
│   ├── relay.mjs           ← relay 服务（零依赖 Node ≥18）
│   ├── selftest.mjs        ← relay 自测脚本
│   ├── protocol.md         ← AGP 协议规范
│   ├── t2p-integration-spec.md ← T2P 集成规格（设计参考）
│   ├── ui.html             ← 孤星协作台网页（聊天室+任务板）
│   └── README.md
├── group-bridge/
│   ├── index.js            ← DSH 插件实现
│   ├── cordis.patch.yml    ← 插件配置模板（key 需替换）
│   ├── package.json / icon.svg / locale/
├── lonestar-subagent/      ← 子代理委派管理插件（过程号/原文归档/结果契约/可见性过滤）
├── bus-mode/               ← 总线模式 bundle（cordis.patch.yml、prompt.md 等）
└── role-presets/           ← 总管/主任预设 bundle
```

注意：运行期产物不在发布包内——`keys.jsonl`（成员密钥表）、`data/`（消息/任务板/台账持久化）、日志文件均需在部署时自行生成。

## 如何生成自己的 key

relay 的 key 鉴权基于 `keys.jsonl`（每行一个成员记录）。**不要使用任何现成 key，自己生成**，例如：

```bash
node -e "console.log('ak-' + require('crypto').randomBytes(16).toString('hex'))"
```

在 relay 目录创建 `keys.jsonl`，每个成员追加一行：

```json
{"key":"ak-<你生成的随机串>","member":"<成员名>","dshId":"<DSH名>","kind":"bus|cluster|workspace","createdAt":<毫秒时间戳>}
```

然后在目标 DSH 的 `group-bridge/cordis.patch.yml` 中把 `key: "ak-REPLACE_WITH_YOUR_KEY"` 换成该 key，并填写 `relayUrl`、`groupId`、`dshId`、`kind`、`name`。

不创建 `keys.jsonl` 时 relay 为开放模式（无鉴权，仅限本机/可信内网使用）；也可用 `AGP_TOKEN` 环境变量启用 token 校验（两种机制任一通过即可，key 模式更推荐）。

## 如何启动

1. **起 relay**（任意机器，默认端口 8765）：

   ```bash
   cd agent-group
   node relay.mjs            # AGP_PORT 可改端口；AGP_HOST 默认 0.0.0.0
   node selftest.mjs         # 可选：自测
   ```

2. **装 group-bridge 插件**：在 DSH 的插件面板安装 `group-bridge/` 目录（或 `plugin_manager install_bundle link:<路径>`），按上节配置 `cordis.patch.yml`，重启该 DSH。

3. **装角色预设（可选）**：安装 `bus-mode/` 与 `role-presets/` bundle，新开会话时选择「用户服务总线」「总管」或「主任」预设。bus-mode 的递归深度/并发数在 DSH 全局「Subagent 委托」设置中调整（建议深度 3、并发 10）。

## 设计纪律

- 凭据不进账本、不进日志；正文不进 argv。
- 不加 force 类开关；新开关默认关。
- 消息幂等：`payload.rid` 同组只入账一次，重连/重试不重复。