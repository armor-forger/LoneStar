# MANIFEST — LoneStar 进仓清单与脱敏状态

> 推送源：本目录（`public-release/`）。生成日期：2026-12-08（v0.8 + 审计修复重同步）。
> 脱敏扫描模式：`ak-` 前缀 32hex、`session-` 长串、GitHub PAT 前缀、`sk-` 前缀、`password=`、内网 IP 段（RFC1918 私网段）、本机用户目录。
> **最终扫描结果：0 命中**（见 SANITIZE-NOTES.md §八/§九）。

## 一、应进仓清单（58 文件）

### 根目录
| 文件 | 说明 | 脱敏状态 |
|---|---|---|
| README.md | 仓库总览：组件说明、key 生成、启动方式 | ✅ 干净 |
| SANITIZE-NOTES.md | 脱敏替换记录 | ✅ 干净 |
| MANIFEST.md | 本文件 | ✅ 干净 |
| LICENSE | 根级许可：MIT（与同账号 memory-sea 一致） | ✅ 干净 |

### docs/ — 设计文档
| 文件 | 说明 | 脱敏状态 |
|---|---|---|
| LoneStar-总体设计.md | 平台总体设计（议会/relay/群桥/子代理/归档） | ✅ 已脱敏：6 处内网 IP → `<RELAY_HOST>`；1 处本机归档路径 → `<ARCHIVE_ROOT>` |

### agent-group/ — relay 服务 + 协作台
| 文件 | 说明 | 脱敏状态 |
|---|---|---|
| relay.mjs | 零依赖 relay（HTTP+SSE，key/token 鉴权） | ✅ 干净（v0.8 + 审计修复：头注释版本对齐 v0.8、死变量 lastSeen 已删） |
| selftest.mjs | relay 自测（ak-selftest-* 为测试假 key） | ✅ 干净（v0.8 + 阶段7 地址簿 7 用例；实跑 106 PASS / 0 FAIL / 1 SKIP 预期） |
| protocol.md | AGP 协议规范 | ✅ 干净（v0.8 + 租约语义说明 + presence 事件名注记） |
| t2p-integration-spec.md | T2P 集成规格 | ✅ 已脱敏（源文件含内网 IP 与用户名，发布版已替换为「远端主机」/`<user>`） |
| ui.html | 孤星协作台网页（聊天室+任务板+地址簿） | ✅ 干净（v0.8 + 死 CSS 已删；Key 由访问者自输、存 localStorage） |
| README.md | 组件说明 | ✅ 干净（持久化六件清单 + 模式预设路径归属已修正） |

### group-bridge/ — DSH 侧接入插件
| 文件 | 说明 | 脱敏状态 |
|---|---|---|
| index.js | 插件实现（收发/任务板/抄送） | ✅ 干净（2026-12-07 从源同步新版 477 行；扫描无凭据/内网地址） |
| cordis.patch.yml | 配置模板 | ✅ 占位：`key: "ak-REPLACE_WITH_YOUR_KEY"`、`relayUrl: http://127.0.0.1:8765`；**源文件中的真实 key 与 targetSessionId 未进入本树** |
| package.json / icon.svg / locale/en.json / locale/zh.json | 包元数据/图标/文案 | ✅ 干净 |

### lonestar-subagent/ — 子代理委派管理插件（本次新增）
| 文件 | 说明 | 脱敏状态 |
|---|---|---|
| lib/index.js、lib/lonestar-manager.js、lib/model-selection-settings.js | 插件实现（过程号/归档/契约/可见性） | ✅ 已脱敏：`lib/lonestar-manager.js` 硬编码默认 sessions 路径（含本机用户名）改为 `os.homedir()/.dsh/sessions` |
| src/*.ts（6 文件） | TypeScript 源 | ✅ 干净 |
| tests/unit-manager.mjs | 单测 | ✅ 干净 |
| README.md / README.zh.md / README.i18n.yaml | 文档 | ✅ 已脱敏：README.md 示例中真实本机路径 → `<ARCHIVE_ROOT>` / `<SESSIONS_ROOT>` 占位 |
| cordis.patch.yml | 有意 no-op 的 bundle patch 说明 | ✅ 干净 |
| package.json / LICENSE / locale/*.json（16 文件） | 元数据/许可/多语言 | ✅ 干净 |
| ❌ 排除 | `proc-counter.json`、`proc-registry.jsonl` | 运行期产物（含真实子会话 ID），不进仓 |

### bus-mode/ — 用户服务总线 bundle
| 文件 | 说明 | 脱敏状态 |
|---|---|---|
| cordis.patch.yml / package.json / prompt.md / README.md | 总线模式预设 | ✅ 干净（README 中本机安装路径示例已改为相对说明） |

### role-presets/ — 总管/主任预设 bundle
| 文件 | 说明 | 脱敏状态 |
|---|---|---|
| cordis.patch.yml / package.json / prompt-zhuren.md / prompt-zongguan.md / README.md | 角色预设 | ✅ 干净 |

## 二、明确不进仓的内容（已核查排除）

| 内容 | 原因 |
|---|---|
| `agent-group/keys.jsonl` | 含真实成员 key（ak-2e57…、ak-4daf…） |
| `agent-group/data/`（messages/board/ledger.jsonl） | 运行期真实数据 |
| `agent-group/relay.*.log`、`relay-sandbox.pid`、`tmp/` | 运行日志/临时产物 |
| `group-bridge/cordis.patch.yml`（源）及 `.bak-20261207-relay399` | 含真实 key + 真实 targetSessionId |
| `lonestar-archive/`（transcript.jsonl） | 真实子代理对话归档，禁止外发 |
| `docs/`（APCA 记忆之海系列） | 属 memory-sea 仓范围，非本仓 |
| `lonestar-subagent/proc-*.json(l)` | 运行期产物 |
| `agent-group/roadmap.md` | 内部路线图，引用未开源的 eval-ops 文档，暂不进仓 |
| 凭据文件（APCA-github仓库.txt、LoneStar-github.txt 等） | 永不进仓 |

## 三、推送方式（lead 执行）

- git CLI 本机不可用；走 **GitHub REST API**：tree+ref 一次建树（blobs → tree → commit → 更新 ref），单提交 v0.8 全量。
- PAT 由 lead 保管于本机凭据文件（位置不写入本仓），不经子代理、不打印。
- 目标：`armor-forger/LoneStar`（public；2026-12-06 已有 initial commit，本次为其上第二次提交）。根 LICENSE 为 MIT，与同账号 memory-sea 一致；仓内既有 `.gitignore` 保留复用。