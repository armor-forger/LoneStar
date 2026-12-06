# dsh-role-presets：总管 与 主任

本 bundle 提供两个 DSH agent 预设（基于 `@deepseek-ai/dsh-agent-preset`），结构参照 `../bus-mode`。

## 两个模式

| 预设 id | 名称 | order | 定位 |
|---|---|---|---|
| `zongguan` | 总管 | 21 | DSH 站点对外总对话：管理本 DSH 所有工作区（主任），只做拆分、派单、汇总；摘要经 `group_send` 抄送总辖（cc: kind:cluster），不直接对用户长篇对话。 |
| `zhuren` | 主任 | 22 | 工作区主管：推进单个具体事务，持有事务连续记忆与断点；具体执行全部下派 A/B/C 级即用即弃子代理，重要节点报总管。 |

层级：总辖(平台) → 总管(本DSH) → 主任(工作区) → A/B/C(执行)。

两者插件结构相同：persona + delegation 组（tool-subagent-control / tool-subagent spawn+fork / workflow-ptc / tool-workflow，isolate workflowEngine）+ tool-todo；总管额外挂 tool-ask-user。子代理优先本地模型（hana-flash），付费 API 需用户明确授权。

## 怎么装

1. 本目录即 bundle：`package.json` 的 `dsh.bundle.patch` 指向 `./cordis.patch.yml`。
2. 由 lead 统一通过 plugin 安装流程装载（本仓库不自行安装）。
3. 装好后在 GUI 新建会话时可选择预设「总管」或「主任」。

## 默认会话选哪个

- **日常入口选「总管」**：它是站点对外的总对话，负责拆单与派给各主任。
- 只有在需要推进某一个具体事务、且希望该窗口持有事务连续记忆时，才直接选「主任」。

## 文件

- `package.json` — bundle 清单（@local/dsh-role-presets 1.0.0）
- `cordis.patch.yml` — 一个 patch 文件 insert 两个 preset 行
- `prompt-zongguan.md` / `prompt-zhuren.md` — 两个角色的完整提示词，可单独复制使用
- `README.md` — 本文件