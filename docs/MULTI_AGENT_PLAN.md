# Agent Room 多 Agent 扩展架构与实施计划

> 目标：将 **Agent Room** 从单一 Codex CLI 协作插件演进为通用的本地多 Coding Agent 协作室，支持在同一 Antigravity 对话内与 **Codex / Claude Code / OpenCode / Pi**（及后续更多 CLI Agent）进行单 Agent 或多 Bot 群聊式协作，同时保持零第三方运行时依赖、严格按当前对话隔离的原生 Sidecar 面板，以及极简无噪点的视觉体验。
>
> 参考设计：[`yetone/magpie`](https://github.com/yetone/magpie)（Agent 注册表 `internal/agent/agents.go`、品牌 SVG 图标规范 `internal/gui/assets/icons/` 与图标覆盖测试守卫 `client_icons_test.go`）。

---

## 1. 现状盘点（已完成基线 `v0.3.0`）

当前项目（`/home/jewel/github/antigravity-agent-room`）已完成改名并具备可复用的核心基础设施：

| 模块 | 文件 | 状态 |
| --- | --- | --- |
| 插件清单 / MCP / Hooks | `plugin.json`、`mcp_config.json`、`hooks.json` | 已完成 `agent-room` 改名与 `PreInvocation` + `PreToolUse` + `PostToolUse` 钩子 |
| 原生 Sidecar 面板 | `sidecars/agent_panel/{sidecar.json,main.mjs,store.mjs}` | 仅 `SIDECAR_UI_ENTRYPOINT_AUX_PANE`（无全局侧边栏），强绑定 `window.sidecar.conversationId` |
| 事件与房间存储 | `src/events.py`、`src/rooms.py`、`scripts/panel_api.py` | 跨进程 `flock` 锁、私有目录 `0o700`/`0o600`、防符号链接、按 `created_at` 稳定排序、`started` 守卫 |
| 并发执行引擎 | `src/agent_runner.py` | 目前仍耦合 Codex CLI 参数与 JSONL 事件格式；进程树清理、超时看门狗、跨进程 `live_state.json` & `cancel_requests/` IPC 均已通用化 |
| 极简群聊前端 | `ui/panel.html` | 单文件无依赖纯 DOM 渲染；目前图标仅内置 `Antigravity` 与 `Codex`，底部状态条与空态仍硬编码 `Codex` |

---

## 2. 核心架构设计

### 2.1 Provider 注册表与统一适配器层（`src/providers/`）

借鉴 `yetone/magpie` 的 `internal/agent/agents.go` 声明式注册表，将 CLI 发现、命令构建、流式解析和终端续接命令解耦到独立模块：

```text
src/providers/
├── __init__.py      # AgentRegistry、自动探测、按 ID/别名解析适配器
├── base.py          # AgentMeta、AgentAdapter 抽象基类、UnifiedEvent 归一化模型
├── codex.py         # OpenAI Codex CLI 适配器（从 src/agent_runner.py 迁移）
├── claude.py        # Anthropic Claude Code CLI 适配器
├── opencode.py      # OpenCode CLI 适配器
└── pi.py            # Pi Coding Agent CLI 适配器
```

#### 统一元数据（`AgentMeta`）
每个适配器声明一份静态元数据（供后端验证、MCP 工具枚举、前端图标测试守卫共享）：
- `id`: 规范小写标识（`"codex"` | `"claude"` | `"opencode"` | `"pi"`）
- `display_name`: 面板显示名称（`"Codex"` | `"Claude"` | `"OpenCode"` | `"Pi"`）
- `aliases`: 允许的输入别名（如 `("claude-code", "cc")`、`("pi-coding-agent",)`）
- `binary_names`: 可执行文件名候选（跨 POSIX / Windows）
- `icon_id`: 对应前端图标注册表 ID（区分品牌彩色 `-color` 与主题自适应单色图标）
- `supports_resume`: 是否支持会话续接
- `supports_readonly`: 是否支持严格只读沙箱

#### 统一流式事件模型（`UnifiedEvent`）
不同 CLI 的 stdout JSONL 由各自适配器实时翻译为统一事件，上层 `TurnManager`、`EventStore`、`ui/panel.html` **零特判**：
- `thread_started(thread_id)`
- `tool_started(item_key, tool_kind, title, detail, meta)`
- `tool_updated(item_key, tool_kind, title, detail, meta)`
- `tool_completed(item_key, tool_kind, title, detail, status, meta)`
  - 统一 `meta.tool_kind` 映射到现有的三个中性灰折叠组：
    - `command_execution` → `Ran commands`
    - `file_change` → `Files & edits`
    - `mcp_tool_call` / `web_search` / `other` → `Tool calls`
- `message(text, is_final=True)`
- `warning(message)`（如 Codex `Reconnecting...` 非致命重试）
- `turn_completed(usage=None)`
- `turn_failed(error)`

---

### 2.2 首批 4 个 Agent CLI 协议适配明细

实施前需在目标机器上实际执行 `<cli> --help` 与一次短跑验证确认本机版本参数：

| Agent | 探测命令 / 环境变量 | 非交互流式命令模板 | 只读（`review`）安全边界 | 写模式（`work`） | 终端续接命令 |
| --- | --- | --- | --- | --- | --- |
| **Codex** | `codex` / `AGENT_ROOM_CODEX_PATH` | `codex -a never -s <sandbox> [-m <model>] exec [resume <id>] --json --skip-git-repo-check -` | `-s read-only` | `-s workspace-write` | `codex resume <thread_id>` |
| **Claude Code** | `claude` / `AGENT_ROOM_CLAUDE_PATH` | `claude -p --output-format stream-json --verbose [--model <model>] [--resume <id>]`（prompt 走 stdin） | `--permission-mode plan`（或限制 `--allowedTools` 仅读工具，禁止 `Edit`/`Write`/`Bash` 写操作） | `--permission-mode acceptEdits`（或显式授权配置） | `claude --resume <thread_id>` |
| **OpenCode** | `opencode` / `AGENT_ROOM_OPENCODE_PATH` | `opencode run --format json [-m <model>] [--session <id>]` | 传只读 agent/permission 约束（实施时核实本机版本 flags，并注意 `--format json` + `--session` 结束退出边界） | 默认写权限 | `opencode -s <thread_id>` |
| **Pi** | `pi` / `AGENT_ROOM_PI_PATH` | `pi --mode json [-p] [--model <model>] [--session <id>]` | 限制工具集为只读（`--tools read,grep,find,ls` 等，按本机 `pi --help` 确认） | 完整工具集 | `pi --session <thread_id>` |

> 关键要求：
> 1. 所有适配器共享 `build_child_env(binary_path)`（自动把 `nvm`/`volta`/`~/.local/bin` 所在目录前置进子进程 `PATH`）与整棵进程树清理（POSIX `start_new_session=True` + `/proc` 非僵尸检测 + `SIGTERM -> SIGKILL`；Windows `taskkill /F /T /PID`）。
> 2. 所有 prompt 优先经 `stdin` 传入而非拼在命令行参数中，避免长文本触发 `ARG_MAX` 或泄漏到 `ps`。

---

### 2.3 房间数据模型升级：支持单房间多 Bot 群聊

升级 `rooms.json` 中单房间元数据（完全向后兼容已有 `thread_id` 字段）：

```json
{
  "room_id": "rm-a1b2c3d4",
  "title": "antigravity-agent-room",
  "workspace": "/home/jewel/github/antigravity-agent-room",
  "conversation_id": "f9c49154-ba58-47e6-8b80-cd7f3f78a238",
  "default_agent": "codex",
  "thread_id": "01a25deb-...",
  "threads": {
    "codex": "01a25deb-...",
    "claude": "9f8e7d6c-..."
  },
  "started": true,
  "created_at": "...",
  "updated_at": "..."
}
```

- **向后兼容**：读取旧数据时若无 `threads` 但有 `thread_id`，自动视作 `{"codex": thread_id}`；写入时同时同步 `threads[agent]` 与最近一次的 `thread_id`。
- **群聊协作能力**：同一房间内可以先后或并行调用不同 Agent（例如让 `codex` 审并发安全，再在同一个 Room 里让 `claude` 审架构与 UX），面板中每条消息的 `actor` 写具体 Agent 显示名（`Codex` / `Claude` / `OpenCode` / `Pi`），`meta.agent` 写规范 ID（`codex` / `claude` / `opencode` / `pi`）。

---

### 2.4 分级并发锁升级（`src/agent_runner.py`）

将当前 `TurnManager._active_by_room` 从 `Dict[room_id, TurnRecord]` 升级为按 `(room_id, agent)` 索引：

1. **Tier 1**：同一 `(room_id, agent)` 严格互斥（不允许同一个 Agent 在同一房间重叠跑两轮）。
2. **Tier 2**：同一 `(agent, thread_id)` 严格互斥（防止损坏外部 CLI 会话文件）。
3. **Tier 3**：同一 `workspace` 下 `mode="work"` **跨所有 Agent 全局互斥**（防止 Codex 和 Claude 同时改同一个目录产生写冲突）。
4. **Tier 4**：全局并发上限 `max_concurrent`（默认 `3`，上限 `8`）。
- 同一房间里不同 Agent 的 `mode="review"` 支持并发（如在同一个房间里同时让 Codex + Claude 只读评审）。
- `live_state.json` 同步升级 `active_by_room[room_id]`（支持列表 `active_turns` + 向后兼容单个 `active_turn`），`cancel_requests/` 支持按 `room_id` 或 `(room_id, agent)` 精确中止。

---

### 2.5 MCP 工具与配置扩展（`src/server.py`）

- **`agent_turn`**：
  - 新增可选参数 `agent`: `"codex" | "claude" | "opencode" | "pi"`（不传时按顺序取：房间已有 `default_agent` → `AGENT_ROOM_DEFAULT_AGENT` → 本机探测到的第一个可用 Agent，优先 `codex`）。
  - 返回结果 `structuredContent` 增加 `agent`、`agent_display_name`、`resume_command` 字段。
- **`agent_providers`（新工具）**：
  - 实时探测并返回本机已安装/可用的 Agent 列表（`id`、`display_name`、`available`、`binary_path`、`version`、`default`），方便模型自动决定可调度哪些 Agent。
- **`agent_status` / `agent_cancel`**：
  - 新增可选 `agent` 过滤参数（配合 `room_id` / `turn_id` 精确查看或中止特定 Agent）。
- **环境变量**：
  - `AGENT_ROOM_DEFAULT_AGENT`（默认自动选择）
  - `AGENT_ROOM_<AGENT>_PATH`（覆盖指定 CLI 二进制路径，如 `AGENT_ROOM_CLAUDE_PATH`、`AGENT_ROOM_OPENCODE_PATH`、`AGENT_ROOM_PI_PATH`）

---

### 2.6 前端品牌图标与 UI 适配（`ui/panel.html`）

严格遵循已确立的极简无框 Bot 群聊美学，**不增加任何冗余按钮或顶栏**：

1. **品牌 SVG 图标注册表**（参考 `yetone/magpie` `internal/gui/assets/icons/` 命名与风格规范）：
   - 内联标准 24×24 SVG 图标映射 `AGENT_ICONS`：
     - `antigravity`：官方 Google Antigravity 彩色渐变图标（已就绪）
     - `codex`：官方 OpenAI Codex 云终端图标（已就绪）
     - `claude`：Anthropic / Claude 官方星芒品牌图标（`#D97757` 暖陶色）
     - `opencode`：OpenCode 品牌图标（主题自适应 `currentColor`）
     - `pi`：Pi 品牌图标（主题自适应 `currentColor`）
     - `default`：简洁终端兜底图标（未知/自定义 Agent）
   - 头像识别优先读 `rec.meta.agent`，回退按 `rec.actor` 匹配。
2. **文案去 Codex 硬编码**：
   - 空态标题改为 `Agent Room`（双圆叠加图标或动态显示当前房间/默认图标）；
   - 底部运行条改为 `<AgentName> 运行中 (18s) · ...`（同一房间多个 Agent 并行时显示 `Codex、Claude 运行中` 并支持点击中止）；
   - 连续消息折叠头（`isContinuation`）按 `(actor, turn)` 去重，天然支持多 Bot 交替发言。
3. **测试守卫（借鉴 Magpie `client_icons_test.go`）**：
   - 在 `tests/test_agent_room.py` 新增一致性测试：遍历 `src/providers/` 中所有已注册 `AgentMeta`，断言每个 Agent 的 `icon_id` 在 `ui/panel.html` 的图标注册表中均有定义且无缺失。

---

## 3. 分阶段实施路线

### Phase 1 — Provider 抽象与 Codex 迁移（零行为回归）
- 建立 `src/providers/{__init__.py,base.py,codex.py}`，将现有 Codex 逻辑无损迁入 `CodexAdapter`。
- 升级 `rooms.json` 支持 `threads` map、`agent_turn` 增加 `agent` 参数、新增 `agent_providers` 工具。
- 回归全部现有 27+ 单元测试，确保 Codex 体验 100% 不退化。

### Phase 2 — 接入 Claude Code / OpenCode / Pi 适配器
- 先探测本机已安装哪些 CLI，实测各 CLI 的 `--help` 与真实流式 JSON 样本（保存在测试 mock fixture 中）。
- 逐个实现 `claude.py`、`opencode.py`、`pi.py` 适配器（含只读沙箱参数、流式事件归一化、工具耗时统计、进程树清理、终端续接命令）。
- 为每个适配器补齐 Mock CLI 自动化测试（正常完成、工具 upsert、超时/取消清理、只读防写、续接 `resume`）。

### Phase 3 — 多 Bot 群聊并发锁与跨进程状态升级
- 将 `TurnManager` 活动表升级为 `(room_id, agent)`，支持同房间多 Agent 并行 `review` + 同目录 `work` 跨 Agent 互斥。
- 同步更新 `live_state.json`、`sidecars/agent_panel/store.mjs` 与 `scripts/panel_api.py`。

### Phase 4 — 前端多 Agent 品牌图标与 UI 精修
- 在 `ui/panel.html` 接入多 Agent 品牌 SVG 注册表、通用化空态与运行条。
- 加入 Magpie 风格的图标覆盖守卫测试。

### Phase 5 — 文档、技能与真机联调
- 更新 `rules/AGENTS.md`、`skills/agent-collab/SKILL.md`（补充多 Agent 评审工作流，如「Codex + Claude 双审」）与 `README.md`。
- 刷新在线 `agent-room_agent-room` MCP 服务，对本机已安装的每个 CLI 实跑一轮只读审查并在原生 Sidecar 面板验屏。

---

## 4. 新会话启动第一步建议

1. 运行 `python3 -m unittest discover -s tests -v` 确认改名后的基线测试全部通过。
2. 探测本机已安装的 Coding Agent CLI（`which codex claude opencode pi` 及各自 `--version` / `--help`）。
3. 确认是否将旧数据目录 `~/.gemini/antigravity/plugin_data/codex-room/` 中的历史记录迁移到 `~/.gemini/antigravity/plugin_data/agent-room/`。
4. 按 Phase 1 → Phase 5 推进实施。
