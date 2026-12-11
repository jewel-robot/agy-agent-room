# Agent Room · Antigravity 多 Agent 协作插件

在 Antigravity 内与本地多种 Coding Agent CLI（**Codex / Claude Code / OpenCode / Pi**）进行单 Agent 或多 Bot 群聊式双向协作的标准插件包。后端纯 Python 3.8+ 标准库实现（零第三方依赖），面板采用 Antigravity 原生 Sidecar（`SIDECAR_UI_ENTRYPOINT_AUX_PANE`，严格按当前对话隔离、无全局侧边栏），支持同房间多 Bot 并行只读审查、跨 Agent 同目录写互斥锁、各自可续接终端会话与极简群组对话体验。

## 支持的本地 Coding Agent CLI

| Agent | 参数值 (`agent`) | 路径覆盖环境变量 | 只读模式 (`mode="review"`) | 写模式 (`mode="work"`) | 终端续接命令 |
| --- | --- | --- | --- | --- | --- |
| **Codex** | `codex` | `AGENT_ROOM_CODEX_PATH` | `-s read-only` | `-s workspace-write` | `codex resume <thread_id>` |
| **Claude Code** | `claude` | `AGENT_ROOM_CLAUDE_PATH` | `--permission-mode plan --disallowedTools Edit,Write,NotebookEdit` | `--permission-mode acceptEdits` | `claude --resume <thread_id>` |
| **OpenCode** | `opencode` | `AGENT_ROOM_OPENCODE_PATH` | `--agent plan` | `--auto` | `opencode -s <thread_id>` |
| **Pi** | `pi` | `AGENT_ROOM_PI_PATH` | `--tools read,grep,find,ls` | 默认完整工具集 | `pi --session <thread_id>` |

> 可随时调用 `agent_providers` 工具实时探测本机已安装的 CLI、路径与版本。

## 核心特性

- **统一 Provider 注册表与流式归一化（`src/providers/`）**：
  - 所有 CLI 的流式 JSONL 事件实时归一化为统一事件流，工具调用自动归入 `Ran commands` / `Files & edits` / `Tool calls`；
  - 所有 prompt 统一通过 `stdin` 传入（避免长文本触发 `ARG_MAX` 或命令行泄漏），子进程自动注入二进制目录到 `PATH` 并支持整棵进程树清理。
- **严格按当前对话隔离，绝不串台**：
  - Sidecar 面板直接读取 Antigravity 注入的权威 `window.sidecar.conversationId`，仅展示并操作**当前对话**自己的 Agent Room（无全局侧边栏，无跨会话混排）；
  - MCP 工具调用通过 `PreToolUse` 钩子精确关联每次调用的 `conversationId`，多窗口/多对话并发运行时互不干扰；
  - 未在某个房间实际发起过 Agent 协作前，`PostToolUse` 不会记录 Antigravity 工具调用。
- **单房间多 Bot 群聊 + 四级并发锁**：
  - 同一房间 `rooms.json` 按 `threads[agent]` 保存各 Agent 独立会话，向后兼容旧 `thread_id`；
  - **Tier 1**：同一 `(room_id, agent)` 严格互斥（同一房间内 `codex` 与 `claude` 可并行 `review`）；
  - **Tier 2**：同一 `(agent, thread_id)` 全局互斥（防损坏外部 CLI 会话文件）；
  - **Tier 3**：同一 `workspace` 的 `mode="work"` **跨所有 Agent 全局互斥**（防止写冲突）；
  - **Tier 4**：全局并发上限 `AGENT_ROOM_MAX_CONCURRENT`（默认 `3`，上限 `8`）。
- **极简多 Bot 群组对话面板**：
  - 内置 Antigravity、Codex、Claude、OpenCode、Pi 品牌 24×24 SVG 图标（附自动化覆盖测试守卫）；
  - 无多余顶栏与繁杂控件，正文无框排版并支持完整安全 Markdown 与本地文件点击跳转；
  - 工具调用按 Antigravity 风格以中性灰折叠呈现（`Worked for xm` → `Ran commands` / `Files & edits` / `Tool calls` → 圆角终端输出框）；
  - 顶部极简单行标签栏按创建时间稳定排序（不左右跳动），附 `+` 直接新建当前对话的房间。

## 目录结构

```text
antigravity-agent-room/
├── plugin.json                  # 标准插件清单
├── mcp_config.json              # 插件 MCP 配置（使用 ${PLUGIN_ROOT} 与 ${PLUGIN_DATA}）
├── hooks.json                   # PreInvocation + PreToolUse（精确会话绑定）+ PostToolUse（脱敏捕获）
├── sidecars/agent_panel/        # Antigravity 原生 Sidecar 面板（仅 AUX_PANE，零额外 LLM token）
├── assets/logo.svg              # 插件图标
├── rules/AGENTS.md              # 启用插件时生效的多 Agent 协作护栏
├── skills/agent-collab/SKILL.md # 多 Bot 双审 / 双向实施 / 并行多房间 / 终端续接工作流
├── server.py & src/             # MCP 服务、Provider 注册表与适配器、RoomManager、四级并发 TurnManager、EventStore
│   └── providers/               # base.py, codex.py, claude.py, opencode.py, pi.py
├── ui/panel.html                # 极简多 Bot 群聊面板（原生 Sidecar + 浏览器回退）
├── scripts/                     # hook_context.py、hook_pretool.py、hook_report.py、panel_api.py
└── tests/test_agent_room.py     # 自动化测试套件
```

## 快速安装（Antigravity 标准插件模式）

### 1. 环境准备

- Python 3.8+ 与 Node.js 20+（Sidecar 面板与 CLI 运行环境）
- 至少安装并登录一个本地 Coding Agent CLI（`codex`、`claude`、`opencode` 或 `pi`）

### 2. 放入 Antigravity 插件目录

**Linux / macOS：**
```bash
mkdir -p ~/.gemini/config/plugins
ln -s /path/to/antigravity-agent-room ~/.gemini/config/plugins/agent-room
```

**Windows (PowerShell)：**
```powershell
New-Item -ItemType Directory -Force "$env:USERPROFILE\.gemini\config\plugins" | Out-Null
New-Item -ItemType Junction -Path "$env:USERPROFILE\.gemini\config\plugins\agent-room" -Target "D:\path\to\antigravity-agent-room"
```

> **Windows 提示**：若系统只有 `python` 而无 `python3`，请将 [mcp_config.json](mcp_config.json) 和 [hooks.json](hooks.json) 中的 `python3` 改为 `python`（或 `python.exe` 绝对路径）。

## MCP 工具与环境变量

- **MCP 工具**：
  - `agent_providers`：实时探测本机可用 Coding Agent CLI、路径、版本与默认项。
  - `agent_turn`：支持 `agent`、`room_id`、`room_title`、`new_room`、`mode`、`model`、`thread_id`、`wait_seconds`。
  - `agent_status` / `agent_cancel`：支持按 `turn_id`、`room_id` 与 `agent` 精确查询或中止。
  - `agent_rooms` / `agent_panel` / `room_report`。
- **环境变量**（可在 [mcp_config.json](mcp_config.json) 的 `env` 中配置）：
  - `AGENT_ROOM_DEFAULT_AGENT`：指定默认 Agent（`codex` / `claude` / `opencode` / `pi`；未设置时自动按优先顺序选择第一个可用 CLI）。
  - `AGENT_ROOM_CODEX_PATH` / `AGENT_ROOM_CLAUDE_PATH` / `AGENT_ROOM_OPENCODE_PATH` / `AGENT_ROOM_PI_PATH`：覆盖对应 CLI 二进制路径。
  - `AGENT_ROOM_OPENCODE_STANDALONE`：设为 `"false"` 时让 OpenCode 复用后台 daemon 而非 `--standalone` 独立服务（默认 `"true"`）。
  - `AGENT_ROOM_ALLOW_EDITS`：设为 `"false"` 可强制全局只读（命令行独立启动默认只读，需传 `--allow-edits`）。
  - `AGENT_ROOM_ALLOWED_ROOTS`：以路径分隔符（Unix `:` / Windows `;`）限定允许访问的根目录白名单。
  - `AGENT_ROOM_MAX_CONCURRENT`：最大并行 Agent 轮次数（默认 `3`，上限 `8`）。
  - `AGENT_ROOM_TIMEOUT`：单轮默认超时秒数（默认 `600`，上限 `3600`）。
  - `AGENT_ROOM_HOOK_DISABLED`：设为 `"1"` 可关闭 `PreInvocation` / `PostToolUse` 钩子。

## 运行测试

```bash
python3 -m unittest discover -s tests -v
```
