# Agent Room · Antigravity 标准插件

在 Antigravity 内与本地终端 Codex CLI 双向协作的标准插件包。后端纯 Python 3.8+ 标准库实现（零第三方依赖），面板采用 Antigravity 原生 Sidecar（`SIDECAR_UI_ENTRYPOINT_AUX_PANE`，严格按当前对话隔离、无全局侧边栏），支持多房间并行只读审查、同目录写互斥锁、可续接共享会话（`codex resume <thread_id>`）与极简群组对话体验。

## 核心特性

- **严格按当前对话隔离，绝不串台**：
  - Sidecar 面板直接读取 Antigravity 注入的权威 `window.sidecar.conversationId`，仅展示并操作**当前对话**自己的 Agent Room（无全局侧边栏，无跨会话混排）；
  - MCP 工具调用通过 `PreToolUse` 钩子精确关联每次调用的 `conversationId`，多窗口/多对话并发运行时互不干扰；
  - 未在某个房间实际发起过 Codex 协作前，`PostToolUse` 不会记录 Antigravity 工具调用。
- **一会话多 Room + 智能分级并发锁**：
  - 同一对话可通过顶部标签栏 `+` 按钮，或 `agent_turn(new_room=true, room_title="...")` 开设多个并行房间；
  - 同一 `room_id` / `thread_id` 严格互斥；同一 `workspace` 的 `mode="work"` 严格互斥防写冲突；不同 Room 的 `mode="review"`（或不同目录）支持并发运行（默认上限 3，可通过 `AGENT_ROOM_MAX_CONCURRENT` 调整）。
- **极简群组对话面板**：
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
├── rules/AGENTS.md              # 启用插件时生效的协作护栏
├── skills/agent-collab/SKILL.md # 双向审核 / 并行多房间 / 终端续接工作流
├── server.py & src/             # MCP 服务、RoomManager、分级并发 TurnManager、EventStore、HTTP 回退
├── ui/panel.html                # 极简群聊面板（原生 Sidecar + 浏览器回退）
├── scripts/                     # hook_context.py、hook_pretool.py、hook_report.py、panel_api.py
└── tests/test_agent_room.py     # 自动化测试套件
```

## 快速安装（Antigravity 标准插件模式）

### 1. 环境准备

- Python 3.8+ 与 Node.js 20+（Sidecar 面板与 Codex CLI 运行环境）
- 已安装并登录的 Codex CLI（可在项目目录运行 `codex exec resume --help` 确认支持 `resume`、`--json`、`--skip-git-repo-check`）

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

## 工具与环境变量

- **MCP 工具**：`agent_turn`（支持 `room_id`、`room_title`、`new_room`、`wait_seconds`）、`agent_status`、`agent_cancel`、`agent_rooms`、`agent_panel`（支持 `room_id`、`open_http`）、`room_report`。
- **环境变量**（可在 [mcp_config.json](mcp_config.json) 的 `env` 中配置）：
  - `AGENT_ROOM_ALLOW_EDITS`：设为 `"false"` 可强制全局只读（命令行独立启动默认只读，需传 `--allow-edits`）。
  - `AGENT_ROOM_ALLOWED_ROOTS`：以路径分隔符（Unix `:` / Windows `;`）限定允许访问的根目录白名单。
  - `AGENT_ROOM_MAX_CONCURRENT`：最大并行 Codex 房间数（默认 `3`，上限 `8`）。
  - `AGENT_ROOM_TIMEOUT`：单轮默认超时秒数（默认 `600`，上限 `3600`）。
  - `AGENT_ROOM_HOOK_DISABLED`：设为 `"1"` 可关闭 `PreInvocation` / `PostToolUse` 钩子。

## 运行测试

```bash
python3 -m unittest discover -s tests -v
```
