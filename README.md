# Agent Room · Antigravity 多 Agent 协作插件

在 Antigravity 内与本地多种 Coding Agent CLI（**Codex / Claude Code / OpenCode / Pi**）进行单 Agent 或多 Bot 群聊式双向协作的标准插件包。后端纯 Python 3.8+ 标准库实现（零第三方依赖），面板采用 Antigravity 原生 Sidecar（`SIDECAR_UI_ENTRYPOINT_AUX_PANE`，严格按当前对话隔离、无全局侧边栏），支持同房间多 Bot 并行只读审查、跨 Agent 同目录写互斥锁、各自可续接终端会话与极简群组对话体验。

## 支持的本地 Coding Agent CLI

| Agent | 参数值 (`agent`) | 路径覆盖环境变量 | 只读模式 (`mode="review"`) 与约束层级 | 写模式 (`mode="work"`) 与授权范围 | 终端续接命令 |
| --- | --- | --- | --- | --- | --- |
| **Codex** | `codex` | `AGENT_ROOM_CODEX_PATH` | `-a never -s read-only`（**文件系统沙箱**：OS 级只读沙箱） | `-a never -s workspace-write`（**工作区级文件系统沙箱**，无交互审批） | `codex resume <thread_id>` |
| **Claude Code** | `claude` | `AGENT_ROOM_CLAUDE_PATH` | `--permission-mode plan --disallowedTools Edit,Write,NotebookEdit`（**权限模式 + 工具黑名单**，非 OS 沙箱） | `--permission-mode acceptEdits`（**自动批准文件编辑**，其余命令遵循本机 Claude 权限策略，无插件层工作区 OS 沙箱） | `claude --resume <thread_id>` |
| **OpenCode** | `opencode` | `AGENT_ROOM_OPENCODE_PATH` | `--agent plan`（**Agent 策略约束**，非 OS 沙箱，受本机 `opencode.json` 影响） | 默认 `--auto`（**宽泛自动批准**：自动批准所有未被显式拒绝的权限，范围大于仅修改工作区文件；可设 `AGENT_ROOM_OPENCODE_AUTO=false` 关闭） | `opencode -s <thread_id>` |
| **Pi** | `pi` | `AGENT_ROOM_PI_PATH` | `--tools read,grep,find,ls`（**工具白名单限制**：仅暴露只读工具，非 OS 路径沙箱） | 默认完整工具集（含编辑与 shell 执行，无插件层额外工作区 OS 沙箱） | `pi --session <thread_id>` |

> 可随时调用 `agent_providers` 工具实时探测本机已安装的 CLI、路径、版本以及各 CLI 的权限模型元数据（`permissions`）。

### 权限模型与安全边界说明

- **默认写开关**：插件包 [mcp_config.json](mcp_config.json) 默认设置 `AGENT_ROOM_ALLOW_EDITS="true"`（便于直接开展“审查 → 实施”闭环），同时由规则护栏默认走 `mode="review"`、仅在用户明确要求改动代码时进入 `mode="work"`。若希望在服务端强制禁止一切写模式，请在 [mcp_config.json](mcp_config.json) 中将 `AGENT_ROOM_ALLOW_EDITS` 设为 `"false"`（命令行独立启动 `server.py` 默认即为只读）。
- **区分三层约束机制**（不同 CLI 保证强度不同）：
  1. **文件系统沙箱**（Codex）：由 Codex CLI 在 OS 层限制读写路径（`read-only` / `workspace-write`）。
  2. **工具限制**（Pi / Claude Code）：通过只读工具白名单（Pi `--tools read,grep,find,ls`）或写工具黑名单（Claude `--disallowedTools Edit,Write,NotebookEdit`）约束可调用工具，但不等同于 OS 路径沙箱。
  3. **Agent 行为与权限策略**（OpenCode / Claude Code）：依赖 CLI 自身 Agent 角色或权限模式（如 OpenCode `--agent plan`、Claude `--permission-mode plan/acceptEdits`），会受用户本机 CLI 配置文件影响。
- **OpenCode `--auto` 特别提示**：在 `mode="work"` 下，OpenCode 默认附带 `--auto`（`Auto-approve permissions that are not explicitly denied`），即**自动批准所有未被 `opencode.json` 显式拒绝的权限**（包括命令执行与潜在的外部操作），授权范围明显大于“仅工作区写文件”。如需收紧，可在 `opencode.json` 配置显式拒绝策略，或在 [mcp_config.json](mcp_config.json) 中设置 `AGENT_ROOM_OPENCODE_AUTO="false"`。

## 核心特性

- **统一 Provider 注册表与流式归一化（`src/providers/`）**：
  - 所有 CLI 的流式 JSONL 事件实时归一化为统一事件流，工具调用自动归入 `Ran commands` / `Files & edits` / `Tool calls`；
  - 所有 prompt 统一通过 `stdin` 传入（避免长文本触发 `ARG_MAX` 或命令行泄漏），子进程自动注入二进制目录到 `PATH` 并支持整棵进程树清理。
- **对话隔离与会话续接**
  - Sidecar 使用宿主提供的 `window.sidecar.conversationId`。浏览器备用面板的访问令牌绑定到打开面板时的对话。
  - 宿主提供 `toolCall.id` 时，`PreToolUse` 通过 `overwrite` 写入一次性标识 `_agent_room_call_id`。服务端校验标识、工具名和参数，匹配成功后立即消费该记录。标识有效期为 30 秒，过期后需重新发起调用。宿主沿用原有审批流程。
  - 旧版调用按工具名和参数匹配。可选参数的顶层 `null` 与省略该项等效。多个对话的记录发生冲突时，服务端返回错误。查询或取消时可指定 `room_id` 或 `turn_id` 重试。
  - `room_report` 将消息写入当前对话的指定房间，省略 `room_id` 时使用活动房间。显式传入的 `workspace` 必须与目标房间的工作区一致。
  - 同一对话在同一工作区并发发起首次审查时共用默认房间。CLI 进程成功启动后，服务端激活房间并开始记录 `PostToolUse` 事件。
  - 新建房间使用 `new_room=true`，选择已有房间使用 `room_id`。同时指定两者时，`agent_turn` 和 `room_report` 都会返回参数错误。
  - 每个 Agent 自动续接房间内的当前 CLI 会话。通过 `thread_id` 可以导入终端会话或切回历史会话。服务端核对会话所属的对话、房间、Agent 和工作区，并恢复该会话的阅读位置。
- **共享上下文与并发控制**
  - 房间默认使用独立会话。创建房间时，可在 Sidecar 的 `+` 菜单中选择共享房间。通过 `room_report` 或 `agent_turn` 建房时，传入 `share_context=true` 即可启用共享。
  - 共享内容包括 `room_report` 发布的 `kind="消息"` 记录，以及 CLI 确认完成的最终答复。服务端按发布顺序补充新消息，跳过当前会话自己的回复。每轮最多补充 24 条消息、合计 12000 个字符，优先保留最新内容和明确引用的消息。引用内容作为背景资料，执行权限由本轮模式和 CLI 配置决定。
  - 并行独立审查时，将 `room_report` 返回的 `uid` 作为各轮共同的 `context_until_uid`。服务端保存会话和游标并发布答复后，`agent_status` 返回 `completed`。保存或发布失败时返回 `failed`，保留原游标。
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

### 2. 安装到 Antigravity 插件目录

**从 GitHub 安装：**
```bash
agy plugin install https://github.com/jewel-robot/agy-agent-room
```

**本地开发（软链接 / Junction）：**

Linux / macOS：
```bash
mkdir -p ~/.gemini/config/plugins
ln -s /path/to/antigravity-agent-room ~/.gemini/config/plugins/agent-room
```

Windows (PowerShell)：
```powershell
New-Item -ItemType Directory -Force "$env:USERPROFILE\.gemini\config\plugins" | Out-Null
New-Item -ItemType Junction -Path "$env:USERPROFILE\.gemini\config\plugins\agent-room" -Target "D:\path\to\antigravity-agent-room"
```

> **Windows 提示**：若系统只有 `python` 而无 `python3`，请将 [mcp_config.json](mcp_config.json) 和 [hooks.json](hooks.json) 中的 `python3` 改为 `python`（或 `python.exe` 绝对路径）。

## MCP 工具与环境变量

- **MCP 工具**：
  - `agent_providers`：实时探测本机可用 Coding Agent CLI、路径、版本与默认项。
  - `agent_turn`：支持 `agent`、`room_id`、`room_title`、`new_room`、`share_context`、`context_until_uid`、`mode`、`model`、`thread_id`、`wait_seconds`。
  - `agent_status` / `agent_cancel`：支持按 `turn_id`、`room_id` 与 `agent` 精确查询或中止。
  - `agent_rooms` 列出房间，`agent_panel` 打开面板，`room_report` 发布消息并返回 `uid`。
- **环境变量**（可在 [mcp_config.json](mcp_config.json) 的 `env` 中配置）：
  - `AGENT_ROOM_DEFAULT_AGENT`：指定默认 Agent（`codex` / `claude` / `opencode` / `pi`；未设置时自动按优先顺序选择第一个可用 CLI）。
  - `AGENT_ROOM_CODEX_PATH` / `AGENT_ROOM_CLAUDE_PATH` / `AGENT_ROOM_OPENCODE_PATH` / `AGENT_ROOM_PI_PATH`：覆盖对应 CLI 二进制路径。
  - `AGENT_ROOM_OPENCODE_STANDALONE`：设为 `"false"` 时让 OpenCode 复用后台 daemon 而非 `--standalone` 独立服务（默认 `"true"`）。
  - `AGENT_ROOM_OPENCODE_AUTO`：设为 `"false"` 时在 OpenCode `mode="work"` 下不再附带 `--auto`（默认 `"true"`；注意 `--auto` 会自动批准所有未被显式拒绝的权限）。
  - `AGENT_ROOM_ALLOW_EDITS`：插件默认配置为 `"true"`，设为 `"false"` 可在服务端强制全局只读（命令行独立启动默认只读，需传 `--allow-edits`）。
  - `AGENT_ROOM_ALLOWED_ROOTS`：以路径分隔符（Unix `:` / Windows `;`）限定允许访问的根目录白名单。
  - `AGENT_ROOM_MAX_CONCURRENT`：最大并行 Agent 轮次数（默认 `3`，上限 `8`）。
  - `AGENT_ROOM_TIMEOUT`：单轮默认超时秒数（默认 `600`，上限 `3600`）。
  - `AGENT_ROOM_HOOK_DISABLED`：设为 `"1"` 可关闭 `PreInvocation` / `PostToolUse` 钩子。

## 运行测试

```bash
python3 -m unittest discover -s tests -v
```

## License

[MIT](LICENSE)
