# Agent Room 项目记忆与架构备忘（Project Memory）

> 本文件从原 `antigravity-codex-room` 开发会话迁移而来，沉淀了已验证的环境事实、Antigravity 平台约束、用户明确的审美偏好与踩坑修复记录。新会话开始前请先阅读本文件，避免重复踩坑或违背既有设计约束。

---

## 1. 环境与安装事实

- **项目目录**：`/home/jewel/github/antigravity-agent-room`（通过软链接 `~/.gemini/config/plugins/agent-room -> /home/jewel/github/antigravity-agent-room` 安装生效）。
- **持久化数据目录（`${PLUGIN_DATA}`）**：`~/.gemini/antigravity/plugin_data/agent-room/`（改名前的旧目录 `codex-room/` 已清理删除）。
- **本机运行时**：
  - OS：Linux
  - Python：**Python 3.8.10**（仅存在 `/usr/bin/python3`，PATH 中无 `python`；代码必须严格保持 **Python 3.8+ 语法兼容**，禁止未加 `from __future__ import annotations` 的 3.9+/3.10+ 运行时泛型或 `X | Y` 类型联合）。
  - Node.js：**v22.20.0**（通过 nvm 安装在 `~/.nvm/versions/node/v22.20.0/bin/node`）。
  - Codex CLI：`codex-cli 0.174.0`（位于 nvm bin 目录，shebang 为 `#!/usr/bin/env node`，因此在精简 GUI PATH 下启动子进程必须使用 `build_child_env()` 将二进制目录前置到 `PATH`）。
  - 运行时零第三方 Python / npm 依赖（仅依赖 Python 标准库 + Antigravity 内置 `sidecar_sdk`）。

---

## 2. 用户明确确立的审美与交互红线（务必严格遵守！）

1. **极简 Bot 群组对话风格（贴合 Antigravity 原生观感）**：
   - **不要**厚重顶栏、**不要**筛选 / 搜索 / 清空 / 成员下拉框等杂乱控件。
   - **不要**任何闪烁 / 呼吸圆点（无 `step-running-dot`、无 `@keyframes pulse`）。
   - **不要**对话编号、轮次编号分隔线（无 `turn-divider`）。
   - **不要**消息气泡框（无 `msg-bubble`）、**不要**名字旁边的模式/角色胶囊标签（无 `msg-tag`）。
   - **不要**原始 JSON 完成横幅（如 `本轮完成 · 122.0s — {"input_tokens":...}`）。
2. **排版与视觉细节**：
   - Antigravity 与外部 Agent 的正文文字样式**完全统一**：全宽无框排版、`13.5px`、柔和炭灰 `var(--fg-2)`；标题/加粗/说话人名称用 `var(--fg-1)`。
   - 文件链接为干净无底色的蓝色可点击链接（点击后调用 `window.sidecar.ui.toggleAuxPane({ tabType: 'fileView', uri })` 直接在 Antigravity 侧栏打开文件）。
   - 有序/无序列表数字与标题**左侧齐平**，不留多余左缩进（CSS Grid 渲染编号列）。
   - **同一连续轮次内只显示一次说话人头像和名字**（当同一 Agent 穿插中间说明与 `Worked for` 工具树时，不重复刷头像和名字）。
   - 工具调用全部使用**中性灰色**，采用 Antigravity 同款文案 `Worked for <dur>`（如 `Worked for 18s` / `Worked for 3m`），内部按 `Ran commands` / `Files & edits` / `Tool calls` 折叠展开圆角上下分栏终端框。
   - 空态居中单行展示（无多余换行的「里。」孤字、无双行强折）。
3. **严格单对话隔离，绝不要全局侧边栏**：
   - **禁止**添加 `global` 全局侧边栏入口，**禁止**在侧边栏放「历史房间 / 当前会话」或「查看历史房间」跨会话入口。
   - 顶部仅在当前对话有房间时展示极简单行标签栏：`[房间标签...] [+]`；标签顺序按 `(created_at, room_id)` **升序固定**（旧在左、新在右，交替发言时绝不左右跳动）。
   - 点 `+` 新建的空房间在真正发起一次 Agent 轮次之前（`started=False`），**不得**捕获无关的 Antigravity `PostToolUse` 工具调用。

---

## 3. Antigravity 平台关键机制与踩坑实录

1. **为什么面板必须用 Sidecar 而不是 MCP App？**
   - Antigravity 2.0 桌面端所有对话共享同一个 MCP Server 进程，且 MCP App 的 `ui/initialize` (`hostContext`) **不传递 `conversationId`**，从侧边栏 `+` 启动时会传入空参数 `{}`，多对话并发时必然串台（已实测复现 `scrubber_safety` 串入当前对话）。
   - **Antigravity 原生 Sidecar**（`sidecars/agent_panel/sidecar.json`，`SIDECAR_UI_ENTRYPOINT_AUX_PANE`）由宿主直接向 WebView 注入权威的 `window.sidecar.conversationId`、`window.sidecar.getWorkspaceUris()`、`window.sidecar.fetch()` 与 `window.sidecar.ui.toggleAuxPane()`，可做到 100% 严格按当前对话隔离、零额外 LLM Token 消耗。
   - Sidecar 主题变量名是 `--background` / `--card` / `--muted` / `--foreground` / `--secondary-foreground` / `--muted-foreground` / `--border` / `--primary`；**注意不要把自身 CSS 变量也命名为 `--border`**，否则会与宿主 `--border` 形成 CSS 循环引用（已统一重命名为 `--line`）。
   - 新添加的插件 Sidecar 需由用户在 `sidecar://dashboard` 或插件设置页开启一次后才会常驻运行；面板 HTML (`ui/panel.html`) 修改后关闭并重开侧栏标签页即可生效；Python 后端修改后需通过 `RefreshMcpServers`（`serverName: "agent-room_agent-room"`）重启 MCP 进程。
2. **Hooks 规范**：
   - `hooks.json` 必须位于插件根目录；`PreInvocation` 是扁平数组，`PreToolUse` / `PostToolUse` 是 `{matcher, hooks}` 分组数组。
   - 延迟加载的 MCP 工具在钩子中以 `toolCall.name == "call_mcp_tool"`、`args.ServerName` / `args.ToolName` / `args.Arguments` 形式出现，`PreToolUse` 与 `PostToolUse` 必须同时兼容直调和 `call_mcp_tool` 包装格式。
   - `scripts/hook_pretool.py` 在 `PreToolUse` 阶段记录对话归属、工具名和参数签名。宿主提供 `toolCall.id` 时，插件生成一次性标识，通过 `decision=allow` 和 `overwrite` 将 `_agent_room_call_id` 传给 MCP，后续权限检查由宿主执行。包装调用需完整保留原 `Arguments`，因为宿主仅合并顶层字段。旧版无标识调用和其他插件的调用保持空输出。参见 [Antigravity Hook 协议][agent-room-hooks]。
   - `PostToolUse`（`scripts/hook_report.py`）必须过滤自身工具调用、`update_focus` / `update_steps` 等内部 UI 工具以及自身 MCP schema 文件读取，并对命令、错误文本、标题、参数做全方位凭据脱敏。
3. **跨进程状态与文件安全**：
   - 所有数据目录使用 `0o700`、文件使用 `0o600`、`O_NOFOLLOW` / `lstat` 拒绝符号链接；写入统一使用临时文件 + `os.replace` 原子替换 + `fcntl.flock`（Windows 用 `msvcrt.locking`）跨进程锁。
   - Sidecar 与 MCP Server 间通过 `${PLUGIN_DATA}/live_state.json`（含 `pid` 存活校验与 `started_epoch_ms`）共享实时运行状态，通过 `${PLUGIN_DATA}/cancel_requests/<room_id>.cancel` 实现跨进程中止（<200ms 响应）。
   - `EventStore` 启动时逐行读取完整的 JSONL 记录。压缩时保留稳定的 `uid`，为公开消息预留最多 200 条记录，预留量上限为总容量的一半。首次公开时将消息移至序列末尾，按发布顺序交付。仅有 Hook 写入时也会触发压缩。
   - 面板通过 `after_rev`、`latest_rev`、`has_more` 和 `epoch` 按字节预算向前分页。前端使用 `decideSnapshotUpdate` 和 `viewSeq` 拦截过期轮询。
   - 创建房间时通过 `share_context` 选择共享范围，默认关闭。公开消息包括 `room_report` 发布的 `kind="消息"` 记录和成功轮次的最终答复。工具事件会清除候选答复，CLI 确认轮次完成后仅发布最后一条有效答复。
   - `rooms.json` 通过 `threads` 和 `last_seen_uid` 保存当前会话和游标。切换时将旧会话的 Agent 和游标写入本房间的 `thread_history`。切回时恢复原游标，校验截止点并跳过该会话自己的回复。保存会话和发布答复期间继续占用并发名额，发布失败时恢复原会话和游标。
   - `src/group_context.py` 每次最多补充 24 条消息、合计 12000 个字符。正文每行加 `> ` 前缀，引用块放在 `Current task:` 之前。
4. **子进程与 CLI 实测坑**：
   - Linux/容器下被 `SIGKILL` 的后代进程变成僵尸态（`'Z'`）后 `os.killpg(pgid, 0)` 仍会返回成功，必须检查 `/proc/<pid>/stat` 排除僵尸进程，避免退出清理白等。
   - `codex exec --json` 会在流重连时输出非致命 `{"type":"error","message":"Reconnecting... 1/5"}`。轮次成功需收到 `turn.completed` 和有效的最终答复，且 CLI 正常退出。`resume` 场景下 `-a never -s <sandbox>` 必须放在 `exec resume <thread_id>` **之前**才能正确覆盖沙箱模式。
   - 本机环境存在 `HTTP_PROXY=http://127.0.0.1:7897`，Python 3.8 `urllib` 测试请求本地 `127.0.0.1` 回环服务时需使用 `build_opener(ProxyHandler({}))` 绕过代理。
   - 终端沙箱内 `curl` 无法直连宿主 Language Server 端口（刷新 MCP 时需在单条命令上开启 `BypassSandbox: true` 并加 `--noproxy '*'`）。
   - `ui/panel.html` 严格禁止出现 `innerHTML` 与 `window.prompt`（甚至注释中都不要出现这两个字面量，以免触发自动化安全断言）。

---

## 4. 参考项目

- **[`yetone/magpie`](https://github.com/yetone/magpie)**：多 Coding Agent 统一网关与控制中心
  - 重点参考：`internal/agent/agents.go`（Agent 注册表）、`internal/gui/assets/icons/`（`-color` 品牌色与单色 SVG 图标规范）、`internal/gui/client_icons_test.go`（图标覆盖测试守卫）。

[agent-room-hooks]: https://antigravity.google/docs/hooks#pretooluse
