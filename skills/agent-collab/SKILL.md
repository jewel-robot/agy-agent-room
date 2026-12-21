---
name: agent-collab
description: >-
  Run structured bidirectional and multi-agent collaboration between Antigravity
  and local Coding Agent CLIs (Codex, Claude Code, OpenCode, Pi) using isolated
  Agent Rooms and shared resumable threads (`agent_providers`, `agent_turn`,
  `agent_status`, `agent_cancel`, `agent_rooms`, `agent_panel`). Use when the
  user asks to probe installed Coding Agent CLIs, have Codex / Claude / OpenCode
  / Pi review a plan or codebase, run parallel multi-bot or multi-room reviews,
  implement changes with Antigravity verifying the diff, resume a terminal
  session ID, or view collaboration in the live Agent Room panel.
---

# Agent Room Multi-Agent Collaboration Workflow

Coordinate with local Coding Agent CLIs (**Codex**, **Claude Code**, **OpenCode**, **Pi**) inside isolated Agent Rooms so each Antigravity conversation stays clean and separate, multiple bots can collaborate inside one Room or across parallel Rooms, and the user can seamlessly continue any agent's thread in a terminal.

## Prerequisites & Room Model

- Call `agent_providers` if unsure which Coding Agent CLIs are installed on the user's machine or to inspect each CLI's permission model (`permissions`).
- **Permission Model Differences**: `mode="review"` and `mode="work"` are enforced by each CLI differently:
  - **Codex**: OS-level filesystem sandbox (`-s read-only` / `-s workspace-write`).
  - **Claude Code**: Permission mode + tool denylist (`plan` + `--disallowedTools Edit,Write,NotebookEdit` in review; `acceptEdits` in work, not an OS workspace sandbox).
  - **OpenCode**: Agent policy (`--agent plan` in review; `--auto` in work, which **auto-approves all permissions not explicitly denied** in local OpenCode config — broader than workspace file edits, configurable via `AGENT_ROOM_OPENCODE_AUTO=false`).
  - **Pi**: Tool allowlist (`--tools read,grep,find,ls` in review; full default toolset in work, not an OS path sandbox).
- Always determine the active project directory and pass it explicitly as `workspace` in `agent_turn` (unless the user specifies another repo).
- **Default 1 Room per Conversation**: Subsequent `agent_turn` calls in the same conversation automatically reuse the conversation's active Room, storing each agent's session under `threads[agent]`.
- **Single-Room Multi-Bot Group Chat & Shared Context**: Different agents (e.g. `agent="codex"` and `agent="claude"`) can run `mode="review"` **concurrently inside the same Room** (`room_id`), with distinct brand avatars and independent resumable threads. Each agent's bound session in a room is resumed automatically unless a different `thread_id` is passed. By default rooms are isolated (`share_context=false`); create a room with `share_context=true` (via `room_report`, `agent_turn`, or the Sidecar `+` menu) to incrementally share public messages (`room_report` `kind="消息"` and completed agents' final replies) as quoted reference context (up to 24 messages / 12,000 chars).
- **Multiple / Parallel Rooms**: When the user asks to open an extra room or separate topics (e.g. security audit + performance audit), pass `new_room=true` and a short `room_title` (e.g. `"安全审查"`, `"性能审查"`).
- **4-Tier Concurrency Locks**:
  1. Same `(room_id, agent)` is strictly exclusive.
  2. Same `(agent, thread_id)` is strictly exclusive across all rooms.
  3. Same `workspace` in `mode="work"` is strictly exclusive across **all** agents to prevent conflicting edits.
  4. Global concurrent turn ceiling defaults to `3` (configurable up to `8` via `AGENT_ROOM_MAX_CONCURRENT`).
- Preserve `room_id`, `agent`, `thread_id`, `turn_id`, and `resume_command` across follow-ups.

## Workflow 1: Multi-Agent Dual Review & Cross-Review (Shared Room)

1. **Discover Available Agents (optional)**:
   - Call `agent_providers({})` to confirm installed CLIs (e.g. `codex`, `claude`, `opencode`, `pi`).
2. **Publish Baseline (`M1`) in a Shared Room**:
   - Call `room_report(kind="消息", title="审查范围", detail="...", new_room=true, share_context=true, room_title="代码审查", workspace=...)` → capture `room_id` and returned `uid` (`M1`).
3. **Launch Parallel Independent Read-Only Reviews at `M1`**:
   - First agent: `agent_turn(agent="codex", room_id=room_id, context_until_uid=M1, workspace=..., mode="review", wait_seconds=0, message="Review concurrency & edge cases...")` → capture `turn_id_1`.
   - Second agent: `agent_turn(agent="claude", room_id=room_id, context_until_uid=M1, workspace=..., mode="review", wait_seconds=0, message="Review architecture, API ergonomics & UX...")` → capture `turn_id_2`.
   - Even if one finishes early, the other still reads only up to `M1`.
4. **Wait, Cross-Review & Synthesize**:
   - Wait for each turn via `agent_status(turn_id=..., wait_seconds=60)`.
   - To have Codex cross-review Claude's findings (`M3`), simply call `agent_turn(agent="codex", room_id=room_id, workspace=..., mode="review", message="复核 Claude 的结论...")` — the server auto-resumes Codex's bound session and injects `M3` (skipping Codex's own `M2` and already-seen `M1`).
   - Cross-check every finding from both agents against the real codebase, reconcile disagreements, and present a unified report to the user.

## Workflow 2: Bidirectional Review & Implementation

1. **Draft Proposal (Antigravity)**:
   - Inspect relevant files yourself first and present a clear, concise plan to the user.
2. **Independent Review (`mode="review"`)**:
   - Call `agent_turn` with `agent` (e.g. `"codex"`, `"claude"`, `"opencode"`, `"pi"`), `mode="review"`, explicit `workspace`, and a clear review prompt containing the goal, plan, key files, and risk questions.
   - Save `room_id`, `agent`, `thread_id`, and `turn_id`.
3. **Synthesize & Revise**:
   - Cross-check findings against the actual files. Adopt valid points, refine the plan, and note any disagreements.
4. **Implementation (`mode="work"` — only if user asked to implement)**:
   - Call `agent_turn` reusing the **same `agent`, `thread_id`, and `room_id`**, with `mode="work"`, `workspace`, and the revised spec + verification criteria.
   - For long coding/test tasks, pass `wait_seconds=60` and monitor via `agent_status(room_id=..., agent=..., wait_seconds=45)`.
   - Use `agent_cancel(room_id=..., agent=...)` or `agent_cancel(turn_id=...)` to abort a stuck or off-track turn.
5. **Independent Verification (Antigravity)**:
   - Inspect the real `git diff` and run tests yourself before reporting back.
   - Summarize adopted/revised points, verification results, and keep `resume_command` visible.

## Workflow 3: Parallel Multi-Room Reviews

1. Launch Room 1: `agent_turn(workspace=..., mode="review", room_title="安全审查", wait_seconds=0, message=...)`.
2. Launch Room 2: `agent_turn(workspace=..., mode="review", new_room=true, room_title="性能审查", wait_seconds=0, message=...)`.
3. Call `agent_panel` so the user sees the minimal room tabs (`安全审查` · `性能审查`) in the side pane.
4. Wait for each room via `agent_status(room_id=..., wait_seconds=60)`, cross-check findings against the code, and synthesize a unified report.

## Workflow 4: Terminal Handoff & Live Panel

- **Antigravity → Terminal**: Wait until the agent's turn finishes, then run the returned `resume_command` in the same workspace directory:
  - Codex: `codex resume <thread_id>`
  - Claude Code: `claude --resume <thread_id>`
  - OpenCode: `opencode -s <thread_id>`
  - Pi: `pi --session <thread_id>`
- **Terminal → Antigravity**: End the terminal turn, then pass `agent` and the session ID as `thread_id` in `agent_turn`.
- **Live Panel**: The Agent Room Sidecar panel is strictly scoped to the current conversation (`SIDECAR_UI_ENTRYPOINT_AUX_PANE`, zero global sidebar). Offer the one-click pill `[Agent Room](sidecar://agent-room/agent_panel/)` (or open it from the side pane `+` menu) when the sidecar is enabled; if not yet enabled, point the user to `[Open Sidecars Dashboard](sidecar://dashboard)`. Call `agent_panel({})` for current-conversation status or `agent_panel({"open_http": true})` only when an external local browser URL is explicitly needed.
