---
name: agent-collab
description: >-
  Run structured bidirectional collaboration between Antigravity and the local
  Codex CLI using isolated Agent Rooms and shared resumable threads
  (`agent_turn`, `agent_status`, `agent_cancel`, `agent_rooms`, `agent_panel`).
  Use when the user asks to have Codex review a plan or codebase, run parallel
  review rooms, implement changes with Antigravity verifying the diff, resume a
  terminal Codex session UUID, or view collaboration in the live Agent Room
  panel.
---

# Agent Room Collaboration Workflow

Coordinate with the local Codex CLI in isolated Agent Rooms so each Antigravity
conversation stays clean and separate, multiple parallel review rooms are
supported when needed, and the user can seamlessly continue any room in a
terminal with `codex resume <thread_id>`.

## Prerequisites & Room Model

- Always determine the active project directory and pass it explicitly as
  `workspace` in `agent_turn` (unless the user specifies another repo).
- **Default 1 Room per Conversation**: Subsequent `agent_turn` calls in the same
  conversation automatically reuse the conversation's active Room.
- **Multiple / Parallel Rooms**: When the user asks to open an extra room or run
  parallel reviews (e.g. security review + performance review simultaneously),
  pass `new_room=true` and a short `room_title` (e.g. `"安全审查"`, `"性能审查"`).
  - Multiple `mode="review"` rooms can run in parallel (up to 3 concurrent).
  - `mode="work"` turns in the same workspace are mutually exclusive to prevent
    conflicting edits.
- Preserve `room_id`, `thread_id`, and `turn_id` across follow-ups.

## Workflow 1: Bidirectional Review & Implementation

1. **Draft Proposal (Antigravity)**:
   - Inspect relevant files yourself first and present a clear, concise plan to
     the user.
2. **Independent Review (Codex `review` mode)**:
   - Call `agent_turn` with `mode="review"`, explicit `workspace`, and a clear
     review prompt containing the user's goal, your plan, key files, and risk
     questions.
   - Save the returned `room_id`, `thread_id`, and `turn_id`.
3. **Synthesize & Revise**:
   - Cross-check Codex's findings against the actual files. Adopt valid points,
     refine the plan, and note any disagreements.
4. **Implementation (Codex `work` mode — only if user asked to implement)**:
   - Call `agent_turn` reusing the **same `thread_id` and `room_id`**, with
     `mode="work"`, `workspace`, and the revised spec + verification criteria.
   - For long coding/test tasks, pass `wait_seconds=60` and monitor via
     `agent_status(room_id=..., wait_seconds=45)`.
   - Use `agent_cancel(room_id=...)` to abort a stuck or off-track turn.
5. **Independent Verification (Antigravity)**:
   - Inspect the real `git diff` and run tests yourself before reporting back.
   - Summarize adopted/revised points, verification results, and keep
     `codex resume <thread_id>` visible.

## Workflow 2: Parallel Multi-Room Reviews

1. Launch Room 1: `agent_turn(workspace=..., mode="review", room_title="安全审查", wait_seconds=0, message=...)`.
2. Launch Room 2: `agent_turn(workspace=..., mode="review", new_room=true, room_title="性能审查", wait_seconds=0, message=...)`.
3. Call `agent_panel` so the user sees the minimal room tabs (`安全审查` · `性能审查`) in the side pane.
4. Wait for each room via `agent_status(room_id=..., wait_seconds=60)`, cross-check findings against the code, and synthesize a unified report.

## Workflow 3: Terminal Handoff & Live Panel

- **Antigravity → Terminal**: Wait until the room's turn finishes, then run
  `codex resume <thread_id>` in the same workspace directory.
- **Terminal → Antigravity**: End the terminal turn, pass the session UUID as
  `thread_id` in `agent_turn`.
- **Live Panel**: The Agent Room Sidecar panel is strictly scoped to the current
  conversation (`SIDECAR_UI_ENTRYPOINT_AUX_PANE`, zero global sidebar). Offer the
  one-click pill `[Agent Room](sidecar://agent-room/agent_panel/)` (or open it
  from the side pane `+` menu) when the sidecar is enabled; if not yet enabled,
  point the user to `[Open Sidecars Dashboard](sidecar://dashboard)`. Call
  `agent_panel({})` for current-conversation status or `agent_panel({"open_http": true})`
  only when an external local browser URL is explicitly needed.
