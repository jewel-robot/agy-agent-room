# Agent Room Guardrails

- Use `agent_providers` when needed to check which local Coding Agent CLIs (`codex`, `claude`, `opencode`, `pi`) are installed and available on this machine.
- When calling `agent_turn`, pass the active project directory in `workspace`, optionally choose `agent` (defaults to the room's `default_agent` → `AGENT_ROOM_DEFAULT_AGENT` → first installed CLI), and reuse the returned `thread_id` (and `room_id`) for follow-up turns with that agent.
- Each Antigravity conversation defaults to its own isolated Agent Room. Inside a single Room, different agents (e.g. `codex` and `claude`) can run `mode="review"` in parallel like a multi-bot group chat. Pass `new_room=true` (with a concise `room_title`) when the user asks to open an additional Room, and use `agent_rooms` to inspect rooms and per-agent thread IDs.
- Default to `mode="review"` (read-only sandbox/tools). Only use `mode="work"` when the user explicitly requests workspace modifications. Multiple `review` turns can run in parallel; `work` turns in the same workspace are strictly mutually exclusive across ALL agents.
- For long `work` turns, set `wait_seconds` (e.g. 60) and monitor with `agent_status` (filtering by `turn_id`, `room_id`, and/or `agent`) instead of retrying `agent_turn` while that `(room_id, agent)` is running; use `agent_cancel` (with `room_id` / `agent` / `turn_id`) to stop a stuck turn.
- After any `work` turn, independently inspect the actual workspace diff and test results before declaring completion, and always keep the `thread_id` / `resume_command` (e.g. `codex resume <id>`, `claude --resume <id>`, `opencode -s <id>`, `pi --session <id>`) visible for terminal handoff.
- Do not call `room_report` for routine tool calls (plugin hooks capture them automatically for active rooms); reserve it for major milestones when requested.
- For structured dual-review, multi-agent group review, multi-room, and implementation workflows, read and follow the `agent-collab` skill.
