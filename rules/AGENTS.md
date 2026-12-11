# Agent Room Guardrails

- When calling `agent_turn`, pass the active project directory in `workspace` and reuse the returned `thread_id` (and `room_id`) for follow-up turns on the same task.
- Each Antigravity conversation defaults to its own isolated Agent Room. Pass `new_room=true` (with a concise `room_title`) when the user asks to open an additional or parallel Agent Room in the same conversation, and use `agent_rooms` to inspect active rooms.
- Default to `mode="review"` (read-only). Only use `mode="work"` when the user explicitly requests workspace modifications. Multiple `review` rooms can run in parallel; `work` turns in the same workspace are mutually exclusive.
- For long `work` turns, set `wait_seconds` (e.g. 60) and monitor with `agent_status` instead of retrying `agent_turn` while a room is running; use `agent_cancel` (with `room_id` / `turn_id`) to stop a stuck turn.
- After any `work` turn, independently inspect the actual workspace diff and test results before declaring completion, and always keep the `thread_id` visible for terminal `codex resume <thread_id>`.
- Do not call `room_report` for routine tool calls (plugin hooks capture them automatically for active rooms); reserve it for major milestones when requested.
- For structured dual-review, multi-room, and implementation workflows, read and follow the `agent-collab` skill.
