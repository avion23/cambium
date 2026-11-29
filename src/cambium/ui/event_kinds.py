"""Event vocabulary shared by the terminal transcript and activity projections."""

from __future__ import annotations

import re

# The supervisor currently exposes lifecycle/tool events rather than a
# provider-specific token stream.  Keep the accepted presentation events
# explicit: arbitrary log payloads must never become terminal prose.
ASSISTANT_STREAM_KINDS = frozenset(
    {
        "assistant_delta",
        "assistant_message",
        "assistant_output",
        "assistant_output_delta",
        "assistant_text",
        "assistant_text_delta",
        "content_delta",
        "message",
        "message_delta",
        "output_text_delta",
        "partial_output",
        "response_chunk",
        "response.output_text.delta",
        "stream_chunk",
        "text_delta",
    }
)
TOOL_STREAM_KINDS = frozenset(
    {
        "tool_message",
        "tool_message_delta",
        "tool_output",
        "tool_output_delta",
    }
)
STREAM_DELTA_KINDS = frozenset(
    {
        "assistant_delta",
        "assistant_output_delta",
        "assistant_text_delta",
        "content_delta",
        "message_delta",
        "output_text_delta",
        "partial_output",
        "response_chunk",
        "response.output_text.delta",
        "stream_chunk",
        "text_delta",
        "tool_message_delta",
        "tool_output_delta",
    }
)
STREAM_TEXT_LIMIT = 16_384
# Supervisor transport frames are capped at 32 KiB.  Durable response chunks
# bypass the transient stream tail, but each retained entry must stay within
# that existing per-frame bound.
RESPONSE_CHUNK_LIMIT_BYTES = 32 * 1024
TOOL_DETAIL_RENDER_LIMIT = 40
TOOL_DETAIL_KEYS = (
    "cmd",
    "command",
    "error",
    "failure_reason",
    "reason",
    "message",
    "output",
    "stdout",
    "stderr",
    "path",
    "file_path",
    "paths",
    "detail",
)
FAILURE_CONTEXT_PREFIX = "↳ "
FAILURE_BLOCK_LIMIT = 64
FAILURE_EVENT_KINDS = frozenset(
    {
        "child_failed",
        "compaction_failed",
        "context_resume_failed",
        "error",
        "fatal_error",
        "merge_failed",
        "plan_failed",
        "session_failed",
        "task_failed",
        "turn_failed",
        "turn_failure",
        "worker_failed",
    }
)
FAILURE_STATUSES = frozenset({"error", "failed", "timeout"})
SPINNER_FRAMES = ("⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏")
ACTIVITY_PHASE_GLYPHS = {"thinking": "◌", "streaming": "▸", "waiting": "◒"}
STALL_AFTER_S = 12.0
ACTIVITY_TAIL_MAX_CHARS = 120
ACTIVITY_TOOL_PREVIEW_LIMIT = 3
ACTIVITY_TOOL_NAME_LIMIT = 24
STATUS_PHASE_RE = re.compile(r"^(\S+)(\s+)([a-z][a-z-]*)(.*)$", re.IGNORECASE)
CACHE_HIT_LABEL = "cache HIT"
CACHE_MISS_LABEL = "[CACHE MISS]"
CACHE_STATUS_RE = re.compile(r"( · )(\[CACHE MISS\]|cache HIT)$")
STATUS_PHASE_STYLES = {
    "idle": "dim",
    "thinking": "magenta",
    "streaming": "green",
    "responding": "green",
    "running": "cyan",
    "tool": "cyan",
    "tools": "cyan",
    "provider": "blue",
    "routing": "cyan",
    "children": "pink",
    "orchestrating": "cyan",
    "stalled": "yellow",
    "done": "green",
    "failed": "red",
    "error": "red",
    "queued": "yellow",
    "waiting": "blue",
    "cooldown": "yellow",
    "suspended": "yellow",
}
CACHE_STATUS_STYLES = {
    CACHE_HIT_LABEL: "dim",
    CACHE_MISS_LABEL: "yellow",
}
FIRST_TOKEN_KINDS = frozenset(
    {
        "assistant_first_token",
        "first_token",
        "first_token_received",
    }
)
TURN_DONE_KINDS = frozenset(
    {
        "complete",
        "done",
        "result",
        "turn_complete",
        "turn_completed",
        "turn_finished",
    }
)
TURN_ERROR_KINDS = frozenset(
    {
        "error",
        "fatal_error",
        "session_failed",
        "task_failed",
        "turn_failed",
        "turn_failure",
        "worker_failed",
    }
)
COOLDOWN_STATUSES = frozenset(
    {
        "cooldown",
        "cooling_down",
        "rate_limited",
        "rate-limited",
        "throttled",
    }
)
TOOL_START_KINDS = frozenset(
    {
        "tool_begin",
        "tool_call",
        "tool_call_started",
        "tool_request",
        "tool_start",
        "tool_started",
        "tool_invoked",
    }
)
TOOL_END_KINDS = frozenset(
    {
        "tool_complete",
        "tool_completed",
        "tool_end",
        "tool_ended",
        "tool_event",
        "tool_finished",
        "tool_result",
    }
)
TOOL_PHASE_STARTS = frozenset(
    {"begin", "in-flight", "in_flight", "pending", "running", "start", "started"}
)
TOOL_PHASE_ENDS = frozenset(
    {
        "cancelled",
        "canceled",
        "complete",
        "completed",
        "done",
        "end",
        "ended",
        "failed",
        "finished",
        "ok",
        "success",
        "succeeded",
    }
)

# Durable lifecycle events are concise timeline facts.  Heartbeats remain
# status-only and are intentionally absent from this set.
CHILD_START_KINDS = frozenset(
    {
        "child_started",
        "child_start",
        "task_started",
        "task_start",
        "task_assigned",
        "spawned",
        "run_task",
    }
)
CHILD_RESULT_KINDS = frozenset({"child_result", "child_succeeded", "child_completed"})
PARENT_WAIT_KINDS = frozenset(
    {"parent_wait", "parent_waiting", "suspended_parent", "context_suspend"}
)
PARENT_RESUME_KINDS = frozenset({"parent_resume", "parent_resumed", "context_resume"})
PRIVATE_PAYLOAD_KEYS = frozenset(
    {
        "analysis",
        "analysis_content",
        "arguments",
        "chain_of_thought",
        "function_calls",
        "function_call",
        "reasoning",
        "reasoning_content",
        "thought",
        "thoughts",
        "tool_call",
        "tool_calls",
    }
)
_PRIVATE_ACTION_TYPES = frozenset(
    {
        "action",
        "apply_patch",
        "delegate",
        "finish",
        "function",
        "function_call",
        "plan",
        "read_file",
        "run_shell",
        "shell",
        "tool_call",
        "tool_use",
        "write_file",
    }
)
PRIVATE_CONTENT_TYPES = _PRIVATE_ACTION_TYPES | frozenset({"analysis", "reasoning", "thinking"})
