"""Regression scenarios for round-2 live dogfooding fixes."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from cambium import cli
from cambium.code_index import query_repository
from cambium.supervisor import _Runtime
from cambium.supervisor_generation import handle_tool_or_pong_message
from cambium.supervisor_plan import PlanResult, TaskResult, WorktreeRecoveryError
from cambium.supervisor_wire import bounded_strict_envelope, invalid_tool_event_fields
from cambium.tools import ToolContext, ToolResult, run_tool
from cambium.worker_config import (
    MAX_ENVELOPE_FIELD_CHARS,
    MAX_SUMMARY_CHARS,
    MAX_TOOL_EVENT_ERROR_CHARS,
    AgentConfig,
    ParentEnvelopeError,
    user_summary,
    validate_parent_envelope,
)
from cambium.worker_wire import emit_tool_event


class _CaptureWriter:
    def __init__(self) -> None:
        self.frames: list[dict[str, Any]] = []

    def write(self, data: bytes) -> None:
        self.frames.append(json.loads(data.decode("utf-8")))

    async def drain(self) -> None:
        return None


def _agent_config(tmp_path: Path, provider_env_keys: tuple[str, ...] = ()) -> AgentConfig:
    return AgentConfig(
        task_id="oneshot",
        generation=1,
        task="test task",
        worktree=tmp_path,
        base_commit="a" * 40,
        fanout_config=None,
        max_turns=10,
        max_tokens=100_000,
        shell_permission=True,
        network_permission=False,
        heartbeat_interval_s=1.0,
        max_wall_s=60.0,
        checkpoint_root=None,
        provider_env_keys=provider_env_keys,
    )


def test_run_json_payload_prefers_planned_task_over_dynamic_child() -> None:
    resume_cmd = "cambium session resume /tmp/cambium-wp4"
    child = TaskResult(
        task_id="wp4-ticker-rename",
        status="succeeded",
        exit_code=0,
        summary="child completed TCBI -> TXCP",
        merge_sha="b4c8c77b",
        is_dynamic_child=True,
    )
    root = TaskResult(
        task_id="oneshot",
        status="suspended",
        exit_code=5,
        reason="turn_limit reached: checkpoint=oneshot/turn-035.json",
        summary=None,
        resume_command=resume_cmd,
        is_dynamic_child=False,
    )
    result = PlanResult(results=(child, root))
    assert result.exit_code == 5

    payload = cli._run_json_payload(result, None)
    assert payload["exit_code"] == 5
    assert payload["status"] == "suspended"
    assert payload["accepted_commit"] is None
    assert payload["summary"] is None
    assert payload["failure_reason"] == root.reason
    assert payload["resume_command"] == resume_cmd


def test_run_json_payload_precedence_matches_plan_exit_code() -> None:
    succeeded = TaskResult(task_id="a", status="succeeded", exit_code=0, summary="a ok")
    suspended = TaskResult(
        task_id="b",
        status="suspended",
        exit_code=5,
        reason="wall_clock reached",
        resume_command="cambium session resume /tmp/s",
    )
    timed_out = TaskResult(
        task_id="c",
        status="failed",
        exit_code=3,
        reason="wall timeout",
        timeout_phase="wall",
    )
    failed = TaskResult(task_id="d", status="failed", exit_code=1, reason="boom")

    timeout_plan = PlanResult(results=(succeeded, suspended, timed_out))
    assert timeout_plan.exit_code == 3
    timeout_payload = cli._run_json_payload(timeout_plan, None)
    assert timeout_payload["status"] == "failed"
    assert timeout_payload["failure_reason"] == "wall timeout"

    failed_plan = PlanResult(results=(succeeded, suspended, timed_out, failed))
    assert failed_plan.exit_code == 1
    failed_payload = cli._run_json_payload(failed_plan, None)
    assert failed_payload["status"] == "failed"
    assert failed_payload["failure_reason"] == "boom"


def test_summary_cap_preserves_full_markdown_above_metadata_cap() -> None:
    assert MAX_SUMMARY_CHARS == 16_384
    markdown = "# Report\n\n" + ("Detailed verification paragraph.\n" * 140)
    assert MAX_ENVELOPE_FIELD_CHARS < len(markdown.encode("utf-8")) < MAX_SUMMARY_CHARS

    trimmed = user_summary(markdown)
    assert trimmed == markdown.strip()

    envelope = bounded_strict_envelope(
        {
            "parent_task_id": "root",
            "unified_diff": "d" * (MAX_ENVELOPE_FIELD_CHARS + 200),
            "summary": markdown,
            "status": "succeeded",
            "commits": ["c" * (MAX_ENVELOPE_FIELD_CHARS + 50)],
            "files_changed": ["a.py"],
            "metric_score": None,
            "metric_breakdown": {},
        }
    )
    assert envelope["summary"] == markdown
    assert len(envelope["unified_diff"].encode("utf-8")) <= MAX_ENVELOPE_FIELD_CHARS
    assert len(envelope["commits"][0].encode("utf-8")) <= MAX_ENVELOPE_FIELD_CHARS
    assert validate_parent_envelope(envelope) is not None

    with pytest.raises(ParentEnvelopeError, match="exceeds the field cap"):
        validate_parent_envelope({**envelope, "summary": "x" * (MAX_SUMMARY_CHARS + 1)})


def test_edit_file_zero_match_reports_nearest_lines_not_file_head(tmp_path: Path) -> None:
    lines = [
        f'"""Header line {i}"""' if i == 1 else f"def helper_{i}(): return {i}"
        for i in range(1, 601)
    ]
    lines[498] = "def target_price_certify(state, alternate):"
    lines[499] = "    keep_served = bool(state.get('keep'))"
    lines[500] = "    if keep_served:"
    lines[501] = "        return state.get('served_generation')"
    target = tmp_path / "price_source.py"
    target.write_text("\n".join(lines) + "\n", encoding="utf-8")
    ctx = ToolContext(cwd=tmp_path)

    # Typo on line 502 while lines 499-501 match verbatim.
    res = asyncio.run(
        run_tool(
            "edit_file",
            {
                "path": "price_source.py",
                "old_string": (
                    "def target_price_certify(state, alternate):\n"
                    "    keep_served = bool(state.get('keep'))\n"
                    "    if keep_served:\n"
                    "        return state.get('wrong_key')\n"
                ),
                "new_string": "pass\n",
            },
            ctx,
        )
    )
    assert not res.ok
    assert res.error is not None
    assert "found 0" in res.error
    assert "nearest lines:" in res.error
    assert "499: def target_price_certify" in res.error
    assert "Header line 1" not in res.error

    # Long block (> 8 lines) whose unique anchor is past line 8 still includes that anchor.
    filler = [f"    # nonexistent {i}" for i in range(12)]
    long_old = "\n".join([*filler, "    keep_served = bool(state.get('keep'))", "    # tail"])
    long_res = asyncio.run(
        run_tool(
            "edit_file",
            {"path": "price_source.py", "old_string": long_old, "new_string": "pass\n"},
            ctx,
        )
    )
    assert not long_res.ok and long_res.error is not None
    assert "500:     keep_served = bool(state.get('keep'))" in long_res.error

    # Pure fuzzy single-line typo still snaps near line 499.
    fuzzy_res = asyncio.run(
        run_tool(
            "edit_file",
            {
                "path": "price_source.py",
                "old_string": "def target_price_certifx(state, alternates):",
                "new_string": "pass",
            },
            ctx,
        )
    )
    assert not fuzzy_res.ok and fuzzy_res.error is not None
    assert "499: def target_price_certify" in fuzzy_res.error

    # Totally unrelated target falls back cleanly to bounded file head.
    head_res = asyncio.run(
        run_tool(
            "edit_file",
            {"path": "price_source.py", "old_string": "zzzzqqqqxxxxwwww", "new_string": "y"},
            ctx,
        )
    )
    assert not head_res.ok and head_res.error is not None
    assert "file head:" in head_res.error
    assert "1: " in head_res.error


def test_repo_query_window_defaults_line_to_one(tmp_path: Path) -> None:
    sample = tmp_path / "mod.py"
    sample.write_text("\n".join(f"line_{i} = {i}" for i in range(1, 30)) + "\n", encoding="utf-8")

    payload = json.loads(
        query_repository(tmp_path, {"action": "window", "path": "mod.py", "limit": 5})
    )
    assert payload["start_line"] == 1
    assert payload["end_line"] == 5
    assert "line_1 = 1" in payload["content"]


def test_failed_tool_event_attaches_bounded_sanitized_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    secret = "sk-live-super-secret-value-123456"
    monkeypatch.setenv("CAMBIUM_PROVIDER_TEST_KEY", secret)
    config = _agent_config(tmp_path, provider_env_keys=("CAMBIUM_PROVIDER_TEST_KEY",))
    writer = _CaptureWriter()

    asyncio.run(
        emit_tool_event(
            cast(Any, writer),
            config,
            "repo_query",
            {"action": "window"},
            1,
            ToolResult(
                ok=False,
                error=(
                    f"\x1b[31mfailed\x1b[0m\nwith {secret} and "
                    f"https://user:pass@example.test/api " + ("x" * 300)
                ),
                duration_ms=12,
            ),
        )
    )
    failed_msg = writer.frames[-1]
    assert failed_msg["ok"] is False
    error = failed_msg["error"]
    assert isinstance(error, str)
    assert "\n" not in error and "\x1b" not in error
    assert secret not in error
    assert "user:pass" not in error
    assert len(error.encode("utf-8")) <= MAX_TOOL_EVENT_ERROR_CHARS
    assert invalid_tool_event_fields(failed_msg) == []

    # Forwarding through supervisor_generation preserves the bounded error field.
    emitted: list[tuple[str, dict[str, Any]]] = []

    async def capture_emit(kind: str, **payload: Any) -> None:
        emitted.append((kind, payload))

    gen_state = SimpleNamespace(task_id="oneshot", generation=1, turn=0)
    asyncio.run(handle_tool_or_pong_message(capture_emit, cast(Any, gen_state), failed_msg))
    assert emitted == [
        (
            "tool_event",
            {
                "task_id": "oneshot",
                "generation": 1,
                "tool": "repo_query",
                "cmd": "",
                "batch_index": 0,
                "ok": False,
                "duration_ms": 12,
                "turn": 1,
                "error": error,
            },
        )
    ]

    # Passing tool_event omits error, and invalid/oversized error is rejected.
    asyncio.run(
        emit_tool_event(
            cast(Any, writer),
            config,
            "repo_query",
            {"action": "window"},
            2,
            ToolResult(ok=True, output="ok", duration_ms=1),
        )
    )
    assert "error" not in writer.frames[-1]
    assert invalid_tool_event_fields({**failed_msg, "error": 123}) == ["error"]
    assert invalid_tool_event_fields(
        {**failed_msg, "error": "e" * (MAX_TOOL_EVENT_ERROR_CHARS + 1)}
    ) == ["error"]


def test_validate_pause_coordinates_replays_child_integrated_base(tmp_path: Path) -> None:
    initial_base = "859e02f3331d330714e56bbf67df338837bde91f"
    parent_commit = "1111111111111111111111111111111111111111"
    integrated_head = "b4c8c77bae6a72687b5e48fdba505ad41e0754ef"
    worktree = tmp_path / "wt"
    worktree.mkdir()
    runtime = _Runtime(tmp_path, None)
    spec = {
        "task_id": "oneshot",
        "branch": "cambium-oneshot-f6b2f04e12d661d3",
        "base_commit": initial_base,
        "_base_is_published": True,
    }
    events = [
        {
            "kind": "parent_snapshot",
            "task_id": "oneshot",
            "payload": {
                "branch": "cambium-oneshot-f6b2f04e12d661d3",
                "old": initial_base,
                "new": parent_commit,
                "changed": True,
            },
        },
        {
            "kind": "child_integrated",
            "task_id": "wp4-ticker-rename",
            "payload": {
                "parent_task_id": "oneshot",
                "parent_branch": "cambium-oneshot-f6b2f04e12d661d3",
                "old": parent_commit,
                "new": integrated_head,
            },
        },
    ]
    pause = {
        "reason": "turn_limit",
        "checkpoint_ref": "oneshot/turn-035.json",
        "generation": 1,
        "turn": 35,
        "branch": "cambium-oneshot-f6b2f04e12d661d3",
        "base": integrated_head,
        "worktree": str(worktree.resolve()),
        "resumable": True,
    }

    (
        reason,
        checkpoint_ref,
        gen,
        turn,
        effective_base,
        effective_published,
    ) = runtime._validate_pause_coordinates(spec, worktree, "task_suspended", pause, 1, events)
    assert (reason, checkpoint_ref, gen, turn) == ("turn_limit", "oneshot/turn-035.json", 1, 35)
    assert effective_base == integrated_head
    assert effective_published is False

    # Broken chain (wrong old commit) must fail closed.
    broken_events = [
        {
            "kind": "child_integrated",
            "task_id": "wp4-ticker-rename",
            "payload": {
                "parent_task_id": "oneshot",
                "parent_branch": "cambium-oneshot-f6b2f04e12d661d3",
                "old": "0" * 40,
                "new": integrated_head,
            },
        }
    ]
    with pytest.raises(WorktreeRecoveryError, match="durable pause coordinates are invalid"):
        runtime._validate_pause_coordinates(
            spec, worktree, "task_suspended", pause, 1, broken_events
        )


def test_lint_diag_skips_non_python_files_for_ruff(tmp_path: Path) -> None:
    from cambium.lint_diag import LintDiag

    linter = LintDiag()
    if not linter.is_available():
        pytest.skip("ruff not installed")

    txt = tmp_path / "SUMMARY.txt"
    txt.write_text("3 passed in 0.01s\n", encoding="utf-8")
    assert linter.lint_file(txt) == []

    md = tmp_path / "NOTES.md"
    md.write_text("# Heading\nnot valid: python syntax (\n", encoding="utf-8")
    assert linter.lint_file(md) == []

    bad_py = tmp_path / "bad.py"
    bad_py.write_text("def broken(:\n", encoding="utf-8")
    diags = linter.lint_file(bad_py)
    assert any(d.get("code") == "E999" for d in diags)
