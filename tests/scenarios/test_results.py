"""Accepted result-boundary contract scenarios."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from dataclasses import replace
from pathlib import Path

import pytest

from cambium import results as results_module
from cambium.results import (
    EXIT_CODES,
    Result,
    result_to_dict,
    root_result_from_wire,
    status_from_wire,
    wire_to_child_result,
    write_result,
)
from cambium.supervisor import MAX_ENVELOPE_FIELD_CHARS, MAX_ENVELOPE_ITEMS, _Runtime


def _wire(**overrides: object) -> dict[str, object]:
    wire: dict[str, object] = {
        "type": "result_envelope",
        "request_id": "request-1",
        "generation": 4,
        "status": "succeeded",
        "exit_code": 0,
        "commits": ["abc123"],
        "files_changed": ["src/example.py"],
        "diff": "diff --git a/src/example.py b/src/example.py",
        "diff_truncated": False,
        "summary": "updated the example",
        "metrics": {"metric_score": 0.84, "metric_breakdown": {"tests": 1.0}},
        "failure_reason": "wire-only failure detail",
        "started_at": 10.0,
        "ended_at": 11.0,
        "stdout": "wire stdout",
        "stderr": "wire stderr",
        "scratchpad": "CANARY scratchpad",
        "reasoning": "CANARY reasoning",
        "trajectory": [{"tool": "CANARY"}],
    }
    wire.update(overrides)
    return wire


def _root(tmp_path: Path, **overrides: object) -> Result:
    return root_result_from_wire(
        _wire(**overrides),
        tmp_path,
        session_id="session-1",
        started_at=10.0,
        ended_at=11.0,
    )


def test_child_mapper_allowlist_and_scratchpad_canary() -> None:
    child = wire_to_child_result(_wire(parent_task_id="parent-1"))
    assert child["parent_task_id"] == "parent-1"
    assert child["unified_diff"].startswith("diff --git")
    assert set(child) == {
        "parent_task_id",
        "unified_diff",
        "diff_truncated",
        "summary",
        "metric_score",
        "metric_breakdown",
        "commits",
        "files_changed",
        "status",
    }
    assert "CANARY" not in json.dumps(child)


def test_child_mapper_always_emits_empty_diff_when_omitted() -> None:
    child = wire_to_child_result(_wire(include_diff=False, diff="must not cross"))
    assert child["unified_diff"] == ""

    no_diff = wire_to_child_result({"status": "succeeded"})
    assert no_diff["unified_diff"] == ""


def test_child_result_producer_caps_non_ascii_resume_envelope(tmp_path: Path) -> None:
    huge = "😀" * (MAX_ENVELOPE_FIELD_CHARS // 4 + 1)
    runtime = _Runtime(tmp_path, None)
    runtime._child_result_by_task["child"] = _wire(
        parent_task_id="root",
        unified_diff=huge,
        summary=huge,
        commits=[huge] * (MAX_ENVELOPE_ITEMS + 1),
        files_changed=[huge] * (MAX_ENVELOPE_ITEMS + 1),
    )

    payload = runtime._child_results_for_resume("root", ["child"], checkpoint_ref="ref", epoch=1)
    envelope = payload["child_results"][0]

    assert set(envelope) == {
        "parent_task_id",
        "unified_diff",
        "diff_truncated",
        "summary",
        "metric_score",
        "metric_breakdown",
        "commits",
        "files_changed",
        "status",
    }
    assert envelope["parent_task_id"] == "root"
    assert envelope["summary"] and envelope["unified_diff"]
    assert len(envelope["summary"].encode("utf-8")) <= MAX_ENVELOPE_FIELD_CHARS
    assert len(envelope["unified_diff"].encode("utf-8")) <= MAX_ENVELOPE_FIELD_CHARS
    assert envelope["diff_truncated"] is True
    assert len(envelope["commits"]) == len(envelope["files_changed"]) == MAX_ENVELOPE_ITEMS
    assert len(envelope["commits"][0].encode("utf-8")) <= MAX_ENVELOPE_FIELD_CHARS
    assert len(envelope["files_changed"][0].encode("utf-8")) <= MAX_ENVELOPE_FIELD_CHARS


def test_child_mapper_rejects_explicit_none_diff() -> None:
    with pytest.raises(TypeError, match="unified_diff"):
        wire_to_child_result(_wire(diff=None))


def test_root_result_rejects_none_unified_diff(tmp_path: Path) -> None:
    with pytest.raises(TypeError, match="unified_diff"):
        _root(tmp_path, unified_diff=None)


def test_child_mapper_rejects_non_string_sequence_elements_and_none_summary() -> None:
    with pytest.raises(TypeError, match="contain strings"):
        wire_to_child_result(_wire(commits=[42]))
    with pytest.raises(TypeError, match="summary"):
        wire_to_child_result(_wire(summary=None))


def test_child_mapper_rejects_non_bool_diff_truncated() -> None:
    with pytest.raises(TypeError, match="diff_truncated"):
        wire_to_child_result(_wire(diff_truncated=None))


def test_child_mapper_rejects_out_of_range_metrics() -> None:
    with pytest.raises(ValueError, match="metric_score"):
        wire_to_child_result(_wire(metric_score=2))
    with pytest.raises(ValueError, match="metric_score"):
        wire_to_child_result(_wire(metric_breakdown={"x": 2}))
    with pytest.raises(ValueError, match="metric_score"):
        wire_to_child_result(_wire(metrics={"metric_score": 0.5, "metric_breakdown": {"x": 2}}))
    child = wire_to_child_result(_wire(metric_score=0.9, metric_breakdown={"x": 0.7}))
    assert child["metric_score"] == 0.9
    assert child["metric_breakdown"] == {"x": 0.7}


def test_child_mapper_rejects_nonzero_exit_code_on_success() -> None:
    with pytest.raises(ValueError, match="exit_code"):
        wire_to_child_result({"status": "succeeded", "exit_code": 99})
    child = wire_to_child_result({"status": "succeeded", "exit_code": 0})
    assert child["status"] == "done"


def test_failed_wire_may_carry_nonzero_exit_code(tmp_path: Path) -> None:
    result = root_result_from_wire(
        {"status": "failed", "exit_code": 99},
        tmp_path,
        session_id="session-1",
    )
    assert result.status == "failed"
    assert result.exit_code == 1


@pytest.mark.parametrize(
    ("wire", "expected", "exit_code"),
    [
        ({"status": "succeeded", "merge_status": "ok"}, "done", 0),
        ({"status": "failed"}, "failed", 1),
        ({"status": "succeeded", "merge_status": "failed"}, "failed", 1),
        ({"status": "timeout"}, "timeout", 3),
        ({"status": "cancellation"}, "cancelled", 4),
        ({"status": "evaluator_reject"}, "rejected", 2),
        ({"status": "protocol_error"}, "failed", 1),
    ],
)
def test_status_conversion_table(wire: dict[str, object], expected: str, exit_code: int) -> None:
    assert status_from_wire(wire) == expected
    assert wire_to_child_result(wire)["status"] == expected
    assert EXIT_CODES[expected] == exit_code


@pytest.mark.parametrize(
    "wire",
    [
        {"status": "failed", "reason": "watchdog_timeout"},
        {"kind": "worker_killed", "payload": {"reason": "watchdog_timeout"}},
    ],
)
def test_timeout_reasons_map_to_timeout_exit_code(wire: dict[str, object]) -> None:
    status = status_from_wire(wire)

    assert status == "timeout"
    assert EXIT_CODES[status] == 3
    assert wire_to_child_result(wire)["status"] == "timeout"


@pytest.mark.parametrize(
    ("field", "expected"),
    [("merge_status", "failed"), ("evaluator_status", "rejected")],
)
def test_unknown_auxiliary_verdict_fails_closed(field: str, expected: str) -> None:
    assert status_from_wire({"status": "succeeded", field: "unrecognized"}) == expected


def test_successful_evaluator_verdict_maps_to_done() -> None:
    status = status_from_wire({"status": "succeeded", "evaluator": {"ok": True}})

    assert status == "done"
    assert EXIT_CODES[status] == 0
    assert status_from_wire({"status": "succeeded", "evaluator": {"ok": False}}) == ("rejected")


def test_success_reason_is_advisory_not_cancellation(tmp_path: Path) -> None:
    result = root_result_from_wire(
        {
            "status": "succeeded",
            "merge_status": "ok",
            "reason": "success",
        },
        tmp_path,
        session_id="session-1",
        started_at=10.0,
        ended_at=11.0,
    )

    assert result.status == "done"
    assert result.exit_code == 0
    assert result.failure_reason is None


@pytest.mark.parametrize("score", [1.5, float("nan"), float("inf")])
def test_metric_score_out_of_contract_range_is_rejected(tmp_path: Path, score: float) -> None:
    with pytest.raises(ValueError):
        _root(tmp_path, status="succeeded", metric_score=score)


def test_result_metric_breakdown_is_immutable_after_construction(
    tmp_path: Path,
) -> None:
    result = _root(tmp_path, status="succeeded", metric_breakdown={"tests": 0.9})
    with pytest.raises(TypeError):
        result.metric_breakdown["tests"] = 2.0  # type: ignore[index]
    object.__setattr__(result, "metric_breakdown", {"tests": 2.0})
    with pytest.raises(ValueError, match="metric_score"):
        result_to_dict(result)


def test_result_rejects_failure_reason_for_done_result(tmp_path: Path) -> None:
    result = _root(tmp_path, status="succeeded")
    with pytest.raises(ValueError, match="failure_reason"):
        replace(result, failure_reason="unexpected failure")


def test_result_rejects_mismatched_exit_code(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="exit_code"):
        replace(_root(tmp_path, status="failed"), exit_code=0)


def test_result_rejects_non_string_files_changed(tmp_path: Path) -> None:
    with pytest.raises(TypeError, match="contain strings"):
        _root(tmp_path, files_changed=[42])


def test_result_rejects_non_bool_diff_truncated(tmp_path: Path) -> None:
    with pytest.raises(TypeError, match="diff_truncated"):
        replace(_root(tmp_path), diff_truncated=1)


def test_result_rejects_non_finite_timestamps(tmp_path: Path) -> None:
    result = _root(tmp_path, status="succeeded")
    with pytest.raises(ValueError, match="finite"):
        replace(result, started_at=float("inf"))
    with pytest.raises(ValueError, match="finite"):
        replace(result, ended_at=float("nan"))


def test_result_timestamps_reject_numeric_strings(tmp_path: Path) -> None:
    with pytest.raises(TypeError, match="timestamps"):
        root_result_from_wire(
            {"status": "succeeded", "started_at": "12.5"}, tmp_path, session_id="session-1"
        )


def test_result_writer_uses_atomic_replace_and_leaves_no_temp(tmp_path: Path, monkeypatch) -> None:
    result = _root(tmp_path)
    calls: list[tuple[Path, Path]] = []
    original_replace = os.replace

    def tracked_replace(source: str | os.PathLike[str], target: str | os.PathLike[str]) -> None:
        calls.append((Path(source), Path(target)))
        original_replace(source, target)

    monkeypatch.setattr("cambium.results.os.replace", tracked_replace)
    path = write_result(result, tmp_path, session_id="session-1")

    assert path == tmp_path / ".cambium" / "result.json"
    assert calls
    source, target = calls[0]
    assert source.parent == target.parent == tmp_path / ".cambium"
    assert source.name.endswith(".tmp")
    assert target == path
    assert path.exists()
    assert list(path.parent.glob(".result.json.*.tmp")) == []
    assert json.loads(path.read_text()) == result_to_dict(result)


def test_session_id_must_be_explicit_and_match(tmp_path: Path) -> None:
    result = _root(tmp_path)
    with pytest.raises(TypeError):
        write_result(result, tmp_path)  # type: ignore[call-arg]
    with pytest.raises(ValueError):
        write_result(result, tmp_path, session_id="other-session")


def test_writer_requires_session_scoped_event_log_ref(tmp_path: Path) -> None:
    result = _root(tmp_path)
    foreign_ref = replace(result, event_log_ref="sqlite:/other/session/events.db")

    with pytest.raises(ValueError, match="event_log_ref"):
        write_result(foreign_ref, tmp_path, session_id="session-1")

    path = write_result(result, tmp_path, session_id="session-1")
    assert path == tmp_path / ".cambium" / "result.json"


def test_root_result_event_log_ref_is_absolute_for_relative_session_dir() -> None:
    result = root_result_from_wire(
        {"status": "succeeded"},
        Path("relative-session"),
        session_id="session-1",
        started_at=10.0,
        ended_at=11.0,
    )
    assert Path(result.event_log_ref.removeprefix("sqlite:")).is_absolute()


def test_writer_rejects_symlinked_state_dir(tmp_path: Path) -> None:
    session = tmp_path / "session"
    external = tmp_path / "external"
    session.mkdir()
    external.mkdir()
    (session / ".cambium").symlink_to(external, target_is_directory=True)

    result = _root(session)
    with pytest.raises(ValueError, match="symlink"):
        write_result(result, session, session_id="session-1")
    assert not (external / "result.json").exists()


def test_writer_fails_closed_when_state_dir_privacy_cannot_be_enforced(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    result = _root(tmp_path)

    def fail_chmod(*args: object, **kwargs: object) -> None:
        raise OSError("chmod unavailable")

    monkeypatch.setattr(results_module.os, "chmod", fail_chmod)
    with pytest.raises(OSError, match="chmod unavailable"):
        write_result(result, tmp_path, session_id="session-1")
    assert not (tmp_path / ".cambium" / "result.json").exists()


def test_writer_rejects_symlinked_event_log(tmp_path: Path) -> None:
    state_dir = tmp_path / ".cambium"
    external = tmp_path / "external-events.db"
    state_dir.mkdir()
    external.touch()
    (state_dir / "events.db").symlink_to(external)

    result = _root(tmp_path)
    with pytest.raises(ValueError, match="symlink"):
        write_result(result, tmp_path, session_id="session-1")


def test_result_and_cambium_dir_are_private_under_permissive_umask(tmp_path: Path) -> None:
    """umask 0022 must not widen .cambium (0700) or result.json (0600)."""
    session = tmp_path / "session"
    script = (
        "import os, stat, sys, time\n"
        "from pathlib import Path\n"
        "os.umask(0o022)\n"
        "from cambium.results import Result, write_result\n"
        "session = Path(sys.argv[1])\n"
        "ref = str(session / '.cambium' / 'events.db')\n"
        "result = Result(\n"
        "    status='done', exit_code=0, commits=(), files_changed=(), unified_diff='',\n"
        "    diff_truncated=False, summary='', metric_score=0.0, metric_breakdown={},\n"
        "    parent_task_id=None, event_log_ref='sqlite:' + ref, session_id='s1',\n"
        "    started_at=time.time(), ended_at=time.time(), failure_reason=None,\n"
        ")\n"
        "path = write_result(result, session, session_id='s1')\n"
        "assert path == session / '.cambium' / 'result.json'\n"
        "assert stat.S_IMODE(path.parent.stat().st_mode) == 0o700, path.parent\n"
        "assert stat.S_IMODE(path.stat().st_mode) == 0o600, path\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", script, str(session)], capture_output=True, text=True, timeout=120
    )
    assert proc.returncode == 0, proc.stderr
