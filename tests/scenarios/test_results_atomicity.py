from __future__ import annotations

import json
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from cambium import results as results_module
from cambium.results import (
    EXIT_CODES,
    ROOT_RESULT_KEYS,
    Result,
    result_to_dict,
    write_result,
)


def _result(session_dir: Path, status: str = "done", marker: str = "result") -> Result:
    return Result(
        status=status,
        exit_code=EXIT_CODES[status],
        commits=tuple(f"{marker}-commit-{index}" for index in range(512)),
        files_changed=tuple(f"{marker}/file-{index}.py" for index in range(512)),
        unified_diff=marker * 16384,
        diff_truncated=False,
        summary=marker,
        metric_score=0.5,
        metric_breakdown={"tests": 0.5},
        parent_task_id=None,
        event_log_ref=f"sqlite:{session_dir / '.cambium' / 'events.db'}",
        session_id="session-1",
        started_at=10.0,
        ended_at=11.0,
        failure_reason=None if status == "done" else marker,
    )


def test_replace_failure_keeps_previous_result_and_removes_temp_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    previous = _result(tmp_path, marker="previous")
    replacement = _result(tmp_path, marker="replacement")
    path = write_result(previous, tmp_path, session_id="session-1")

    def fail_replace(source: object, target: object) -> None:
        raise OSError("replace failed")

    monkeypatch.setattr(results_module.os, "replace", fail_replace)

    with pytest.raises(OSError, match="replace failed"):
        write_result(replacement, tmp_path, session_id="session-1")

    assert json.loads(path.read_text(encoding="utf-8")) == result_to_dict(previous)
    assert list(path.parent.glob(".result.json.*.tmp")) == []


def test_concurrent_writers_publish_complete_last_writer_result(tmp_path: Path) -> None:
    initial = _result(tmp_path, marker="initial")
    path = write_result(initial, tmp_path, session_id="session-1")
    candidates = tuple(
        _result(tmp_path, status=status, marker=f"writer-{index}")
        for index, status in enumerate(
            ("done", "failed", "rejected", "timeout", "cancelled", "done", "failed", "timeout")
        )
    )
    allowed_records = [result_to_dict(initial)] + [result_to_dict(result) for result in candidates]
    barrier = threading.Barrier(len(candidates))
    stop = threading.Event()
    invalid_reads: list[bool] = []

    def observe() -> None:
        while not stop.is_set():
            try:
                record = json.loads(path.read_bytes())
            except (FileNotFoundError, json.JSONDecodeError, UnicodeDecodeError):
                invalid_reads.append(True)
                continue
            if set(record) != set(ROOT_RESULT_KEYS) or record not in allowed_records:
                invalid_reads.append(True)

    observer = threading.Thread(target=observe)
    observer.start()

    def publish(result: Result) -> None:
        barrier.wait()
        write_result(result, tmp_path, session_id="session-1")

    with ThreadPoolExecutor(max_workers=len(candidates)) as pool:
        list(pool.map(publish, candidates))
    stop.set()
    observer.join()

    final = json.loads(path.read_text(encoding="utf-8"))
    assert invalid_reads == []
    assert final in [result_to_dict(result) for result in candidates]
    assert list(path.parent.glob(".result.json.*.tmp")) == []
