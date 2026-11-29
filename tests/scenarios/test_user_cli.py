"""User-facing ``cambium run --json`` output."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from cambium import cli, cli_support, oneshot
from cambium.store import EventStore


def _run_json(
    monkeypatch: Any,
    capsys: Any,
    result: SimpleNamespace,
    arguments: list[str],
) -> dict[str, Any]:
    monkeypatch.setattr(oneshot, "run_oneshot", lambda config: _async_value(result))
    monkeypatch.setattr(
        cli,
        "_import_or_fail",
        lambda name, cmd: oneshot
        if name == "cambium.oneshot"
        else SimpleNamespace(render_text_result=lambda r: ""),
    )
    exit_code = cli.main(["run", "do work", "--json", *arguments])
    return {**json.loads(capsys.readouterr().out), "_exit": exit_code}


async def _async_value(value: Any) -> Any:
    return value


def test_run_json_includes_failure_reason_from_task_result(monkeypatch: Any, capsys: Any) -> None:
    payload = _run_json(
        monkeypatch,
        capsys,
        SimpleNamespace(
            exit_code=1,
            results=(SimpleNamespace(status="failed", reason="wall budget exhausted"),),
        ),
        [],
    )
    assert payload["status"] == "failed"
    assert payload["failure_reason"] == "wall budget exhausted"


def test_run_json_falls_back_to_result_json(monkeypatch: Any, capsys: Any, tmp_path: Path) -> None:
    session = tmp_path / "sess"
    (session / ".cambium").mkdir(parents=True)
    (session / ".cambium" / "result.json").write_text(
        json.dumps({"status": "failed", "failure_reason": "max_restarts (1): crash"}),
        encoding="utf-8",
    )
    payload = _run_json(
        monkeypatch,
        capsys,
        SimpleNamespace(exit_code=1, results=()),
        ["--session-dir", str(session)],
    )
    assert payload["failure_reason"] == "max_restarts (1): crash"


def test_run_json_failed_without_known_reason_has_null(
    monkeypatch: Any, capsys: Any, tmp_path: Path
) -> None:
    payload = _run_json(
        monkeypatch,
        capsys,
        SimpleNamespace(exit_code=1, results=()),
        ["--session-dir", str(tmp_path / "empty")],
    )
    assert payload["status"] == "failed"
    assert payload["failure_reason"] is None


def test_run_json_succeeded_has_no_failure_reason(monkeypatch: Any, capsys: Any) -> None:
    payload = _run_json(
        monkeypatch,
        capsys,
        SimpleNamespace(
            exit_code=0,
            results=(SimpleNamespace(status="succeeded", reason=None, summary="ok"),),
        ),
        [],
    )
    assert payload["status"] == "succeeded"
    assert "failure_reason" not in payload
    assert payload["_exit"] == 0


@pytest.mark.parametrize(
    ("arguments", "model"),
    [
        (["--provider", "a:model"], "a/other"),
        (["--provider", ":"], None),
    ],
)
def test_invalid_provider_model_forms_are_rejected(arguments: list[str], model: str | None) -> None:
    with pytest.raises(ValueError):
        cli_support.split_provider_model(arguments[1], model)


def test_quota_observe_then_status_round_trips(tmp_path: Path, capsys: Any) -> None:
    db = tmp_path / "quota.db"
    observe = ["quota", "--db", str(db), "observe", "zai", "5h", "--reset-in-s", "3600"]
    assert cli.main([*observe, "--allowance-tokens", "100", "--remaining-tokens", "40"]) == 0
    assert cli.main(["quota", "--db", str(db), "observe", "zai", "5h", "--reset-in-s", "0"]) == 2
    assert "--reset-in-s must be positive" in capsys.readouterr().err
    assert cli.main(["quota", "--db", str(db), "status", "--json"]) == 0
    [window] = json.loads(capsys.readouterr().out)
    assert (window["provider"], window["name"], window["remaining_tokens"]) == ("zai", "5h", 40)
    assert cli.main(["quota", "--db", str(db), "status"]) == 0
    assert capsys.readouterr().out.startswith("zai/5h: 40/100 tokens, requests unknown, reset=")


def test_doctor_cache_report_counts_provider_cache_evidence(tmp_path: Path, capsys: Any) -> None:
    store = EventStore(tmp_path / ".cambium" / "events.db")
    try:
        cached = {"cached_tokens": 2_000_000}
        for hit, usage in (
            (True, {"input_tokens": 3_000_000, "input_tokens_details": cached}),
            (None, {"prompt_tokens": 10}),
        ):
            payload = {"provider": "zai", "usage": usage}
            if hit is not None:
                payload["provider_cache_hit"] = hit
            store.append({"kind": "usage_event", "task_id": "t", "payload": payload})
    finally:
        store.close()
    assert cli.main(["doctor", "--cache-report", str(tmp_path)]) == 0
    out = capsys.readouterr().out
    assert "Cache report           WARN" in out
    assert "total calls: 2; cache-hit calls: 1; unknown cache fields: 1" in out
    assert "66.7% (2000000 cached/3000000 input)" in out
