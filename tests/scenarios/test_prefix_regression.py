"""Trajectory-prefix regression over a synthetic immutable checkpoint."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

from scripts import prefix_regression
from scripts.prefix_regression import assert_prefix_regression, run_prefix_regression

_EVENTS_SCHEMA = """CREATE TABLE events (
    seq INTEGER PRIMARY KEY,
    kind TEXT NOT NULL,
    payload TEXT NOT NULL,
    ts TEXT,
    monotonic_ms INTEGER,
    task_id TEXT,
    worker_id TEXT,
    generation INTEGER,
    request_id TEXT
)"""


def _synthetic_session(root: Path) -> Path:
    session = root / "session"
    checkpoint_root = session / ".cambium" / "checkpoints" / "task-1"
    checkpoint_root.mkdir(parents=True)
    reference = "task-1/epoch-001-aaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb.json"
    (checkpoint_root / "epoch-001-aaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb.json").write_text(
        json.dumps(
            {
                "schema": 5,
                "content": {
                    "provider_messages": [
                        {"role": "system", "content": "static agent instructions"},
                        {"role": "user", "content": "tool output before the error"},
                    ],
                    "continuation_suffix": [],
                },
                "meta": {
                    "task_id": "task-1",
                    "turn": 1,
                    "cache_key": {"provider": "recorded", "model": "test-model"},
                },
            }
        ),
        encoding="utf-8",
    )
    db = session / ".cambium" / "events.db"
    with sqlite3.connect(db) as connection:
        connection.execute(_EVENTS_SCHEMA)
        connection.executemany(
            "INSERT INTO events VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                (
                    1,
                    "task_assigned",
                    json.dumps({"task": "repair the error"}),
                    None,
                    None,
                    "task-1",
                    "task-1:1",
                    1,
                    None,
                ),
                (
                    2,
                    "context_checkpoint",
                    json.dumps({"turn": 1, "checkpoint_ref": reference}),
                    None,
                    None,
                    "task-1",
                    "task-1:1",
                    1,
                    None,
                ),
            ],
        )
    return session


def test_replays_one_turn_from_frozen_prefix(tmp_path: Path) -> None:
    session = _synthetic_session(tmp_path)
    prompts: list[dict[str, Any]] = []

    def transport(prompt: dict[str, Any]) -> str:
        prompts.append(prompt)
        return '{"type":"tool_call","name":"read_batch","arguments":{"paths":["alpha.txt"]}}'

    result = assert_prefix_regression(session, 1, "tool_call", transport=transport)

    assert result["passed"] is True
    assert result["action_class"] == "tool_call"
    assert result["replay_turn"] == 2
    assert len(prompts) == 1
    assert prompts[0]["messages"][-1] == {
        "role": "user",
        "content": "tool output before the error",
    }


def test_offline_cache_evidence_reports_boundaries_without_claiming_causes(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    session = _synthetic_session(tmp_path)
    observations = [
        (
            3,
            "usage_event",
            {
                "provider": "recorded",
                "model": "test-model",
                "usage": {"prompt_tokens": 10, "cached_tokens": 5},
            },
        ),
        (4, "context_epoch_advanced", {}),
        (
            5,
            "usage_event",
            {
                "provider": "recorded",
                "model": "test-model",
                "usage": {"prompt_tokens": 10, "cached_tokens": 9},
            },
        ),
    ]
    with sqlite3.connect(session / ".cambium/events.db") as connection:
        connection.executemany(
            "INSERT INTO events VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                (seq, kind, json.dumps(payload), None, None, "task-1", "task-1:1", 1, None)
                for seq, kind, payload in observations
            ],
        )

    def reject_provider(*args, **kwargs):
        raise AssertionError("offline evidence must not dispatch a provider request")

    monkeypatch.setattr(prefix_regression, "_provider_response", reject_provider)
    assert prefix_regression.main([str(session), "--cache-evidence"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert sum(row["uncached"] for row in result["strata"]) == 6
    assert {(row["position"], row["boundaries"]) for row in result["strata"]} == {
        ("first_observed", "no_observed_boundary"),
        ("same_provider_model", "context_epoch_advanced"),
    }
    assert result["uncached_cause"] == "unknown"
    assert result["counts"]["checkpoint_k0"] == 0
    assert "tool output before the error" not in json.dumps(result)


def test_replays_production_turn_checkpoint_layout(tmp_path: Path) -> None:
    session = tmp_path / "session"
    checkpoint_dir = session / ".cambium" / "checkpoints" / "task-1"
    checkpoint_dir.mkdir(parents=True)
    checkpoint = checkpoint_dir / "turn-001.json"
    checkpoint.write_text(
        json.dumps(
            {
                "schema": 1,
                "task": "repair the error",
                "generation": 1,
                "turn": 1,
                "transcript": [
                    {"role": "assistant", "content": '{"type":"plan","steps":["inspect"]}'},
                ],
                "usage": {},
                "commits_so_far": [],
                "workspace_hash": "a" * 64,
            }
        ),
        encoding="utf-8",
    )
    db = session / ".cambium" / "events.db"
    with sqlite3.connect(db) as connection:
        connection.execute(_EVENTS_SCHEMA)
        connection.executemany(
            "INSERT INTO events VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                (
                    1,
                    "task_assigned",
                    json.dumps({"task": "repair the error"}),
                    None,
                    None,
                    "task-1",
                    "task-1:1",
                    1,
                    None,
                ),
                (
                    2,
                    "checkpoint",
                    json.dumps({"turn": 1, "state_ref": str(checkpoint)}),
                    None,
                    None,
                    "task-1",
                    "task-1:1",
                    1,
                    None,
                ),
            ],
        )

    prompts: list[dict[str, Any]] = []
    result = run_prefix_regression(
        session,
        1,
        "finish",
        transport=lambda prompt: (
            prompts.append(prompt) or '{"type":"finish","summary":"done","objective_met":true}'
        ),
    )

    assert result["passed"] is True
    assert result["checkpoint_kind"] == "turn"
    assert any("<cambium-task>" in message["content"] for message in prompts[0]["messages"])


def test_action_set_accepts_any_allowed_class(tmp_path: Path) -> None:
    session = _synthetic_session(tmp_path)
    result = run_prefix_regression(
        session,
        1,
        ("plan", "tool_call"),
        transport=lambda _prompt: '{"type":"tool_call","name":"read_batch",'
        '"arguments":{"path":"README.md"}}',
    )
    assert result["passed"] is True


def test_native_multi_tool_call_response_parses_as_batch(tmp_path: Path) -> None:
    """A provider response with two native tool calls replays as one batch turn."""

    session = _synthetic_session(tmp_path)
    response = {
        "choices": [
            {
                "message": {
                    "tool_calls": [
                        {
                            "function": {
                                "name": "git_op",
                                "arguments": '{"op": "status"}',
                            }
                        },
                        {
                            "function": {
                                "name": "read_batch",
                                "arguments": '{"paths": ["pyproject.toml"]}',
                            }
                        },
                    ]
                }
            }
        ]
    }
    result = run_prefix_regression(
        session,
        1,
        "tool_call",
        transport=lambda _prompt: response,
    )
    assert result["passed"] is True
    assert result["action_class"] == "tool_call"
