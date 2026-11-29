"""CLI budget defaults and zero-budget forwarding."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from cambium import cli, oneshot
from cambium.store import EventStore


def _run_with_stub(monkeypatch: Any, arguments: list[str]) -> oneshot.OneShotConfig:
    captured: list[oneshot.OneShotConfig] = []

    async def fake_run(config: oneshot.OneShotConfig) -> SimpleNamespace:
        captured.append(config)
        return SimpleNamespace(exit_code=0, results=())

    render = SimpleNamespace(render_text_result=lambda result: "")
    monkeypatch.setattr(oneshot, "run_oneshot", fake_run)

    def fake_import(module_name: str, command: str) -> Any:
        if module_name == "cambium.oneshot":
            return oneshot
        if module_name == "cambium.render":
            return render
        raise AssertionError(f"unexpected import: {module_name}")

    monkeypatch.setattr(cli, "_import_or_fail", fake_import)
    args = cli._build_parser().parse_args(["run", *arguments])
    assert asyncio.run(cli._run_oneshot(args)) == 0
    assert len(captured) == 1
    return captured[0]


def test_cli_budget_zero_is_forwarded_and_omitted_values_use_defaults(monkeypatch: Any) -> None:
    zero = _run_with_stub(monkeypatch, ["prompt", "--max-tokens", "0", "--max-turns", "0"])
    assert isinstance(zero, oneshot.OneShotConfig)
    assert zero.max_tokens == 0
    assert zero.max_turns == 0

    omitted = _run_with_stub(monkeypatch, ["prompt"])
    assert (omitted.max_wall_s, omitted.max_tokens, omitted.max_turns) == (
        18_000.0,
        10_000_000,
        2_000,
    )
    assert (omitted.max_wall_s, omitted.max_tokens, omitted.max_turns) == (
        oneshot.DEFAULT_WALL_BUDGET_S,
        oneshot.DEFAULT_MAX_TOKENS,
        oneshot.DEFAULT_MAX_TURNS,
    )


def _interactive_budget(config: oneshot.OneShotConfig, tmp_path: Any) -> float:
    provider = SimpleNamespace(
        name="provider",
        interactive_wall_budget_s=None,
        throughput_hint_tps=0.0,
    )
    return oneshot._interactive_wall_budget_s(
        config,
        [provider],
        session_dir=tmp_path,
    )


def test_interactive_omitted_budget_uses_default_wall_budget(tmp_path: Any) -> None:
    config = oneshot.OneShotConfig(interactive=True)
    assert _interactive_budget(config, tmp_path) == oneshot.DEFAULT_WALL_BUDGET_S
    assert oneshot.DEFAULT_WALL_BUDGET_S == 18_000.0
    assert oneshot.DEFAULT_INTERACTIVE_WALL_BUDGET_S == 18_000.0


def test_interactive_throughput_hint_keeps_default_floor(tmp_path: Any) -> None:
    provider = SimpleNamespace(
        name="provider",
        interactive_wall_budget_s=None,
        throughput_hint_tps=100.0,
    )
    config = oneshot.OneShotConfig(interactive=True)
    resolved = oneshot._interactive_wall_budget_s(config, [provider], session_dir=tmp_path)
    # 12,000 tokens / 100 tps * 2.0 is only 240 seconds; the interactive floor
    # keeps the resolved budget at the 18,000-second default.
    assert resolved == oneshot.DEFAULT_INTERACTIVE_WALL_BUDGET_S
    assert resolved >= 18_000.0


def test_interactive_provider_budget_wins_over_floor(tmp_path: Any) -> None:
    provider = SimpleNamespace(
        name="provider",
        interactive_wall_budget_s=30_000.0,
        throughput_hint_tps=100.0,
    )
    config = oneshot.OneShotConfig(interactive=True)
    assert (
        oneshot._interactive_wall_budget_s(config, [provider], session_dir=tmp_path)
        == 30_000.0
    )


def test_interactive_explicit_budgets_win(tmp_path: Any) -> None:
    explicit_interactive = oneshot.OneShotConfig(
        interactive=True,
        interactive_wall_budget_s=1_234.0,
    )
    assert _interactive_budget(explicit_interactive, tmp_path) == 1_234.0

    explicit_wall = oneshot.OneShotConfig(interactive=True, max_wall_s=999.0)
    assert _interactive_budget(explicit_wall, tmp_path) == 999.0

    both = oneshot.OneShotConfig(
        interactive=True,
        max_wall_s=999.0,
        interactive_wall_budget_s=1_234.0,
    )
    assert _interactive_budget(both, tmp_path) == 999.0


def test_cli_run_json_emits_structured_payload_and_repl_is_removed(
    monkeypatch: Any, tmp_path: Path, capsys: Any
) -> None:
    session_dir = tmp_path / "sess"
    store = EventStore(session_dir / ".cambium" / "events.db")
    try:
        store.append(
            {
                "kind": "usage_event",
                "task_id": "oneshot",
                "monotonic_ms": 1000,
                "payload": {
                    "turn": 1,
                    "provider": "zai",
                    "model": "glm-5.3-flash",
                    "usage": {"input_tokens": 100, "output_tokens": 50, "cached_tokens": 20},
                },
            }
        )
        store.append(
            {
                "kind": "result",
                "task_id": "oneshot",
                "monotonic_ms": 2000,
                "payload": {"status": "succeeded"},
            }
        )
    finally:
        store.close()

    async def fake_run(config: oneshot.OneShotConfig) -> SimpleNamespace:
        return SimpleNamespace(
            exit_code=0,
            results=(
                SimpleNamespace(
                    status="succeeded",
                    merge_sha="abc1234",
                    summary="all checks passed",
                ),
            ),
        )

    monkeypatch.setattr(oneshot, "run_oneshot", fake_run)
    monkeypatch.setattr(
        cli,
        "_import_or_fail",
        lambda name, cmd: oneshot
        if name == "cambium.oneshot"
        else SimpleNamespace(render_text_result=lambda r: "HUMAN CHATTER"),
    )
    assert cli.main(["run", "do work", "--session-dir", str(session_dir), "--json"]) == 0
    out = capsys.readouterr().out
    assert "HUMAN CHATTER" not in out
    payload = json.loads(out)
    assert payload["exit_code"] == 0
    assert payload["status"] == "succeeded"
    assert payload["session_dir"] == str(session_dir.resolve())
    assert payload["accepted_commit"] == "abc1234"
    assert payload["summary"] == "all checks passed"
    assert payload["metrics"]["calls_total"] == 1
    assert payload["metrics"]["models"] == ["glm-5.3-flash"]

    with pytest.raises(SystemExit):
        cli._build_parser().parse_args(["repl"])


def test_resolve_provider_allows_explicit_model_override(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    providers_file = tmp_path / "providers.json"
    providers_file.write_text(
        json.dumps(
            {
                "providers": [
                    {
                        "name": "zai",
                        "tier": "fast",
                        "auth": "none",
                        "base_url": "http://127.0.0.1:9999/v1",
                        "model": "glm-4.7",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    resolved, _ = oneshot.resolve_provider(
        oneshot.OneShotConfig(
            prompt="hello",
            repo=repo,
            provider="zai",
            model="glm-5.3-flash",
            provider_config_path=providers_file,
        ),
        repo,
    )
    assert resolved.provider == "zai"
    assert resolved.model == "glm-5.3-flash"
    assert resolved.fanout_config["model"] == "glm-5.3-flash"

    with pytest.raises(ValueError, match="no configured model"):
        oneshot.resolve_provider(
            oneshot.OneShotConfig(
                prompt="hello",
                repo=repo,
                provider="zai",
                model="",
                provider_config_path=providers_file,
            ),
            repo,
        )
