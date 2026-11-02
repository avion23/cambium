"""CLI budget defaults and zero-budget forwarding."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any

from cambium import cli, oneshot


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
