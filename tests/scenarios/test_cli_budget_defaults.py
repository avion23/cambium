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
