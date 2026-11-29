"""Behavioral controls for prompt optimization, budget finite-guards, and summary rendering."""

from __future__ import annotations

import ast
import json
import math
from pathlib import Path

from cambium import prompt_optimize
from cambium.benchmark import ExperimentBudget, json_finite, load_cases
from cambium.summary_trunk import (
    SUMMARY_CONTROL_CLOSE,
    SUMMARY_CONTROL_OPEN,
    SUMMARY_LIST_FIELDS,
    SUMMARY_MAX_ITEMS,
    SUMMARY_MAX_VERBATIM_BYTES,
    SUMMARY_MAX_VERBATIM_ITEM_BYTES,
    SUMMARY_MAX_VERBATIM_ITEMS,
    build_summary_request,
)


def _row(*, passed: bool, score: float) -> dict[str, object]:
    return {"passed": passed, "score": score}


def test_should_promote_rejects_identity_candidate() -> None:
    policy = {"coding": "base coding", "summary": "base summary"}
    same = dict(policy)
    val = [_row(passed=True, score=0.9)]
    test = [_row(passed=True, score=0.9)]
    assert not prompt_optimize.should_promote(policy, same, val, val, test, test)


def test_should_promote_rejects_degraded_candidate() -> None:
    base = {"coding": "base", "summary": "s"}
    cand = {"coding": "cand", "summary": "s"}
    assert not prompt_optimize.should_promote(
        base,
        cand,
        [_row(passed=True, score=0.8), _row(passed=True, score=0.8)],
        [_row(passed=True, score=0.95), _row(passed=False, score=0.2)],
        [_row(passed=True, score=0.8)],
        [_row(passed=True, score=0.9)],
    )
    assert not prompt_optimize.should_promote(
        base,
        cand,
        [_row(passed=True, score=0.8)],
        [_row(passed=True, score=0.85)],
        [_row(passed=True, score=0.8)],
        [_row(passed=False, score=0.1)],
    )
    assert not prompt_optimize.should_promote(
        base,
        cand,
        [_row(passed=True, score=0.8)],
        [_row(passed=True, score=0.85)],
        [_row(passed=True, score=0.8)],
        [_row(passed=True, score=0.79)],
    )


def test_should_promote_rejects_tie_break_noise() -> None:
    base = {"coding": "base", "summary": "s"}
    cand = {"coding": "cand", "summary": "s"}
    assert not prompt_optimize.should_promote(
        base,
        cand,
        [_row(passed=True, score=0.8000)],
        [_row(passed=True, score=0.8005)],
        [_row(passed=True, score=0.8000)],
        [_row(passed=True, score=0.8005)],
    )


def test_should_promote_accepts_genuine_winners() -> None:
    base = {"coding": "base", "summary": "s"}
    cand = {"coding": "cand", "summary": "s"}
    # Higher pass count on val with symmetric test tie.
    assert prompt_optimize.should_promote(
        base,
        cand,
        [_row(passed=False, score=0.4), _row(passed=True, score=0.8)],
        [_row(passed=True, score=0.8), _row(passed=True, score=0.8)],
        [_row(passed=True, score=0.8)],
        [_row(passed=True, score=0.8)],
    )
    # >= 0.01 val gain with equal pass counts and non-regressing test score.
    assert prompt_optimize.should_promote(
        base,
        cand,
        [_row(passed=True, score=0.80)],
        [_row(passed=True, score=0.82)],
        [_row(passed=True, score=0.80)],
        [_row(passed=True, score=0.80)],
    )


def test_should_promote_does_not_asymmetrically_veto_symmetric_test_failure() -> None:
    base = {"coding": "base", "summary": "s"}
    cand = {"coding": "cand", "summary": "s"}
    assert prompt_optimize.should_promote(
        base,
        cand,
        [_row(passed=False, score=0.3), _row(passed=True, score=0.8)],
        [_row(passed=True, score=0.9), _row(passed=True, score=0.8)],
        [_row(passed=False, score=0.2)],
        [_row(passed=False, score=0.2)],
    )


def test_json_finite_and_budget_record_guard_non_finite_floats() -> None:
    assert json_finite(float("nan")) is None
    assert json_finite(float("inf")) is None
    assert json_finite(float("-inf")) is None
    assert json_finite(0.0) == 0.0
    assert json_finite({"cost": float("nan"), "nested": [float("inf"), 1.5]}) == {
        "cost": None,
        "nested": [None, 1.5],
    }

    budget = ExperimentBudget(max_calls=10, max_tokens=1000, max_usd=1.0)
    budget.record({"total_tokens": 10}, 0.25)
    budget.record({"total_tokens": 10}, float("nan"))
    budget.record({"total_tokens": 10}, float("inf"))
    budget.record({"total_tokens": 10}, float("-inf"))
    budget.record({"total_tokens": 10}, -0.5)
    assert math.isfinite(budget.cost_usd)
    assert budget.cost_usd == 0.25


def test_render_component_prompt_summary_matches_production_control() -> None:
    custom_policy = "Preserve every file:line finding and check result."
    rendered = prompt_optimize._render_component_prompt(
        "summary",
        {"coding": "coding head", "summary": custom_policy},
    )
    assert rendered.startswith(SUMMARY_CONTROL_OPEN)
    assert rendered.endswith(SUMMARY_CONTROL_CLOSE)
    control = json.loads(
        rendered.removeprefix(SUMMARY_CONTROL_OPEN).removesuffix(SUMMARY_CONTROL_CLOSE)
    )
    expected_req, _ = build_summary_request(
        (
            {"role": "system", "content": "head"},
            {"role": "user", "content": "task"},
        ),
        ({"role": "user", "content": "raw"},),
        through_turn=1,
        summary_policy=custom_policy,
    )
    expected_control = json.loads(
        expected_req["messages"][-1]["content"]
        .removeprefix(SUMMARY_CONTROL_OPEN)
        .removesuffix(SUMMARY_CONTROL_CLOSE)
    )
    assert control["finding_preservation_contract"] == custom_policy
    assert control["response"] == expected_control["response"]
    assert control["corrections"] == expected_control["corrections"]
    assert control["response"]["optional_string_lists"] == list(SUMMARY_LIST_FIELDS)
    assert control["response"]["max_items_per_list"] == SUMMARY_MAX_ITEMS
    assert control["response"]["verbatim_evidence"]["max_items"] == SUMMARY_MAX_VERBATIM_ITEMS
    assert (
        control["response"]["verbatim_evidence"]["max_item_bytes"]
        == SUMMARY_MAX_VERBATIM_ITEM_BYTES
    )
    assert control["response"]["verbatim_evidence"]["max_total_bytes"] == SUMMARY_MAX_VERBATIM_BYTES


def test_prompt_optimize_has_no_cambium_optimize_imports() -> None:
    tree = ast.parse(Path(prompt_optimize.__file__).read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert alias.name != "cambium.optimize"
        elif isinstance(node, ast.ImportFrom):
            assert node.module not in {"optimize", "cambium.optimize"}


def test_prompts_jsonl_loads_and_fixtures_are_clean() -> None:
    cases = load_cases(Path("src/cambium/benchmarks/prompts.jsonl"))
    self_fix = next(case for case in cases if case["id"] == "cambium-self-fix")
    ns: dict[str, object] = {}
    exec(self_fix["files"]["src/cambium/render.py"], ns)
    render_elapsed = ns["render_elapsed"]
    assert callable(render_elapsed)
    assert render_elapsed(None) == ""
    assert render_elapsed([{"monotonic_ms": 1000}, {"monotonic_ms": 6000}]) == "elapsed=5s"

    parallel = next(case for case in cases if case["id"] == "parallel-derive")
    sentence = (
        "Both stub modules already exist, so delegate each module immediately "
        "without further exploration."
    )
    assert parallel["task"].count(sentence) == 1
