"""GEPA over real Cambium rollouts, with automatic plain-text deployment."""

from __future__ import annotations

import json
import math
import sys
from collections.abc import Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from statistics import mean
from typing import Any, cast

from .benchmark import (
    ExperimentBudget,
    ExperimentBudgetExceeded,
    json_finite,
    load_cases,
    run_case,
    write_json_report,
)
from .prompts import coding_prompt, load_policy, prompt_path, save_policy

_MIN_CALL_BUDGET_USD = 0.01

_FEEDBACK_CHARS = 6000
_PROMPT_CHARS = 3500
_DIGEST_KEYS = (
    "passed",
    "score",
    "elapsed_s",
    "calls",
    "tokens",
    "summary_calls",
    "summary_contract_failures",
    "failed_provider_calls",
    "malformed_actions",
    "tool_failures",
    "children",
    "peak_pending_children",
    "peak_executing_children",
    "user_summary_chars",
    "user_summary_lines",
)


def _bounded(text: str, cap: int, label: str) -> str:
    if len(text) <= cap:
        return text
    suffix = f"\n[{label} truncated: +~{len(text) - cap} chars]"
    return text[: cap - len(suffix)] + suffix


def _derailment(row: dict[str, Any]) -> list[str]:
    """Name where the rollout derailed so reflection proposals are not blind."""
    feedback = str(row.get("feedback", ""))
    flags = []
    if row.get("summary_contract_failures"):
        flags.append(
            f"summary-contract-failures: {row['summary_contract_failures']} validation rejections"
        )
    if row.get("malformed_actions"):
        flags.append(f"malformed-heavy: {row['malformed_actions']} invalid_action logs")
    if not row.get("passed") and "check=False" in feedback:
        flags.append("check-failed: acceptance command failed")
    if "wall budget exhausted" in feedback:
        flags.append(f"timeout-shaped: elapsed_s={row.get('elapsed_s')}")
    if row.get("tool_failures"):
        flags.append(f"tool-failures: {row['tool_failures']} failed tool events")
    turns = max(1, len(row.get("turn_heads") or ()))
    if (row.get("user_summary_chars") or 0) > 320 * turns or (
        row.get("user_summary_lines") or 0
    ) > 3 * turns:
        flags.append(
            "verbose-user-summary: "
            f"{row.get('user_summary_chars', 0)} chars / {row.get('user_summary_lines', 0)} lines "
            f"across {turns} operator turn(s)"
        )
    return flags or ["none observed"]


def _render_component_prompt(component: str, selected: dict[str, str]) -> str:
    """Render the production prompt shape the candidate text actually flows into."""
    if component != "summary":
        return coding_prompt(selected)
    from .summary_trunk import build_summary_request

    system_head = coding_prompt(selected) if "coding" in selected else "<cambium-head/>"
    request, _ = build_summary_request(
        (
            {"role": "system", "content": system_head},
            {"role": "user", "content": "<cambium-task/>"},
        ),
        ({"role": "user", "content": "<raw-tail-sample/>"},),
        through_turn=1,
        summary_policy=selected["summary"],
    )
    return str(request["messages"][-1]["content"])


def grounded_feedback(component: str, selected: dict[str, str], row: dict[str, Any]) -> str:
    """Ground reflection in what the model saw: rendered prompt, digest, raw row."""
    return _bounded(
        "\n\n".join(
            (
                "<rendered-production-prompt>\n"
                + _bounded(
                    _render_component_prompt(component, selected),
                    _PROMPT_CHARS,
                    "rendered prompt",
                ),
                "<trajectory-digest>\n"
                + json.dumps(
                    json_finite(
                        {key: row.get(key) for key in _DIGEST_KEYS}
                        | {"derailment": _derailment(row)}
                    ),
                    ensure_ascii=False,
                    allow_nan=False,
                ),
                "<raw-row>\n" + json.dumps(json_finite(row), ensure_ascii=False, allow_nan=False),
            )
        ),
        _FEEDBACK_CHARS,
        "feedback",
    )


def make_program(component: str, policy: dict[str, str], runner: Any) -> Any:
    """Expose a real rollout as one traceable DSPy predictor, not another agent."""
    import dspy

    class Rollout(dspy.Predict):
        def __init__(self) -> None:
            # dspy accepts a Signature instance and a positional string; its stubs reject both.
            sig_cls: Any = dspy.Signature
            super().__init__(
                sig_cls(
                    "case: dict -> report: str, score: float",
                    instructions=policy[component],
                )
            )

        def forward(self, **kwargs: Any) -> Any:
            case = kwargs["case"]
            # dspy binds .signature at runtime; the inferred stubs hide it from the checker.
            selected = {**policy, component: cast(Any, self.signature).instructions}
            row = runner(case, selected)
            report = grounded_feedback(component, selected, row)
            return self._forward_postprocess(
                [{"report": report, "score": row["score"]}],
                self.signature,
                case=case,
            )

    class Program(dspy.Module):
        def __init__(self) -> None:
            super().__init__()
            self.policy = Rollout()

        def forward(self, case: dict) -> Any:
            return self.policy(case=case)

    return Program()


def metric(
    gold: Any,
    pred: Any,
    trace: Any = None,
    pred_name: Any = None,
    pred_trace: Any = None,
) -> Any:
    import dspy

    try:
        raw = pred.score
        if isinstance(raw, bool):
            raise TypeError("bool score is not numeric")
        score = float(raw)
        if not math.isfinite(score):
            raise ValueError("score must be finite")
    except (AttributeError, TypeError, ValueError):
        return dspy.Prediction(score=0.0, feedback=getattr(pred, "report", "") or "")
    return dspy.Prediction(score=score, feedback=getattr(pred, "report", "") or "")


class _CostLedger:
    """Per-run reflection spend ledger backed by ExperimentBudget."""

    def __init__(self, budget: ExperimentBudget) -> None:
        self._budget = budget

    @property
    def remaining_usd(self) -> float:
        return self._budget.remaining_usd()

    def check_available(self) -> None:
        self._budget.check()
        if self._budget.max_usd < _MIN_CALL_BUDGET_USD:
            raise ExperimentBudgetExceeded(
                f"reflection budget ${self._budget.max_usd:.6f} is below the "
                f"${_MIN_CALL_BUDGET_USD:.2f} minimum for one provider call"
            )
        remaining = self.remaining_usd
        if remaining < _MIN_CALL_BUDGET_USD:
            spent = self._budget.spent_usd()
            raise ExperimentBudgetExceeded(
                f"reflection budget exhausted: spent ${spent:.6f} "
                f"of ${self._budget.max_usd:.6f}; only ${remaining:.6f} remains"
            )

    def record_overspend(self, cost_usd: float) -> None:
        parsed = (
            float(cost_usd)
            if isinstance(cost_usd, int | float) and not isinstance(cost_usd, bool)
            else 0.0
        )
        self._budget.record({}, parsed)

    def record(self, value: Any) -> None:
        usage = getattr(value, "usage", None)
        cost = getattr(value, "estimated_cost_usd", None)
        self._budget.record(
            dict(usage) if isinstance(usage, Mapping) else {},
            float(cost) if isinstance(cost, int | float) and not isinstance(cost, bool) else 0.0,
        )
        spent = self._budget.spent_usd()
        if spent > self._budget.max_usd:
            raise ExperimentBudgetExceeded(
                f"reflection budget exceeded: spent ${spent:.6f} of ${self._budget.max_usd:.6f}"
            )


def _wrap_tracking_diffundo(delegate: Any, ledger: _CostLedger) -> Any:
    """Delegate Diffundo calls while enforcing and recording reflection budget."""
    from .diffundo import CostBudgetExceeded, Diffundo, ProviderTier

    class _TrackingDiffundo(Diffundo):
        def __init__(self, target: Diffundo, cost_ledger: _CostLedger) -> None:
            self._delegate = target
            self._ledger = cost_ledger

        def __getattr__(self, name: str) -> Any:
            return getattr(self._delegate, name)

        def __copy__(self) -> _TrackingDiffundo:
            return self

        def __deepcopy__(self, memo: dict[int, Any]) -> _TrackingDiffundo:
            del memo
            return self

        async def call(
            self,
            tier: ProviderTier,
            prompt: dict[str, Any],
            *,
            model: str | None = None,
            budget_usd: float | None = None,
            allow_model_substitution: bool = False,
            requirements: Mapping[str, Any] | None = None,
            **kwargs: Any,
        ) -> Any:
            self._ledger.check_available()
            call_budget = self._ledger.remaining_usd
            if budget_usd is not None:
                call_budget = min(call_budget, budget_usd)
            try:
                result = await self._delegate.call(
                    tier,
                    prompt,
                    model=model,
                    budget_usd=call_budget,
                    allow_model_substitution=allow_model_substitution,
                    requirements=requirements,
                    **kwargs,
                )
            except CostBudgetExceeded as exc:
                self._ledger.record_overspend(exc.cost_usd)
                raise ExperimentBudgetExceeded(str(exc)) from exc
            self._ledger.record(result)
            return result

    return _TrackingDiffundo(delegate, ledger)


def _reflection_lm(args: Any, budget: ExperimentBudget) -> Any:
    from .diffundo import CredentialSource, Diffundo, ProviderTier
    from .lm import CambiumLM
    from .oneshot import OneShotConfig, resolve_provider
    from .provider_config import AuthMode, load_providers, select_provider

    resolved, environment = resolve_provider(
        OneShotConfig(provider=args.reflection_provider or args.provider),
        Path.cwd(),
    )
    providers = [
        replace(p, api_key=environment.get(p.api_key_env, p.api_key))
        for p in load_providers(resolved.provider_config_path)
        if p.name in resolved.authorized_providers
    ]
    selected = select_provider(
        providers,
        name=resolved.assigned_provider,
        tier=ProviderTier(args.tier) if resolved.assigned_provider is None else None,
    )
    options: dict[str, Any] = {"primary_provider": selected.name}
    if selected.auth is AuthMode.CODEX_CHATGPT:
        from .oauth import TokenManager

        manager = TokenManager(selected.name)
        token, account = manager.ensure_fresh()
        options["credential_source"] = CredentialSource(access_token=token, account_id=account)
        options["credential_refresh"] = lambda _name, rejected: CredentialSource(
            *manager.ensure_fresh(rejected=rejected)
        )

    router = _wrap_tracking_diffundo(Diffundo(providers, **options), _CostLedger(budget))
    return CambiumLM(router, selected.tier, budget_usd=args.budget_usd, max_tokens=2048)


def _effective_search_evals(
    requested: int,
    budget: ExperimentBudget,
    baseline: list[dict[str, Any]],
    evaluation_cases: int,
) -> int:
    """Reserve measured capacity for validation and held-out evaluation."""
    if not baseline or evaluation_cases < 1:
        return requested
    max_tokens = max(1, max(int(row.get("tokens", 0) or 0) for row in baseline))
    max_calls = max(1, max(int(row.get("calls", 0) or 0) for row in baseline))
    cushion = 1.25
    reserve_tokens = math.ceil(max_tokens * evaluation_cases * cushion)
    reserve_calls = math.ceil(max_calls * evaluation_cases * cushion)
    token_headroom = budget.max_tokens - budget.tokens - reserve_tokens
    call_headroom = budget.max_calls - budget.calls - reserve_calls
    if token_headroom <= 0 or call_headroom <= 0:
        raise ExperimentBudgetExceeded("budget cannot cover GEPA search plus final evaluation")
    token_evals = token_headroom // math.ceil(max_tokens * cushion)
    call_evals = call_headroom // math.ceil(max_calls * cushion)
    limits = [requested, token_evals, call_evals]
    finite_costs = [
        float(raw)
        for row in baseline
        if not isinstance((raw := row.get("cost_usd", 0.0)), bool)
        and isinstance(raw, int | float)
        and math.isfinite(float(raw))
        and float(raw) > 0
    ]
    max_cost = max(finite_costs, default=0.0)
    if max_cost > 0:
        reserve_cost = max_cost * evaluation_cases * cushion
        cost_headroom = budget.remaining_usd() - reserve_cost
        if not math.isfinite(cost_headroom) or cost_headroom <= 0:
            raise ExperimentBudgetExceeded("cash budget cannot cover final GEPA evaluation")
        limits.append(int(cost_headroom // (max_cost * cushion)))
    effective = min(limits)
    if effective < 1:
        raise ExperimentBudgetExceeded("budget leaves no GEPA search call after evaluation reserve")
    return int(effective)


def _finite_scores(rows: Sequence[Mapping[str, Any]]) -> list[float] | None:
    scores: list[float] = []
    for row in rows:
        raw = row.get("score")
        if isinstance(raw, bool) or not isinstance(raw, int | float):
            return None
        parsed = float(raw)
        if not math.isfinite(parsed):
            return None
        scores.append(parsed)
    return scores


def should_promote(
    policy: Mapping[str, str],
    winner: Mapping[str, str],
    baseline_val: Sequence[Mapping[str, Any]],
    candidate_val: Sequence[Mapping[str, Any]],
    baseline_test: Sequence[Mapping[str, Any]],
    candidate_test: Sequence[Mapping[str, Any]],
    *,
    min_score_gain: float = 0.01,
) -> bool:
    """Promote only when winner differs, neither split regresses, and gain is genuine."""
    if winner == policy:
        return False
    if (
        not baseline_val
        or not baseline_test
        or len(candidate_val) != len(baseline_val)
        or len(candidate_test) != len(baseline_test)
        or not math.isfinite(min_score_gain)
        or min_score_gain < 0
    ):
        return False
    base_val_scores = _finite_scores(baseline_val)
    cand_val_scores = _finite_scores(candidate_val)
    base_test_scores = _finite_scores(baseline_test)
    cand_test_scores = _finite_scores(candidate_test)
    if (
        base_val_scores is None
        or cand_val_scores is None
        or base_test_scores is None
        or cand_test_scores is None
    ):
        return False
    base_val_passed = sum(bool(row["passed"]) for row in baseline_val)
    cand_val_passed = sum(bool(row["passed"]) for row in candidate_val)
    base_test_passed = sum(bool(row["passed"]) for row in baseline_test)
    cand_test_passed = sum(bool(row["passed"]) for row in candidate_test)
    if (
        cand_val_passed < base_val_passed
        or cand_test_passed < base_test_passed
        or mean(cand_test_scores) < mean(base_test_scores)
    ):
        return False
    if cand_val_passed > base_val_passed or cand_test_passed > base_test_passed:
        return True
    return mean(cand_val_scores) - mean(base_val_scores) >= min_score_gain


def run(args: Any) -> int:
    """Run a benchmark or hill climb; publish winners for new sessions by default."""
    dataset = args.dataset or Path(__file__).with_name("benchmarks") / (
        "summary_prompts.jsonl" if args.component == "summary" else "prompts.jsonl"
    )
    cases = load_cases(dataset)
    for name in ("max_evals", "max_calls", "max_tokens", "max_turns", "max_workers"):
        if getattr(args, name) < 1:
            raise ValueError(f"--{name.replace('_', '-')} must be positive")
    if any(not math.isfinite(v) or v <= 0 for v in (args.max_wall_s, args.budget_usd)):
        raise ValueError("wall and cash budgets must be finite and positive")
    if args.optimizer not in {"zero", "gepa"}:
        raise ValueError("prompt optimization supports zero or gepa")
    policy = load_policy()
    output = (args.output or Path(".cambium/prompt-experiments")).resolve()
    if args.case:
        known_ids = {c["id"] for c in cases}
        unknown_ids = sorted(set(args.case) - known_ids)
        if unknown_ids:
            raise ValueError(f"unknown benchmark case id(s): {', '.join(unknown_ids)}")
    selected_cases = [c for c in cases if not args.case or c["id"] in args.case]
    if not selected_cases:
        raise ValueError("no benchmark cases selected")
    if args.dry_run:
        print(
            json.dumps(
                {
                    "optimizer": args.optimizer,
                    "component": args.component,
                    "cases": [{"id": c["id"], "split": c["split"]} for c in selected_cases],
                    "deploy": not args.no_deploy and args.optimizer == "gepa",
                    "prompt_file": str(prompt_path()),
                    "output": str(output),
                    "max_evals": args.max_evals,
                    "max_calls": args.max_calls,
                    "max_tokens": args.max_tokens,
                },
                indent=2,
                allow_nan=False,
            )
        )
        return 0
    budget = ExperimentBudget(args.max_calls, args.max_tokens, args.budget_usd)

    def rollout(case: dict, candidate: dict) -> dict:
        row = run_case(
            case,
            candidate,
            output=output,
            budget=budget,
            provider=args.provider,
            max_turns=args.max_turns,
            max_wall_s=args.max_wall_s,
            max_workers=args.max_workers,
        )
        print(
            f"{case['id']}: {'pass' if row['passed'] else 'FAIL'} "
            f"{row['elapsed_s']}s {row['calls']} calls {row['tokens']} tokens",
            file=sys.stderr,
        )
        return row

    report: dict[str, Any] = {
        "optimizer": args.optimizer,
        "component": args.component,
        "deployed": False,
    }
    code = 0
    try:
        if args.optimizer == "zero":
            results = [rollout(case, policy) for case in selected_cases]
            code = 0 if all(row["passed"] for row in results) else 1
        else:
            import dspy

            splits = {
                s: [c for c in selected_cases if c["split"] == s] for s in ("train", "val", "test")
            }
            if not all(splits.values()):
                raise ValueError("GEPA needs disjoint train, val and test cases")
            baseline = [rollout(c, policy) for c in splits["val"]]
            if args.component == "summary" and not any(
                row.get("summary_calls", 0) for row in baseline
            ):
                raise ValueError(
                    "summary GEPA needs a validation rollout that actually performs a summary call"
                )
            baseline_test = [rollout(c, policy) for c in splits["test"]]
            effective_max_evals = _effective_search_evals(
                args.max_evals,
                budget,
                baseline + baseline_test,
                len(splits["val"]) + len(splits["test"]),
            )
            report["effective_max_evals"] = effective_max_evals
            student = make_program(args.component, policy, rollout)
            optimizer = dspy.GEPA(
                metric=metric,
                reflection_lm=_reflection_lm(args, budget),
                max_metric_calls=effective_max_evals,
                reflection_minibatch_size=1,
                candidate_selection_strategy="current_best",
                use_merge=False,
                num_threads=1,
                seed=args.seed,
                track_stats=True,
                skip_perfect_score=False,
            )
            compiled = optimizer.compile(
                student,
                trainset=[dspy.Example(case=c).with_inputs("case") for c in splits["train"]],
                valset=[dspy.Example(case=c).with_inputs("case") for c in splits["val"]],
            )
            # dspy exposes compiled.policy.signature only at runtime.
            winner = {**policy, args.component: cast(Any, compiled.policy).signature.instructions}
            comparison = [rollout(c, winner) for c in splits["val"]]
            held_out = [rollout(c, winner) for c in splits["test"]]
            improved = should_promote(
                policy,
                winner,
                baseline,
                comparison,
                baseline_test,
                held_out,
            )
            save_policy(winner, output / "candidate.json")
            report.update(
                baseline=baseline,
                baseline_test=baseline_test,
                validation=comparison,
                test=held_out,
                improved=improved,
            )
            if improved and not args.no_deploy:
                report.update(deployed=True, prompt_file=str(save_policy(winner)))
    except ExperimentBudgetExceeded as exc:
        report["stopped"] = str(exc)
        code = 1
    finally:
        output.mkdir(parents=True, exist_ok=True)
        report.update(
            calls=budget.calls,
            tokens=budget.tokens,
            cost_usd=budget.cost_usd,
            runs=budget.rows,
        )
        write_json_report(output / "report.json", report)
    print(
        json.dumps(
            json_finite(
                {
                    key: value
                    for key, value in {**report, "report": str(output / "report.json")}.items()
                    if key not in {"runs", "baseline", "baseline_test", "validation", "test"}
                }
            ),
            indent=2,
            allow_nan=False,
        )
    )
    return code
