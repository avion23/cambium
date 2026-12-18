"""Regression and invariant tests for Wave 1 (CLI, Doctor, Oneshot, Results, Stats,
Observability, Render, and Eval Harness).
"""

from __future__ import annotations

import asyncio
import itertools
import json
import sqlite3
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from cambium import (
    cli,
    cli_support,
    doctor,
    eval_harness,
    interactive_state,
    observability,
    oneshot,
    render,
    results,
    stats,
    supervisor,
)
from cambium.auth import AuthStore, derived_env_name
from cambium.oauth import OAuthError
from cambium.provider_scheduler import QuotaLedgerError
from cambium.store import EventStore, StoreError


def _write_events(db_path: Path, events: list[dict[str, Any]]) -> None:
    store = EventStore(db_path)
    try:
        for event in events:
            store.append(event)
    finally:
        store.close()


# ---------------------------------------------------------------------------
# 1. doctor.py
# ---------------------------------------------------------------------------


def test_doctor_format_report_skips_short_env_values_and_redacts_secrets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ANTIGRAVITY_ENABLE_CREDENTIAL_IMPORT", "1")
    monkeypatch.setenv("CAMBIUM_TEST_TOKEN_BOOL", "false")
    monkeypatch.setenv("CAMBIUM_TEST_API_KEY", "sk-real-secret-token-999")
    checks = [
        doctor.Check(
            "Python version",
            doctor.Status.PASS,
            "3.14.7 (>= 3.12), false flag, leaked=sk-real-secret-token-999",
        )
    ]
    report = doctor.format_report(checks)
    assert "3.14.7 (>= 3.12)" in report
    assert "false flag" in report
    assert "sk-real-secret-token-999" not in report
    assert "leaked=***" in report


def test_doctor_default_sample_includes_model_and_repo_routing_state(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.delenv("CAMBIUM_PROVIDERS", raising=False)
    monkeypatch.delenv("CAMBIUM_ROUTING_STATE", raising=False)
    monkeypatch.setattr(doctor, "DEFAULT_PROVIDER_PATH", tmp_path / "missing-providers.json")

    # Default sample includes model on every provider.
    source, providers = doctor._doctor_providers(tmp_path)
    assert source == "default sample"
    assert providers
    assert all(p.model for p in providers)

    # Repo-scoped cwd/.cambium/routing-state.json is consulted when CAMBIUM_ROUTING_STATE is unset.
    first = providers[0].name
    routing_file = tmp_path / ".cambium" / "routing-state.json"
    debt_store = doctor.DebtStore(routing_file)
    debt_store.record(
        {
            "provider": first,
            "failure_reason": "auth_error:401",
        }
    )
    debt_store.save()
    _status, detail = doctor.check_provider_env(tmp_path)
    assert f"{first}(model={providers[0].model})=" in detail
    assert "(disabled: auth_error:401)" in detail


def test_doctor_check_oauth_live_catches_client_id_oauth_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    providers_file = tmp_path / "providers.json"
    providers_file.write_text(
        json.dumps(
            {
                "providers": [
                    {
                        "name": "codex",
                        "auth": "codex_chatgpt",
                        "protocol": "codex_responses",
                        "tier": "strong",
                        "model": "gpt-5.4",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("CAMBIUM_PROVIDERS", str(providers_file))

    def _raise_oauth(_explicit: str | None) -> str:
        raise OAuthError("invalid codex client id")

    monkeypatch.setattr(doctor, "resolve_codex_client_id", _raise_oauth)
    status, detail = doctor.check_oauth_live(tmp_path)
    assert status is doctor.Status.FAIL
    assert "invalid codex client id" in detail


# ---------------------------------------------------------------------------
# 2. cli.py & cli_support.py
# ---------------------------------------------------------------------------


def test_cli_wires_max_workers_on_run_and_max_restarts_on_tui(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured_run: list[oneshot.OneShotConfig] = []

    async def fake_run_oneshot(config: oneshot.OneShotConfig) -> SimpleNamespace:
        captured_run.append(config)
        return SimpleNamespace(exit_code=0, results=())

    monkeypatch.setattr(oneshot, "run_oneshot", fake_run_oneshot)
    monkeypatch.setattr(
        cli,
        "_import_or_fail",
        lambda name, _cmd: oneshot
        if name == "cambium.oneshot"
        else SimpleNamespace(render_text_result=lambda _r: ""),
    )
    args = cli._build_parser().parse_args(["run", "do work", "--max-workers", "4"])
    assert asyncio.run(cli._run_oneshot(args)) == 0
    assert captured_run[0].max_workers == 4

    captured_tui: list[tuple[oneshot.OneShotConfig, int]] = []

    async def fake_run_tui(
        config: oneshot.OneShotConfig, *, quiet: bool = False, max_workers: int = 0
    ) -> int:
        del quiet
        captured_tui.append((config, max_workers))
        return 0

    monkeypatch.setattr(
        cli,
        "_import_or_fail",
        lambda name, _cmd: SimpleNamespace(run_tui=fake_run_tui)
        if name == "cambium.ui.tui"
        else oneshot,
    )
    tui_args = cli._build_parser().parse_args(["tui", "--max-restarts", "3", "--max-workers", "2"])
    assert asyncio.run(cli._run_tui(tui_args)) == 0
    assert captured_tui[0][0].max_restarts == 3
    assert captured_tui[0][0].max_workers == 2
    assert captured_tui[0][1] == 2


def test_safe_argument_parser_allows_run_double_dash_and_blocks_auth_run(capsys: Any) -> None:
    parser = cli._build_parser()
    parsed = parser.parse_args(["run", "--", "-fix-leading-dash"])
    assert parsed.command == "run"
    assert parsed.prompt == "-fix-leading-dash"

    with pytest.raises(SystemExit):
        parser.parse_args(["auth", "run", "--", "supervisor", "--session-dir", "s", "--demo"])
    capsys.readouterr()


def test_non_negative_int_error_message_and_task_provider_env_validation(
    monkeypatch: pytest.MonkeyPatch, capsys: Any
) -> None:
    with pytest.raises(Exception, match="must be a non-negative integer"):
        cli_support.non_negative_int("-1")
    with pytest.raises(Exception, match="must be a positive integer"):
        cli_support.positive_int("0")

    monkeypatch.setenv("CAMBIUM_TASK_PROVIDER", ":missing-provider")
    with pytest.raises(ValueError, match="CAMBIUM_TASK_PROVIDER is invalid"):
        cli_support.task_provider_argument(None)

    assert cli.main(["run", "hello"]) == cli_support.ExitCode.USAGE
    assert "CAMBIUM_TASK_PROVIDER" in capsys.readouterr().err


def test_guarded_distinguishes_value_error_from_operational_errors_and_main_handles_sigint(
    monkeypatch: pytest.MonkeyPatch, capsys: Any
) -> None:
    args = SimpleNamespace(command="quota")

    def raise_value(_a: Any) -> int:
        raise ValueError("bad flag")

    def raise_os(_a: Any) -> int:
        raise OSError("disk full")

    def raise_sqlite(_a: Any) -> int:
        raise sqlite3.OperationalError("locked")

    def raise_store(_a: Any) -> int:
        raise StoreError("corrupt")

    def raise_quota(_a: Any) -> int:
        raise QuotaLedgerError("ledger error")

    assert asyncio.run(cli._guarded(args, raise_value, cli_support.ExitCode.USAGE)) == 2
    for fn in (raise_os, raise_sqlite, raise_store, raise_quota):
        assert asyncio.run(cli._guarded(args, fn, cli_support.ExitCode.USAGE)) == 1
    capsys.readouterr()

    async def raise_interrupt(_argv: list[str] | None = None) -> int:
        raise KeyboardInterrupt

    monkeypatch.setattr(cli, "async_main", raise_interrupt)
    assert cli.main(["version"]) == cli_support.ExitCode.INTERRUPTED


def test_session_resume_supports_session_dir_and_loads_auth_store_credentials(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    isolated_auth = AuthStore(tmp_path / "auth" / "auth.json")
    isolated_auth.set_provider("zai", "sk-stored-zai-secret-12345")
    monkeypatch.setattr(cli, "AuthStore", lambda: isolated_auth)

    providers_file = tmp_path / "providers.json"
    providers_file.write_text(
        json.dumps(
            {
                "providers": [
                    {
                        "name": "zai",
                        "tier": "fast",
                        "model": "glm-4.7",
                        "base_url": "http://127.0.0.1:1/v1",
                        "api_key_env": derived_env_name("zai"),
                    }
                ]
            }
        ),
        encoding="utf-8",
    )

    sessions_root = tmp_path / "sessions"
    session_dir = sessions_root / "run-001"
    session_dir.mkdir(parents=True)
    plan = {
        "tasks": [
            {
                "task_id": "oneshot",
                "task": "resume me",
                "repo": str(tmp_path),
                "worktree_path": str(session_dir / "wt"),
                "branch": "wt-oneshot",
                "provider_config_path": str(providers_file),
                "authorized_providers": ["zai"],
                "assigned_provider": "zai",
                "provider_env_keys": [derived_env_name("zai")],
            }
        ]
    }
    (session_dir / "plan.json").write_text(json.dumps(plan), encoding="utf-8")

    captured: dict[str, Any] = {}

    async def fake_run_plan(sdir: Path, loaded_plan: Any, **kwargs: Any) -> supervisor.PlanResult:
        captured["session_dir"] = sdir
        captured["plan"] = loaded_plan
        captured["provider_environment"] = kwargs.get("provider_environment")
        return supervisor.PlanResult(
            results=(supervisor.TaskResult(task_id="oneshot", status="succeeded", exit_code=0),)
        )

    monkeypatch.setattr(supervisor, "run_plan", fake_run_plan)
    rc = cli.main(["session", "resume", "--session-dir", str(sessions_root), "run-001"])
    assert rc == 0
    assert captured["session_dir"] == session_dir.resolve()
    assert captured["provider_environment"] == {
        derived_env_name("zai"): "sk-stored-zai-secret-12345"
    }


# ---------------------------------------------------------------------------
# 3. oneshot.py
# ---------------------------------------------------------------------------


def test_oneshot_preserves_flock_file_and_passes_max_workers(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / ".git").mkdir()
    session_dir = tmp_path / "sess"
    session_dir.mkdir()
    routing_path = repo / ".cambium" / "routing-state.json"
    lock_path = routing_path.with_name(f".{routing_path.name}.lock")
    lock_path.parent.mkdir(parents=True)
    lock_path.write_text("", encoding="ascii")
    before_inode = lock_path.stat().st_ino

    captured: dict[str, Any] = {}

    async def fake_run_resolved_plan(
        config: oneshot.OneShotConfig,
        target_repo: Path,
        target_session: Path,
        plan: dict[str, Any],
        provider_env: dict[str, str],
        *,
        reject_reused_session: bool,
        on_event: Any = None,
        max_concurrent_tasks: int | None = None,
    ) -> SimpleNamespace:
        del config, target_repo, target_session, plan, provider_env, reject_reused_session, on_event
        captured["max_concurrent_tasks"] = max_concurrent_tasks
        return SimpleNamespace(exit_code=0, results=())

    monkeypatch.setattr(oneshot, "_git_stdout", lambda *_a, **_k: "deadbeef")
    monkeypatch.setattr(oneshot, "run_resolved_plan", fake_run_resolved_plan)
    config = oneshot.OneShotConfig(
        prompt="hello",
        repo=repo,
        session_root=session_dir,
        routing_state_path=routing_path,
        target_file="a.txt",
        marker="m",
        branch="keep-branch",
        max_workers=5,
    )
    result = asyncio.run(oneshot.run_oneshot(config))
    assert result.exit_code == 0
    assert captured["max_concurrent_tasks"] == 5
    assert lock_path.exists()
    assert lock_path.stat().st_ino == before_inode


def test_oneshot_reject_nested_ephemeral_uses_effective_home_and_env_hint(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fake_home = tmp_path / "custom-home"
    nested_wt = fake_home / ".cambium" / "sessions" / "s1" / "wt"
    nested_wt.mkdir(parents=True)
    monkeypatch.setenv("CAMBIUM_SESSION_ID", str(tmp_path / "other-session"))
    monkeypatch.delenv("CAMBIUM_SESSION_DIR", raising=False)
    monkeypatch.delenv("CAMBIUM_ALLOW_NESTED_EPHEMERAL", raising=False)
    monkeypatch.setattr(oneshot, "effective_home", lambda: fake_home)

    with pytest.raises(ValueError, match="CAMBIUM_ALLOW_NESTED_EPHEMERAL=1"):
        oneshot._reject_nested_ephemeral(nested_wt)


def test_oneshot_interactive_observed_metrics_separates_timed_and_untimed_output(
    tmp_path: Path,
) -> None:
    manifest = tmp_path / ".cambium" / "interactive.json"
    manifest.parent.mkdir(parents=True, exist_ok=True)
    manifest.write_text(
        json.dumps({"schema": interactive_state.INTERACTIVE_SCHEMA, "branch_start_turn": 0}),
        encoding="utf-8",
    )
    turn_dir = tmp_path / "turn-0001"
    _write_events(
        turn_dir / ".cambium" / "events.db",
        [
            {
                "kind": "usage_event",
                "task_id": "t",
                "payload": {
                    "provider": "p",
                    "model": "m",
                    "latency_s": 2.0,
                    "usage": {"output_tokens": 100},
                },
            },
            {
                "kind": "usage_event",
                "task_id": "t",
                "payload": {
                    "provider": "p",
                    "model": "m",
                    # Untimed call: must count toward largest_turn_output, NOT tokens/s numerator.
                    "usage": {"output_tokens": 900},
                },
            },
        ],
    )
    rate, largest = oneshot._interactive_observed_metrics(tmp_path, provider="p", model="m")
    assert rate == pytest.approx(50.0)
    assert largest == pytest.approx(1000.0)


def test_oneshot_model_selection_prefers_authorized_and_dedups_pinned_env_key(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    providers_file = tmp_path / "providers.json"
    providers_file.write_text(
        json.dumps(
            {
                "providers": [
                    {
                        "name": "unauth-first",
                        "tier": "strong",
                        "model": "shared-model",
                        "base_url": "http://127.0.0.1:1/v1",
                        "api_key_env": derived_env_name("unauth-first"),
                    },
                    {
                        "name": "auth-second",
                        "tier": "strong",
                        "model": "shared-model",
                        "base_url": "http://127.0.0.1:2/v1",
                        "api_key_env": derived_env_name("auth-second"),
                        "api_key": "k-pinned-winner",
                    },
                ]
            }
        ),
        encoding="utf-8",
    )
    empty_store = AuthStore(tmp_path / "missing-auth.json")
    resolved, env = oneshot.resolve_provider(
        oneshot.OneShotConfig(
            prompt="hello",
            repo=repo,
            model="shared-model",
            provider_config_path=providers_file,
            routing_state_path=tmp_path / "routing.json",
        ),
        repo,
        auth_store=empty_store,
    )
    assert resolved.provider == "auth-second"
    assert resolved.provider_env_keys == (derived_env_name("auth-second"),)
    assert env[derived_env_name("auth-second")] == "k-pinned-winner"

    # _collect_provider_env deduplicates shared api_key_env and lets the pinned provider win.
    p_pinned = SimpleNamespace(
        name="p-pinned",
        auth=oneshot.AuthMode.API_KEY,
        api_key_env="CAMBIUM_PROVIDER_SHARED_API_KEY",
        api_key="k-pinned-winner",
    )
    p_later = SimpleNamespace(
        name="p-later",
        auth=oneshot.AuthMode.API_KEY,
        api_key_env="CAMBIUM_PROVIDER_SHARED_API_KEY",
        api_key="k-later-overwrite",
    )
    collected_env, collected_keys = oneshot._collect_provider_env(
        [p_pinned, p_later], empty_store, pinned=p_pinned
    )
    assert collected_keys == ("CAMBIUM_PROVIDER_SHARED_API_KEY",)
    assert collected_env == {"CAMBIUM_PROVIDER_SHARED_API_KEY": "k-pinned-winner"}


# ---------------------------------------------------------------------------
# 4. results.py
# ---------------------------------------------------------------------------


def test_results_final_diff_rejects_lone_surrogate_and_flag_rejects_non_finite() -> None:
    with pytest.raises(ValueError, match="invalid Unicode"):
        results.final_diff("diff --git a/x b/x\n+\udc80\n")

    assert results._flag(float("nan")) is None
    assert results._flag(float("inf")) is None
    assert results._flag(float("-inf")) is None
    assert results._flag(1.0) is True
    assert results._flag(0.0) is False


# ---------------------------------------------------------------------------
# 5. stats.py
# ---------------------------------------------------------------------------


def test_stats_percentile_validates_domain_and_session_usage_guards_negative_turns(
    tmp_path: Path,
) -> None:
    with pytest.raises(ValueError):
        stats.percentile([], 0.5)
    for bad_q in (-0.1, 1.1, float("nan"), float("inf"), True):
        with pytest.raises(ValueError):
            stats.percentile([1.0, 2.0, 3.0], bad_q)
    for bad_vals in ([1.0, float("nan")], [1.0, float("inf")], [1.0, float("-inf")]):
        with pytest.raises(ValueError):
            stats.percentile(bad_vals, 0.5)
    assert stats.percentile([10.0, 20.0, 30.0, 40.0], 0.5) == pytest.approx(25.0)

    _write_events(
        tmp_path / ".cambium" / "events.db",
        [
            {
                "kind": "usage_event",
                "task_id": "t1",
                "payload": {
                    "turn": -3,
                    "provider": "zai",
                    "usage": {"input_tokens": 100, "output_tokens": 50},
                },
            }
        ],
    )
    breakdown = stats.session_usage_breakdown(tmp_path)
    assert breakdown is not None
    assert breakdown.total.turns is None
    assert breakdown.total.total_tokens == 150


# ---------------------------------------------------------------------------
# 6. observability.py & render.py
# ---------------------------------------------------------------------------


def test_observability_clock_domains_seq_rejected_context_shrink_and_session_rate() -> None:
    state = observability.ObservabilityState()
    # Unsequenced live event must not advance durable last_seq or drop seq=1..n.
    state.apply(
        {
            "kind": "heartbeat",
            "task_id": "root",
            "ts": 1_700_000_000.0,
            "payload": {"phase": "waiting"},
        }
    )
    assert state.last_seq == 0

    events = [
        {
            "seq": 1,
            "kind": "task_assigned",
            "task_id": "root",
            "monotonic_ms": 1_000,
            "payload": {},
        },
        {
            "seq": 2,
            "kind": "usage_event",
            "task_id": "root",
            "monotonic_ms": 2_000,
            "payload": {
                "latency_s": 2.0,
                "active_context_bytes": 5000,
                "active_context_messages": 12,
                "raw_tail_bytes": 4000,
                "summary_trunk_bytes": 1000,
                "usage": {
                    "input_tokens": None,
                    "prompt_tokens": 500,
                    "output_tokens": 100,
                    "total_tokens": None,
                },
            },
        },
        {
            "seq": 3,
            "kind": "context_checkpoint",
            "task_id": "root",
            "monotonic_ms": 2_500,
            "payload": {
                "checkpoint_ref": "root/epoch-001.json",
                "cache_key": {"prefix_bytes": 1200, "message_count": 4},
            },
        },
        {
            "seq": 4,
            "kind": "usage_event",
            "task_id": "root",
            "monotonic_ms": 3_000,
            "payload": {
                "latency_s": 3.0,
                "active_context_bytes": 1600,
                "active_context_messages": 5,
                "raw_tail_bytes": 400,
                "summary_trunk_bytes": 1200,
                "usage": {"input_tokens": 300, "output_tokens": 150},
            },
        },
        {
            "seq": 5,
            "kind": "child_rejected",
            "task_id": "root",
            "monotonic_ms": 3_200,
            "payload": {"child_task_id": "c-rej", "reason": "depth"},
        },
        {
            "seq": 6,
            "kind": "result",
            "task_id": "root",
            "monotonic_ms": 4_000,
            "payload": {"status": "succeeded"},
        },
    ]
    state.extend(events)
    snap = state.snapshot()

    assert snap.last_seq == 6
    # Clock domains never mix (monotonic span 1.0s..4.0s = 3.0s, not 56 years).
    assert snap.elapsed_s == pytest.approx(3.0)
    # _usage_counts fell back past None input_tokens/total_tokens.
    assert snap.input_tokens == 800
    assert snap.output_tokens == 250
    assert snap.total_tokens == 1050
    # Rejected agent counted in failed_agents.
    assert snap.failed_agents == 1
    # Context reflects latest shrunk post-fold values, not monotonic max().
    assert snap.context.active_context_bytes == 1600
    assert snap.context.active_context_messages == 5
    # Completed session reports weighted session output rate (250 / 5.0 = 50.0), not 0.0.
    assert snap.active_agents == 0
    assert snap.output_tokens_per_s == pytest.approx(50.0)


def test_observability_unsequenced_live_usage_after_durable_checkpoint_wins(
    tmp_path: Path,
) -> None:
    ckpt = tmp_path / ".cambium" / "checkpoints" / "root" / "epoch-001.json"
    ckpt.parent.mkdir(parents=True)
    ckpt.write_text(
        json.dumps(
            {
                "provider_messages": [
                    {"role": "system", "content": "sys"},
                    {"role": "user", "content": "task"},
                    {"role": "assistant", "content": "x" * 2000},
                ],
                "continuation_suffix": [],
            }
        ),
        encoding="utf-8",
    )
    state = observability.ObservabilityState()
    state.apply(
        {
            "seq": 50,
            "kind": "context_checkpoint",
            "task_id": "root",
            "monotonic_ms": 1_000,
            "payload": {
                "checkpoint_ref": "root/epoch-001.json",
                "cache_key": {"prefix_bytes": 2100, "message_count": 3},
            },
        }
    )
    # Unsequenced live usage_event arrives AFTER durable seq=50 checkpoint.
    state.apply(
        {
            "kind": "usage_event",
            "task_id": "root",
            "monotonic_ms": 2_000,
            "payload": {
                "active_context_bytes": 900,
                "active_context_messages": 2,
                "summary_trunk_bytes": 600,
                "raw_tail_bytes": 300,
                "usage": {"input_tokens": 200, "output_tokens": 50},
            },
        }
    )
    snap = state.snapshot(session_dir=tmp_path)
    assert snap.last_seq == 50
    assert snap.context.active_context_bytes == 900
    assert snap.context.active_context_messages == 2
    assert snap.context.summary_trunk_bytes == 600
    assert snap.context.raw_tail_bytes == 300


def test_render_usage_breakdown_dict_inputs_and_non_finite_guards() -> None:
    total = {"calls": 2, "input_tokens": 100, "output_tokens": 50, "total_tokens": 150}
    rendered = render.render_usage_breakdown(
        {
            "total": total,
            "by_task": {"root": total},
            "by_provider": {"zai": total},
        }
    )
    assert "usage: stats:" in rendered
    assert "root: stats:" in rendered
    assert "zai: stats:" in rendered

    assert render._scalar(float("nan")) == "?"
    assert render._scalar(float("inf")) == "?"
    assert render._scalar([float("nan")]) != ""
    tool_line = render._format_tool_event(
        {"tool": "run_shell", "cmd": "ls", "ok": True, "duration_ms": float("nan")}
    )
    assert "nan" not in tool_line.lower()
    assert tool_line.endswith("?")


# ---------------------------------------------------------------------------
# 7. eval_harness.py
# ---------------------------------------------------------------------------


def test_eval_harness_delegated_status_recovered_merge_single_failure_and_clamped_cache(
    tmp_path: Path,
) -> None:
    # 1. Completed delegated run reports succeeded, not suspended.
    delegated_dir = tmp_path / "delegated"
    _write_events(
        delegated_dir / ".cambium" / "events.db",
        [
            {"kind": "task_assigned", "task_id": "oneshot", "monotonic_ms": 100, "payload": {}},
            {
                "kind": "result",
                "task_id": "oneshot",
                "monotonic_ms": 200,
                "payload": {"status": "suspended"},
            },
            {
                "kind": "child_admitted",
                "task_id": "oneshot",
                "monotonic_ms": 210,
                "payload": {"child_task_id": "child-1"},
            },
            {"kind": "task_assigned", "task_id": "child-1", "monotonic_ms": 220, "payload": {}},
            {
                "kind": "result",
                "task_id": "child-1",
                "monotonic_ms": 400,
                "payload": {"status": "succeeded"},
            },
            {
                "kind": "context_resume",
                "task_id": "oneshot",
                "monotonic_ms": 450,
                "payload": {"epoch": 1},
            },
            {
                "kind": "usage_event",
                "task_id": "oneshot",
                "monotonic_ms": 500,
                "payload": {
                    # Anthropic-style disjoint cache_read is additive to input_tokens.
                    "usage": {
                        "input_tokens": 100,
                        "cache_read_input_tokens": 10_000,
                        "output_tokens": 200,
                    }
                },
            },
            {
                "kind": "result",
                "task_id": "oneshot",
                "monotonic_ms": 600,
                "payload": {"status": "succeeded"},
            },
            {
                "kind": "session_ended",
                "monotonic_ms": 700,
                "payload": {
                    "session_status": "ended",
                    "results": {"oneshot": "succeeded", "child-1": "succeeded"},
                },
            },
        ],
    )
    m = eval_harness.inspect_session(delegated_dir)
    assert m["status"] == "succeeded"
    assert m["tasks_succeeded"] == 2
    assert m["tasks_suspended"] == 0
    assert m["tasks_failed"] == 0
    assert m["cached_tokens"] == 10_000
    assert m["input_tokens"] == 10_100
    assert m["uncached_input_tokens"] == 100
    assert m["cache_hit_rate"] == pytest.approx(10_000 / 10_100)
    assert m["effective_tokens_d"] >= 0.0

    # 2. Single failed task emitting multiple failure events is counted once.
    failed_dir = tmp_path / "failed"
    _write_events(
        failed_dir / ".cambium" / "events.db",
        [
            {"kind": "task_assigned", "task_id": "t1", "monotonic_ms": 100, "payload": {}},
            {"kind": "worker_failed", "task_id": "t1", "monotonic_ms": 200, "payload": {}},
            {"kind": "task_failed", "task_id": "t1", "monotonic_ms": 210, "payload": {}},
            {
                "kind": "result",
                "task_id": "t1",
                "monotonic_ms": 220,
                "payload": {"status": "failed"},
            },
        ],
    )
    mf = eval_harness.inspect_session(failed_dir)
    assert mf["tasks_failed"] == 1
    assert mf["status"] == "failed"

    # 3. Recovered merge is not marked failed.
    recovered_dir = tmp_path / "recovered"
    _write_events(
        recovered_dir / ".cambium" / "events.db",
        [
            {"kind": "task_assigned", "task_id": "t1", "monotonic_ms": 100, "payload": {}},
            {"kind": "merge_failed", "task_id": "t1", "monotonic_ms": 200, "payload": {}},
            {"kind": "merge_committed", "task_id": "t1", "monotonic_ms": 300, "payload": {}},
        ],
    )
    mr = eval_harness.inspect_session(recovered_dir)
    assert mr["tasks_failed"] == 0
    assert mr["tasks_succeeded"] == 1
    assert mr["status"] == "succeeded"


def test_eval_compare_permutation_invariance_simpsons_guard_and_non_finite() -> None:
    def make_summary(
        tag: str, case_trials: dict[str, list[tuple[bool, float, float]]]
    ) -> dict[str, Any]:
        cases: dict[str, Any] = {}
        for cid, items in case_trials.items():
            trials = [
                {
                    "repeat": i,
                    "passed": ok,
                    "wall_s": wall,
                    "effective_tokens_d": d_val,
                    "cache_hit_rate": 0.5,
                }
                for i, (ok, wall, d_val) in enumerate(items, 1)
            ]
            passed = sum(1 for ok, _, _ in items if ok)
            cases[cid] = {
                "case_id": cid,
                "passed": passed,
                "total": len(items),
                "trials": trials,
            }
        return {"tag": tag, "cases": cases}

    # Permutation invariance law: every permutation of [100, 200, 400] gives identical 0% delta.
    base_seq = [(True, 10.0, 100.0), (True, 20.0, 200.0), (True, 40.0, 400.0)]
    base = make_summary("base", {"c1": base_seq})
    seen: set[tuple[Any, ...]] = set()
    for perm in itertools.permutations(base_seq):
        cand = make_summary("cand", {"c1": list(perm)})
        cmp = eval_harness._compare_evals(base, cand)
        assert cmp["median_delta_d_pct"] == 0.0
        assert cmp["verdict"] == "INCONCLUSIVE (within noise)"
        seen.add((cmp["median_delta_d_pct"], cmp["ci_lower"], cmp["ci_upper"], cmp["verdict"]))
    assert len(seen) == 1

    # Simpson's paradox guard: candidate is strictly worse on every case despite more easy trials.
    simpson_base = make_summary(
        "sb",
        {
            "easy": [(True, 10.0, 100.0)],  # 1/1 = 100%
            "hard": [(True, 10.0, 100.0)] * 2 + [(False, 10.0, 100.0)] * 8,  # 2/10 = 20%
        },
    )
    simpson_cand = make_summary(
        "sc",
        {
            "easy": [(True, 10.0, 100.0)] * 9 + [(False, 10.0, 100.0)],  # 9/10 = 90% (worse)
            "hard": [(False, 10.0, 100.0)],  # 0/1 = 0% (worse)
        },
    )
    simpson_cmp = eval_harness._compare_evals(simpson_base, simpson_cand)
    assert simpson_cmp["base_pass_rate"] == pytest.approx(0.6)
    assert simpson_cmp["cand_pass_rate"] == pytest.approx(0.45)
    assert simpson_cmp["verdict"] == "WORSE (quality regression)"

    # Non-finite float guards.
    assert eval_harness._rel_pct(100.0, float("nan")) is None
    assert eval_harness._rel_pct(float("inf"), 100.0) is None
    assert eval_harness._median_or_none([float("nan"), 10.0, float("inf"), 30.0]) == 20.0
    sess_cmp = eval_harness._compare_sessions(
        {"status": "succeeded", "wall_s": float("nan"), "effective_tokens_d": 100.0},
        {"status": "succeeded", "wall_s": 5.0, "effective_tokens_d": float("inf")},
    )
    assert sess_cmp["deltas"]["wall_s"] is None
    assert sess_cmp["deltas"]["delta_d_pct"] is None


def test_eval_run_eval_rejects_non_positive_repeats_and_concurrency() -> None:
    for field, bad_value in (
        ("repeats", 0),
        ("repeats", -2),
        ("concurrency", 0),
        ("concurrency", -1),
    ):
        args = SimpleNamespace(
            suite=eval_harness.DEFAULT_EVAL_SUITE,
            case=["bugfix-pricing"],
            category=[],
            repeats=1,
            concurrency=1,
            dry_run=True,
        )
        setattr(args, field, bad_value)
        with pytest.raises(ValueError, match="must be positive"):
            eval_harness.run_eval(args)
