"""Unified command-line entry point for Cambium.

The subcommands are thin adapters around the existing module CLIs.  The
adapters keep each module's implementation and exit-code contract in one
place while providing one installed ``cambium`` command.
"""

from __future__ import annotations

import argparse
import asyncio
import getpass
import hashlib
import importlib
import math
import os
import sqlite3
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any, cast

from . import __version__
from .auth import (
    AuthError,
    AuthSchemaError,
    AuthStore,
    read_stdin_key,
    validate_provider_id,
)
from .cli_support import ExitCode, SafeArgumentParser
from .oauth import (
    DEFAULT_ISSUER,
    DeviceFlow,
    DeviceFlowCanceled,
    DeviceFlowExpired,
    OAuthError,
    OAuthStore,
    import_codex_cli_session,
    resolve_codex_client_id,
)


def _provider_argument(value: str) -> str:
    try:
        return validate_provider_id(value)
    except AuthSchemaError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc


def _split_provider_model(provider: str | None, model: str | None) -> tuple[str | None, str | None]:
    """Resolve combined ``--provider NAME:MODEL`` / ``--model NAME/MODEL`` CLI
    forms into separate provider and model values.

    A model named through either form wins; naming conflicting models or
    providers across both forms is an error.
    """
    provider_name: str | None = None
    provider_model: str | None = None
    if provider is not None:
        if ":" in provider:
            provider_name, provider_model = provider.split(":", 1)
            if not provider_name or not provider_model:
                raise ValueError("--provider must be NAME or NAME:MODEL")
        else:
            provider_name = provider
            if not provider_name:
                raise ValueError("--provider must be NAME or NAME:MODEL")
    model_provider: str | None = None
    model_name: str | None = None
    if model is not None:
        if "/" in model:
            model_provider, model_name = model.split("/", 1)
            if not model_provider or not model_name:
                raise ValueError("--model must be MODEL or PROVIDER/MODEL")
        else:
            model_name = model
            if not model_name:
                raise ValueError("--model must be MODEL or PROVIDER/MODEL")
    if provider_model is not None and model_name is not None and provider_model != model_name:
        raise ValueError("--provider and --model specify conflicting models")
    if provider_name is not None and model_provider is not None and provider_name != model_provider:
        raise ValueError("--provider and --model specify conflicting providers")
    return (
        provider_name if provider_name is not None else model_provider,
        provider_model if provider_model is not None else model_name,
    )


def _agent_provider_argument(value: str) -> str:
    """``--provider`` accepts ``NAME`` or ``NAME:MODEL`` (returns the raw value;
    the handler splits it via :func:`_split_provider_model`)."""
    try:
        provider, _ = _split_provider_model(value, None)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc
    try:
        validate_provider_id(provider)
    except AuthSchemaError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc
    return value


def _agent_model_argument(value: str) -> str:
    """``--model`` accepts ``MODEL`` or ``PROVIDER/MODEL`` (returns the raw
    value; the handler splits it via :func:`_split_provider_model`)."""
    try:
        provider, model = _split_provider_model(None, value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc
    if not model:
        raise argparse.ArgumentTypeError("model name is invalid")
    if provider is not None:
        try:
            validate_provider_id(provider)
        except AuthSchemaError as exc:
            raise argparse.ArgumentTypeError(str(exc)) from exc
    return value


def _reasoning_effort_argument(value: str) -> str:
    effort = value.strip()
    if not effort:
        raise argparse.ArgumentTypeError("reasoning effort must not be blank")
    return effort


def _task_provider_argument(explicit: str | None) -> str | None:
    """Use the task-provider environment default when the CLI flag is absent."""
    if explicit is not None:
        return explicit
    return os.environ.get("CAMBIUM_TASK_PROVIDER") or None


def _positive_int(value: str, *, allow_zero: bool = False) -> int:
    try:
        parsed = int(value)
    except ValueError:
        parsed = None
    if parsed is None or parsed < (0 if allow_zero else 1):
        raise argparse.ArgumentTypeError("must be a positive integer")
    return parsed


def _non_negative_int(value: str) -> int:
    return _positive_int(value, allow_zero=True)


def _positive_float(value: str) -> float:
    try:
        parsed = float(value)
    except ValueError:
        parsed = None
    if parsed is None or not math.isfinite(parsed) or parsed <= 0:
        raise argparse.ArgumentTypeError("must be a positive number")
    return parsed


def _add_supervisor_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--session-dir", required=True, metavar="DIR")
    inputs = parser.add_mutually_exclusive_group(required=True)
    inputs.add_argument(
        "--plan",
        metavar="PATH",
        help="path to plan JSON for multi-worker mode",
    )
    inputs.add_argument(
        "--task-spec",
        metavar="PATH",
        help="path to task spec JSON for one-task mode",
    )
    inputs.add_argument("--demo", action="store_true", help="run the built-in mutating demo")
    parser.add_argument(
        "--warm-pool-size",
        type=int,
        default=0,
        help="maximum reusable idle workers (default: 0)",
    )
    parser.add_argument(
        "--conversations",
        action="store_true",
        help="persist child-revision conversations at "
        "<session-dir>/.cambium/conversations.db for the session",
    )
    parser.add_argument(
        "--max-workers",
        type=_non_negative_int,
        default=0,
        metavar="N",
        help="maximum concurrent worker processes (default: unlimited)",
    )


def _add_agent_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--repo",
        metavar="PATH",
        default=".",
        help="repository to work in (default: current directory)",
    )
    parser.add_argument("--session-dir", metavar="DIR", help="session directory")
    parser.add_argument(
        "--provider",
        type=_agent_provider_argument,
        metavar="PROVIDER[:MODEL]",
        help="provider id, optionally with a model (NAME:MODEL)",
    )
    parser.add_argument(
        "--model",
        type=_agent_model_argument,
        metavar="[PROVIDER/]MODEL",
        help="model name, optionally with a provider (PROVIDER/MODEL)",
    )
    parser.add_argument(
        "--reasoning-effort",
        type=_reasoning_effort_argument,
        metavar="EFFORT",
        help="override provider reasoning_effort (e.g. none, low, medium, high, max)",
    )


def _add_routing_budget_arguments(parser: argparse.ArgumentParser) -> None:
    _add_agent_arguments(parser)
    parser.add_argument(
        "--max-wall-s",
        type=_positive_float,
        metavar="SECONDS",
        help="per-task wall-clock budget in seconds (default 18000)",
    )
    parser.add_argument(
        "--max-tokens",
        type=lambda value: _positive_int(value, allow_zero=True),
        metavar="N",
        help="total token budget across the run (default 10000000; 0 disables the budget)",
    )
    parser.add_argument(
        "--max-turns",
        type=lambda value: _positive_int(value, allow_zero=True),
        metavar="N",
        help="maximum agent-loop turns (default 2000; 0 disables the budget)",
    )
    parser.add_argument(
        "--max-restarts",
        type=lambda value: _positive_int(value, allow_zero=True),
        default=None,
        metavar="N",
        help="maximum worker restarts (default 1)",
    )


def _add_run_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "prompt",
        metavar="PROMPT",
        help="prompt to run against the repository",
    )
    _add_routing_budget_arguments(parser)
    parser.add_argument(
        "--max-workers",
        type=_non_negative_int,
        default=0,
        metavar="N",
        help="maximum concurrent worker processes (default: unlimited)",
    )
    parser.add_argument("--json", action="store_true", help="print the result as JSON")


def _build_parser() -> argparse.ArgumentParser:
    parser = SafeArgumentParser(
        prog="cambium",
        description="Cambium multi-agent coding-agent harness",
    )
    commands = parser.add_subparsers(
        dest="command",
        metavar=(
            "{auth,supervisor,doctor,version,run,tui,monitor,"
            "quota,optimize,session,inspect-state,inspect-run,eval,compare}"
        ),
        required=True,
        parser_class=SafeArgumentParser,
    )

    supervisor = commands.add_parser(
        "supervisor",
        help="run the supervisor",
        description="Run one session from a plan, task spec, or built-in demo.",
    )
    _add_supervisor_arguments(supervisor)

    auth = commands.add_parser(
        "auth",
        help="manage Cambium provider credentials",
        description="Manage the fixed Cambium provider auth store.",
    )
    auth_commands = auth.add_subparsers(dest="auth_command", required=True)

    auth_set = auth_commands.add_parser(
        "set",
        help="set one provider API key",
        description="Set one provider API key without placing it in argv.",
    )
    auth_set.add_argument("provider", type=_provider_argument, metavar="PROVIDER")
    auth_set.add_argument(
        "--stdin",
        action="store_true",
        help="read the API key from stdin instead of the terminal",
    )

    auth_remove = auth_commands.add_parser(
        "remove",
        help="remove one provider API key",
    )
    auth_remove.add_argument("provider", type=_provider_argument, metavar="PROVIDER")

    auth_oauth = auth_commands.add_parser(
        "oauth",
        help="manage one provider's Codex ChatGPT OAuth session",
        description="Device-flow login, local status, locked local logout, and "
        "codex CLI session import for a codex_chatgpt provider. The device "
        "code is shown only on the controlling TTY and never logged.",
    )
    oauth_commands = auth_oauth.add_subparsers(dest="oauth_command", required=True)
    oauth_login = oauth_commands.add_parser("login", help="start a device-flow login")
    oauth_login.add_argument("provider", type=_provider_argument, metavar="PROVIDER")
    oauth_login.add_argument(
        "--client-id",
        metavar="ID",
        help="codex client id for the device flow (or CAMBIUM_CODEX_CLIENT_ID)",
    )
    for operation in ("status", "logout"):
        operation_parser = oauth_commands.add_parser(operation)
        operation_parser.add_argument("provider", type=_provider_argument, metavar="PROVIDER")
    oauth_commands.add_parser(
        "import-codex-cli",
        help="import the existing codex CLI session as provider 'codex'",
    )

    auth_commands.add_parser("list", help="list configured providers and derived names")

    auth_run = auth_commands.add_parser(
        "run",
        help="run one fixed launch profile",
        description="Run an authorized fixed Cambium profile.",
    )
    profiles = auth_run.add_subparsers(dest="profile", required=True)
    supervisor_profile = profiles.add_parser(
        "supervisor",
        help="run the Cambium supervisor with authorized provider keys",
    )
    _add_supervisor_arguments(supervisor_profile)

    doctor = commands.add_parser(
        "doctor",
        help="run harness diagnostics",
        description="Run Cambium harness diagnostics.",
    )
    doctor.add_argument("--session-dir", type=Path, metavar="DIR")
    doctor.add_argument("--cache-report", type=Path, metavar="DIR")
    doctor.add_argument(
        "--oauth-live",
        action="store_true",
        help="opt-in live oauth probe for codex_chatgpt providers: endpoint "
        "reachability plus a real refresh-token exchange (consumes quota; "
        "never makes a model call)",
    )

    run = commands.add_parser(
        "run",
        help="run one prompt against a repository",
        description="Run one Cambium oneshot turn against a repository.",
    )
    _add_run_arguments(run)

    tui = commands.add_parser(
        "tui",
        help="start the terminal interface",
        description="Start the Cambium terminal interface.",
    )
    _add_routing_budget_arguments(tui)
    tui.add_argument(
        "--max-workers",
        type=_non_negative_int,
        default=0,
        metavar="N",
        help="maximum concurrent worker processes (default: unlimited)",
    )
    tui.add_argument(
        "-c",
        "--continue",
        dest="continue_session",
        nargs="?",
        const="",
        metavar="SESSION",
        help=(
            "continue the latest interactive session, or SESSION, "
            "instead of starting a fresh session"
        ),
    )
    tui.add_argument(
        "--quiet",
        action="store_true",
        help="suppress live event updates and print only completed results",
    )

    monitor = commands.add_parser(
        "monitor",
        help="attach the operator dashboard to a durable session",
        description="Watch main/sub-agent state, provider/model identity, usage, "
        "throughput, and context-trunk size from durable events.",
    )
    monitor.add_argument("session", nargs="?", metavar="SESSION")
    monitor.add_argument("--repo", default=None, metavar="PATH")
    monitor.add_argument("--interval", type=float, default=0.25, metavar="SECONDS")
    monitor.add_argument("--once", action="store_true")
    monitor.add_argument("--json", action="store_true")

    quota = commands.add_parser(
        "quota",
        help="inspect or update provider quota windows",
        description="Inspect or update content-free provider quota windows.",
    )
    quota.add_argument("--db", type=Path, help=argparse.SUPPRESS)
    quota_commands = quota.add_subparsers(dest="quota_command", required=True)
    quota_status = quota_commands.add_parser("status", help="show known provider quota windows")
    quota_status.add_argument("--provider")
    quota_status.add_argument("--json", action="store_true")
    quota_observe = quota_commands.add_parser(
        "observe",
        help="record a provider/dashboard/header quota observation",
    )
    quota_observe.add_argument("provider")
    quota_observe.add_argument("window")
    quota_observe.add_argument("--reset-in-s", type=float, required=True)
    quota_observe.add_argument("--allowance-tokens", type=int, default=0)
    quota_observe.add_argument("--remaining-tokens", type=int)
    quota_observe.add_argument("--allowance-requests", type=int, default=0)
    quota_observe.add_argument("--remaining-requests", type=int)
    quota_observe.add_argument("--reserve-fraction", type=float, default=0.0)

    optimize_command = commands.add_parser(
        "optimize",
        help="run GEPA or zero-shot prompt optimization",
        description="Run GEPA or zero-shot prompt optimization over real Cambium rollouts.",
    )
    optimize_command.add_argument("module_name", choices=("prompts",), metavar="prompts")
    optimize_command.add_argument("--optimizer", choices=("zero", "gepa"), default="zero")
    optimize_command.add_argument("--budget-usd", type=float, default=2.0)
    optimize_command.add_argument("--seed", type=int, default=0)
    optimize_command.add_argument("--tier", default="fast")
    optimize_command.add_argument("--dry-run", action="store_true")
    optimize_command.add_argument("--component", choices=("coding", "summary"), default="coding")
    optimize_command.add_argument("--max-evals", type=int, default=12, help="GEPA rollout budget")
    optimize_command.add_argument(
        "--max-calls",
        type=int,
        default=200,
        help="total experiment provider calls",
    )
    optimize_command.add_argument(
        "--max-tokens",
        type=int,
        default=500000,
        help="total experiment reported tokens",
    )
    optimize_command.add_argument("--max-turns", type=int, default=12, help="rollout turns")
    optimize_command.add_argument(
        "--max-wall-s",
        type=float,
        default=300,
        help="rollout wall budget",
    )
    optimize_command.add_argument("--max-workers", type=int, default=3, help="rollout worker limit")
    optimize_command.add_argument("--provider", help="primary provider; children can spread")
    optimize_command.add_argument("--reflection-provider", help="GEPA reflection provider")
    optimize_command.add_argument(
        "--case",
        action="append",
        default=[],
        help="case id (repeatable)",
    )
    optimize_command.add_argument(
        "--no-deploy",
        action="store_true",
        help="save candidate without replacing active prompt",
    )
    optimize_command.add_argument(
        "--output",
        type=Path,
        metavar="PATH",
        help="output directory for prompt optimization artifacts",
    )
    optimize_command.add_argument(
        "--dataset",
        type=Path,
        metavar="PATH",
        help="JSONL benchmark dataset path",
    )

    session = commands.add_parser(
        "session",
        help="list, latest, show, status, resume, or usage sessions",
        description="List, latest, or show Cambium sessions.",
    )
    session_commands = session.add_subparsers(
        dest="session_command",
        required=True,
        parser_class=SafeArgumentParser,
    )
    session_list = session_commands.add_parser("list", help="list sessions")
    session_list.add_argument("--session-dir", metavar="DIR", help="session directory")
    session_latest = session_commands.add_parser(
        "latest",
        help="show the latest session",
    )
    session_latest.add_argument("--session-dir", metavar="DIR", help="session directory")
    session_show = session_commands.add_parser(
        "show",
        help="show one session",
        description="Show one Cambium session.",
    )
    session_show.add_argument("--session-dir", metavar="DIR", help="session directory")
    session_show.add_argument(
        "session_id",
        metavar="SESSION",
        help="session id to show",
    )
    session_status = session_commands.add_parser(
        "status",
        help="show the live task status of one session",
        description="Read one session's durable event log and render the current "
        "state of every task that ran or is running in it.",
    )
    session_status.add_argument("--session-dir", metavar="DIR", help="session directory")
    session_status.add_argument(
        "session_id",
        metavar="SESSION",
        help="session id whose tasks to inspect",
    )
    session_resume = session_commands.add_parser(
        "resume",
        help="resume a crashed or interrupted session from its persisted plan",
        description="Re-run one supervisor session against an existing session "
        "directory. The persisted plan.json drives the re-entry; completed tasks "
        "whose merge was already reconciled are skipped, and interrupted tasks are "
        "re-spawned from their base commit.",
    )
    session_resume.add_argument(
        "session_id",
        metavar="SESSION",
        help="session directory to resume (must contain plan.json)",
    )
    session_usage = session_commands.add_parser(
        "usage",
        help="show aggregated token and cost usage of one session",
        description="Aggregate the usage_event rows of one session's durable event "
        "log, grouped by task and by provider, with estimated cost.",
    )
    session_usage.add_argument("--session-dir", metavar="DIR", help="session directory")
    session_usage.add_argument(
        "session_id",
        metavar="SESSION",
        help="session id whose usage to aggregate",
    )

    inspect_state = commands.add_parser(
        "inspect-state",
        help="replay and print one session's canonical branch state",
        description="Read one session's durable event stores and print BranchState JSON.",
    )
    inspect_state.add_argument("session_dir", type=Path, metavar="DIR")
    inspect_state.add_argument("task_id", nargs="?", metavar="TASK")

    inspect_run = commands.add_parser(
        "inspect-run",
        help="inspect one session's outcome, efficiency, CAST, delegation, and friction metrics",
        description="Scan one session's durable event stores and summarize execution metrics.",
    )
    inspect_run.add_argument("session_dir", type=Path, metavar="DIR")
    inspect_run.add_argument("--turns", action="store_true", help="show per-call turn table")
    inspect_run.add_argument("--json", action="store_true", help="emit JSON metrics")

    eval_cmd = commands.add_parser(
        "eval",
        help="run the benchmark eval suite over real Cambium rollouts",
        description="Run selected benchmark cases and write a structured summary.json.",
    )
    eval_cmd.add_argument("--suite", type=Path, metavar="PATH", help="JSONL eval suite path")
    eval_cmd.add_argument(
        "--case",
        action="append",
        default=[],
        metavar="ID",
        help="case id (repeatable)",
    )
    eval_cmd.add_argument(
        "--category",
        action="append",
        default=[],
        metavar="CAT",
        help="category filter (repeatable)",
    )
    eval_cmd.add_argument(
        "--provider",
        type=_agent_provider_argument,
        metavar="PROVIDER[:MODEL]",
        help="provider id, optionally with a model (NAME:MODEL)",
    )
    eval_cmd.add_argument(
        "--model",
        type=_agent_model_argument,
        metavar="[PROVIDER/]MODEL",
        help="model name, optionally with a provider (PROVIDER/MODEL)",
    )
    eval_cmd.add_argument(
        "--reasoning-effort",
        type=_reasoning_effort_argument,
        metavar="EFFORT",
        help="override provider reasoning_effort (e.g. none, low, medium, high, max)",
    )
    eval_cmd.add_argument(
        "--concurrency",
        type=_positive_int,
        default=1,
        metavar="N",
        help="maximum concurrent rollouts (default: 1)",
    )
    eval_cmd.add_argument(
        "--repeats",
        type=_positive_int,
        default=1,
        metavar="N",
        help="trials per case (default: 1)",
    )
    eval_cmd.add_argument("--tag", metavar="NAME", help="run tag name")
    eval_cmd.add_argument(
        "--output",
        type=Path,
        default=Path(".cambium/evals"),
        metavar="DIR",
        help="output directory",
    )
    eval_cmd.add_argument(
        "--max-turns",
        type=_positive_int,
        default=20,
        metavar="N",
        help="maximum turns per rollout",
    )
    eval_cmd.add_argument(
        "--max-wall-s",
        type=_positive_float,
        default=300.0,
        metavar="S",
        help="wall budget per rollout (seconds)",
    )
    eval_cmd.add_argument(
        "--max-workers",
        type=_positive_int,
        default=3,
        metavar="N",
        help="maximum concurrent workers",
    )
    eval_cmd.add_argument(
        "--max-calls",
        type=_positive_int,
        default=None,
        metavar="N",
        help="total experiment provider calls (default: auto-scaled by trial count)",
    )
    eval_cmd.add_argument(
        "--max-tokens",
        type=_positive_int,
        default=None,
        metavar="N",
        help="total experiment tokens (default: auto-scaled by trial count)",
    )
    eval_cmd.add_argument(
        "--budget-usd",
        type=_positive_float,
        default=None,
        metavar="F",
        help="total experiment USD budget (default: auto-scaled by trial count)",
    )
    eval_cmd.add_argument(
        "--dry-run",
        action="store_true",
        help="print selected cases and configuration as JSON without running",
    )

    compare_cmd = commands.add_parser(
        "compare",
        help="compare two eval summaries or two session directories",
        description="Compare baseline vs candidate eval runs or raw session directories.",
    )
    compare_cmd.add_argument("baseline", type=Path, metavar="BASELINE")
    compare_cmd.add_argument("candidate", type=Path, metavar="CANDIDATE")
    compare_cmd.add_argument("--json", action="store_true", help="emit JSON comparison")

    commands.add_parser("version", help="print the Cambium version")
    return parser


def _supervisor_args(args: argparse.Namespace) -> list[str]:
    delegated = ["--session-dir", args.session_dir]
    if args.plan:
        delegated.extend(["--plan", args.plan])
    elif args.task_spec:
        delegated.extend(["--task-spec", args.task_spec])
    else:
        delegated.append("--demo")
    if args.warm_pool_size:
        delegated.extend(["--warm-pool-size", str(args.warm_pool_size)])
    if getattr(args, "conversations", False):
        delegated.append("--conversations")
    if getattr(args, "max_workers", 0):
        delegated.extend(["--max-workers", str(args.max_workers)])
    return delegated


def _run_supervisor(args: argparse.Namespace) -> int:
    from . import supervisor

    return supervisor.main(_supervisor_args(args))


def _run_doctor(args: argparse.Namespace) -> int:
    from . import doctor

    delegated = []
    if args.session_dir is not None:
        delegated.extend(["--session-dir", str(args.session_dir)])
    if args.cache_report is not None:
        delegated.extend(["--cache-report", str(args.cache_report)])
    if getattr(args, "oauth_live", False):
        delegated.append("--oauth-live")
    return doctor.main(delegated)


def _run_auth_set(args: argparse.Namespace) -> int:
    from .oneshot import OneShotConfig, provider_config_path
    from .provider_config import ProviderSelectionError, load_providers, select_provider

    try:
        providers = load_providers(provider_config_path(OneShotConfig(), Path.cwd()))
        select_provider(providers, name=args.provider)
        key = read_stdin_key() if args.stdin else getpass.getpass("API key: ")
        AuthStore().set_provider(args.provider, key)
    except KeyboardInterrupt:
        print("cambium auth: credential input interrupted", file=sys.stderr)
        return ExitCode.INTERRUPTED
    except EOFError:
        print("cambium auth: credential input ended before a key was read", file=sys.stderr)
        return ExitCode.FAILURE
    except (ProviderSelectionError, cast(type[Exception], ValueError)) as exc:
        print(f"cambium auth: provider configuration is invalid: {exc}", file=sys.stderr)
        return ExitCode.USAGE
    except AuthSchemaError as exc:
        print(f"cambium auth: credential is invalid: {exc}", file=sys.stderr)
        return ExitCode.USAGE
    except (AuthError, OSError):
        print("cambium auth: could not store provider credential", file=sys.stderr)
        return ExitCode.FAILURE
    print(f"stored provider {args.provider}")
    return ExitCode.SUCCESS


def _run_auth_remove(args: argparse.Namespace) -> int:
    try:
        removed = AuthStore().remove_provider(args.provider)
    except (AuthError, OSError):
        print("cambium auth: could not remove provider credential", file=sys.stderr)
        return 1
    if removed:
        print(f"removed provider {args.provider}")
    else:
        print(f"provider {args.provider} is not configured (no change)")
    return ExitCode.SUCCESS


def _run_auth_list() -> int:
    try:
        entries = AuthStore().listed_entries()
    except (AuthError, OSError):
        print("cambium auth: could not read provider credentials", file=sys.stderr)
        return 1
    for provider, env_name in entries:
        print(f"{provider}\t{env_name}")
    return 0


def _run_auth_supervisor(args: argparse.Namespace) -> int:
    try:
        environment = AuthStore().launch_environment()
    except (AuthError, OSError):
        print("cambium auth: could not prepare supervisor environment", file=sys.stderr)
        return 1

    executable = os.path.abspath(sys.executable)
    command = [executable, "-m", "cambium.supervisor", *_supervisor_args(args)]
    try:
        os.execve(executable, command, environment)
    except OSError:
        print("cambium auth: supervisor launch failed", file=sys.stderr)
        return 1
    return 0


def _oauth_fingerprint(account_id: str | None) -> str:
    """A stable account fingerprint (first 8 hex of SHA-256), never the id."""
    if not account_id:
        return "unknown"
    return hashlib.sha256(account_id.encode("utf-8")).hexdigest()[:8]


def _oauth_status_text(store: OAuthStore, provider: str) -> str:
    """Local-only status: usability, expiry and account fingerprint; no secrets."""
    record = store.read_provider(provider)
    if record is None:
        return f"provider {provider}: no oauth session stored"
    doc = record.doc
    if record.disabled:
        state = "disabled; re-login required"
    else:
        remaining = doc.expires_at - time.time()
        state = "expired" if remaining <= 0 else f"{remaining:.0f}s remaining"
    return (
        f"provider {provider}: oauth session {state}; "
        f"account fingerprint {_oauth_fingerprint(doc.account_id)}"
    )


def _run_auth_oauth_status(store: OAuthStore, provider: str) -> int:
    try:
        text = _oauth_status_text(store, provider)
    except OAuthError as exc:
        print(f"cambium auth: oauth status unavailable: {exc}", file=sys.stderr)
        return 1
    if "no oauth session" in text or "re-login required" in text:
        print(text, file=sys.stderr)
        return 1
    print(text)
    return 0


def _run_auth_oauth_logout(store: OAuthStore, provider: str) -> int:
    """Locked local removal only; no remote revocation is claimed."""
    try:
        removed = store.remove_provider(provider)
    except OAuthError as exc:
        print(f"cambium auth: oauth logout failed: {exc}", file=sys.stderr)
        return 1
    if removed:
        print(
            f"removed local oauth session for provider {provider} (the issuer session is unchanged)"
        )
    else:
        print(f"provider {provider} has no stored oauth session")
    return 0


def _run_auth_oauth_import(store: OAuthStore, path: str | Path | None = None) -> int:
    try:
        doc = import_codex_cli_session(path)
        store.save_provider(doc)
    except OAuthError as exc:
        print(f"cambium auth: could not import the codex CLI session: {exc}", file=sys.stderr)
        return 1
    print(f"imported the codex CLI session for provider {doc.provider}")
    return 0


def _controlling_tty_writer() -> Callable[[str], None]:
    """Return a writer that prints to the controlling TTY and nowhere else."""

    def write(text: str) -> None:
        try:
            with open("/dev/tty", "w", encoding="utf-8") as tty:
                tty.write(text)
                tty.flush()
        except OSError as exc:
            raise OAuthError(
                "no controlling TTY is available to display the device code; "
                "refusing to print it to stdout or logs"
            ) from exc

    return write


def _run_auth_oauth_device(
    provider: str,
    client_id: str | None,
    *,
    store: OAuthStore | None = None,
    issuer: str | None = None,
    tty: Callable[[str], None] | None = None,
) -> int:
    """Run the device flow; the user code reaches only the controlling TTY."""

    try:
        effective_client_id = resolve_codex_client_id(client_id)
    except OAuthError as exc:
        print(f"cambium auth: device flow configuration failed: {exc}", file=sys.stderr)
        return 1
    writer = _controlling_tty_writer() if tty is None else tty
    flow = DeviceFlow(
        provider,
        client_id=effective_client_id,
        issuer=DEFAULT_ISSUER if issuer is None else issuer,
        store=store,
    )
    try:
        flow.run(on_code=lambda url, code: writer(f"Open {url} and enter the code {code}" + "\n"))
    except KeyboardInterrupt:
        print("cambium auth: device flow canceled", file=sys.stderr)
        return 130
    except DeviceFlowCanceled:
        print("cambium auth: device flow canceled", file=sys.stderr)
        return 130
    except DeviceFlowExpired:
        print("cambium auth: device flow expired before approval", file=sys.stderr)
        return 1
    except OAuthError as exc:
        print(f"cambium auth: device flow failed: {exc}", file=sys.stderr)
        return 1
    print(f"stored oauth session for provider {provider}")
    return 0


def _run_auth_oauth(args: argparse.Namespace) -> int:
    if args.oauth_command == "import-codex-cli":
        return _run_auth_oauth_import(OAuthStore())
    store = OAuthStore()
    if args.oauth_command == "status":
        return _run_auth_oauth_status(store, args.provider)
    if args.oauth_command == "logout":
        return _run_auth_oauth_logout(store, args.provider)
    if args.oauth_command != "login":
        raise AssertionError(f"unhandled oauth command: {args.oauth_command!r}")
    client_id = args.client_id or os.environ.get("CAMBIUM_CODEX_CLIENT_ID")
    return _run_auth_oauth_device(args.provider, client_id, store=store)


def _run_auth(args: argparse.Namespace) -> int:
    if args.auth_command == "set":
        return _run_auth_set(args)
    if args.auth_command == "remove":
        return _run_auth_remove(args)
    if args.auth_command == "list":
        return _run_auth_list()
    if args.auth_command == "oauth":
        return _run_auth_oauth(args)
    if args.auth_command == "run" and args.profile == "supervisor":
        return _run_auth_supervisor(args)
    raise AssertionError(f"unhandled auth command: {args.auth_command!r}")


def _import_or_fail(module_name: str, command: str):
    """Import one staged module, or report it as not installed."""
    try:
        return importlib.import_module(module_name)
    except ModuleNotFoundError as exc:
        if exc.name == module_name:
            print(f"cambium {command}: {module_name} is not installed", file=sys.stderr)
            return None
        if exc.name is not None and not exc.name.startswith("cambium"):
            print(
                f"cambium {command}: missing dependency {exc.name!r} — install the project "
                "environment first (uv sync, or pip install -e .) and run through it "
                "(uv run …, or .venv/bin/python), not a bare interpreter",
                file=sys.stderr,
            )
            return None
        raise


def _prompt_text(value: str | list[str]) -> str:
    if isinstance(value, str):
        return value
    return " ".join(value)


def _budget_or_default(value: float | int | None, default: float | int) -> float | int:
    return default if value is None else value


async def _run_oneshot(args: argparse.Namespace) -> int:
    oneshot = _import_or_fail("cambium.oneshot", "run")
    if oneshot is None:
        return 1
    render = _import_or_fail("cambium.render", "run")
    if render is None:
        return 1
    from .supervisor import SessionAlreadyRunningError

    try:
        provider, model = _split_provider_model(_task_provider_argument(args.provider), args.model)
        config = oneshot.OneShotConfig(
            prompt=_prompt_text(args.prompt),
            repo=args.repo,
            session_root=args.session_dir,
            provider=provider,
            model=model,
            reasoning_effort=getattr(args, "reasoning_effort", None),
            max_wall_s=_budget_or_default(
                getattr(args, "max_wall_s", None), oneshot.DEFAULT_WALL_BUDGET_S
            ),
            max_tokens=_budget_or_default(
                getattr(args, "max_tokens", None), oneshot.DEFAULT_MAX_TOKENS
            ),
            max_turns=_budget_or_default(
                getattr(args, "max_turns", None), oneshot.DEFAULT_MAX_TURNS
            ),
            max_restarts=getattr(args, "max_restarts", None),
            context_reuse=True,
        )
    except ValueError as exc:
        print(f"cambium run: {exc}", file=sys.stderr)
        return 2
    last_session_var = getattr(oneshot, "_LAST_SESSION_DIR", None)
    token = last_session_var.set(None) if last_session_var is not None else None
    try:
        try:
            result = await oneshot.run_oneshot(config)
        except KeyboardInterrupt:
            return 130
        except SessionAlreadyRunningError as exc:
            # The session admission lock is held by another live supervisor.
            # Report one sanitized diagnostic (no traceback) and return the
            # documented temporary-failure exit code so callers can retry.
            print(f"cambium run: {exc}", file=sys.stderr)
            return ExitCode.TEMPORARY_FAILURE
        except (AuthError, OSError, ValueError) as exc:
            print(f"cambium run: {exc}", file=sys.stderr)
            return ExitCode.FAILURE
        exit_code = getattr(result, "exit_code", 1)
        resolved_exit = exit_code if type(exit_code) is int else 1
        entries = list(getattr(result, "results", ()) or ())
        summaries = [
            entry.summary
            for entry in entries
            if getattr(entry, "summary", None)
        ]
        if args.json:
            import json

            from . import eval_harness
            from .benchmark import json_finite

            resolved_session = (
                Path(args.session_dir).expanduser().resolve()
                if args.session_dir is not None
                else (last_session_var.get() if last_session_var is not None else None)
            )
            metrics = (
                eval_harness.inspect_session(resolved_session)
                if resolved_session is not None
                else None
            )
            primary = entries[0] if entries else None
            status = getattr(primary, "status", None)
            if not isinstance(status, str) or not status:
                if isinstance(metrics, dict) and metrics.get("status") not in (None, "empty"):
                    status = metrics["status"]
                else:
                    status = "succeeded" if resolved_exit == 0 else "failed"
            accepted_commit = next(
                (
                    entry.merge_sha
                    for entry in entries
                    if getattr(entry, "merge_sha", None)
                ),
                None,
            )
            payload = {
                "exit_code": resolved_exit,
                "status": status,
                "session_dir": str(resolved_session) if resolved_session is not None else None,
                "accepted_commit": accepted_commit,
                "summary": "\n\n".join(summaries) if summaries else None,
                "metrics": metrics,
            }
            print(json.dumps(json_finite(payload), indent=2, allow_nan=False))
        else:
            print(render.render_text_result(result))
            if summaries:
                from .ui.render_markdown import render_markdown_if_tty

                print(render_markdown_if_tty("\n\n".join(summaries), sys.stdout))
        return resolved_exit
    finally:
        if last_session_var is not None and token is not None:
            last_session_var.reset(token)


async def _run_tui(args: argparse.Namespace) -> int:
    tui = _import_or_fail("cambium.ui.tui", "tui")
    if tui is None:
        return 1
    from . import oneshot

    try:
        provider, model = _split_provider_model(_task_provider_argument(args.provider), args.model)
        session_root = args.session_dir
        continue_session = getattr(args, "continue_session", None)
        if continue_session is not None:
            if session_root is not None:
                raise ValueError("--continue cannot be combined with --session-dir")
            from .interactive import InteractiveSession

            session_root = InteractiveSession.resolve_continue_session(args.repo, continue_session)
    except ValueError as exc:
        print(f"cambium tui: {exc}", file=sys.stderr)
        return 2
    config = oneshot.OneShotConfig(
        repo=args.repo,
        session_root=session_root,
        provider=provider,
        model=model,
        reasoning_effort=getattr(args, "reasoning_effort", None),
        # ``None`` lets InteractiveSession resolve the throughput-aware
        # interactive deadline; an explicit CLI value remains authoritative.
        max_wall_s=args.max_wall_s,
        max_tokens=cast(int, _budget_or_default(args.max_tokens, oneshot.DEFAULT_MAX_TOKENS)),
        max_turns=cast(int, _budget_or_default(args.max_turns, oneshot.DEFAULT_MAX_TURNS)),
    )
    return await tui.run_tui(
        config,
        quiet=getattr(args, "quiet", False),
        max_workers=getattr(args, "max_workers", 0),
    )


async def _run_monitor(args: argparse.Namespace) -> int:
    from .ui import monitor

    if not (math.isfinite(args.interval) and args.interval > 0):
        print(
            "cambium monitor: --interval must be a positive finite number",
            file=sys.stderr,
        )
        return 2
    try:
        session = monitor.resolve_session(args.session, repo=args.repo)
    except ValueError as exc:
        print(f"cambium monitor: {exc}", file=sys.stderr)
        return 1
    return await monitor.monitor_session_async(
        session,
        interval_s=args.interval,
        once=args.once,
        json_output=args.json,
    )


def _run_quota(args: argparse.Namespace) -> int:
    from . import quota_cli

    try:
        return quota_cli.run_namespace(args)
    except (OSError, ValueError) as exc:
        print(f"cambium quota: {exc}", file=sys.stderr)
        return ExitCode.USAGE


def _run_optimize(args: argparse.Namespace) -> int:
    from . import prompt_optimize

    try:
        return prompt_optimize.run(args)
    except (OSError, ValueError) as exc:
        print(f"cambium optimize prompts: {exc}", file=sys.stderr)
        return 2


def _session_target_path(root: Path, session_id: str) -> Path:
    candidate = Path(session_id).expanduser()
    return candidate if candidate.is_absolute() else root / candidate


def _run_session_list(session: Any, root: Path) -> int:
    try:
        paths = session.list_sessions(root)
    except OSError as exc:
        print(f"cambium session: {exc}", file=sys.stderr)
        return 1
    for path in paths:
        print(path)
    return 0


def _run_session_latest(session: Any, root: Path) -> int:
    try:
        path = session.latest_session(root)
    except OSError as exc:
        print(f"cambium session: {exc}", file=sys.stderr)
        return 1
    if path is None:
        print(f"cambium session: no completed sessions under {root}", file=sys.stderr)
        return 1
    print(path)
    return 0


def _run_session_show(session: Any, render: Any, root: Path, session_id: str) -> int:
    path = _session_target_path(root, session_id)
    try:
        view = session.show_session(path)
        rendered = render.render_json_result(view.result)
    except (OSError, ValueError, sqlite3.Error) as exc:
        print(f"cambium session: {exc}", file=sys.stderr)
        return 1
    print(rendered)
    return 0


def _run_session_status(render: Any, root: Path, session_id: str) -> int:
    from . import supervisor
    from .store import StoreError

    path = _session_target_path(root, session_id)
    try:
        events = supervisor.read_status_events(path)
    except (OSError, StoreError, ValueError, sqlite3.Error) as exc:
        print(f"cambium session: {exc}", file=sys.stderr)
        return 1
    if not events:
        print(
            f"cambium session: event log is missing: {path / '.cambium' / 'events.db'}",
            file=sys.stderr,
        )
        return 1
    print(render.render_subagent_status(events))
    return 0


def _run_session_usage(render: Any, root: Path, session_id: str) -> int:
    from . import stats as stats_module
    from .store import StoreError

    path = _session_target_path(root, session_id)
    try:
        breakdown = stats_module.session_usage_breakdown(path)
    except (OSError, StoreError, ValueError, sqlite3.Error) as exc:
        print(f"cambium session: {exc}", file=sys.stderr)
        return 1
    if breakdown is None:
        print(
            f"cambium session: no usage event log for {path}",
            file=sys.stderr,
        )
        return 1
    print(render.render_usage_breakdown(breakdown))
    return 0


def _run_session_resume(session_id: str) -> int:
    from . import supervisor

    path = Path(session_id).expanduser().resolve()
    plan = path / "plan.json"
    if not plan.is_file():
        print(
            f"cambium session: cannot resume without a persisted plan: {plan}",
            file=sys.stderr,
        )
        return 1
    code = supervisor.main(["--session-dir", str(path), "--plan", str(plan)])
    return 130 if code == 130 else code


def _run_session(args: argparse.Namespace) -> int:
    session = _import_or_fail("cambium.session", "session")
    if session is None:
        return 1
    render = _import_or_fail("cambium.render", "session")
    if render is None:
        return 1
    root = (
        Path(args.session_dir).expanduser().resolve()
        if getattr(args, "session_dir", None) is not None
        else session.session_root(Path.cwd())
    )
    command = args.session_command
    if command == "list":
        return _run_session_list(session, root)
    if command == "latest":
        return _run_session_latest(session, root)
    if command == "show":
        return _run_session_show(session, render, root, args.session_id)
    if command == "status":
        return _run_session_status(render, root, args.session_id)
    if command == "usage":
        return _run_session_usage(render, root, args.session_id)
    if command == "resume":
        return _run_session_resume(args.session_id)
    raise AssertionError(f"unhandled session command: {args.session_command!r}")


def _run_inspect_state(args: argparse.Namespace) -> int:
    from .state_view import load_state
    from .store import StoreError

    try:
        state = load_state(args.session_dir, getattr(args, "task_id", None))
    except (OSError, StoreError, ValueError, sqlite3.Error) as exc:
        print(f"cambium inspect-state: {exc}", file=sys.stderr)
        return ExitCode.FAILURE
    print(state.to_json())
    return ExitCode.SUCCESS


def _run_inspect_run(args: argparse.Namespace) -> int:
    import json

    from . import eval_harness
    from .benchmark import json_finite
    from .store import StoreError

    try:
        metrics = eval_harness.inspect_session(args.session_dir)
    except (OSError, StoreError, ValueError, sqlite3.Error) as exc:
        print(f"cambium inspect-run: {exc}", file=sys.stderr)
        return ExitCode.FAILURE
    if args.json:
        print(json.dumps(json_finite(metrics), indent=2, allow_nan=False))
    else:
        print(eval_harness.format_session_report(metrics, show_turns=args.turns))
    return ExitCode.SUCCESS


def _run_eval(args: argparse.Namespace) -> int:
    from . import eval_harness

    try:
        provider, model = _split_provider_model(
            getattr(args, "provider", None),
            getattr(args, "model", None),
        )
        args.provider = provider
        args.model = model
        return eval_harness.run_eval(args)
    except (OSError, ValueError) as exc:
        print(f"cambium eval: {exc}", file=sys.stderr)
        return ExitCode.USAGE


def _run_compare(args: argparse.Namespace) -> int:
    import json

    from . import eval_harness
    from .benchmark import json_finite
    from .store import StoreError

    try:
        report = eval_harness.compare_runs(args.baseline, args.candidate)
    except (OSError, StoreError, ValueError, json.JSONDecodeError, sqlite3.Error) as exc:
        print(f"cambium compare: {exc}", file=sys.stderr)
        return ExitCode.FAILURE
    if args.json:
        print(json.dumps(json_finite(report), indent=2, allow_nan=False))
    else:
        print(eval_harness.format_comparison(report))
    return ExitCode.SUCCESS


async def async_main(argv: list[str] | None = None) -> int:
    """Dispatch one unified Cambium CLI invocation and return its exit code."""
    command_line = sys.argv[1:] if argv is None else argv
    args = _build_parser().parse_args(command_line)

    match args.command:
        case "run":
            return await _run_oneshot(args)
        case "tui":
            return await _run_tui(args)
        case "monitor":
            return await _run_monitor(args)
        case "quota":
            return _run_quota(args)
        case "optimize":
            return await asyncio.to_thread(_run_optimize, args)
        case "supervisor":
            return await asyncio.to_thread(_run_supervisor, args)
        case "auth":
            return _run_auth(args)
        case "doctor":
            return _run_doctor(args)
        case "session":
            return await asyncio.to_thread(_run_session, args)
        case "inspect-state":
            return await asyncio.to_thread(_run_inspect_state, args)
        case "inspect-run":
            return await asyncio.to_thread(_run_inspect_run, args)
        case "eval":
            return await asyncio.to_thread(_run_eval, args)
        case "compare":
            return await asyncio.to_thread(_run_compare, args)
        case "version":
            print(__version__)
            return ExitCode.SUCCESS
        case _:
            raise AssertionError(f"unhandled command: {args.command!r}")


def main(argv: list[str] | None = None) -> int:
    return asyncio.run(async_main(argv))


if __name__ == "__main__":
    raise SystemExit(main())
