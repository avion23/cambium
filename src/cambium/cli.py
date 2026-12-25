"""Unified command-line entry point for Cambium.

The subcommands are thin adapters around the module implementations, giving
one installed ``cambium`` command while each module keeps its own logic.
"""

from __future__ import annotations

import argparse
import asyncio
import getpass
import hashlib
import importlib
import json
import os
import sqlite3
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from . import __version__
from .auth import (
    AuthError,
    AuthSchemaError,
    AuthStore,
    AuthStoreMissing,
    derived_env_name,
    read_stdin_key,
)
from .cli_support import (
    ExitCode,
    SafeArgumentParser,
    agent_model_argument,
    agent_provider_argument,
    budget_or_default,
    failure_reason,
    non_negative_int,
    positive_float,
    positive_int,
    provider_argument,
    reasoning_effort_argument,
    run_quota,
    session_target_path,
    split_provider_model,
    task_provider_argument,
)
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

_MAX_WORKERS_HELP = "maximum concurrent worker processes (default: unlimited)"


def _add_supervisor_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--session-dir", required=True, metavar="DIR")
    inputs = parser.add_mutually_exclusive_group(required=True)
    inputs.add_argument("--plan", metavar="PATH", help="path to plan JSON for multi-worker mode")
    inputs.add_argument(
        "--task-spec", metavar="PATH", help="path to task spec JSON for one-task mode"
    )
    inputs.add_argument("--demo", action="store_true", help="run the built-in mutating demo")
    parser.add_argument(
        "--warm-pool-size", type=int, default=0, help="maximum reusable idle workers (default: 0)"
    )
    parser.add_argument(
        "--max-workers", type=non_negative_int, default=0, metavar="N", help=_MAX_WORKERS_HELP
    )


def _add_model_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--provider",
        type=agent_provider_argument,
        metavar="PROVIDER[:MODEL]",
        help="provider id, optionally with a model (NAME:MODEL)",
    )
    parser.add_argument(
        "--model",
        type=agent_model_argument,
        metavar="[PROVIDER/]MODEL",
        help="model name, optionally with a provider (PROVIDER/MODEL)",
    )
    parser.add_argument(
        "--reasoning-effort",
        type=reasoning_effort_argument,
        metavar="EFFORT",
        help="override provider reasoning_effort (e.g. none, low, medium, high, max)",
    )


def _add_agent_arguments(parser: argparse.ArgumentParser) -> None:
    """Repository, routing, and budget flags shared by ``run`` and ``tui``."""
    parser.add_argument(
        "--repo",
        metavar="PATH",
        default=".",
        help="repository to work in (default: current directory)",
    )
    parser.add_argument("--session-dir", metavar="DIR", help="session directory")
    _add_model_arguments(parser)
    parser.add_argument(
        "--max-wall-s",
        type=positive_float,
        metavar="SECONDS",
        help="per-task wall-clock budget in seconds (default 18000)",
    )
    parser.add_argument(
        "--max-tokens",
        type=non_negative_int,
        metavar="N",
        help="total token budget across the run (default 10000000; 0 disables the budget)",
    )
    parser.add_argument(
        "--max-turns",
        type=non_negative_int,
        metavar="N",
        help="maximum agent-loop turns (default 2000; 0 disables the budget)",
    )
    parser.add_argument(
        "--max-restarts",
        type=non_negative_int,
        default=None,
        metavar="N",
        help="maximum worker restarts (default 1)",
    )
    parser.add_argument(
        "--max-workers", type=non_negative_int, default=0, metavar="N", help=_MAX_WORKERS_HELP
    )


def _add_auth_parser(commands: Any) -> None:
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
    auth_set.add_argument("provider", type=provider_argument, metavar="PROVIDER")
    auth_set.add_argument(
        "--stdin",
        action="store_true",
        help="read the API key from stdin instead of the terminal",
    )
    auth_remove = auth_commands.add_parser("remove", help="remove one provider API key")
    auth_remove.add_argument("provider", type=provider_argument, metavar="PROVIDER")
    auth_oauth = auth_commands.add_parser(
        "oauth",
        help="manage one provider's Codex ChatGPT OAuth session",
        description="Device-flow login, local status, locked local logout, and "
        "codex CLI session import for a codex_chatgpt provider. The device "
        "code is shown only on the controlling TTY and never logged.",
    )
    oauth_commands = auth_oauth.add_subparsers(dest="oauth_command", required=True)
    oauth_login = oauth_commands.add_parser("login", help="start a device-flow login")
    oauth_login.add_argument("provider", type=provider_argument, metavar="PROVIDER")
    oauth_login.add_argument(
        "--client-id",
        metavar="ID",
        help="codex client id for the device flow (or CAMBIUM_CODEX_CLIENT_ID)",
    )
    for operation in ("status", "logout"):
        operation_parser = oauth_commands.add_parser(operation)
        operation_parser.add_argument("provider", type=provider_argument, metavar="PROVIDER")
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
    _add_supervisor_arguments(
        profiles.add_parser(
            "supervisor",
            help="run the Cambium supervisor with authorized provider keys",
        )
    )


def _add_quota_parser(commands: Any) -> None:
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
    observe = quota_commands.add_parser(
        "observe", help="record a provider/dashboard/header quota observation"
    )
    observe.add_argument("provider")
    observe.add_argument("window")
    observe.add_argument("--reset-in-s", type=float, required=True)
    observe.add_argument("--allowance-tokens", type=int, default=0)
    observe.add_argument("--remaining-tokens", type=int)
    observe.add_argument("--allowance-requests", type=int, default=0)
    observe.add_argument("--remaining-requests", type=int)
    observe.add_argument("--reserve-fraction", type=float, default=0.0)


def _add_optimize_parser(commands: Any) -> None:
    optimize = commands.add_parser(
        "optimize",
        help="run GEPA or zero-shot prompt optimization",
        description="Run GEPA or zero-shot prompt optimization over real Cambium rollouts.",
    )
    add = optimize.add_argument
    add("module_name", choices=("prompts",), metavar="prompts")
    add("--optimizer", choices=("zero", "gepa"), default="zero")
    add("--budget-usd", type=positive_float, default=2.0)
    add("--seed", type=int, default=0)
    add("--tier", default="fast")
    add("--dry-run", action="store_true")
    add("--component", choices=("coding", "summary"), default="coding")
    add("--max-evals", type=positive_int, default=12, help="GEPA rollout budget")
    add("--max-calls", type=positive_int, default=200, help="total experiment provider calls")
    add("--max-tokens", type=positive_int, default=500000, help="total experiment reported tokens")
    add("--max-turns", type=positive_int, default=12, help="rollout turns")
    add("--max-wall-s", type=positive_float, default=300, help="rollout wall budget")
    add("--max-workers", type=positive_int, default=3, help="rollout worker limit")
    add("--provider", help="primary provider; children can spread")
    add("--reflection-provider", help="GEPA reflection provider")
    add("--case", action="append", default=[], help="case id (repeatable)")
    add("--no-deploy", action="store_true", help="save candidate without replacing active prompt")
    add(
        "--output",
        type=Path,
        metavar="PATH",
        help="output directory for prompt optimization artifacts",
    )
    add("--dataset", type=Path, metavar="PATH", help="JSONL benchmark dataset path")


def _add_session_parser(commands: Any) -> None:
    session = commands.add_parser(
        "session",
        help="list, latest, show, status, resume, or usage sessions",
        description="List, latest, or show Cambium sessions.",
    )
    session_commands = session.add_subparsers(
        dest="session_command", required=True, parser_class=SafeArgumentParser
    )
    for name, help_text, description, id_help in (
        ("list", "list sessions", None, None),
        ("latest", "show the latest session", None, None),
        ("show", "show one session", "Show one Cambium session.", "session id to show"),
        (
            "status",
            "show the live task status of one session",
            "Read one session's durable event log and render the current "
            "state of every task that ran or is running in it.",
            "session id whose tasks to inspect",
        ),
        (
            "usage",
            "show aggregated token and cost usage of one session",
            "Aggregate the usage_event rows of one session's durable event "
            "log, grouped by task and by provider, with estimated cost.",
            "session id whose usage to aggregate",
        ),
    ):
        command = session_commands.add_parser(name, help=help_text, description=description)
        command.add_argument("--session-dir", metavar="DIR", help="session directory")
        if id_help is not None:
            command.add_argument("session_id", metavar="SESSION", help=id_help)
    resume = session_commands.add_parser(
        "resume",
        help="resume a crashed or interrupted session from its persisted plan",
        description="Re-run one supervisor session against an existing session "
        "directory. The persisted plan.json drives the re-entry; completed tasks "
        "whose merge was already reconciled are skipped, and interrupted tasks are "
        "re-spawned from their base commit.",
    )
    resume.add_argument("--session-dir", metavar="DIR", help="session directory")
    resume.add_argument("--json", action="store_true", help="print the result as JSON")
    resume.add_argument(
        "session_id",
        metavar="SESSION",
        help="session directory to resume (must contain plan.json)",
    )


def _add_eval_parser(commands: Any) -> None:
    eval_cmd = commands.add_parser(
        "eval",
        help="run the benchmark eval suite over real Cambium rollouts",
        description="Run selected benchmark cases and write a structured summary.json.",
    )
    add = eval_cmd.add_argument
    add("--suite", type=Path, metavar="PATH", help="JSONL eval suite path")
    add("--case", action="append", default=[], metavar="ID", help="case id (repeatable)")
    add(
        "--category",
        action="append",
        default=[],
        metavar="CAT",
        help="category filter (repeatable)",
    )
    _add_model_arguments(eval_cmd)
    add(
        "--concurrency",
        type=positive_int,
        default=1,
        metavar="N",
        help="maximum concurrent rollouts (default: 1)",
    )
    add("--repeats", type=positive_int, default=1, metavar="N", help="trials per case (default: 1)")
    add("--tag", metavar="NAME", help="run tag name")
    add(
        "--output",
        type=Path,
        default=Path(".cambium/evals"),
        metavar="DIR",
        help="output directory",
    )
    add("--max-turns", type=positive_int, default=20, metavar="N", help="maximum turns per rollout")
    add(
        "--max-wall-s",
        type=positive_float,
        default=300.0,
        metavar="S",
        help="wall budget per rollout (seconds)",
    )
    add(
        "--max-workers",
        type=positive_int,
        default=3,
        metavar="N",
        help="maximum concurrent workers",
    )
    for flag, kind, metavar, what in (
        ("--max-calls", positive_int, "N", "provider calls"),
        ("--max-tokens", positive_int, "N", "tokens"),
        ("--budget-usd", positive_float, "F", "USD budget"),
    ):
        add(
            flag,
            type=kind,
            default=None,
            metavar=metavar,
            help=f"total experiment {what} (default: auto-scaled by trial count)",
        )
    add(
        "--dry-run",
        action="store_true",
        help="print selected cases and configuration as JSON without running",
    )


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
    _add_supervisor_arguments(
        commands.add_parser(
            "supervisor",
            help="run the supervisor",
            description="Run one session from a plan, task spec, or built-in demo.",
        )
    )
    _add_auth_parser(commands)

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
    run.add_argument("prompt", metavar="PROMPT", help="prompt to run against the repository")
    _add_agent_arguments(run)
    run.add_argument("--json", action="store_true", help="print the result as JSON")

    tui = commands.add_parser(
        "tui",
        help="start the terminal interface",
        description="Start the Cambium terminal interface.",
    )
    _add_agent_arguments(tui)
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
    monitor.add_argument("--interval", type=positive_float, default=0.25, metavar="SECONDS")
    monitor.add_argument("--once", action="store_true")
    monitor.add_argument("--json", action="store_true")

    _add_quota_parser(commands)
    _add_optimize_parser(commands)
    _add_session_parser(commands)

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

    _add_eval_parser(commands)

    compare = commands.add_parser(
        "compare",
        help="compare two eval summaries or two session directories",
        description="Compare baseline vs candidate eval runs or raw session directories.",
    )
    compare.add_argument("baseline", type=Path, metavar="BASELINE")
    compare.add_argument("candidate", type=Path, metavar="CANDIDATE")
    compare.add_argument("--json", action="store_true", help="emit JSON comparison")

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
    if args.max_workers:
        delegated.extend(["--max-workers", str(args.max_workers)])
    return delegated


def _run_supervisor(args: argparse.Namespace) -> int:
    from . import supervisor

    return supervisor.main(_supervisor_args(args))


def _run_auth_set(args: argparse.Namespace) -> int:
    from .oneshot import OneShotConfig, provider_config_path
    from .provider_config import load_providers, select_provider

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
    except AuthSchemaError as exc:
        print(f"cambium auth: credential is invalid: {exc}", file=sys.stderr)
        return ExitCode.USAGE
    except ValueError as exc:  # ProviderSelectionError and provider-config validation
        print(f"cambium auth: provider configuration is invalid: {exc}", file=sys.stderr)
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
        return ExitCode.FAILURE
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
        return ExitCode.FAILURE
    for provider, env_name in entries:
        print(f"{provider}\t{env_name}")
    return ExitCode.SUCCESS


def _run_auth_supervisor(args: argparse.Namespace) -> int:
    try:
        environment = AuthStore().launch_environment()
    except (AuthError, OSError):
        print("cambium auth: could not prepare supervisor environment", file=sys.stderr)
        return ExitCode.FAILURE
    executable = os.path.abspath(sys.executable)
    command = [executable, "-m", "cambium.supervisor", *_supervisor_args(args)]
    try:
        os.execve(executable, command, environment)
    except OSError:
        print("cambium auth: supervisor launch failed", file=sys.stderr)
    return ExitCode.FAILURE


def _run_auth_oauth_status(store: OAuthStore, provider: str) -> int:
    """Local-only status: usability, expiry and an account fingerprint; no secrets."""
    try:
        record = store.read_provider(provider)
    except OAuthError as exc:
        print(f"cambium auth: oauth status unavailable: {exc}", file=sys.stderr)
        return ExitCode.FAILURE
    if record is None:
        print(f"provider {provider}: no oauth session stored", file=sys.stderr)
        return ExitCode.FAILURE
    account = record.doc.account_id
    fingerprint = hashlib.sha256(account.encode()).hexdigest()[:8] if account else "unknown"
    remaining = record.doc.expires_at - time.time()
    state = "expired" if remaining <= 0 else f"{remaining:.0f}s remaining"
    if record.disabled:
        state = "disabled; re-login required"
    text = f"provider {provider}: oauth session {state}; account fingerprint {fingerprint}"
    print(text, file=sys.stderr if record.disabled else sys.stdout)
    return ExitCode.FAILURE if record.disabled else ExitCode.SUCCESS


def _run_auth_oauth_logout(store: OAuthStore, provider: str) -> int:
    """Locked local removal only; no remote revocation is claimed."""
    try:
        removed = store.remove_provider(provider)
    except OAuthError as exc:
        print(f"cambium auth: oauth logout failed: {exc}", file=sys.stderr)
        return ExitCode.FAILURE
    if removed:
        print(
            f"removed local oauth session for provider {provider} (the issuer session is unchanged)"
        )
    else:
        print(f"provider {provider} has no stored oauth session")
    return ExitCode.SUCCESS


def _run_auth_oauth_import(store: OAuthStore) -> int:
    try:
        doc = import_codex_cli_session(None)
        store.save_provider(doc)
    except OAuthError as exc:
        print(f"cambium auth: could not import the codex CLI session: {exc}", file=sys.stderr)
        return ExitCode.FAILURE
    print(f"imported the codex CLI session for provider {doc.provider}")
    return ExitCode.SUCCESS


def _write_controlling_tty(text: str) -> None:
    """Show ``text`` on the controlling TTY and nowhere else."""
    try:
        with open("/dev/tty", "w", encoding="utf-8") as tty:
            tty.write(text)
    except OSError as exc:
        raise OAuthError(
            "no controlling TTY is available to display the device code; "
            "refusing to print it to stdout or logs"
        ) from exc


def _run_auth_oauth_login(store: OAuthStore, provider: str, client_id: str | None) -> int:
    """Run the device flow; the user code reaches only the controlling TTY."""
    try:
        effective_client_id = resolve_codex_client_id(client_id)
    except OAuthError as exc:
        print(f"cambium auth: device flow configuration failed: {exc}", file=sys.stderr)
        return ExitCode.FAILURE
    flow = DeviceFlow(provider, client_id=effective_client_id, issuer=DEFAULT_ISSUER, store=store)
    try:
        flow.run(
            on_code=lambda url, code: _write_controlling_tty(
                f"Open {url} and enter the code {code}\n"
            )
        )
    except (KeyboardInterrupt, DeviceFlowCanceled):
        print("cambium auth: device flow canceled", file=sys.stderr)
        return ExitCode.INTERRUPTED
    except DeviceFlowExpired:
        print("cambium auth: device flow expired before approval", file=sys.stderr)
        return ExitCode.FAILURE
    except OAuthError as exc:
        print(f"cambium auth: device flow failed: {exc}", file=sys.stderr)
        return ExitCode.FAILURE
    print(f"stored oauth session for provider {provider}")
    return ExitCode.SUCCESS


def _run_auth(args: argparse.Namespace) -> int:
    match args.auth_command, getattr(args, "oauth_command", None):
        case "set", _:
            return _run_auth_set(args)
        case "remove", _:
            return _run_auth_remove(args)
        case "list", _:
            return _run_auth_list()
        case "run", _:
            return _run_auth_supervisor(args)
        case "oauth", "import-codex-cli":
            return _run_auth_oauth_import(OAuthStore())
        case "oauth", "status":
            return _run_auth_oauth_status(OAuthStore(), args.provider)
        case "oauth", "logout":
            return _run_auth_oauth_logout(OAuthStore(), args.provider)
        case "oauth", "login":
            client_id = args.client_id or os.environ.get("CAMBIUM_CODEX_CLIENT_ID")
            return _run_auth_oauth_login(OAuthStore(), args.provider, client_id)
        case command:
            raise AssertionError(f"unhandled auth command: {command!r}")


def _import_or_fail(module_name: str, command: str) -> Any:
    """Import one module, or report a missing third-party dependency."""
    try:
        return importlib.import_module(module_name)
    except ModuleNotFoundError as exc:
        if exc.name is None or exc.name.startswith("cambium"):
            raise
        print(
            f"cambium {command}: missing dependency {exc.name!r} — install the project "
            "environment first (uv sync, or pip install -e .) and run through it "
            "(uv run …, or .venv/bin/python), not a bare interpreter",
            file=sys.stderr,
        )
        return None


def _finite_json(value: Any) -> str:
    from .benchmark import json_finite

    return json.dumps(json_finite(value), indent=2, allow_nan=False)


def _effective_results(entries: tuple[Any, ...]) -> tuple[Any, ...]:
    planned = tuple(entry for entry in entries if not getattr(entry, "is_dynamic_child", False))
    return planned or entries


def _effective_summaries(entries: tuple[Any, ...]) -> list[str]:
    return [
        summary
        for entry in _effective_results(entries)
        if isinstance((summary := getattr(entry, "summary", None)), str) and summary
    ]


def _run_json_payload(result: Any, session_dir: Path | None) -> dict[str, Any]:
    """The structured ``cambium run --json`` record of one finished run."""
    from . import eval_harness
    from .supervisor_plan import primary_task_result

    entries = tuple(result.results)
    effective = _effective_results(entries)
    metrics = eval_harness.inspect_session(session_dir) if session_dir is not None else None
    primary = primary_task_result(entries)
    status = getattr(primary, "status", None)
    if not isinstance(status, str) or not status:
        if isinstance(metrics, dict) and metrics.get("status") not in (None, "empty"):
            status = metrics["status"]
        else:
            status = "succeeded" if result.exit_code == 0 else "failed"
    summaries = _effective_summaries(entries)
    payload: dict[str, Any] = {
        "exit_code": result.exit_code,
        "status": status,
        "session_dir": None if session_dir is None else str(session_dir),
        "accepted_commit": next(
            (
                entry.merge_sha
                for entry in reversed(effective)
                if getattr(entry, "status", None) == "succeeded"
                and getattr(entry, "merge_sha", None)
            ),
            None,
        ),
        "summary": "\n\n".join(summaries) or None,
        "metrics": metrics,
    }
    if status != "succeeded":
        payload["failure_reason"] = failure_reason(primary, session_dir)
        resume_cmd = getattr(primary, "resume_command", None)
        if isinstance(resume_cmd, str) and resume_cmd:
            payload["resume_command"] = resume_cmd
    return payload


async def _run_oneshot(args: argparse.Namespace) -> int:
    if (oneshot := _import_or_fail("cambium.oneshot", "run")) is None or (
        render := _import_or_fail("cambium.render", "run")
    ) is None:
        return ExitCode.FAILURE
    from .supervisor import SessionAlreadyRunningError

    try:
        provider, model = split_provider_model(task_provider_argument(args.provider), args.model)
        config = oneshot.OneShotConfig(
            prompt=args.prompt,
            repo=args.repo,
            session_root=args.session_dir,
            provider=provider,
            model=model,
            reasoning_effort=args.reasoning_effort,
            max_wall_s=budget_or_default(args.max_wall_s, oneshot.DEFAULT_WALL_BUDGET_S),
            max_tokens=budget_or_default(args.max_tokens, oneshot.DEFAULT_MAX_TOKENS),
            max_turns=budget_or_default(args.max_turns, oneshot.DEFAULT_MAX_TURNS),
            max_restarts=args.max_restarts,
            max_workers=args.max_workers,
            context_reuse=True,
        )
    except ValueError as exc:
        print(f"cambium run: {exc}", file=sys.stderr)
        return ExitCode.USAGE
    try:
        result = await oneshot.run_oneshot(config)
    except KeyboardInterrupt:
        return ExitCode.INTERRUPTED
    except SessionAlreadyRunningError as exc:
        # Another live supervisor holds the session admission lock: one
        # sanitized diagnostic and the documented retryable exit code.
        print(f"cambium run: {exc}", file=sys.stderr)
        return ExitCode.TEMPORARY_FAILURE
    except (AuthError, OSError, ValueError) as exc:
        print(f"cambium run: {exc}", file=sys.stderr)
        return ExitCode.FAILURE
    if provider is not None or model is not None:
        for entry in result.results:
            origin = getattr(entry, "fell_back_from", None)
            serving = getattr(entry, "provider", None)
            if isinstance(origin, str) and origin:
                print(
                    f"cambium run: WARNING: pinned provider {origin!r} fell back to "
                    f"{serving or 'another provider'!r}",
                    file=sys.stderr,
                )
    if args.json:
        session_dir = (
            Path(args.session_dir).expanduser().resolve()
            if args.session_dir is not None
            else oneshot.last_session_dir()
        )
        print(_finite_json(_run_json_payload(result, session_dir)))
        return result.exit_code
    print(render.render_text_result(result))
    summaries = _effective_summaries(tuple(result.results))
    if summaries:
        from .ui.render_markdown import render_markdown_if_tty

        print(render_markdown_if_tty("\n\n".join(summaries), sys.stdout))
    return result.exit_code


async def _run_tui(args: argparse.Namespace) -> int:
    if (tui := _import_or_fail("cambium.ui.tui", "tui")) is None:
        return ExitCode.FAILURE
    from . import oneshot

    try:
        provider, model = split_provider_model(task_provider_argument(args.provider), args.model)
        session_root = args.session_dir
        if args.continue_session is not None:
            if session_root is not None:
                raise ValueError("--continue cannot be combined with --session-dir")
            from .interactive import InteractiveSession

            session_root = InteractiveSession.resolve_continue_session(
                args.repo, args.continue_session
            )
    except ValueError as exc:
        print(f"cambium tui: {exc}", file=sys.stderr)
        return ExitCode.USAGE
    config = oneshot.OneShotConfig(
        repo=args.repo,
        session_root=session_root,
        provider=provider,
        model=model,
        reasoning_effort=args.reasoning_effort,
        # ``None`` lets InteractiveSession resolve the throughput-aware
        # interactive deadline; an explicit CLI value remains authoritative.
        max_wall_s=args.max_wall_s,
        max_tokens=budget_or_default(args.max_tokens, oneshot.DEFAULT_MAX_TOKENS),
        max_turns=budget_or_default(args.max_turns, oneshot.DEFAULT_MAX_TURNS),
        max_restarts=args.max_restarts,
        max_workers=args.max_workers,
    )
    return await tui.run_tui(config, quiet=args.quiet, max_workers=args.max_workers)


async def _run_monitor(args: argparse.Namespace) -> int:
    from .ui import monitor

    try:
        session = monitor.resolve_session(args.session, repo=args.repo)
    except ValueError as exc:
        print(f"cambium monitor: {exc}", file=sys.stderr)
        return ExitCode.FAILURE
    return await monitor.monitor_session_async(
        session, interval_s=args.interval, once=args.once, json_output=args.json
    )


def _run_optimize(args: argparse.Namespace) -> int:
    from . import prompt_optimize

    return prompt_optimize.run(args)


def _resolve_resume_session_dir(args: argparse.Namespace) -> Path:
    from . import session

    if args.session_dir is not None:
        root = Path(args.session_dir).expanduser().resolve()
        return session_target_path(root, args.session_id).resolve()
    candidate = Path(args.session_id).expanduser()
    if candidate.is_absolute() or (candidate / "plan.json").is_file() or candidate.is_dir():
        return candidate.resolve()
    return session_target_path(session.session_root(Path.cwd()), args.session_id).resolve()


def _plan_provider_requirements(
    tasks: list[dict[str, Any]],
) -> tuple[set[str], set[str], set[str], list[Path]]:
    wanted_env_keys: set[str] = set()
    wanted_providers: set[str] = set()
    pinned_providers: set[str] = set()
    config_paths: list[Path] = []
    for task in tasks:
        if not isinstance(task, dict):
            continue
        env_keys = task.get("provider_env_keys")
        if isinstance(env_keys, list):
            wanted_env_keys.update(k for k in env_keys if isinstance(k, str) and k)
        authorized = task.get("authorized_providers")
        if isinstance(authorized, list):
            wanted_providers.update(p for p in authorized if isinstance(p, str) and p)
        assigned = task.get("assigned_provider")
        if isinstance(assigned, str) and assigned:
            wanted_providers.add(assigned)
            pinned_providers.add(assigned)
        cfg = task.get("provider_config_path")
        if isinstance(cfg, str) and cfg:
            cfg_path = Path(cfg).expanduser().resolve()
            if cfg_path not in config_paths:
                config_paths.append(cfg_path)
    return wanted_env_keys, wanted_providers, pinned_providers, config_paths


def _load_resume_providers(config_paths: list[Path]) -> list[Any]:
    from .oneshot import OneShotConfig, provider_config_path
    from .provider_config import load_providers

    paths = list(config_paths)
    if not paths:
        default_cfg = provider_config_path(OneShotConfig(), Path.cwd())
        if default_cfg.is_file():
            paths.append(default_cfg)
    loaded: list[Any] = []
    for cfg_path in paths:
        if cfg_path.is_file():
            try:
                loaded.extend(load_providers(cfg_path))
            except (OSError, ValueError):
                continue
    return loaded


def _resume_provider_environment(plan: Any) -> dict[str, str]:
    """Load authorized AuthStore credentials referenced by a persisted plan."""
    from . import supervisor
    from .provider_config import AuthMode

    wanted_env_keys, wanted_providers, pinned_providers, config_paths = _plan_provider_requirements(
        supervisor.plan_tasks(plan)
    )
    if not wanted_env_keys and not wanted_providers:
        return {}
    try:
        credentials = {c.provider: c.api_key for c in AuthStore().read().providers}
    except AuthStoreMissing:
        credentials = {}
    loaded = _load_resume_providers(config_paths)
    ordered = [p for p in loaded if p.name not in pinned_providers] + [
        p for p in loaded if p.name in pinned_providers
    ]
    environment: dict[str, str] = {}
    for provider in ordered:
        if provider.auth in {AuthMode.CODEX_CHATGPT, AuthMode.NONE} or not provider.api_key_env:
            continue
        if provider.name not in wanted_providers and provider.api_key_env not in wanted_env_keys:
            continue
        secret = provider.api_key or credentials.get(provider.name)
        if secret:
            environment[provider.api_key_env] = secret
    for provider_name, api_key in credentials.items():
        env_name = derived_env_name(provider_name)
        if env_name not in environment and (
            provider_name in wanted_providers or env_name in wanted_env_keys
        ):
            environment[env_name] = api_key
    return environment


def _run_session_resume(args: argparse.Namespace) -> int:
    from . import render, supervisor

    path = _resolve_resume_session_dir(args)
    plan_path = path / "plan.json"
    if not plan_path.is_file():
        message = f"cannot resume without a persisted plan: {plan_path}"
        print(f"cambium session: {message}", file=sys.stderr)
        return ExitCode.FAILURE
    plan = json.loads(plan_path.read_text(encoding="utf-8"))
    try:
        provider_env = _resume_provider_environment(plan)
    except AuthError as exc:
        print(f"cambium session: {exc}", file=sys.stderr)
        return ExitCode.FAILURE
    try:
        result = asyncio.run(
            supervisor.run_plan(
                path,
                plan,
                provider_environment=provider_env or None,
            )
        )
    except supervisor.SessionAlreadyRunningError as exc:
        print(f"cambium session: {exc}", file=sys.stderr)
        return ExitCode.TEMPORARY_FAILURE
    pinned = {
        task["task_id"]: task["assigned_provider"]
        for task in supervisor.plan_tasks(plan)
        if isinstance(task, dict)
        and isinstance(task.get("task_id"), str)
        and isinstance(task.get("assigned_provider"), str)
        and task["assigned_provider"]
    }
    if pinned:
        for entry in result.results:
            origin = getattr(entry, "fell_back_from", None)
            serving = getattr(entry, "provider", None)
            task_id = getattr(entry, "task_id", None)
            if task_id in pinned and isinstance(origin, str) and origin:
                print(
                    f"cambium session: WARNING: pinned provider {origin!r} fell back to "
                    f"{serving or 'another provider'!r}",
                    file=sys.stderr,
                )
    if getattr(args, "json", False):
        print(_finite_json(_run_json_payload(result, path)))
        return result.exit_code
    print(render.render_text_result(result))
    summaries = _effective_summaries(tuple(result.results))
    if summaries:
        from .ui.render_markdown import render_markdown_if_tty

        print(render_markdown_if_tty("\n\n".join(summaries), sys.stdout))
    return result.exit_code


def _run_session(args: argparse.Namespace) -> int:
    from . import render, session, stats, supervisor

    if args.session_command == "resume":
        return _run_session_resume(args)
    root = (
        session.session_root(Path.cwd())
        if args.session_dir is None
        else Path(args.session_dir).expanduser().resolve()
    )
    target = session_target_path(root, getattr(args, "session_id", ""))
    text: Path | str | None
    match args.session_command:
        case "list":
            for path in session.list_sessions(root):
                print(path)
            return ExitCode.SUCCESS
        case "latest":
            text, missing = session.latest_session(root), f"no completed sessions under {root}"
        case "show":
            text, missing = render.render_json_result(session.show_session(target).result), ""
        case "status":
            events = supervisor.read_status_events(target)
            text = render.render_subagent_status(events) if events else None
            missing = f"event log is missing: {target / '.cambium' / 'events.db'}"
        case "usage":
            breakdown = stats.session_usage_breakdown(target)
            text = None if breakdown is None else render.render_usage_breakdown(breakdown)
            missing = f"no usage event log for {target}"
        case command:
            raise AssertionError(f"unhandled session command: {command!r}")
    if text is None:
        print(f"cambium session: {missing}", file=sys.stderr)
        return ExitCode.FAILURE
    print(text)
    return ExitCode.SUCCESS


def _run_inspect_state(args: argparse.Namespace) -> int:
    from .state_view import load_state

    print(load_state(args.session_dir, args.task_id).to_json())
    return ExitCode.SUCCESS


def _run_inspect_run(args: argparse.Namespace) -> int:
    from . import eval_harness

    metrics = eval_harness.inspect_session(args.session_dir)
    report = eval_harness.format_session_report(metrics, show_turns=args.turns)
    print(_finite_json(metrics) if args.json else report)
    return ExitCode.SUCCESS


def _run_eval(args: argparse.Namespace) -> int:
    from . import eval_harness

    args.provider, args.model = split_provider_model(args.provider, args.model)
    return eval_harness.run_eval(args)


def _run_compare(args: argparse.Namespace) -> int:
    from . import eval_harness

    report = eval_harness.compare_runs(args.baseline, args.candidate)
    print(_finite_json(report) if args.json else eval_harness.format_comparison(report))
    return ExitCode.SUCCESS


async def _guarded(
    args: argparse.Namespace,
    handler: Callable[[argparse.Namespace], int],
    error_code: ExitCode = ExitCode.FAILURE,
) -> int:
    """Run one blocking command off the event loop; report an operational error in one line."""
    from .provider_scheduler import QuotaLedgerError
    from .store import StoreError

    try:
        return await asyncio.to_thread(handler, args)
    except ValueError as exc:
        print(f"cambium {args.command}: {exc}", file=sys.stderr)
        return error_code
    except (OSError, sqlite3.Error, StoreError, QuotaLedgerError) as exc:
        print(f"cambium {args.command}: {exc}", file=sys.stderr)
        return ExitCode.FAILURE


async def async_main(argv: list[str] | None = None) -> int:
    """Dispatch one unified Cambium CLI invocation and return its exit code."""
    args = _build_parser().parse_args(sys.argv[1:] if argv is None else argv)
    match args.command:
        case "run":
            return await _run_oneshot(args)
        case "tui":
            return await _run_tui(args)
        case "monitor":
            return await _run_monitor(args)
        case "quota":
            return await _guarded(args, run_quota, ExitCode.USAGE)
        case "optimize":
            return await _guarded(args, _run_optimize, ExitCode.USAGE)
        case "supervisor":
            return await asyncio.to_thread(_run_supervisor, args)
        case "auth":
            return _run_auth(args)
        case "doctor":
            from . import doctor

            return doctor.run(args)
        case "session":
            return await _guarded(args, _run_session)
        case "inspect-state":
            return await _guarded(args, _run_inspect_state)
        case "inspect-run":
            return await _guarded(args, _run_inspect_run)
        case "eval":
            return await _guarded(args, _run_eval, ExitCode.USAGE)
        case "compare":
            return await _guarded(args, _run_compare)
        case "version":
            print(__version__)
            return ExitCode.SUCCESS
        case command:
            raise AssertionError(f"unhandled command: {command!r}")


def main(argv: list[str] | None = None) -> int:
    try:
        return asyncio.run(async_main(argv))
    except KeyboardInterrupt:
        return ExitCode.INTERRUPTED


if __name__ == "__main__":
    raise SystemExit(main())
