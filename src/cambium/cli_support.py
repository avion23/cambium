"""Small CLI primitives shared without importing the command entry point."""

from __future__ import annotations

import argparse
import json
import math
import os
import time
from collections.abc import Iterable
from datetime import UTC, datetime
from enum import IntEnum
from pathlib import Path
from typing import Any, NoReturn, overload

from .auth import validate_provider_id


class ExitCode(IntEnum):
    SUCCESS = 0
    FAILURE = 1
    USAGE = 2
    TEMPORARY_FAILURE = 75
    INTERRUPTED = 130


class SafeArgumentParser(argparse.ArgumentParser):
    """Do not echo arbitrary rejected tokens, which may be credentials."""

    @overload
    def parse_known_args(
        self, args: Iterable[str] | None = None, namespace: None = None
    ) -> tuple[argparse.Namespace, list[str]]: ...
    @overload
    def parse_known_args[N](
        self, args: Iterable[str] | None, namespace: N
    ) -> tuple[N, list[str]]: ...
    @overload
    def parse_known_args[N](self, *, namespace: N) -> tuple[N, list[str]]: ...
    def parse_known_args(
        self, args: Iterable[str] | None = None, namespace: Any = None
    ) -> tuple[Any, list[str]]:
        if args is not None:
            args = list(args)
            if "--" in args and self.prog.endswith(" auth run"):
                self.error("invalid command arguments")
        return super().parse_known_args(args, namespace)

    def error(self, message: str) -> NoReturn:
        if "unrecognized arguments" in message or "invalid choice" in message:
            message = "invalid command arguments"
        super().error(message)


def _split(value: str, separator: str, message: str) -> tuple[str, str | None]:
    """Split ``HEAD[<separator>TAIL]``; neither part may be empty."""
    head, found, tail = value.partition(separator)
    if not head or (found and not tail):
        raise ValueError(message)
    return head, tail if found else None


def split_provider_model(provider: str | None, model: str | None) -> tuple[str | None, str | None]:
    """Resolve combined ``--provider NAME:MODEL`` / ``--model PROVIDER/MODEL`` forms.

    A model named through either form wins; naming conflicting models or
    providers across both forms is an error.
    """
    provider_name = provider_model = model_provider = model_name = None
    if provider is not None:
        message = "--provider must be NAME or NAME:MODEL"
        provider_name, provider_model = _split(provider, ":", message)
    if model is not None:
        head, tail = _split(model, "/", "--model must be MODEL or PROVIDER/MODEL")
        model_provider, model_name = (None, head) if tail is None else (head, tail)
    if provider_model is not None and model_name is not None and provider_model != model_name:
        raise ValueError("--provider and --model specify conflicting models")
    if provider_name is not None and model_provider is not None and provider_name != model_provider:
        raise ValueError("--provider and --model specify conflicting providers")
    return provider_name or model_provider, provider_model or model_name


def provider_argument(value: str) -> str:
    try:
        return validate_provider_id(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc


def agent_provider_argument(value: str) -> str:
    """``--provider NAME[:MODEL]``; returns the raw value for :func:`split_provider_model`."""
    try:
        validate_provider_id(split_provider_model(value, None)[0])
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc
    return value


def agent_model_argument(value: str) -> str:
    """``--model [PROVIDER/]MODEL``; returns the raw value for :func:`split_provider_model`."""
    try:
        provider, _model = split_provider_model(None, value)
        if provider is not None:
            validate_provider_id(provider)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc
    return value


def reasoning_effort_argument(value: str) -> str:
    effort = value.strip()
    if not effort:
        raise argparse.ArgumentTypeError("reasoning effort must not be blank")
    return effort


def task_provider_argument(explicit: str | None) -> str | None:
    """Use the task-provider environment default when the CLI flag is absent."""
    if explicit is not None:
        return explicit
    env_value = os.environ.get("CAMBIUM_TASK_PROVIDER")
    if not env_value:
        return None
    try:
        return agent_provider_argument(env_value)
    except argparse.ArgumentTypeError as exc:
        raise ValueError(f"CAMBIUM_TASK_PROVIDER is invalid: {exc}") from exc


def positive_int(value: str, *, allow_zero: bool = False) -> int:
    try:
        parsed = int(value)
    except ValueError:
        parsed = None
    if parsed is None or parsed < (0 if allow_zero else 1):
        label = "a non-negative integer" if allow_zero else "a positive integer"
        raise argparse.ArgumentTypeError(f"must be {label}")
    return parsed


def non_negative_int(value: str) -> int:
    return positive_int(value, allow_zero=True)


def positive_float(value: str) -> float:
    try:
        parsed = float(value)
    except ValueError:
        parsed = None
    if parsed is None or not math.isfinite(parsed) or parsed <= 0:
        raise argparse.ArgumentTypeError("must be a positive number")
    return parsed


def budget_or_default[T: (int, float)](value: T | None, default: T) -> T:
    return default if value is None else value


def session_target_path(root: Path, session_id: str) -> Path:
    candidate = Path(session_id).expanduser()
    return candidate if candidate.is_absolute() else root / candidate


def failure_reason(primary: Any, session_dir: Path | None) -> str | None:
    """Why a run failed: the primary task result's reason, else ``result.json``."""
    for name in ("reason", "failure_reason"):
        value = getattr(primary, name, None)
        if isinstance(value, str) and value:
            return value
    if session_dir is None:
        return None
    try:
        record = json.loads((session_dir / ".cambium" / "result.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    for name in ("failure_reason", "reason") if isinstance(record, dict) else ():
        value = record.get(name)
        if isinstance(value, str) and value:
            return value
    return None


def run_quota(args: argparse.Namespace) -> int:
    """``cambium quota observe|status`` over content-free provider quota windows."""
    from .provider_scheduler import QuotaLedger, quota_snapshot_json, read_quota_snapshots

    if args.quota_command == "observe":
        try:
            reset_in_s = positive_float(str(args.reset_in_s))
        except argparse.ArgumentTypeError as exc:
            raise ValueError("--reset-in-s must be positive") from exc
        QuotaLedger(args.db).observe(
            args.provider,
            args.window,
            reset_at=time.time() + reset_in_s,
            allowance_tokens=args.allowance_tokens,
            remaining_tokens=args.remaining_tokens,
            allowance_requests=args.allowance_requests,
            remaining_requests=args.remaining_requests,
            reserve_fraction=args.reserve_fraction,
        )
        return ExitCode.SUCCESS
    snapshots = read_quota_snapshots(args.db, args.provider)
    if args.json:
        print(json.dumps([quota_snapshot_json(item) for item in snapshots], sort_keys=True))
        return ExitCode.SUCCESS
    if not snapshots:
        print("no provider quota observations")
    now = time.time()
    for item in snapshots:
        tokens = (
            "tokens unknown"
            if item.remaining_tokens is None
            else f"{item.remaining_tokens}/{item.allowance_tokens} tokens"
        )
        requests = (
            "requests unknown"
            if item.remaining_requests is None
            else f"{item.remaining_requests}/{item.allowance_requests} requests"
        )
        reset = datetime.fromtimestamp(item.reset_at, UTC).isoformat().replace("+00:00", "Z")
        print(
            f"{item.provider}/{item.name}: {tokens}, {requests}, "
            f"reset={reset} ({max(0, int(item.reset_at - now))}s)"
        )
    return ExitCode.SUCCESS
