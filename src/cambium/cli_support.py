"""Small CLI primitives shared without importing the command entry point."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import time
from collections.abc import Iterable
from enum import IntEnum
from pathlib import Path
from typing import Any, NoReturn, TypeVar, cast, overload

from .auth import AuthSchemaError, validate_provider_id
from .oauth import OAuthStore


class ExitCode(IntEnum):
    SUCCESS = 0
    FAILURE = 1
    USAGE = 2
    TEMPORARY_FAILURE = 75
    INTERRUPTED = 130


_NamespaceT = TypeVar("_NamespaceT")


class SafeArgumentParser(argparse.ArgumentParser):
    """Do not echo arbitrary rejected tokens, which may be credentials."""

    @overload
    def parse_known_args(
        self,
        args: Iterable[str] | None = None,
        namespace: None = None,
    ) -> tuple[argparse.Namespace, list[str]]: ...

    @overload
    def parse_known_args(
        self,
        args: Iterable[str] | None,
        namespace: _NamespaceT,
    ) -> tuple[_NamespaceT, list[str]]: ...

    @overload
    def parse_known_args(
        self,
        *,
        namespace: _NamespaceT,
    ) -> tuple[_NamespaceT, list[str]]: ...

    def parse_known_args(
        self,
        args: Iterable[str] | None = None,
        namespace: _NamespaceT | None = None,
    ) -> tuple[argparse.Namespace | _NamespaceT, list[str]]:
        if args is not None and "--" in args and self.prog.endswith(" run"):
            self.error("invalid command arguments")
        return cast(
            tuple[argparse.Namespace | _NamespaceT, list[str]],
            super().parse_known_args(args, namespace),
        )

    def error(self, message: str) -> NoReturn:
        if "unrecognized arguments" in message or "invalid choice" in message:
            message = "invalid command arguments"
        super().error(message)


_SafeArgumentParser = SafeArgumentParser


def provider_argument(value: str) -> str:
    try:
        return validate_provider_id(value)
    except AuthSchemaError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc


def split_provider_model(provider: str | None, model: str | None) -> tuple[str | None, str | None]:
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


def agent_provider_argument(value: str) -> str:
    """``--provider`` accepts ``NAME`` or ``NAME:MODEL`` (returns the raw value;
    the handler splits it via :func:`split_provider_model`)."""
    try:
        provider, _ = split_provider_model(value, None)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc
    try:
        validate_provider_id(provider)
    except AuthSchemaError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc
    return value


def agent_model_argument(value: str) -> str:
    """``--model`` accepts ``MODEL`` or ``PROVIDER/MODEL`` (returns the raw
    value; the handler splits it via :func:`split_provider_model`)."""
    try:
        provider, model = split_provider_model(None, value)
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


def reasoning_effort_argument(value: str) -> str:
    effort = value.strip()
    if not effort:
        raise argparse.ArgumentTypeError("reasoning effort must not be blank")
    return effort


def task_provider_argument(explicit: str | None) -> str | None:
    """Use the task-provider environment default when the CLI flag is absent."""
    if explicit is not None:
        return explicit
    return os.environ.get("CAMBIUM_TASK_PROVIDER") or None


def positive_int(value: str, *, allow_zero: bool = False) -> int:
    try:
        parsed = int(value)
    except ValueError:
        parsed = None
    if parsed is None or parsed < (0 if allow_zero else 1):
        raise argparse.ArgumentTypeError("must be a positive integer")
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


def oauth_fingerprint(account_id: str | None) -> str:
    """A stable account fingerprint (first 8 hex of SHA-256), never the id."""
    if not account_id:
        return "unknown"
    return hashlib.sha256(account_id.encode("utf-8")).hexdigest()[:8]


def oauth_status_text(store: OAuthStore, provider: str) -> str:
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
        f"account fingerprint {oauth_fingerprint(doc.account_id)}"
    )


def prompt_text(value: str | list[str]) -> str:
    if isinstance(value, str):
        return value
    return " ".join(value)


def budget_or_default(value: float | int | None, default: float | int) -> float | int:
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
    if not isinstance(record, dict):
        return None
    for name in ("failure_reason", "reason"):
        value = record.get(name)
        if isinstance(value, str) and value:
            return value
    return None
