"""Plan validation, provider environment admission, lane routing, and result aggregation.

Strictly lower-layer module used by :mod:`cambium.supervisor` with zero upward
imports.
"""

from __future__ import annotations

import copy
import fcntl
import json
import os
import re
import subprocess
import tempfile
import time
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from cambium.process_env import build_subprocess_env
from cambium.provider_config import DEFAULT_PROVIDER_PATH, AuthMode, load_providers

from .auth import MIN_API_KEY_BYTES, AuthStore, oauth_env_suffix, scrub_environment
from .checkpoints import (
    MAX_ENVELOPE_ITEMS,
    cap_utf8,
    fork_cache_compatible,
    provider_boundary,
    safe_task_id,
    validate_provider_boundary,
)
from .oauth import (
    DEFAULT_HTTP_TIMEOUT_S,
    DEFAULT_LOCK_TIMEOUT_S,
    DEFAULT_REFRESH_MARGIN_S,
    OAuthError,
    OAuthMissingError,
    OAuthStore,
    TokenManager,
)
from .provider_scheduler import QuotaLedgerError, read_quota_snapshots
from .results import EXIT_CODES, SUSPENSION_REASONS, Result
from .routing import (
    LaneCapacityExhausted,
    LaneState,
    ProviderDebt,
    RoutingRequest,
    provider_exclusion_reason,
    provider_satisfies_request,
    quota_status,
    resolve_assignment,
    validate_requirements,
)
from .store import iter_event_pages
from .tasktree import (
    MAX_WIDTH,
    TaskTree,
    build_tree,
    topological_order,
)
from .worker_config import MAX_ENVELOPE_FIELD_CHARS, apply_fanout_reasoning_effort

MAX_SALVAGE_BYTES = 1_000_000

_ENV_NAME_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
_ROUTING_REQUIREMENT_KEYS = frozenset(
    {
        "quality",
        "min_context_window",
        "needs_native_tools",
        "needs_python_tool",
        "allow_paid",
        "allow_free",
    }
)


# ---------------------------------------------------------------------------
# Result dataclasses, exceptions, and session admission lock
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class TaskResult:
    """Outcome of one planned task."""

    task_id: str
    status: str  # "succeeded" | "failed" | "suspended"
    exit_code: int  # canonical root/session exit code
    reason: str | None = None
    merge_sha: str | None = None
    restarts: int = 0
    summary: str | None = None
    provider: str | None = None
    fell_back_from: str | None = None
    salvage_ref: str | None = None
    suspension_reason: str | None = None
    resumable: bool | None = None
    checkpoint_ref: str | None = None
    worktree_path: str | None = None
    progress: Mapping[str, Any] | None = None
    resume_command: str | None = None
    unified_diff: str = ""
    diff_truncated: bool = False
    files_changed: tuple[str, ...] = ()
    timeout_phase: str | None = None
    # True for a dynamically delegated child (or resolver) task rather than
    # a task from the plan.  Kept in ``PlanResult.results`` for inspection,
    # but excluded from the session exit code.
    is_dynamic_child: bool = False


def primary_task_result(results: Sequence[Any]) -> Any | None:
    """Select the verdict-driving task result, preferring planned tasks.

    Dynamic children remain in ``results`` for inspection, but planned tasks
    (``not is_dynamic_child``) determine the session verdict and CLI summary.
    """
    planned = tuple(result for result in results if not getattr(result, "is_dynamic_child", False))
    effective = planned or tuple(results)
    if not effective:
        return None
    for result in effective:
        if (
            result.status not in {"succeeded", "suspended", "cancelled"}
            and getattr(result, "timeout_phase", None) is None
        ):
            return result
    for result in effective:
        if getattr(result, "timeout_phase", None) is not None:
            return result
    for result in effective:
        if result.status == "cancelled":
            return result
    for result in effective:
        if result.status == "suspended":
            return result
    return effective[0]


def iter_store_events(store: Any) -> Iterator[dict[str, Any]]:
    """Stream durable events from ``store`` without applying the 100k read cap.

    Uses ``iter_event_pages`` when ``store`` exposes a filesystem path and has
    not overridden ``events_after`` on the instance; otherwise falls back to
    ``store.events_after(0)`` for fake or instrumented stores.
    """
    if store is None:
        return
    db_path = getattr(store, "path", None) or getattr(store, "_path", None)
    has_instance_override = "events_after" in getattr(store, "__dict__", {})
    if db_path is not None and not has_instance_override:
        for page in iter_event_pages(db_path, 0):
            yield from page
        return
    yield from store.events_after(0)


def read_store_events(store: Any) -> list[dict[str, Any]]:
    """Materialize all durable events from ``store`` via :func:`iter_store_events`."""
    return list(iter_store_events(store))


@dataclass(frozen=True, slots=True)
class PlanResult:
    """Aggregate outcome of a run_plan session."""

    results: tuple[TaskResult, ...]

    @property
    def exit_code(self) -> int:
        # The session exit code is the verdict over the planned tasks: a
        # dynamic child that failed or timed out but was recovered by its
        # succeeded parent must not fail the session.
        primary = primary_task_result(self.results)
        if primary is None:
            return 1
        if (
            primary.status not in {"succeeded", "suspended", "cancelled"}
            and primary.timeout_phase is None
        ):
            return EXIT_CODES["failed"]
        if primary.timeout_phase is not None:
            return EXIT_CODES["timeout"]
        if primary.status == "cancelled":
            return EXIT_CODES["cancelled"]
        return EXIT_CODES["suspended" if primary.status == "suspended" else "done"]


class DuplicateTaskIDError(ValueError):
    """The plan cannot be dispatched because a task id is repeated."""


class InvalidBaseCommitError(ValueError):
    """A task base does not resolve to a commit in its repository."""


class NoCredentialFeasibleProvidersError(ValueError):
    """No authorized provider has a credential usable at admission."""


class WorktreeRecoveryError(RuntimeError):
    """A destructive worktree recovery command failed."""


class ResolverJoinInvariantError(RuntimeError):
    """A resolver lost the parent join barrier before its ref publication."""


class SessionAlreadyRunningError(RuntimeError):
    """Another supervisor already owns the requested session."""


class SessionAdmission:
    """Process-wide and cross-process ownership of one session directory.

    The lock file also carries the owning supervisor PID. ``flock`` releases
    automatically after SIGKILL, but the PID remains durable long enough for
    the next supervisor to identify and reclaim the interrupted session.
    """

    def __init__(self, session_dir: Path) -> None:
        self._path = session_dir.resolve() / ".cambium" / "session.lock"
        self._fd: int | None = None
        self.previous_owner_pid: int | None = None

    @staticmethod
    def _read_owner_pid(fd: int) -> int | None:
        try:
            os.lseek(fd, 0, os.SEEK_SET)
            raw = os.read(fd, 64).decode("ascii").strip()
            pid = int(raw, 10)
        except (OSError, UnicodeError, ValueError):
            return None
        return pid if pid > 0 else None

    @staticmethod
    def _write_owner_pid(fd: int, pid: int | None) -> None:
        value = "" if pid is None else f"{pid}\n"
        encoded = value.encode("ascii")
        os.ftruncate(fd, 0)
        os.lseek(fd, 0, os.SEEK_SET)
        if encoded:
            os.write(fd, encoded)
        os.fsync(fd)

    def acquire(self) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        fd = os.open(self._path, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
        try:
            os.fchmod(fd, 0o600)
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.previous_owner_pid = self._read_owner_pid(fd)
            self._write_owner_pid(fd, os.getpid())
        except BlockingIOError as exc:
            os.close(fd)
            raise SessionAlreadyRunningError(
                f"session is already running: {self._path.parent.parent}"
            ) from exc
        except Exception:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)
            raise
        self._fd = fd

    def release(self) -> None:
        if self._fd is None:
            return
        fd = self._fd
        self._fd = None
        try:
            try:
                self._write_owner_pid(fd, None)
            except OSError:
                pass
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)


# ---------------------------------------------------------------------------
# Provider environment, OAuth preflight, and subprocess env allowlisting
# ---------------------------------------------------------------------------


def pool_env_key(env: dict[str, str]) -> frozenset[tuple[str, str]]:
    """Env identity for pool matching, ignoring rebindable per-task values."""
    return frozenset(
        (name, value)
        for name, value in env.items()
        if name not in ("CAMBIUM_TASK_ID", "CAMBIUM_GENERATION")
    )


def provider_env_keys(spec: Mapping[str, Any]) -> frozenset[str]:
    """Return only validated provider-key names declared by a task."""
    values: list[Any] = []
    explicit = spec.get("provider_env_keys")
    if isinstance(explicit, list | tuple):
        values.extend(explicit)
    fanout_config = spec.get("fanout_config")
    if isinstance(fanout_config, dict):
        configured = fanout_config.get("provider_env_keys")
        if isinstance(configured, list | tuple):
            values.extend(configured)
        providers = fanout_config.get("providers")
        if isinstance(providers, list | tuple):
            values.extend(
                provider.get("api_key_env") for provider in providers if isinstance(provider, dict)
            )
    return frozenset(
        value for value in values if isinstance(value, str) and _ENV_NAME_RE.fullmatch(value)
    )


def provider_environment_value(key: str, provider_environment: Mapping[str, str] | None) -> object:
    """Return the value that the worker environment would forward for *key*."""
    if provider_environment is not None:
        override = provider_environment.get(key)
        if override is not None:
            return override
    return os.environ.get(key)


def provider_credential_ready_at_admission(
    provider: Any,
    provider_environment: Mapping[str, str] | None = None,
    oauth_store: OAuthStore | None = None,
) -> bool:
    """Reuse one-shot credential readiness without changing process state."""
    auth = getattr(provider, "auth", None)
    if getattr(auth, "value", auth) == AuthMode.CODEX_CHATGPT.value:
        if oauth_store is None:
            from .oneshot import provider_credential_ready

            return provider_credential_ready(provider, AuthStore())
        try:
            return oauth_store.read_document(provider.name) is not None
        except OAuthMissingError:
            return False

    if getattr(auth, "value", auth) == AuthMode.NONE.value:
        return True

    env_name = getattr(provider, "api_key_env", "")
    if provider_environment is not None and env_name in provider_environment:
        return bool(provider_environment[env_name])

    from .oneshot import provider_credential_ready

    return provider_credential_ready(provider, AuthStore())


def validate_provider_credential(value: object) -> None:
    """Reject a credential that is unsafe to use as an unrestricted redaction needle."""
    if not isinstance(value, str):
        raise TypeError("provider credential must be a string")
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError("provider credential is not valid UTF-8") from exc
    if len(encoded) < MIN_API_KEY_BYTES:
        raise ValueError("provider credential is too short")


def fanout_provider_names(spec: Mapping[str, Any]) -> frozenset[str]:
    """Provider names a task references through fanout_config or assignment."""
    fanout_config = spec.get("fanout_config")
    providers = fanout_config.get("providers") if isinstance(fanout_config, dict) else None
    names = _provider_entry_names(providers) if isinstance(providers, list | tuple) else set()
    assigned = spec.get("assigned_provider")
    if isinstance(assigned, str):
        names.add(assigned)
    return frozenset(names)


def provider_config_path(source: Mapping[str, str], spec: Mapping[str, Any] | None = None) -> str:
    """Resolve the absolute provider-config path a provider-mode worker loads."""
    if spec is not None:
        configured = spec.get("provider_config_path")
        if isinstance(configured, str) and configured:
            return str(Path(configured).expanduser().resolve())
    configured = source.get("CAMBIUM_PROVIDERS")
    path = Path(configured).expanduser() if configured else DEFAULT_PROVIDER_PATH
    return str(path.resolve())


def codex_oauth_provider_names(
    spec: Mapping[str, Any], source: Mapping[str, str]
) -> frozenset[str]:
    """The authorized codex_chatgpt providers that need an OAuth token injected."""
    try:
        providers = load_providers(provider_config_path(source, spec))
    except (OSError, ValueError):
        return frozenset()
    codex = frozenset(
        provider.name for provider in providers if provider.auth is AuthMode.CODEX_CHATGPT
    )
    authorized_raw = spec.get("authorized_providers")
    authorized_explicit = spec.get("authorized_providers_explicit", bool(authorized_raw))
    if isinstance(authorized_raw, list | tuple):
        authorized = frozenset(name for name in authorized_raw if isinstance(name, str) and name)
        if authorized_explicit or authorized:
            return codex & authorized
    referenced = fanout_provider_names(spec)
    if referenced:
        return codex & referenced
    fanout_config = spec.get("fanout_config")
    if isinstance(fanout_config, dict) and fanout_config:
        model = fanout_config.get("model")
        if isinstance(model, str) and model:
            return frozenset(
                provider.name
                for provider in providers
                if provider.auth is AuthMode.CODEX_CHATGPT and provider.model == model
            )
        return codex
    return frozenset()


def oauth_document_is_usable(doc: Any, *, now: float | None = None) -> bool:
    """Local freshness gate: unexpired, or refreshable via a stored refresh token."""
    if doc.expires_at - (time.time() if now is None else now) > DEFAULT_REFRESH_MARGIN_S:
        return True
    return bool(doc.refresh_token)


def require_oauth_document(provider: str, oauth_store: OAuthStore | None) -> None:
    """Fail-closed preflight for one codex_chatgpt provider: LOCAL store read only."""
    store = OAuthStore() if oauth_store is None else oauth_store
    try:
        doc = store.validate(provider)
    except OAuthMissingError:
        raise ValueError(
            f"task references codex_chatgpt provider {provider!r} but no oauth "
            "session is stored for it; run `cambium auth oauth --import-codex-cli` "
            "or `cambium auth oauth <provider> --client-id ID`"
        ) from None
    except OAuthError as exc:
        raise ValueError(
            f"task references codex_chatgpt provider {provider!r} but the oauth "
            f"store is invalid: {exc}"
        ) from None
    if not oauth_document_is_usable(doc):
        raise ValueError(
            f"task references codex_chatgpt provider {provider!r} whose stored "
            "oauth session is expired and has no usable refresh token"
        )
    if TokenManager(store=store, provider=provider, client_id=None).disabled(provider):
        raise ValueError(
            f"task references codex_chatgpt provider {provider!r} whose oauth "
            "session is disabled (refresh was rejected); re-login is required"
        )


def merged_provider_env(provider_environment: Mapping[str, str] | None) -> Mapping[str, str]:
    """Overlay explicit provider overrides onto ``os.environ`` without mutating it."""
    if provider_environment is None:
        return os.environ
    return {**os.environ, **provider_environment}


def validate_provider_environment(
    specs: Sequence[Mapping[str, Any]],
    provider_environment: Mapping[str, str] | None,
    *,
    oauth_store: OAuthStore | None = None,
) -> None:
    """Validate every non-missing value a declared provider key can forward."""
    merged_env = merged_provider_env(provider_environment)
    for spec in specs:
        for key in provider_env_keys(spec):
            value = provider_environment_value(key, provider_environment)
            if value is not None:
                validate_provider_credential(value)
        for provider in sorted(codex_oauth_provider_names(spec, merged_env)):
            require_oauth_document(provider, oauth_store)


def oauth_worker_environment(
    spec: Mapping[str, Any],
    source: Mapping[str, str],
    oauth_store: OAuthStore | None,
) -> tuple[dict[str, str], list[str]]:
    """Ensure-fresh at spawn for referenced codex providers."""
    providers = codex_oauth_provider_names(spec, source)
    if not providers:
        return {}, []
    store = OAuthStore() if oauth_store is None else oauth_store
    client_id = source.get("CAMBIUM_CODEX_CLIENT_ID") or None
    additions: dict[str, str] = {}
    access_values: list[str] = []
    for provider in sorted(providers):
        manager = TokenManager(store=store, provider=provider, client_id=client_id)
        try:
            access_token, account_id = manager.ensure_fresh()
        except OAuthError as exc:
            raise ValueError(
                f"task references codex_chatgpt provider {provider!r} but its "
                f"oauth session could not be ensured fresh: {exc}"
            ) from None
        additions[f"CAMBIUM_OAUTH_ACCESS_{oauth_env_suffix(provider)}"] = access_token
        access_values.append(access_token)
        if account_id:
            additions[f"CAMBIUM_OAUTH_ACCOUNT_{oauth_env_suffix(provider)}"] = account_id
    return additions, access_values


def strip_sensitive_env(
    env: dict[str, str],
    *,
    allowed_keys: Any = None,
    worktree: Path | None = None,
    overrides: dict[str, str] | None = None,
) -> dict[str, str]:
    """Build the strict child environment used by every supervisor spawn."""
    scrubbed = scrub_environment(env)
    for name in allowed_keys or ():
        if name in env:
            scrubbed[name] = env[name]
    return build_subprocess_env(
        scrubbed,
        allowed_keys=allowed_keys,
        worktree=worktree,
        overrides=overrides,
    )


def worker_environment(
    spec: Mapping[str, Any],
    generation: int,
    *,
    session_dir: Path | None = None,
    provider_environment: Mapping[str, str] | None = None,
    oauth_store: OAuthStore | None = None,
) -> dict[str, str]:
    """Build a strict worker env with authorized provider credentials."""
    validate_provider_environment([spec], provider_environment, oauth_store=oauth_store)
    source = dict(os.environ)
    allowed_provider_keys = set(provider_env_keys(spec))
    if provider_environment is not None:
        for name in ("CAMBIUM_PROVIDERS", "CAMBIUM_CODEX_CLIENT_ID"):
            value = provider_environment.get(name)
            if value is not None:
                source[name] = value
        for name in allowed_provider_keys:
            value = provider_environment.get(name)
            if value is not None:
                source[name] = value
    oauth_environment, _oauth_access_values = oauth_worker_environment(spec, source, oauth_store)
    source.update(oauth_environment)
    allowed_provider_keys.update(oauth_environment)
    overrides = {
        "CAMBIUM_TASK_ID": spec["task_id"],
        "CAMBIUM_GENERATION": str(generation),
    }
    if session_dir is not None:
        overrides["CAMBIUM_SESSION_ID"] = str(session_dir.resolve())
    worktree = Path(spec["worktree_path"]).resolve() if "worktree_path" in spec else None
    env = strip_sensitive_env(
        source,
        allowed_keys=allowed_provider_keys | {"CAMBIUM_LSP_COMMAND", "CAMBIUM_QUOTA_DB"},
        worktree=worktree,
        overrides=overrides,
    )
    pythonpath = env.get("PYTHONPATH", "")
    safe_entries = [
        entry
        for entry in pythonpath.split(os.pathsep)
        if entry and entry != "." and Path(entry).is_absolute()
    ]
    package_root = str(Path(__file__).resolve().parents[1])
    if package_root not in safe_entries:
        safe_entries.insert(0, package_root)
    env["PYTHONPATH"] = os.pathsep.join(safe_entries)
    if spec.get("fanout_config") is not None:
        env["CAMBIUM_PROVIDERS"] = provider_config_path(source, spec)
    return env


# ---------------------------------------------------------------------------
# Slice adapters, plan persistence, and task validation
# ---------------------------------------------------------------------------


def slice_to_plan_task(spec: dict[str, Any]) -> dict[str, Any]:
    """Map a slice-shaped task spec to a canonical one-task plan entry."""
    plan_task = dict(spec)
    if "scratch_repo" in plan_task:
        plan_task["repo"] = str(Path(plan_task.pop("scratch_repo")).resolve())
    if "wall_budget_s" in plan_task:
        plan_task["max_wall_s"] = plan_task.pop("wall_budget_s")
    if "spec" in plan_task:
        plan_task["task"] = plan_task.pop("spec")
    task = plan_task.get("task")
    if not isinstance(task, str) or not task.strip():
        raise ValueError("run_session requires a non-empty task")
    plan_task.setdefault("max_restarts", 0)
    return plan_task


def reject_reused_session(session_dir: str | Path) -> None:
    """Reject a session leaf that already contains run artifacts."""
    path = Path(session_dir).resolve()
    artifacts = (
        path / "plan.json",
        path / ".cambium" / "events.db",
        path / ".cambium" / "result.json",
    )
    if any(artifact.exists() for artifact in artifacts):
        raise ValueError(f"one-shot session directory has already been used: {path}")


def write_plan(session_dir: Path, plan: dict[str, Any]) -> Path:
    """Persist the accepted plan once as ``<session_dir>/plan.json``."""
    target = Path(session_dir) / "plan.json"
    content = (
        json.dumps(
            plan,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        )
        + "\n"
    )
    if target.exists():
        existing_bytes = target.read_bytes()
        if existing_bytes == content.encode("utf-8"):
            return target
        try:
            existing_plan = json.loads(existing_bytes)
            existing_specs = [
                validate_plan_task(session_dir, task) for task in plan_tasks(existing_plan)
            ]
        except (TypeError, ValueError):
            existing_specs = []
        if plan == {"tasks": existing_specs}:
            return target
        raise ValueError("session plan.json does not match the submitted plan")
    fd, temporary_name = tempfile.mkstemp(
        prefix=f".{target.name}.", suffix=".tmp", dir=Path(session_dir)
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.chmod(temporary, 0o600)
        os.link(temporary, target)
        temporary.unlink()
        directory_fd = os.open(Path(session_dir), os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        temporary.unlink(missing_ok=True)
    return target


def plan_tasks(plan: dict[str, Any] | list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Extract the task list from a plan dict or raw task sequence."""
    if isinstance(plan, dict):
        tasks = plan.get("tasks")
        if not isinstance(tasks, list):
            raise ValueError("plan dict must contain a 'tasks' list")
        return list(tasks)
    if isinstance(plan, list | tuple):
        return list(plan)
    raise ValueError("plan must be a dict with 'tasks' or a list of task specs")


def task_requirements(spec: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize task and fanout requirement declarations into one contract."""
    merged: dict[str, Any] = {}
    fanout_config = spec.get("fanout_config")
    if isinstance(fanout_config, dict):
        section = fanout_config
        for nested_key in ("diffundo", "router"):
            nested = fanout_config.get(nested_key)
            if isinstance(nested, dict):
                section = nested
                break
        nested_requirements = fanout_config.get("requirements")
        if nested_requirements is None:
            nested_requirements = section.get("requirements")
        if nested_requirements is not None:
            merged.update(validate_requirements(nested_requirements))
        for key in _ROUTING_REQUIREMENT_KEYS:
            value = fanout_config.get(key)
            if value is None:
                value = section.get(key)
            if value is not None:
                merged[key] = value
    raw_requirements = spec.get("requirements")
    if raw_requirements is not None:
        merged.update(validate_requirements(raw_requirements))
    return validate_requirements(merged)


def _validate_task_identity_and_paths(session_root: Path, spec: dict[str, Any]) -> str:
    task_id = spec.get("task_id")
    if not isinstance(task_id, str) or not task_id:
        raise ValueError("plan task requires 'task_id'")
    task_text = spec.get("task")
    if not isinstance(task_text, str) or not task_text.strip():
        raise ValueError(f"task {task_id} requires a non-empty 'task'")
    for required in ("repo", "worktree_path", "branch"):
        if required not in spec:
            raise ValueError(f"task {task_id} requires '{required}'")
    if not isinstance(spec["branch"], str) or not spec["branch"]:
        raise ValueError(f"task {task_id} branch must be a non-empty name")
    worktree = Path(spec["worktree_path"]).resolve()
    if not worktree.is_relative_to(session_root):
        raise ValueError(f"worktree_path {worktree} is outside the session dir {session_root}")
    spec["repo"] = str(Path(spec["repo"]).resolve())
    spec["worktree_path"] = str(worktree)
    if Path(spec["repo"]).resolve() == worktree:
        raise ValueError(f"task {task_id}: worktree_path must not be the repo itself ({worktree})")
    return task_id


def _validate_task_provider_fields(
    task_id: str, spec: dict[str, Any], raw_task: dict[str, Any]
) -> None:
    for key in ("provider_env_keys", "authorized_providers"):
        names = spec.get(key, ())
        if not isinstance(names, list | tuple) or (
            key == "authorized_providers"
            and not all(isinstance(name, str) and name for name in names)
        ):
            raise ValueError(f"task {task_id} {key} must be a list of names")
        spec[key] = list(names)
    spec["authorized_providers_explicit"] = bool(
        spec.get("authorized_providers_explicit", "authorized_providers" in raw_task)
    )

    model_candidates = spec.get("model_candidates")
    if model_candidates is not None:
        if (
            not isinstance(model_candidates, list | tuple)
            or not model_candidates
            or not all(isinstance(model, str) and bool(model.strip()) for model in model_candidates)
        ):
            raise ValueError(
                f"task {task_id} model_candidates must be a non-empty list of model ids"
            )
        spec["model_candidates"] = list(model_candidates)


def _validate_task_runtime_flags(task_id: str, spec: dict[str, Any]) -> None:
    spec.setdefault("base_commit", None)
    spec["_lane_reserved"] = False
    spec.setdefault("write_marker", True)
    for key in ("write_marker", "resolver_child_enabled", "_provider_pinned"):
        if key in spec and type(spec[key]) is not bool:
            raise ValueError(f"task {task_id} {key} must be a boolean")
    spec.setdefault("_provider_pinned", False)
    if spec["_provider_pinned"] and not isinstance(spec.get("assigned_provider"), str):
        raise ValueError(f"task {task_id} provider pin requires assigned_provider")
    for key in ("resolver_max_attempts", "resolver_attempts"):
        if key in spec and (type(spec[key]) is not int or spec[key] < 0):
            raise ValueError(f"task {task_id} {key} must be a non-negative int")


def validate_plan_task(session_dir: Path, task: dict[str, Any]) -> dict[str, Any]:
    """Path safety and required-field checks for one plan task."""
    session_root = Path(session_dir).resolve()
    if not isinstance(task, dict):
        raise ValueError("plan task must be an object")
    spec = dict(task)
    task_id = _validate_task_identity_and_paths(session_root, spec)
    _validate_task_provider_fields(task_id, spec, task)
    try:
        requirements = task_requirements(spec)
    except ValueError as exc:
        raise ValueError(f"task {task_id}: {exc}") from exc
    if requirements:
        spec["requirements"] = requirements
    else:
        spec.pop("requirements", None)
    _validate_task_runtime_flags(task_id, spec)
    return spec


def reject_duplicate_task_ids(tasks: Sequence[Mapping[str, Any]]) -> None:
    """Reject duplicate IDs before validation can create session side effects."""
    seen: set[str] = set()
    namespaces: dict[str, str] = {}
    for index, task in enumerate(tasks):
        if not isinstance(task, dict):
            continue
        task_id = task.get("task_id")
        if isinstance(task_id, str) and task_id in seen:
            raise DuplicateTaskIDError(f"duplicate task_id {task_id!r} at tasks[{index}]")
        if isinstance(task_id, str):
            namespace = safe_task_id(task_id)
            previous = namespaces.get(namespace)
            if previous is not None:
                raise DuplicateTaskIDError(
                    f"checkpoint namespace collision for tasks {previous!r} and {task_id!r}"
                )
            namespaces[namespace] = task_id
            seen.add(task_id)


def reject_duplicate_task_ownership(specs: Sequence[Mapping[str, Any]]) -> None:
    """Reject worktree and branch aliases before any task can reset a tree."""
    reject_duplicate_task_ids(specs)
    worktrees: dict[Path, str] = {}
    branches: dict[tuple[Path, str], str] = {}
    for spec in specs:
        task_id = str(spec.get("task_id", "<unknown>"))
        worktree = Path(spec["worktree_path"]).resolve()
        previous = worktrees.get(worktree)
        if previous is not None:
            raise ValueError(
                f"duplicate worktree_path {str(worktree)!r} for tasks {previous!r} and {task_id!r}"
            )
        worktrees[worktree] = task_id
        repo = Path(spec["repo"]).resolve()
        branch = spec["branch"]
        branch_key = (repo, branch)
        previous = branches.get(branch_key)
        if previous is not None:
            raise ValueError(
                f"duplicate branch {branch!r} in repository {str(repo)!r} for "
                f"tasks {previous!r} and {task_id!r}"
            )
        branches[branch_key] = task_id


def validate_task_repositories(specs: Sequence[Mapping[str, Any]]) -> None:
    """Verify plan repositories without changing their files or Git metadata."""
    for spec in specs:
        task_id = spec["task_id"]
        repo = Path(spec["repo"])
        if not repo.is_dir():
            raise ValueError(f"task {task_id} repo is not a directory")
        probe = subprocess.run(
            ["git", "-C", str(repo), "rev-parse", "--verify", "HEAD^{commit}"],
            capture_output=True,
            text=True,
            env=strip_sensitive_env(scrub_environment(), worktree=repo),
        )
        if probe.returncode != 0:
            raise ValueError(f"task {task_id} repo must contain a git commit")


# ---------------------------------------------------------------------------
# Provider lane routing and model-candidate assignment
# ---------------------------------------------------------------------------


def ensure_lanes(lanes: dict[str, LaneState], providers: Sequence[Any]) -> None:
    """Use configured rate and concurrent capacity as separate resources."""
    for provider in providers:
        if provider.name not in lanes:
            lanes[provider.name] = LaneState.from_provider(provider)


def _authorized_provider_names(
    spec: Mapping[str, Any], providers: Sequence[Any]
) -> frozenset[str] | None:
    authorized_raw = spec.get("authorized_providers")
    authorized_explicit = spec.get("authorized_providers_explicit", "authorized_providers" in spec)
    if isinstance(authorized_raw, list | tuple) and (authorized_explicit or authorized_raw):
        return frozenset(name for name in authorized_raw if isinstance(name, str) and name)
    authorized_keys = provider_env_keys(spec)
    if authorized_keys:
        return frozenset(
            provider.name for provider in providers if provider.api_key_env in authorized_keys
        )
    return None


def _record_infeasible_providers(
    spec: dict[str, Any], infeasible: Sequence[tuple[str, str]]
) -> None:
    if not infeasible:
        return
    recorded = spec.setdefault("_provider_infeasible", [])
    if not isinstance(recorded, list):
        recorded = spec["_provider_infeasible"] = []
    known = {
        item[0]
        for item in recorded
        if isinstance(item, tuple) and len(item) == 2 and isinstance(item[0], str)
    }
    for provider_name, reason in infeasible:
        if provider_name not in known:
            recorded.append((provider_name, reason))
            known.add(provider_name)


def _filter_feasible_providers(
    spec: dict[str, Any],
    providers: Sequence[Any],
    authorized: frozenset[str] | None,
    provider_environment: Mapping[str, str] | None,
    oauth_store: OAuthStore | None,
) -> tuple[list[Any], frozenset[str] | None]:
    if authorized is None:
        return list(providers), None
    feasible: list[Any] = []
    infeasible: list[tuple[str, str]] = []
    for provider in providers:
        if provider.name not in authorized or not getattr(provider, "enabled", True):
            continue
        if not provider_credential_ready_at_admission(provider, provider_environment, oauth_store):
            infeasible.append((provider.name, "credential unavailable"))
            continue
        feasible.append(provider)
    _record_infeasible_providers(spec, infeasible)
    if not feasible:
        raise NoCredentialFeasibleProvidersError()
    spec["authorized_providers"] = [provider.name for provider in feasible]
    return feasible, frozenset(provider.name for provider in feasible)


def probe_unpinned_oauth_pool(
    spec: dict[str, Any],
    *,
    provider_environment: Mapping[str, str] | None = None,
    oauth_store: OAuthStore | None = None,
    timeout_s: float | None = None,
) -> tuple[str, ...]:
    """Evict unpinned pool Codex OAuth providers whose refresh fails when a backup exists."""
    if spec.get("_provider_pinned"):
        return ()
    authorized_raw = spec.get("authorized_providers")
    candidates_raw = spec.get("model_candidates")
    if (
        not isinstance(authorized_raw, list)
        or len(authorized_raw) <= 1
        or not isinstance(candidates_raw, list)
        or not candidates_raw
    ):
        return ()
    source = merged_provider_env(provider_environment)
    codex_names = sorted(codex_oauth_provider_names(spec, source))
    if not codex_names:
        return ()
    try:
        providers = load_providers(provider_config_path(source, spec))
    except (OSError, ValueError):
        return ()
    authorized_set = set(authorized_raw)
    candidate_set = set(candidates_raw)
    has_non_oauth_backup = any(
        getattr(provider, "enabled", True)
        and provider.auth is not AuthMode.CODEX_CHATGPT
        and provider.name in authorized_set
        and provider.model in candidate_set
        and provider_credential_ready_at_admission(provider, provider_environment, oauth_store)
        for provider in providers
    )
    if not has_non_oauth_backup:
        return ()
    store = OAuthStore() if oauth_store is None else oauth_store
    client_id = source.get("CAMBIUM_CODEX_CLIENT_ID") or None
    refresh_timeout = (
        max(1.0, min(DEFAULT_HTTP_TIMEOUT_S, timeout_s))
        if timeout_s is not None
        else DEFAULT_HTTP_TIMEOUT_S
    )
    lock_timeout = (
        max(2.0, min(DEFAULT_LOCK_TIMEOUT_S, max(2.0, timeout_s)))
        if timeout_s is not None
        else DEFAULT_LOCK_TIMEOUT_S
    )
    evicted: list[str] = []
    for provider_name in codex_names:
        manager = TokenManager(
            store=store,
            provider=provider_name,
            client_id=client_id,
            refresh_timeout_s=refresh_timeout,
            lock_timeout_s=lock_timeout,
        )
        try:
            manager.ensure_fresh()
        except OAuthError as exc:
            _record_infeasible_providers(spec, [(provider_name, f"oauth refresh failed: {exc}")])
            evicted.append(provider_name)
    if evicted:
        evicted_set = set(evicted)
        spec["authorized_providers"] = [
            name for name in authorized_raw if isinstance(name, str) and name not in evicted_set
        ]
        spec["authorized_providers_explicit"] = True
    return tuple(evicted)


def _capability_routing_request(requirements: Any) -> RoutingRequest:
    return RoutingRequest.from_requirements(
        requirements,
        model="",
        allow_model_substitution=True,
    )


def _matching_capability_providers(
    providers: Sequence[Any],
    candidates: Sequence[str],
    pinned_tier: str | None,
    requirements: Any,
) -> list[Any]:
    request = _capability_routing_request(requirements)
    return [
        provider
        for provider in providers
        if provider.model in candidates
        and (pinned_tier is None or provider.tier.value == pinned_tier)
        and provider_satisfies_request(provider, request)
    ]


def _earliest_lane_reset(
    providers: Sequence[Any],
    candidates: Sequence[str],
    debt: Mapping[str, Any],
    lanes: Mapping[str, LaneState],
    quota_windows: Sequence[Any],
) -> float | None:
    timestamp = time.time()
    resets: list[float] = []
    for provider in providers:
        if provider.model not in candidates:
            continue
        current = debt.get(provider.name)
        retry_at = getattr(current, "retry_at", None)
        _pressure, blocked, _reset = quota_status(provider.name, quota_windows, now=timestamp)
        ready = max(retry_at or 0.0, blocked or 0.0)
        lane = lanes[provider.name]
        if lane.request_slots is not None and lane.request_slots < 1:
            slot_reset = lane.next_request_slot_at(timestamp)
            if slot_reset is None:
                # Explicit slots without a positive rate never refill: no lane reset exists.
                continue
            ready = max(ready, slot_reset)
        if ready > timestamp:
            resets.append(ready)
    return min(resets) if resets else None


def _record_alternative_lane_evidence(
    spec: dict[str, Any],
    *,
    assigned_provider: str,
    providers: Sequence[Any],
    candidates: Sequence[str],
    debt: Mapping[str, Any],
    lanes: Mapping[str, LaneState],
    requirements: Any,
    authorized: frozenset[str] | None,
    pinned_tier: str | None,
    quota_windows: Sequence[Any],
) -> None:
    alternate_matches = [
        provider
        for provider in _eligible_providers(
            _matching_capability_providers(providers, candidates, pinned_tier, requirements),
            debt,
        )
        if provider.name != assigned_provider
    ]
    if not alternate_matches:
        spec["_alternative_lane_available"] = False
        return
    alternate = resolve_assignment(
        alternate_matches,
        candidates,
        debt,
        copy.deepcopy(lanes),
        requirements=requirements if requirements else None,
        authorized=authorized,
        pinned_tier=pinned_tier,
        quota_windows=quota_windows,
    )
    if alternate is None:
        spec.pop("_alternative_lane_available", None)
    else:
        spec["_alternative_lane_available"] = True


def _eligible_providers(providers: Sequence[Any], debt: Mapping[str, Any] | None) -> list[Any]:
    return [provider for provider in providers if provider_exclusion_reason(provider, debt) is None]


def _derive_spread_candidates(
    providers: Sequence[Any],
    pinned_tier: str | None,
    fallback_model: Any,
    debt: Mapping[str, Any] | None = None,
) -> tuple[list[str], str | None]:
    """Derive model candidates from feasible providers for spread without explicit candidates."""
    eligible = _eligible_providers(providers, debt)
    models = [
        provider.model
        for provider in eligible
        if isinstance(getattr(provider, "model", None), str)
        and provider.model
        and (pinned_tier is None or provider.tier.value == pinned_tier)
    ]
    resolved_tier = pinned_tier
    if not models and pinned_tier is not None:
        models = [
            provider.model
            for provider in eligible
            if isinstance(getattr(provider, "model", None), str) and provider.model
        ]
        resolved_tier = None
    deduped = list(dict.fromkeys(models))
    if not deduped and isinstance(fallback_model, str) and fallback_model:
        return [fallback_model], resolved_tier
    return deduped, resolved_tier


def _is_spread_derived_candidate_spec(
    spec: Mapping[str, Any], fanout_config: Any, candidates: Any
) -> bool:
    return (
        isinstance(fanout_config, dict)
        and not spec.get("_provider_pinned")
        and (bool(spec.get("spread_from_provider")) or spec.get("placement") == "spread")
        and not (isinstance(candidates, list) and candidates)
        and (not bool(fanout_config.get("model")) or bool(spec.get("_spread_fallback_model")))
    )


def resolve_model_candidates(
    spec: dict[str, Any],
    debt: Mapping[str, Any],
    lanes: dict[str, LaneState],
    *,
    provider_environment: Mapping[str, str] | None = None,
    oauth_store: OAuthStore | None = None,
) -> bool:
    """Resolve a task's (provider, model) when it declares ``model_candidates``
    and its fanout_config carries no pinned model.
    """
    fanout_config = spec.get("fanout_config")
    candidates = spec.get("model_candidates")
    spread_derived = _is_spread_derived_candidate_spec(spec, fanout_config, candidates)
    if not spread_derived and (
        not isinstance(fanout_config, dict)
        or bool(fanout_config.get("model"))
        or not isinstance(candidates, list)
        or not candidates
    ):
        return False
    assert isinstance(fanout_config, dict)
    raw_providers = load_providers(
        provider_config_path(merged_provider_env(provider_environment), spec)
    )
    authorized = _authorized_provider_names(spec, raw_providers)
    providers, authorized = _filter_feasible_providers(
        spec, raw_providers, authorized, provider_environment, oauth_store
    )
    raw_pinned_tier = fanout_config.get("tier")
    pinned_tier = raw_pinned_tier if isinstance(raw_pinned_tier, str) and raw_pinned_tier else None
    if spread_derived:
        candidates, pinned_tier = _derive_spread_candidates(
            providers, pinned_tier, fanout_config.get("model"), debt=debt
        )
        if not candidates:
            return False
    assert isinstance(candidates, list)
    ensure_lanes(lanes, providers)
    try:
        quota_windows = read_quota_snapshots()
    except QuotaLedgerError:
        quota_windows = ()
    requirements = spec.get("requirements")

    def resolve_from(pool: list[Any]) -> Any:
        try:
            return resolve_assignment(
                pool,
                candidates,
                debt,
                lanes,
                requirements=requirements if requirements else None,
                authorized=authorized,
                pinned_tier=pinned_tier,
                quota_windows=quota_windows,
            )
        except LaneCapacityExhausted:
            raise
        except ValueError as exc:
            raise ValueError(
                f"task {spec.get('task_id')}: provider assignment failed: {exc}"
            ) from exc

    spread_from = spec.get("spread_from_provider")
    if isinstance(spread_from, str) and spread_from:
        matching = _eligible_providers(
            _matching_capability_providers(providers, candidates, pinned_tier, requirements),
            debt,
        )
        other = [p for p in matching if p.name != spread_from]
        idle_other = [p for p in other if lanes[p.name].in_flight == 0]
        idle = [p for p in matching if lanes[p.name].in_flight == 0]
        assignment = None
        for pool in (idle_other, idle, other, providers):
            if pool:
                assignment = resolve_from(pool)
            if assignment is not None:
                break
    else:
        assignment = resolve_from(providers)

    if assignment is None:
        raise LaneCapacityExhausted(
            "waiting for an eligible provider lane or quota reset",
            retry_at=_earliest_lane_reset(providers, candidates, debt, lanes, quota_windows),
        )

    _record_alternative_lane_evidence(
        spec,
        assigned_provider=assignment.provider,
        providers=providers,
        candidates=candidates,
        debt=debt,
        lanes=lanes,
        requirements=requirements,
        authorized=authorized,
        pinned_tier=pinned_tier,
        quota_windows=quota_windows,
    )
    spec["fanout_config"] = {
        **fanout_config,
        "model": assignment.model,
        "tier": assignment.tier,
    }
    spec["assigned_provider"] = assignment.provider
    spec.pop("_spread_fallback_model", None)
    return True


def preassign_lanes(
    specs: Sequence[dict[str, Any]],
    debt: Mapping[str, ProviderDebt] | None,
    lanes: dict[str, LaneState],
    *,
    provider_environment: Mapping[str, str] | None = None,
    oauth_store: OAuthStore | None = None,
) -> None:
    """Batch-aware (provider, model) pre-assignment for a plan wave (H1)."""
    batch_debt = {name: replace(entry) for name, entry in (debt or {}).items()}
    for spec in specs:
        try:
            assigned = resolve_model_candidates(
                spec,
                batch_debt,
                lanes,
                provider_environment=provider_environment,
                oauth_store=oauth_store,
            )
        except (LaneCapacityExhausted, NoCredentialFeasibleProvidersError):
            continue
        if not assigned:
            continue
        provider_name = spec["assigned_provider"]
        lanes[provider_name].in_flight += 1
        spec["_lane_reserved"] = True
        entry = batch_debt.get(provider_name)
        if entry is None:
            entry = batch_debt[provider_name] = ProviderDebt()
        entry.requests += 1


def release_lane(lanes: dict[str, LaneState], spec: Mapping[str, Any]) -> None:
    """Release a task's lane reservation (H1)."""
    if not spec.get("_lane_reserved", False):
        return
    assigned = spec.get("assigned_provider")
    if isinstance(assigned, str):
        lane = lanes.get(assigned)
        if lane is not None and lane.in_flight > 0:
            lane.in_flight -= 1
    if isinstance(spec, dict):
        spec["_lane_reserved"] = False


# ---------------------------------------------------------------------------
# Child policy, fork cache compatibility, and child spec construction
# ---------------------------------------------------------------------------


def declared_child_policy(child_spec_data: Mapping[str, Any]) -> tuple[str, str] | None:
    """Return the child's declared (context_mode, placement), or None."""
    mode = child_spec_data.get("context_mode")
    placement = child_spec_data.get("placement")
    if mode is None and placement is None:
        return None
    if not isinstance(mode, str) or not isinstance(placement, str):
        return None
    if mode not in {"trunk", "semantic", "fresh"}:
        return None
    if placement not in {"inherit", "spread"}:
        return None
    return mode, placement


def _configured_child_provider(
    child_spec_data: Mapping[str, Any], fanout: Mapping[str, Any]
) -> str | None:
    configured = child_spec_data.get("assigned_provider")
    if isinstance(configured, str):
        return configured
    for key in ("provider", "primary_provider"):
        if isinstance(fanout.get(key), str):
            return fanout[key]
    providers = fanout.get("providers")
    if isinstance(providers, list | tuple):
        names = [
            entry.get("name")
            for entry in providers
            if isinstance(entry, dict) and isinstance(entry.get("name"), str)
        ]
        if len(names) == 1:
            return names[0]
    return None


def _compare_provider_boundaries(
    active_boundary: Mapping[str, Any], checkpoint_boundary: Mapping[str, Any]
) -> str | None:
    for field_name, expected in checkpoint_boundary.items():
        actual = active_boundary[field_name]
        if field_name in {"provider_env_keys", "authorized_providers"}:
            expected = None if expected is None else sorted(expected)
            actual = None if actual is None else sorted(actual)
        if actual != expected:
            return f"provider boundary mismatch for {field_name}"
    return None


def fork_cache_compatible_supervisor(
    child_spec_data: dict[str, Any],
    epoch: Mapping[str, Any],
    authorized_providers: frozenset[str],
    *,
    provider_environment: Mapping[str, str] | None = None,
) -> tuple[bool, str | None]:
    """Compare the active provider boundary before pinning an exact child."""
    compatible, reason = fork_cache_compatible(child_spec_data, epoch, authorized_providers)
    if not compatible:
        return False, reason
    cache_key = epoch.get("cache_key")
    if not isinstance(cache_key, dict):
        return False, "epoch has no cache_key"
    provider = cache_key.get("provider")
    if not isinstance(provider, str):
        return False, "epoch provider is invalid"

    fanout = child_spec_data.get("fanout_config")
    fanout = fanout if isinstance(fanout, dict) else {}
    configured_provider = _configured_child_provider(child_spec_data, fanout)
    if isinstance(configured_provider, str) and configured_provider != provider:
        return False, "child provider differs from the epoch provider"

    configured_providers = fanout.get("providers")
    if isinstance(configured_providers, list | tuple):
        provider_names = {
            entry.get("name")
            for entry in configured_providers
            if isinstance(entry, dict) and isinstance(entry.get("name"), str)
        }
        if provider not in provider_names:
            return False, "epoch provider is not an active child candidate"

    config_path = provider_config_path(merged_provider_env(provider_environment), child_spec_data)
    try:
        configured = next(
            item for item in load_providers(Path(config_path)) if item.name == provider
        )
    except (OSError, StopIteration, TypeError, ValueError):
        return False, "provider configuration is unavailable"
    if not configured.enabled:
        return False, "epoch provider is disabled"

    try:
        configured = apply_fanout_reasoning_effort(
            [configured], child_spec_data.get("fanout_config")
        )[0]
        active_boundary = provider_boundary(
            SimpleNamespace(
                provider_env_keys=tuple(sorted(provider_env_keys(child_spec_data))),
                authorized_providers=tuple(child_spec_data.get("authorized_providers", ())),
                authorized_providers_explicit=bool(
                    child_spec_data.get("authorized_providers_explicit")
                ),
            ),
            configured,
            provider_config_path=Path(config_path),
        )
        boundary = cache_key.get("provider_boundary")
        if not isinstance(boundary, Mapping):
            raise TypeError("checkpoint provider boundary is missing")
        checkpoint_boundary = validate_provider_boundary(dict(boundary))
    except (AttributeError, TypeError, ValueError):
        return False, "provider boundary is unavailable"

    mismatch = _compare_provider_boundaries(active_boundary, checkpoint_boundary)
    return (False, mismatch) if mismatch is not None else (True, None)


_INHERITED_CHILD_SPEC_FIELDS = (
    "base_commit",
    "worker",
    "max_turns",
    "max_wall_s",
    "max_tokens",
    "max_restarts",
    "write_marker",
    "model_candidates",
    "requirements",
    "fanout_config",
    "_provider_pinned",
)


def _inherit_parent_fields(
    child_data: dict[str, Any], parent_spec: Mapping[str, Any], raw: Mapping[str, Any]
) -> None:
    for field_name in _INHERITED_CHILD_SPEC_FIELDS:
        if field_name == "fanout_config" and (
            raw.get("worker", parent_spec.get("worker")) != parent_spec.get("worker")
        ):
            continue
        if field_name in parent_spec and field_name not in child_data:
            child_data[field_name] = copy.deepcopy(parent_spec[field_name])
    fanout = child_data.get("fanout_config")
    explicit = raw.get("fanout_config", {})
    if (
        isinstance(fanout, dict)
        and child_data.get("context_mode") != "trunk"
        and not (isinstance(explicit, dict) and "strict_pin" in explicit)
    ):
        fanout.pop("strict_pin", None)
    if child_data.get("placement") == "spread" and not child_data.get("_provider_pinned"):
        if isinstance(fanout, dict) and isinstance(explicit, dict):
            has_candidates = isinstance(child_data.get("model_candidates"), list | tuple) and bool(
                child_data.get("model_candidates")
            )
            fields_to_strip = (
                ("model", "tier", "provider", "assigned_provider")
                if has_candidates
                else ("provider", "assigned_provider")
            )
            for field_name in fields_to_strip:
                if field_name not in explicit:
                    fanout.pop(field_name, None)
            if not has_candidates and "model" not in explicit and "model" in fanout:
                child_data["_spread_fallback_model"] = True


def _narrow_child_env_keys(child_data: dict[str, Any], parent_spec: Mapping[str, Any]) -> set[str]:
    parent_keys = set(parent_spec.get("provider_env_keys") or ())
    raw_keys = child_data.get("provider_env_keys")
    if raw_keys is None:
        child_keys = parent_keys
    elif isinstance(raw_keys, list | tuple):
        child_keys = set(raw_keys)
    else:
        raise ValueError("child provider_env_keys must be a list of names")
    if not all(isinstance(key, str) for key in child_keys):
        raise ValueError("child provider_env_keys must contain only names")
    if not child_keys.issubset(parent_keys):
        raise ValueError("child provider_env_keys would widen parent authorization")
    child_data["provider_env_keys"] = sorted(child_keys)
    return parent_keys


def _narrow_child_authorized_providers(
    child_data: dict[str, Any], parent_spec: Mapping[str, Any]
) -> tuple[set[str], bool]:
    parent_authorized = set(parent_spec.get("authorized_providers") or ())
    parent_authorized_explicit = bool(
        parent_spec.get("authorized_providers_explicit", "authorized_providers" in parent_spec)
    )
    raw_authorized = child_data.get("authorized_providers")
    if raw_authorized is None:
        requested_authorized = parent_authorized
        child_authorized_explicit = parent_authorized_explicit
    elif isinstance(raw_authorized, list | tuple):
        requested_authorized = set(raw_authorized)
        child_authorized_explicit = True
    else:
        raise ValueError("child authorized_providers must be a list of names")
    if not all(isinstance(name, str) and name for name in requested_authorized):
        raise ValueError("child authorized_providers must contain only names")
    if (parent_authorized_explicit or parent_authorized) and not requested_authorized.issubset(
        parent_authorized
    ):
        raise ValueError("child authorized_providers would widen parent authorization")
    child_data["authorized_providers"] = sorted(requested_authorized)
    child_data["authorized_providers_explicit"] = child_authorized_explicit
    return parent_authorized, parent_authorized_explicit


def _validate_child_provider_config_path(
    child_data: dict[str, Any], parent_spec: Mapping[str, Any]
) -> None:
    parent_configured_path = parent_spec.get("provider_config_path")
    child_configured_path = child_data.get("provider_config_path")
    if child_configured_path is not None:
        if not isinstance(child_configured_path, str) or not child_configured_path:
            raise ValueError("child provider_config_path must be a non-empty path")
        if (
            not isinstance(parent_configured_path, str)
            or not parent_configured_path
            or Path(child_configured_path).expanduser().resolve()
            != Path(parent_configured_path).expanduser().resolve()
        ):
            raise ValueError("child provider_config_path override is forbidden")
    if isinstance(parent_configured_path, str) and parent_configured_path:
        child_data["provider_config_path"] = parent_configured_path


def _provider_entry_names(entries: Any) -> set[str]:
    return {
        name
        for entry in entries
        if isinstance(entry, dict) and isinstance(name := entry.get("name"), str)
    }


def _narrow_child_fanout_providers(
    child_fanout: dict[str, Any],
    parent_fanout: Mapping[str, Any],
    parent_spec: Mapping[str, Any],
    parent_authorized: set[str],
    parent_authorized_explicit: bool,
) -> None:
    parent_providers = parent_fanout.get("providers")
    child_providers = child_fanout.get("providers")
    if child_providers is None:
        if isinstance(parent_providers, list | tuple):
            child_fanout["providers"] = copy.deepcopy(list(parent_providers))
        return
    if not isinstance(child_providers, list | tuple):
        raise ValueError("child fanout_config.providers must be a list")
    child_provider_names = _provider_entry_names(child_providers)
    if isinstance(parent_providers, list | tuple):
        parent_provider_names = _provider_entry_names(parent_providers)
        if not child_provider_names.issubset(parent_provider_names):
            raise ValueError("child fanout_config.providers would widen parent identity")
        child_fanout["providers"] = [
            copy.deepcopy(entry)
            for entry in parent_providers
            if isinstance(entry, dict) and entry.get("name") in child_provider_names
        ]
    else:
        allowed_names = parent_authorized | {
            value
            for value in (parent_spec.get("assigned_provider"),)
            if isinstance(value, str) and not parent_authorized_explicit
        }
        if not child_provider_names.issubset(allowed_names):
            raise ValueError("child fanout_config.providers would widen parent identity")


def _narrow_child_fanout_config(
    child_data: dict[str, Any],
    parent_spec: Mapping[str, Any],
    parent_keys: set[str],
    parent_authorized: set[str],
    parent_authorized_explicit: bool,
) -> dict[str, Any]:
    raw_parent_fanout = parent_spec.get("fanout_config")
    parent_fanout = raw_parent_fanout if isinstance(raw_parent_fanout, dict) else {}
    child_fanout = child_data.get("fanout_config")
    if child_fanout is None:
        return parent_fanout
    if not isinstance(child_fanout, dict):
        raise ValueError("child fanout_config must be an object")
    child_fanout = copy.deepcopy(child_fanout)
    parent_nested_keys = set(parent_fanout.get("provider_env_keys") or ())
    nested_keys = child_fanout.get("provider_env_keys")
    if nested_keys is None:
        nested_keys = parent_nested_keys
    elif not isinstance(nested_keys, list | tuple):
        raise ValueError("child fanout_config.provider_env_keys must be a list")
    nested_key_set = set(nested_keys)
    if not all(isinstance(key, str) for key in nested_key_set):
        raise ValueError("child fanout_config.provider_env_keys must contain names")
    if not nested_key_set.issubset(parent_keys | parent_nested_keys):
        raise ValueError("child fanout_config.provider_env_keys would widen parent authorization")
    child_fanout["provider_env_keys"] = sorted(nested_key_set)
    _narrow_child_fanout_providers(
        child_fanout, parent_fanout, parent_spec, parent_authorized, parent_authorized_explicit
    )
    child_data["fanout_config"] = child_fanout
    return parent_fanout


def _apply_parent_provider_pin(
    child_data: dict[str, Any],
    parent_spec: Mapping[str, Any],
    parent_fanout: Mapping[str, Any],
    parent_authorized: set[str],
) -> None:
    if parent_spec.get("_provider_pinned"):
        child_fanout = child_data.get("fanout_config")
        if isinstance(child_fanout, dict):
            for field_name in ("model", "tier", "reasoning_effort"):
                pinned = parent_fanout.get(field_name)
                requested = child_fanout.get(field_name)
                if pinned is not None and requested is not None and requested != pinned:
                    raise ValueError(f"child fanout_config.{field_name} conflicts with the run pin")
                if pinned is not None:
                    child_fanout[field_name] = pinned

    parent_assigned = parent_spec.get("assigned_provider")
    child_assigned = child_data.get("assigned_provider")
    if child_assigned is not None and not isinstance(child_assigned, str):
        raise ValueError("child assigned_provider must be a provider name")
    if parent_spec.get("_provider_pinned") and isinstance(parent_assigned, str):
        if child_assigned is not None and child_assigned != parent_assigned:
            raise ValueError("child assigned_provider conflicts with the run's pinned provider")
        child_data["assigned_provider"] = parent_assigned
        child_data["_supervisor_pinned_lane"] = True
    elif isinstance(parent_assigned, str) and child_assigned is None:
        child_data["assigned_provider"] = parent_assigned
    if (
        isinstance(child_data.get("assigned_provider"), str)
        and parent_authorized
        and child_data["assigned_provider"] not in parent_authorized
    ):
        raise ValueError("child assigned_provider is not authorized by the parent")


def build_child_spec(
    session_dir: Path,
    parent_spec: dict[str, Any],
    proposal: dict[str, Any],
    parent_envelope: dict[str, Any],
) -> dict[str, Any]:
    """Build the spawnable child spec: its own spec plus the parent envelope."""
    raw = proposal.get("spec")
    if not isinstance(raw, dict):
        raise ValueError("child proposal spec must be an object")
    child_data = copy.deepcopy(raw)
    for forbidden in (
        "context_fork",
        "summary_trunk_ref",
        "resume",
        "_provider_pinned",
        "_supervisor_pinned_lane",
        "_spread_fallback_model",
    ):
        child_data.pop(forbidden, None)
    child_data["task_id"] = proposal["child_task_id"]
    child_data["kind"] = proposal["kind"]
    child_data["parent_task_id"] = parent_spec["task_id"]
    component = safe_task_id(proposal["child_task_id"])
    child_data.setdefault("repo", parent_spec["repo"])
    child_data.setdefault("worktree_path", str(session_dir / "children" / component))
    child_data.setdefault("branch", f"{parent_spec['branch']}--{component}")

    _inherit_parent_fields(child_data, parent_spec, raw)
    parent_keys = _narrow_child_env_keys(child_data, parent_spec)
    parent_authorized, parent_authorized_explicit = _narrow_child_authorized_providers(
        child_data, parent_spec
    )
    _validate_child_provider_config_path(child_data, parent_spec)
    parent_fanout = _narrow_child_fanout_config(
        child_data, parent_spec, parent_keys, parent_authorized, parent_authorized_explicit
    )
    _apply_parent_provider_pin(child_data, parent_spec, parent_fanout, parent_authorized)

    if "prompt_policy" in parent_spec:
        child_data["prompt_policy"] = copy.deepcopy(parent_spec["prompt_policy"])
    else:
        child_data.pop("prompt_policy", None)
    child_data["parent_envelope"] = parent_envelope
    validated = validate_plan_task(session_dir, child_data)
    parent_worktree = Path(parent_spec["worktree_path"]).resolve()
    if Path(validated["worktree_path"]).resolve() == parent_worktree:
        raise ValueError("child worktree_path duplicates the parent's worktree")
    if (
        Path(validated["repo"]).resolve() == Path(parent_spec["repo"]).resolve()
        and validated["branch"] == parent_spec["branch"]
    ):
        raise ValueError("child branch duplicates the parent's branch")
    return validated


# ---------------------------------------------------------------------------
# Session result aggregation and static hierarchy helpers
# ---------------------------------------------------------------------------


def task_canonical_status(result: TaskResult) -> str:
    """Map one supervisor TaskResult verdict to a canonical root status."""
    if result.status == "succeeded":
        return "done"
    if result.status == "suspended":
        return "suspended"
    if result.status == "cancelled":
        return "cancelled"
    if result.timeout_phase is not None:
        return "timeout"
    return "failed"


def aggregate_reason(results: Sequence[TaskResult]) -> str | None:
    """Summarize non-succeeded task reasons into a single failure string."""
    failures = [f"{r.task_id}: {r.reason or 'failed'}" for r in results if r.status != "succeeded"]
    return "; ".join(failures) if failures else None


def has_suspended_recovery(result: TaskResult) -> bool:
    """Return whether a suspended TaskResult carries complete recovery metadata."""
    return (
        result.status == "suspended"
        and result.resumable is True
        and result.suspension_reason in SUSPENSION_REASONS
        and all(
            isinstance(value, str) and value
            for value in (result.checkpoint_ref, result.salvage_ref, result.resume_command)
        )
        and isinstance(result.worktree_path, str)
        and Path(result.worktree_path).is_absolute()
    )


def aggregate_suspended_progress(results: Sequence[TaskResult]) -> dict[str, Any] | None:
    """Combine per-task suspended progress records when all are valid."""
    turns_used = 0
    tokens_used = 0
    tokens_known = True
    commits: list[str] = []
    for result in results:
        progress = result.progress
        if not isinstance(progress, Mapping) or set(progress) != {
            "turns_used",
            "tokens_used",
            "commits_so_far",
            "next_action",
        }:
            return None
        turns = progress["turns_used"]
        tokens = progress["tokens_used"]
        evidence = progress["commits_so_far"]
        if (
            type(turns) is not int
            or turns < 0
            or (tokens is not None and (type(tokens) is not int or tokens < 0))
            or not isinstance(evidence, list | tuple)
            or not all(isinstance(commit, str) for commit in evidence)
            or progress["next_action"] != "resume_from_checkpoint"
        ):
            return None
        turns_used += turns
        if tokens is None:
            tokens_known = False
        else:
            tokens_used += tokens
        commits.extend(evidence)
    return {
        "turns_used": turns_used,
        "tokens_used": tokens_used if tokens_known else None,
        "commits_so_far": [cap_utf8(commit, 80) for commit in commits[-MAX_ENVELOPE_ITEMS:]],
        "next_action": "resume_from_checkpoint",
    }


def _aggregate_session_status(
    results: Sequence[TaskResult],
    last_envelope: dict[str, Any] | None,
    *,
    cancelled: bool,
) -> tuple[str, str | None, dict[str, Any] | None, TaskResult | None, Mapping[str, Any] | None]:
    if cancelled:
        return "cancelled", "cancelled", None, None, None
    if len(results) == 1:
        only = results[0]
        status = task_canonical_status(only)
        failure_reason = None if status == "done" else only.reason
        return status, failure_reason, last_envelope, only, only.progress

    canonical = {task_canonical_status(result) for result in results}
    status = next(
        (item for item in ("failed", "timeout", "cancelled", "suspended") if item in canonical),
        "done",
    )
    failure_reason = None if status == "done" else aggregate_reason(results)
    task_result: TaskResult | None = None
    task_progress: Mapping[str, Any] | None = None
    if status == "suspended":
        paused_results = sorted(
            (result for result in results if result.status == "suspended"),
            key=lambda result: result.task_id,
        )
        aggregate_progress = aggregate_suspended_progress(paused_results)
        if (
            not paused_results
            or any(not has_suspended_recovery(result) for result in paused_results)
            or aggregate_progress is None
        ):
            status = "failed"
            failure_reason = "aggregate suspension recovery coordinates are incomplete"
        else:
            task_result = paused_results[0]
            task_progress = aggregate_progress
    return status, failure_reason, None, task_result, task_progress


def _extract_envelope_payload(
    envelope: Mapping[str, Any] | None,
) -> tuple[Any, Any, str, bool, str, str | None, str | None]:
    if envelope is None:
        return (), (), "", False, "", None, None
    metadata = envelope.get("provider_metadata")
    provider: str | None = None
    fell_back_from: str | None = None
    if isinstance(metadata, dict):
        raw_provider = metadata.get("provider")
        raw_origin = metadata.get("fell_back_from")
        provider = raw_provider if isinstance(raw_provider, str) else None
        fell_back_from = raw_origin if isinstance(raw_origin, str) else None
    return (
        envelope.get("commits", ()),
        envelope.get("files_changed", ()),
        envelope.get("diff", ""),
        envelope.get("diff_truncated", False),
        envelope.get("summary", ""),
        provider,
        fell_back_from,
    )


def _aggregate_multi_task_payload(
    results: Sequence[TaskResult], task_envelopes: Mapping[str, Any]
) -> tuple[tuple[str, ...], tuple[str, ...], str, bool]:
    commits = tuple(
        dict.fromkeys(
            result.merge_sha
            for result in results
            if result.status == "succeeded" and result.merge_sha
        )
    )
    paths: list[str] = []
    diff_parts: list[str] = []
    diff_truncated = False
    for result in results:
        if result.status == "succeeded":
            envelope = task_envelopes.get(result.task_id)
            if isinstance(envelope, Mapping):
                reported_paths = envelope.get("files_changed")
                if isinstance(reported_paths, list):
                    paths.extend(path for path in reported_paths if isinstance(path, str))
                worker_diff = envelope.get("diff")
                if isinstance(worker_diff, str) and worker_diff:
                    diff_parts.append(f"# task {result.task_id}\n{worker_diff}")
                diff_truncated = diff_truncated or envelope.get("diff_truncated") is True
        elif result.salvage_ref is not None:
            paths.extend(result.files_changed)
            if result.unified_diff:
                diff_parts.append(f"# task {result.task_id} retained work\n{result.unified_diff}")
            diff_truncated = diff_truncated or result.diff_truncated
    files_changed = tuple(dict.fromkeys(cap_utf8(path, MAX_ENVELOPE_FIELD_CHARS) for path in paths))
    unified_diff = ""
    if diff_parts:
        combined_diff = "\n".join(diff_parts)
        unified_diff = cap_utf8(combined_diff, MAX_SALVAGE_BYTES)
        diff_truncated = diff_truncated or unified_diff != combined_diff
    return commits, files_changed, unified_diff, diff_truncated


def _apply_stale_worktree_notes(
    results: Sequence[TaskResult],
    primary_states: Mapping[str, Any],
    files_changed: Any,
    summary: str,
) -> tuple[Any, str]:
    stale_states = [
        state
        for result in results
        if isinstance((state := primary_states.get(result.task_id)), dict)
        and state.get("stale") is True
    ]
    if not stale_states:
        return files_changed, summary
    stale_paths = [
        path
        for state in stale_states
        for path in state.get("dirty_paths", ())
        if isinstance(path, str) and path
    ]
    if isinstance(files_changed, list | tuple):
        files_changed = tuple(dict.fromkeys((*files_changed, *stale_paths)))
    if "content matches HEAD exactly" in summary:
        summary = summary.replace(
            "content matches HEAD exactly",
            "worker worktree content matches HEAD exactly",
        )
    stale_summary = next(
        (
            state.get("summary")
            for state in stale_states
            if isinstance(state.get("summary"), str) and state.get("summary")
        ),
        None,
    )
    if stale_summary is not None:
        summary = f"{summary.rstrip()} | {stale_summary}" if summary.strip() else stale_summary
    return files_changed, summary


def _apply_single_task_overrides(
    task_result: TaskResult,
    commits: Any,
    files_changed: Any,
    unified_diff: str,
    diff_truncated: bool,
) -> tuple[Any, Any, str, bool]:
    if task_result.salvage_ref is not None:
        unified_diff = task_result.unified_diff
        diff_truncated = task_result.diff_truncated
        files_changed = task_result.files_changed
    if task_result.status != "succeeded":
        commits = ()
        if task_result.salvage_ref is None:
            files_changed = ()
            unified_diff = ""
            diff_truncated = False
    elif task_result.salvage_ref is None and not unified_diff and task_result.unified_diff:
        unified_diff = task_result.unified_diff
        diff_truncated = task_result.diff_truncated
    return commits, files_changed, unified_diff, diff_truncated


def build_session_result(
    runtime: Any,
    session_dir: Path,
    started_at: float,
    *,
    cancelled: bool,
) -> Result:
    """Construct the canonical root result for one finished session."""
    session_dir = Path(session_dir)
    all_results = list(runtime.plan_result().results)
    planned_results = [result for result in all_results if not result.is_dynamic_child]
    results = planned_results or all_results
    ended_at = time.time()
    single_envelope: dict[str, Any] | None = runtime.last_envelope
    if len(results) == 1 and isinstance(getattr(runtime, "task_envelopes", None), Mapping):
        candidate_envelope = runtime.task_envelopes.get(results[0].task_id)
        if isinstance(candidate_envelope, dict):
            single_envelope = candidate_envelope
    status, failure_reason, envelope, task_result, task_progress = _aggregate_session_status(
        results, single_envelope, cancelled=cancelled
    )
    (
        commits,
        files_changed,
        unified_diff,
        diff_truncated,
        summary,
        provider,
        fell_back_from,
    ) = _extract_envelope_payload(envelope)
    if not cancelled and len(results) > 1:
        commits, files_changed, unified_diff, diff_truncated = _aggregate_multi_task_payload(
            results, runtime.task_envelopes
        )
    files_changed, summary = _apply_stale_worktree_notes(
        all_results, runtime.primary_worktree_states, files_changed, summary
    )
    if len(results) == 1 and task_result is not None:
        commits, files_changed, unified_diff, diff_truncated = _apply_single_task_overrides(
            task_result, commits, files_changed, unified_diff, diff_truncated
        )
    projection_result = task_result
    if not cancelled and projection_result is None:
        projection_result = next(
            (
                result
                for result in sorted(results, key=lambda result: result.task_id)
                if result.salvage_ref is not None and result.worktree_path is not None
            ),
            None,
        )
    recovery_result = task_result if status == "suspended" else None
    recovery_claim = recovery_result is not None
    return Result(
        status=status,
        exit_code=EXIT_CODES[status],
        commits=commits,
        files_changed=files_changed,
        unified_diff=unified_diff,
        diff_truncated=diff_truncated,
        summary=summary,
        metric_score=0.0,
        metric_breakdown={},
        parent_task_id=None,
        event_log_ref=f"sqlite:{session_dir / '.cambium' / 'events.db'}",
        session_id=str(session_dir.resolve()),
        started_at=started_at,
        ended_at=ended_at,
        failure_reason=failure_reason,
        provider=provider,
        fell_back_from=fell_back_from,
        suspension_reason=recovery_result.suspension_reason if recovery_result else None,
        resumable=(
            True
            if recovery_claim
            else False
            if projection_result is not None and projection_result.salvage_ref is not None
            else None
        ),
        checkpoint_ref=recovery_result.checkpoint_ref if recovery_result else None,
        salvage_ref=(projection_result.salvage_ref if projection_result is not None else None),
        worktree_path=(projection_result.worktree_path if projection_result is not None else None),
        progress=task_progress if recovery_claim else None,
        resume_command=recovery_result.resume_command if recovery_result else None,
    )


def has_dependencies(spec: Mapping[str, Any]) -> bool:
    """Return whether ``spec`` declares any static ``depends_on`` predecessors."""
    deps = spec.get("depends_on")
    return isinstance(deps, list) and len(deps) > 0


def resolve_width(max_width: int | None, plan: dict[str, Any] | list[dict[str, Any]]) -> int:
    """Resolve the per-wave dispatch width: parameter, then plan field, then default."""
    if max_width is not None:
        if type(max_width) is not int or max_width <= 0:
            raise ValueError("max_width must be a positive integer")
        return max_width
    if isinstance(plan, dict) and "max_width" in plan and plan["max_width"] is not None:
        field = plan["max_width"]
        if type(field) is not int or field <= 0:
            raise ValueError("plan max_width must be a positive integer")
        return field
    return MAX_WIDTH


def resolve_hierarchy(
    specs: list[dict[str, Any]],
    plan: dict[str, Any] | list[dict[str, Any]],
    max_width: int | None,
) -> tuple[TaskTree | None, int | None]:
    """Return ``(tree, width_limit)`` for the plan, or ``(None, None)`` for flat."""
    if not any(has_dependencies(spec) for spec in specs):
        return None, None
    tree_payload = {
        "tasks": [
            {
                "task_id": spec["task_id"],
                "kind": spec.get("kind", "feature"),
                "depends_on": list(spec.get("depends_on") or []),
                "spec": spec,
            }
            for spec in specs
        ]
    }
    tree = build_tree(tree_payload)
    topological_order(tree)
    return tree, resolve_width(max_width, plan)
