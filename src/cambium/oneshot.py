"""The one-prompt boundary for the user-facing Cambium CLI.

This module maps one prompt to the existing supervisor plan contract.  It does
not run a provider itself and it does not change the parent process
environment.  Provider credentials loaded from :class:`AuthStore` are passed
to the supervisor as an in-memory, per-run mapping; the supervisor forwards
only the selected environment name to the worker process.
"""

from __future__ import annotations

import json
import math
import os
import subprocess
import sys
import tempfile
from collections.abc import Mapping, Sequence
from contextlib import suppress
from contextvars import ContextVar
from dataclasses import dataclass, replace
from enum import Enum
from hashlib import sha256
from pathlib import Path
from typing import TYPE_CHECKING, Any

from . import supervisor
from .auth import (
    AuthError,
    AuthStore,
    effective_home,
    scrub_environment,
)
from .context_policy import CastPolicy
from .ipc import MAX_LINE_BYTES
from .provider_config import (
    AuthMode,
    ProviderSelectionError,
    all_providers_quarantined_path,
    load_providers,
    provider_quarantine_notice,
    select_provider,
)
from .session import session_root
from .supervisor import (
    DEFAULT_MAX_TOKENS,
    DEFAULT_WALL_BUDGET_S,
    EventSink,
    PlanResult,
    reject_reused_session,
)

if TYPE_CHECKING:
    from .diffundo import ProviderConfig


# User-facing agent-loop budget. The supervisor's own DEFAULT_MAX_TURNS (2000)
# stays the fallback for plans that omit the field; build_plan always writes an
# explicit max_turns, so this is the effective default for CLI/REPL/TUI runs.
# 2000 accommodates real multi-step work (read/diagnose/fix/verify plus a full
# test suite) while wall/token budgets and --max-turns still bound the loop.
DEFAULT_MAX_TURNS = 2_000

# Interactive turns are deliberately more patient than a normal one-shot.
# Their 18,000-second floor protects fresh sessions, while a first turn can use
# the provider's static ``throughput_hint_tps`` and later turns use the durable
# usage events from the current interactive branch.  Non-interactive turns
# retain the supervisor's 18,000-second fallback.
DEFAULT_INTERACTIVE_ESTIMATED_OUTPUT_TOKENS = 12_000
DEFAULT_INTERACTIVE_THROUGHPUT_SAFETY_FACTOR = 2.0
# No-hint, no-history floor for fresh interactive sessions.  A multi-turn
# self-check on a slow free tier legitimately needs the full non-interactive
# 18,000-second budget, so the interactive floor matches it; measured evidence
# can only raise the resolved budget above this default.
DEFAULT_INTERACTIVE_WALL_BUDGET_S = 18_000.0


class SessionMode(Enum):
    """Admission policy for the session leaf a one-shot run targets.

    NEW refuses a leaf that already holds run artifacts; RESUME re-runs an
    existing leaf (used by `session resume`). One admission function serves
    both so the entry points cannot diverge.
    """

    NEW = "new"
    RESUME = "resume"


__all__ = [
    "EventSink",
    "OneShotConfig",
    "SessionMode",
    "admit_session",
    "allocate_session_dir",
    "authorized_providers",
    "build_plan",
    "default_session_branch",
    "default_session_root",
    "interactive_wall_budget_s",
    "preflight",
    "provider_config_path",
    "provider_credential_ready",
    "resolve_provider",
    "resolve_repo",
    "run_oneshot",
]

_LAST_SESSION_DIR: ContextVar[Path | None] = ContextVar("_LAST_SESSION_DIR", default=None)


def _validate_reasoning_effort(value: str | None) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise ValueError("reasoning_effort must be a non-empty string")
    return value.strip()


def _with_fanout_reasoning_effort(
    fanout_config: Mapping[str, Any] | None,
    reasoning_effort: str | None,
) -> dict[str, Any]:
    updated = dict(fanout_config or {})
    if reasoning_effort is not None:
        updated["reasoning_effort"] = reasoning_effort
    return updated


@dataclass(frozen=True, slots=True)
class OneShotConfig:
    """Configuration for one direct prompt run.

    ``prompt`` and ``repo`` have usable defaults so callers that build a
    context for the REPL or TUI do not need to invent an internal task id.
    ``session_root`` is the concrete session directory for an explicit run;
    when it is ``None``, :func:`run_oneshot` allocates a fresh leaf under the
    repository's default session root.

    With no explicit provider/model, Cambium uses every enabled provider with
    a usable credential and lets admission choose from that pool. Callers pin a
    provider or model only when they need to override that normal behavior.

    ``provider_env_keys``, ``authorized_providers``, ``assigned_provider``,
    and ``fanout_config`` are internal, non-secret plan fields.  Normal
    callers set ``provider`` and optionally ``model``; the runner resolves
    those fields against the existing provider configuration.
    ``authorized_providers`` is the typed credential-availability boundary:
    the providers (API-key or OAuth) this run actually holds a usable
    credential for, carried by name so the supervisor and worker never infer
    identity from environment-variable names (which drops OAuth providers).
    """

    prompt: str = ""
    repo: str | Path = "."
    session_root: str | Path | None = None
    provider: str | None = None
    model: str | None = None
    reasoning_effort: str | None = None
    model_candidates: tuple[str, ...] = ()
    authorized_providers: tuple[str, ...] = ()
    assigned_provider: str | None = None
    session_mode: SessionMode = SessionMode.NEW
    routing_state_path: str | Path | None = None
    provider_config_path: str | Path | None = None
    task_id: str | None = None
    worktree_path: str | Path | None = None
    branch: str | None = None
    worker: str = "cambium.worker"
    provider_env_keys: tuple[str, ...] = ()
    fanout_config: Mapping[str, Any] | None = None
    base_commit: str | None = None
    # ``None`` means use the normal 18,000-second default for one-shot plans or
    # calculate the throughput-aware default for an interactive turn.
    max_wall_s: float | None = None
    interactive: bool = False
    interactive_wall_budget_s: float | None = None
    interactive_throughput_safety_factor: float = DEFAULT_INTERACTIVE_THROUGHPUT_SAFETY_FACTOR
    max_tokens: int = DEFAULT_MAX_TOKENS
    max_turns: int = DEFAULT_MAX_TURNS
    max_restarts: int | None = None
    target_file: str | None = None
    marker: str | None = None
    # Cache-first context reuse is enabled for operator-facing one-shot runs.
    context_reuse: bool = True
    prompt_policy: Mapping[str, str] | None = None
    # Omit unset values so the worker remains the owner of context defaults.
    max_transcript_chars: int | None = None
    rolling_compact: bool | None = None
    rolling_compact_threshold_high: int | None = None
    cast_policy: Mapping[str, Any] | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "reasoning_effort",
            _validate_reasoning_effort(self.reasoning_effort),
        )
        for name in ("max_transcript_chars", "rolling_compact_threshold_high"):
            value = getattr(self, name)
            if value is not None and (type(value) is not int or value <= 0):
                raise ValueError(f"{name} must be a positive integer")
        if self.rolling_compact is not None and type(self.rolling_compact) is not bool:
            raise ValueError("rolling_compact must be a boolean")
        if self.cast_policy is not None:
            if not isinstance(self.cast_policy, Mapping):
                raise ValueError("cast_policy must be a mapping")
            CastPolicy.from_mapping(self.cast_policy)
        for name, value in (
            ("max_wall_s", self.max_wall_s),
            ("interactive_wall_budget_s", self.interactive_wall_budget_s),
        ):
            if value is not None:
                try:
                    parsed = float(value)
                except (TypeError, ValueError):
                    raise ValueError(f"{name} must be a finite positive number") from None
                if not math.isfinite(parsed) or parsed <= 0:
                    raise ValueError(f"{name} must be a finite positive number")
        try:
            safety_factor = float(self.interactive_throughput_safety_factor)
        except (TypeError, ValueError):
            raise ValueError("interactive_throughput_safety_factor must be at least 2") from None
        if not math.isfinite(safety_factor) or safety_factor < 2:
            raise ValueError("interactive_throughput_safety_factor must be at least 2")

    @property
    def task(self) -> str:
        """Return the prompt under the supervisor's task terminology."""
        return self.prompt

    @property
    def session_dir(self) -> str | Path | None:
        """Return the explicit concrete session leaf, when supplied."""
        return self.session_root


def resolve_repo(repo: str | Path) -> Path:
    """Resolve a non-empty repository argument to an absolute path."""
    if not isinstance(repo, str | Path) or (isinstance(repo, str) and not repo.strip()):
        raise ValueError("one-shot repository must be a non-empty path")
    return Path(repo).expanduser().resolve()


def _reject_nested_ephemeral(repo: Path) -> None:
    """Keep supervised workers from starting another ephemeral session inside one."""
    if (
        not os.environ.get("CAMBIUM_SESSION_ID")
        or os.environ.get("CAMBIUM_ALLOW_NESTED_EPHEMERAL") == "1"
    ):
        return
    roots = (
        os.environ["CAMBIUM_SESSION_ID"],
        os.environ.get("CAMBIUM_SESSION_DIR") or "/home/ubuntu/.cambium",
    )
    if any(repo.is_relative_to(Path(root).expanduser().resolve()) for root in roots):
        raise ValueError(
            "refusing nested-ephemeral run against a session worktree "
            "(use --allow-nested-ephemeral)"
        )


def default_session_root(repo: str | Path | None = None) -> Path:
    """Return the repository-local root that contains user sessions."""
    target = resolve_repo("." if repo is None else repo)
    return session_root(target)


def _git(repo: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        capture_output=True,
        text=True,
        env=scrub_environment(),
    )


def _git_stdout(repo: Path, *args: str) -> str | None:
    result = _git(repo, *args)
    if result.returncode != 0:
        return None
    return result.stdout.strip() or None


def preflight(
    config: OneShotConfig,
    repo: Path | None = None,
    session_dir: Path | None = None,
) -> None:
    """Reject a prompt or repository that cannot reach the supervisor."""
    if not isinstance(config.prompt, str) or not config.prompt.strip():
        raise ValueError("one-shot prompt must be a non-empty string")
    encoded_len = len(config.prompt.encode("utf-8"))
    if encoded_len > MAX_LINE_BYTES:
        raise ValueError(
            f"one-shot prompt exceeds the supervisor frame limit "
            f"({encoded_len} > {MAX_LINE_BYTES} bytes)"
        )
    if config.task_id is not None and (
        not isinstance(config.task_id, str) or not config.task_id.strip()
    ):
        raise ValueError("one-shot task_id must be a non-empty string")

    target_repo = resolve_repo(config.repo) if repo is None else Path(repo).resolve()
    if not target_repo.exists():
        raise ValueError(f"one-shot repository does not exist: {target_repo}")
    if not target_repo.is_dir():
        raise ValueError(f"one-shot repository is not a directory: {target_repo}")
    if not (target_repo / ".git").exists():
        raise ValueError(f"one-shot repository is not a git repository: {target_repo}")
    if _git_stdout(target_repo, "rev-parse", "--verify", "refs/heads/main") is None:
        raise ValueError(f"one-shot repository has no refs/heads/main: {target_repo}")

    if session_dir is None:
        return
    session_path = Path(session_dir).expanduser().resolve()
    worktree = (
        Path(config.worktree_path).expanduser().resolve()
        if config.worktree_path is not None
        else session_path / "wt"
    )
    if not worktree.is_relative_to(session_path):
        raise ValueError(
            f"one-shot worktree_path must stay under the session directory: {worktree}"
        )


def provider_config_path(config: OneShotConfig, repo: Path) -> Path:
    """Return a trusted provider path without consulting the target repository."""
    if config.provider_config_path is not None:
        path = Path(config.provider_config_path).expanduser()
    else:
        configured = os.environ.get("CAMBIUM_PROVIDERS")
        path = (
            Path(configured).expanduser()
            if configured
            else effective_home() / ".config" / "cambium" / "providers.json"
        )
    if not path.is_absolute():
        path = Path.cwd() / path
    return path.resolve()


def _interactive_history_dirs(session_dir: str | Path | None) -> tuple[Path, ...]:
    """Return completed turn leaves for the current interactive branch.

    ``run_oneshot`` resolves a provider after :class:`InteractiveSession` has
    allocated the next ``turn-NNNN`` directory.  Reading the parent here keeps
    the budget decision at the same config-to-plan boundary while avoiding a
    dependency from the oneshot layer back into the interactive session
    object.  A malformed or unavailable history is intentionally treated as
    no history; a stale metrics file must never make a prompt fail.
    """
    if session_dir is None:
        return ()
    candidate = Path(session_dir).expanduser().resolve()
    root = candidate.parent if candidate.name.startswith("turn-") else candidate
    if not root.is_dir():
        return ()
    branch_start_turn = 0
    manifest = root / ".cambium" / "interactive.json"
    try:
        document = json.loads(manifest.read_text(encoding="utf-8"))
        value = document.get("branch_start_turn") if isinstance(document, dict) else None
        if type(value) is int and value >= 0:
            branch_start_turn = value
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        branch_start_turn = 0
    turns: list[tuple[int, Path]] = []
    try:
        children = tuple(root.iterdir())
    except OSError:
        return ()
    for child in children:
        if not child.is_dir() or not child.name.startswith("turn-"):
            continue
        try:
            number = int(child.name.removeprefix("turn-"))
        except ValueError:
            continue
        if number > branch_start_turn:
            turns.append((number, child))
    return tuple(path for _number, path in sorted(turns))


def _as_int(value: Any, default: int) -> int:
    """Convert an operator/config integer without raising on adjacent junk."""
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _as_float(value: object) -> float | None:
    """Convert pre-validated numerics without raising on adjacent junk."""
    try:
        return float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None


def _usage_count(value: object) -> float | None:
    """Return a finite non-negative usage count without trusting event data."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    number = _as_float(value)
    if number is None or not math.isfinite(number) or number < 0:
        return None
    return number


def _usage_output_tokens(payload: Mapping[str, Any]) -> float | None:
    usage = payload.get("usage")
    if not isinstance(usage, Mapping):
        return None
    for key in ("completion_tokens", "output_tokens"):
        value = _usage_count(usage.get(key))
        if value is not None:
            return value
    return None


def _interactive_observed_metrics(
    session_dir: str | Path | None,
    *,
    provider: str | None,
    model: str | None,
) -> tuple[float | None, float]:
    """Return ``(output_tokens_per_second, largest_turn_output_tokens)``.

    Usage events carry provider latency and output counts, so the weighted
    rate is more stable than averaging per-call rates.  The largest completed
    turn is a conservative estimate for the next turn's output volume.  Only
    the active interactive branch is considered, which keeps ``/reset`` from
    inheriting an old provider's performance profile.
    """
    total_output = 0.0
    total_latency = 0.0
    largest_turn_output = 0.0
    for turn_dir in _interactive_history_dirs(session_dir):
        turn_output = 0.0
        try:
            events = supervisor.read_events(turn_dir)
        except Exception:  # noqa: BLE001 - history is advisory, never fatal
            continue
        for event in events:
            if event.get("kind") != "usage_event":
                continue
            payload = event.get("payload")
            if not isinstance(payload, Mapping):
                continue
            if provider is not None and payload.get("provider") != provider:
                continue
            if model is not None and payload.get("model") != model:
                continue
            output = _usage_output_tokens(payload)
            if output is None:
                continue
            turn_output += output
            total_output += output
            latency = _usage_count(payload.get("latency_s"))
            if latency is not None and latency > 0:
                total_latency += latency
        largest_turn_output = max(largest_turn_output, turn_output)
    rate = total_output / total_latency if total_output > 0 and total_latency > 0 else None
    return rate, largest_turn_output


def interactive_wall_budget_s(
    config: OneShotConfig,
    providers: list[Any] | tuple[Any, ...] = (),
    *,
    session_dir: str | Path | None = None,
) -> float:
    """Resolve the effective wall budget for a one-shot or interactive turn.

    Explicit ``max_wall_s`` and ``interactive_wall_budget_s`` values win.  An
    interactive default starts at the 18,000-second floor and grows when either
    the selected provider's configured throughput hint or the current branch's
    measured output rate says that the estimated output would need longer.  The
    factor is never allowed below two, protecting slow providers from a
    deadline that is merely their nominal generation time.
    """
    if config.max_wall_s is not None:
        explicit = _as_float(config.max_wall_s)
        if explicit is not None:
            return explicit
    if not config.interactive:
        return DEFAULT_WALL_BUDGET_S
    if config.interactive_wall_budget_s is not None:
        interactive_budget = _as_float(config.interactive_wall_budget_s)
        if interactive_budget is not None:
            return interactive_budget

    selected_name = config.provider
    candidates = list(providers)
    if selected_name is not None:
        candidates = [item for item in candidates if getattr(item, "name", None) == selected_name]

    configured_budgets = [
        converted
        for item in candidates
        for converted in (_as_float(getattr(item, "interactive_wall_budget_s", None)),)
        if converted is not None and not isinstance(converted, bool) and converted > 0
    ]
    if configured_budgets:
        # An unpinned turn may be assigned to any authorized candidate; choose
        # the largest declared bound so the eventual provider is covered.
        return max(configured_budgets)

    observed_rate, observed_output = _interactive_observed_metrics(
        session_dir,
        provider=selected_name,
        model=config.model,
    )
    hints = [
        converted
        for item in candidates
        for converted in (_as_float(getattr(item, "throughput_hint_tps", 0.0)),)
        if converted is not None and not isinstance(converted, bool) and converted > 0
    ]
    throughput = observed_rate
    if throughput is None and hints:
        # The slowest authorized candidate is the safe default for a cascade;
        # a fast sibling cannot rescue a turn that was assigned elsewhere.
        throughput = min(hints)
    if throughput is None or throughput <= 0:
        # A fresh interactive session has no throughput hint and no observed
        # history.  Until measured evidence can refine it, an omitted
        # interactive wall budget uses the same generous 18,000-second
        # ceiling as a non-interactive turn rather than a shorter floor.
        return DEFAULT_WALL_BUDGET_S

    # observed_output is float and the constant is int: max() is already float.
    estimated_output = max(DEFAULT_INTERACTIVE_ESTIMATED_OUTPUT_TOKENS, observed_output)
    max_tokens = _as_float(config.max_tokens)
    if max_tokens is not None and max_tokens != 0:
        estimated_output = min(max_tokens, estimated_output)
    safety = _as_float(config.interactive_throughput_safety_factor)
    scaled = estimated_output / throughput * max(2.0, safety if safety is not None else 2.0)
    return max(DEFAULT_INTERACTIVE_WALL_BUDGET_S, scaled)


def _apply_interactive_wall_budget(
    config: OneShotConfig,
    providers: list[Any] | tuple[Any, ...],
) -> OneShotConfig:
    """Materialize the resolved budget before the supervisor plan is built."""
    if config.max_wall_s is not None or not config.interactive:
        return config
    return replace(
        config,
        max_wall_s=interactive_wall_budget_s(
            config,
            providers,
            session_dir=config.session_root,
        ),
    )


def _stored_provider_environment(
    provider_name: str,
    auth_store: AuthStore | None = None,
    *,
    provider_config_path: str | Path | None = None,
) -> dict[str, str]:
    """Return one selected credential without changing ``os.environ``.

    The inline config key wins; otherwise the AuthStore entry for the
    provider is handed over under its configured ``api_key_env`` name, so a
    provider the readiness gate authorized via the store actually reaches
    the worker.
    """
    try:
        provider = next(
            provider
            for provider in load_providers(provider_config_path)
            if provider.name == provider_name
        )
    except StopIteration:
        raise ValueError("provider credential is not configured") from None
    if provider.api_key:
        return {provider.api_key_env: provider.api_key} if provider.api_key_env else {}
    store = auth_store if auth_store is not None else AuthStore()
    try:
        document = store.read()
    except AuthError as exc:
        raise ValueError("provider credential is not configured") from exc
    for credential in document.providers:
        if credential.provider == provider_name:
            if not provider.api_key_env:
                return {}
            return {provider.api_key_env: credential.api_key}
    raise ValueError("provider credential is not configured")


def _is_codex_oauth_provider(provider: Any) -> bool:
    """True when a provider authenticates via the Codex ChatGPT OAuth profile.

    Such providers carry an empty ``api_key_env`` (the config slice pins the
    profile and forbids env keys) and their credential lives in the OAuth
    store, never in the worker env — so the oneshot resolver must not try to
    look up an API key for them.
    """
    return getattr(provider, "auth", None) is AuthMode.CODEX_CHATGPT


def _oauth_doc_present(provider_name: str) -> bool:
    """Local-only check that the OAuth store holds an enabled session."""
    from cambium.oauth import OAuthStore

    record = OAuthStore().read_provider(provider_name)
    return record is not None and not record.disabled


def provider_credential_ready(provider: Any, auth_store: AuthStore) -> bool:
    """One credential-availability boundary over the separate stores.

    API-key providers are ready when their inline key is non-empty or the
    auth store holds an entry for them (matching doctor's coverage rule);
    ``none`` providers need no credential; OAuth providers are ready when the
    local OAuth store holds an enabled session. The function never returns a
    credential value and never changes process-global state. A store without
    a ``has_provider`` probe (e.g. a minimal test double) contributes no
    coverage; a corrupt store propagates instead of reading as uncovered.
    """
    if _is_codex_oauth_provider(provider):
        return _oauth_doc_present(provider.name)
    if getattr(provider, "auth", None) is AuthMode.NONE:
        return True
    if bool(getattr(provider, "api_key", None)):
        return True
    if not getattr(provider, "api_key_env", None):
        return False
    has_provider = getattr(auth_store, "has_provider", None)
    if has_provider is None:
        return False
    return bool(has_provider(provider.name))


def authorized_providers(
    providers: Sequence[ProviderConfig], auth_store: AuthStore | None = None
) -> list[ProviderConfig]:
    """Return the enabled providers with a usable credential, in config order.

    This is the single place that decides which provider identities a run may
    route to; the names are carried (not env-key names) so OAuth providers are
    never dropped and the supervisor/worker agree on the candidate set.
    """
    store = auth_store if auth_store is not None else AuthStore()
    return [
        provider
        for provider in providers
        if getattr(provider, "enabled", True) and provider_credential_ready(provider, store)
    ]


def _routing_state_path(config: OneShotConfig, repo: Path) -> Path:
    if config.routing_state_path is not None:
        return Path(config.routing_state_path).expanduser().resolve()
    return repo / ".cambium" / "routing-state.json"


def _routing_debt(config: OneShotConfig, repo: Path) -> dict[str, Any]:
    from .routing import DebtStore

    store = DebtStore(_routing_state_path(config, repo))
    store.load()
    return store.as_mapping()


def _report_provider_quarantine(providers: list[Any]) -> None:
    notice = provider_quarantine_notice(providers)
    if notice is not None:
        print(f"cambium: WARNING: {notice}", file=sys.stderr)
    quarantine_path = all_providers_quarantined_path(providers)
    if quarantine_path is not None:
        raise ValueError(f"all providers quarantined to {quarantine_path}; fix or remove entries")


def _eligible_authorized_providers(
    providers: Sequence[Any],
    store: AuthStore,
    routing_debt: Mapping[str, Any],
    *,
    allowed_names: Sequence[str] = (),
    allowed_models: Sequence[str] = (),
) -> list[Any]:
    from .routing import provider_exclusion_reason

    authorized = [
        provider
        for provider in authorized_providers(providers, store)
        if provider_exclusion_reason(provider, routing_debt) is None
    ]
    if allowed_names:
        authorized = [provider for provider in authorized if provider.name in allowed_names]
    if allowed_models:
        authorized = [provider for provider in authorized if provider.model in allowed_models]
    return authorized


def _validate_single_codex_oauth(authorized: Sequence[Any]) -> None:
    codex_authorized = [p for p in authorized if _is_codex_oauth_provider(p)]
    if len(codex_authorized) > 1:
        raise ValueError(
            "multiple codex_chatgpt providers have stored oauth sessions; "
            "only one is supported per run"
        )


def _collect_provider_env(
    authorized: Sequence[Any],
    store: AuthStore,
    config_path: Path | None,
) -> tuple[dict[str, str], tuple[str, ...]]:
    environment: dict[str, str] = {}
    env_keys: list[str] = []
    for candidate in authorized:
        if _is_codex_oauth_provider(candidate) or candidate.auth is AuthMode.NONE:
            continue
        environment.update(
            _stored_provider_environment(
                candidate.name, store, provider_config_path=config_path
            )
        )
        if candidate.api_key_env:
            env_keys.append(candidate.api_key_env)
    return environment, tuple(env_keys)


def _resolve_pool_provider(
    config: OneShotConfig,
    repo: Path,
    auth_store: AuthStore | None,
    routing_debt: Mapping[str, Any],
) -> tuple[OneShotConfig, dict[str, str]]:
    from .routing import provider_exclusion_reason

    config_path = provider_config_path(config, repo)
    try:
        providers = load_providers(config_path)
    except (OSError, ProviderSelectionError, ValueError) as exc:
        raise ValueError(f"provider selection failed: {exc}") from exc
    _report_provider_quarantine(providers)
    store = auth_store if auth_store is not None else AuthStore()
    authorized = _eligible_authorized_providers(
        providers,
        store,
        routing_debt,
        allowed_names=config.authorized_providers,
        allowed_models=config.model_candidates,
    )
    _validate_single_codex_oauth(authorized)
    if not authorized:
        exclusions = [
            f"{provider.name} ({reason})"
            for provider in providers
            if (reason := provider_exclusion_reason(provider, routing_debt)) is not None
        ]
        detail = "; excluded " + ", ".join(exclusions) if exclusions else ""
        raise ValueError(
            "no eligible provider with stored credentials; configure an API key or OAuth "
            f"session{detail}"
        )
    environment, provider_env_keys = _collect_provider_env(authorized, store, config_path)
    resolved = replace(
        config,
        provider=None,
        model=None,
        provider_config_path=config_path,
        authorized_providers=tuple(candidate.name for candidate in authorized),
        # The fanout model/tier are left to the supervisor's routing
        # resolution so the ledger balances the pick; the worker requires
        # a concrete (tier, model) which admission always writes before
        # spawn.
        fanout_config=_with_fanout_reasoning_effort(
            config.fanout_config, config.reasoning_effort
        ),
        provider_env_keys=provider_env_keys,
        model_candidates=tuple(sorted({candidate.model for candidate in authorized})),
    )
    return _apply_interactive_wall_budget(resolved, authorized), environment


def _resolve_env_key_providers(
    config: OneShotConfig,
    auth_store: AuthStore | None,
    routing_debt: Mapping[str, Any],
) -> tuple[OneShotConfig, dict[str, str]]:
    from .routing import provider_exclusion_reason

    environment: dict[str, str] = {}
    env_store = auth_store if auth_store is not None else AuthStore()
    candidates = [
        p
        for p in load_providers(config.provider_config_path)
        if p.api_key_env in config.provider_env_keys
    ]
    if set(config.provider_env_keys) - {p.api_key_env for p in candidates}:
        raise ValueError("provider credential is not configured")
    excluded = [
        f"{provider.name} ({reason})"
        for provider in candidates
        if (reason := provider_exclusion_reason(provider, routing_debt)) is not None
    ]
    if excluded:
        raise ValueError("provider credential lane is excluded: " + ", ".join(excluded))
    candidates = [
        provider
        for provider in candidates
        if provider_exclusion_reason(provider, routing_debt) is None
    ]
    for candidate in candidates:
        environment.update(
            _stored_provider_environment(
                candidate.name,
                env_store,
                provider_config_path=config.provider_config_path,
            )
        )
    return _apply_interactive_wall_budget(config, ()), environment


def _select_pinned_provider(
    providers: Sequence[Any],
    config: OneShotConfig,
    routing_debt: Mapping[str, Any],
) -> Any:
    from .routing import provider_exclusion_reason

    if config.provider is None and config.model is not None:
        model_matches = [
            candidate for candidate in providers if candidate.model == config.model
        ]
        exclusions = [
            f"{candidate.name} ({reason})"
            for candidate in model_matches
            if (reason := provider_exclusion_reason(candidate, routing_debt)) is not None
        ]
        matching = [
            candidate
            for candidate in model_matches
            if provider_exclusion_reason(candidate, routing_debt) is None
        ]
        if not matching and exclusions:
            raise ProviderSelectionError(
                f"no eligible provider for model {config.model!r}; excluded "
                + ", ".join(exclusions)
            )
        selected = select_provider(matching)
    else:
        selected = select_provider(providers, name=config.provider)
    exclusion = provider_exclusion_reason(selected, routing_debt)
    if exclusion is not None:
        raise ProviderSelectionError(
            f"provider selection: provider {selected.name!r} is excluded: {exclusion}"
        )
    return selected


def _resolve_pinned_provider(
    config: OneShotConfig,
    repo: Path,
    auth_store: AuthStore | None,
    routing_debt: Mapping[str, Any],
) -> tuple[OneShotConfig, dict[str, str]]:
    config_path = provider_config_path(config, repo)
    try:
        providers = load_providers(config_path)
        _report_provider_quarantine(providers)
        selected = _select_pinned_provider(providers, config, routing_debt)
    except (OSError, ProviderSelectionError, ValueError) as exc:
        raise ValueError(f"provider selection failed: {exc}") from exc

    # AUDIT-001: an explicitly selected provider must be authorized before it
    # can become the pinned primary. Otherwise a credentialed sibling could
    # be handed to the worker while the selected provider silently fell back.
    # Authorization covers inline keys and AuthStore entries alike; OAuth
    # providers are the intentional exception to the key check since their
    # credential is an OAuth document, not an api_key_env key.
    store = auth_store if auth_store is not None else AuthStore()
    authorized = _eligible_authorized_providers(
        providers,
        store,
        routing_debt,
        allowed_names=config.authorized_providers,
    )
    if not any(candidate.name == selected.name for candidate in authorized):
        raise ValueError(
            f"selected provider {selected.name!r} is not authorized: credential is unavailable"
        )

    effective_model = config.model if config.model is not None else selected.model
    if not isinstance(effective_model, str) or not effective_model.strip():
        raise ValueError(f"provider {selected.name!r} has no configured model")
    if config.provider is None and selected.model != effective_model:
        raise ValueError(
            f"model {effective_model!r} is not configured for provider {selected.name!r}"
        )

    # The selected provider is the pinned primary. Keep every enabled,
    # credential-ready provider in the authorization carrier: Diffundo uses
    # that bounded set to substitute after endpoint-death or timeout evidence,
    # with same-tier candidates before other tiers. A sibling without its
    # credential is never handed to the worker.
    _validate_single_codex_oauth(authorized)
    fanout_config = _with_fanout_reasoning_effort(config.fanout_config, config.reasoning_effort)
    fanout_config["tier"] = selected.tier.value
    fanout_config["model"] = effective_model
    environment, provider_env_keys = _collect_provider_env(authorized, store, config_path)
    resolved = replace(
        config,
        provider=selected.name,
        model=effective_model,
        assigned_provider=selected.name,
        provider_config_path=config_path,
        authorized_providers=tuple(candidate.name for candidate in authorized),
        provider_env_keys=provider_env_keys,
        model_candidates=tuple(sorted({candidate.model for candidate in authorized})),
        fanout_config=fanout_config,
    )
    # Interactive budgeting should account for the ready fallback pool too;
    # the selected provider remains the pinned primary in ``assigned_provider``.
    return _apply_interactive_wall_budget(resolved, authorized), environment


def resolve_provider(
    config: OneShotConfig,
    repo: Path,
    auth_store: AuthStore | None = None,
) -> tuple[OneShotConfig, dict[str, str]]:
    """Resolve the provider pool or explicit pin and prepare credential handoff.

    ``auth_store`` is injected for callers that own their credential store
    (tests, sandboxes); the production default is the real ``AuthStore``.
    """
    marker_mode = (
        config.provider is None
        and config.model is None
        and config.fanout_config is None
        and config.target_file is not None
        and config.marker is not None
    )
    if marker_mode:
        return config, {}

    routing_debt = _routing_debt(config, repo)

    use_pool = (
        config.provider is None
        and config.model is None
        and (
            (config.fanout_config is None and not config.provider_env_keys)
            or bool(config.model_candidates)
        )
    )
    if use_pool:
        return _resolve_pool_provider(config, repo, auth_store, routing_debt)

    if (
        config.fanout_config is not None
        and config.provider is None
        and not config.provider_env_keys
    ):
        raise ValueError("provider mode requires a selected provider")

    if config.provider is None and config.provider_env_keys:
        return _resolve_env_key_providers(config, auth_store, routing_debt)

    return _resolve_pinned_provider(config, repo, auth_store, routing_debt)


def allocate_session_dir(repo: str | Path) -> Path:
    """Allocate a fresh session leaf under the repository's session root."""
    root = default_session_root(repo)
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    with suppress(OSError):
        os.chmod(root, 0o700)
    return Path(tempfile.mkdtemp(prefix="run-", dir=root))


def default_session_branch(session_dir: Path) -> str:
    """Return a stable, private branch name for one concrete session leaf."""
    suffix = sha256(str(session_dir).encode("utf-8")).hexdigest()[:16]
    return f"cambium-oneshot-{suffix}"


def _oneshot_branch_for_cleanup(
    config: OneShotConfig, plan: dict[str, Any], session_dir: Path
) -> str | None:
    """Return the generated branch owned by this one-shot, if any."""
    if config.branch is not None:
        return None
    tasks = plan.get("tasks")
    if not isinstance(tasks, list) or len(tasks) != 1:
        return None
    task = tasks[0]
    if not isinstance(task, dict):
        return None
    branch = task.get("branch")
    if branch != default_session_branch(session_dir):
        return None
    return branch


def _delete_oneshot_branch(repo: Path, branch: str) -> None:
    """Delete one generated branch, treating an absent branch as success."""
    present = _git(repo, "show-ref", "--verify", "--quiet", f"refs/heads/{branch}")
    if present.returncode == 1:
        return
    if present.returncode != 0:
        detail = (present.stderr + present.stdout).strip()[:512]
        raise RuntimeError(f"branch lookup failed: {detail or f'git exit {present.returncode}'}")
    deleted = _git(repo, "branch", "-D", "--", branch)
    if deleted.returncode != 0:
        detail = (deleted.stderr + deleted.stdout).strip()[:512]
        raise RuntimeError(f"branch deletion failed: {detail or f'git exit {deleted.returncode}'}")


def _delete_routing_state_lock(lock_path: Path) -> None:
    """Remove the transient lock next to the durable routing-state file."""
    with suppress(FileNotFoundError):
        lock_path.unlink()


def _warn_oneshot_cleanup(target: str, error: Exception) -> None:
    """Report cleanup trouble without changing the successful run verdict."""
    detail = str(error).strip().replace("\n", " ")[:512]
    print(
        f"cambium: WARN: could not clean up {target}{f': {detail}' if detail else ''}",
        file=sys.stderr,
    )


_PLAN_TUNING_FIELDS: tuple[str, ...] = (
    "max_transcript_chars",
    "rolling_compact",
    "rolling_compact_threshold_high",
    "cast_policy",
)


def _apply_optional_plan_fields(
    spec: dict[str, Any], config: OneShotConfig, target_repo: Path
) -> None:
    if config.provider is not None:
        spec["_provider_pinned"] = True
    if config.prompt_policy is not None:
        spec["prompt_policy"] = dict(config.prompt_policy)
    for name in _PLAN_TUNING_FIELDS:
        value = getattr(config, name)
        if value is not None:
            spec[name] = dict(value) if isinstance(value, Mapping) else value
    if config.authorized_providers:
        spec["authorized_providers"] = list(config.authorized_providers)
    if config.assigned_provider is not None:
        spec["assigned_provider"] = config.assigned_provider
    if config.model_candidates:
        spec["model_candidates"] = list(config.model_candidates)
    if config.fanout_config is not None:
        spec["fanout_config"] = _with_fanout_reasoning_effort(
            config.fanout_config, config.reasoning_effort
        )
    if config.provider_config_path is not None and config.fanout_config is not None:
        spec["provider_config_path"] = str(Path(config.provider_config_path).resolve())
    base_commit = config.base_commit
    if base_commit is None:
        base_commit = _git_stdout(target_repo, "rev-parse", "--verify", "refs/heads/main^{commit}")
    if base_commit is not None:
        spec["base_commit"] = base_commit
    if config.target_file is not None:
        spec["target_file"] = config.target_file
    if config.marker is not None:
        spec["marker"] = config.marker
        # Marker one-shots have no provider: they explicitly opt into the
        # protocol-fixture worker instead of the fail-closed real worker.
        spec["worker"] = str(Path(__file__).resolve().parents[2] / "scripts" / "fake_worker.py")


def build_plan(
    config: OneShotConfig,
    repo: Path | None = None,
    session_dir: Path | None = None,
) -> dict[str, Any]:
    """Map one resolved config to the supervisor's one-task plan."""
    target_repo = resolve_repo(config.repo) if repo is None else Path(repo).resolve()
    _reject_nested_ephemeral(target_repo)
    target_session = (
        Path(session_dir).expanduser().resolve()
        if session_dir is not None
        else (
            Path(config.session_root).expanduser().resolve()
            if config.session_root is not None
            else default_session_root(target_repo)
        )
    )
    if config.session_mode is SessionMode.RESUME:
        admit_session(config, target_session)
    effective_wall_s = interactive_wall_budget_s(
        config,
        session_dir=target_session,
    )
    max_restarts = config.max_restarts
    if max_restarts is None:
        max_restarts = 1
    task_id = config.task_id or "oneshot"
    worktree = (
        Path(config.worktree_path).expanduser().resolve()
        if config.worktree_path is not None
        else target_session / "wt"
    )
    branch = config.branch if config.branch is not None else default_session_branch(target_session)
    spec: dict[str, Any] = {
        "task_id": task_id,
        "task": config.prompt,
        "repo": str(target_repo),
        "worktree_path": str(worktree),
        "branch": branch,
        "worker": config.worker,
        "provider_env_keys": list(config.provider_env_keys),
        "max_wall_s": effective_wall_s,
        "max_tokens": _as_int(config.max_tokens, DEFAULT_MAX_TOKENS),
        "max_turns": _as_int(config.max_turns, DEFAULT_MAX_TURNS),
        "max_restarts": max_restarts,
        "session_mode": config.session_mode.value,
    }
    _apply_optional_plan_fields(spec, config, target_repo)
    return {"tasks": [spec]}


def admit_session(config: OneShotConfig, session_dir: Path) -> None:
    """One session-admission policy for every entry point (AUDIT-002).

    NEW refuses a leaf that already holds run artifacts (a fresh one-shot
    must never overwrite a used session); RESUME re-runs an existing leaf
    (used by `session resume`). The supervisor re-verifies the NEW contract
    under the admission lock; this function is the single source for the
    policy so run/REPL/TUI/resume cannot diverge.
    """
    path = Path(session_dir).expanduser().resolve()
    if config.session_mode is SessionMode.RESUME:
        artifacts = (
            path / "plan.json",
            path / ".cambium" / "events.db",
            path / ".cambium" / "result.json",
        )
        if not path.is_dir() or not any(artifact.is_file() for artifact in artifacts):
            raise ValueError(
                "one-shot resume requires an existing session with plan.json or "
                f"run artifacts: {path}"
            )
        return
    reject_reused_session(path)


async def run_oneshot(config: OneShotConfig, on_event: EventSink | None = None) -> PlanResult:
    """Run one prompt through exactly one supervisor plan."""
    repo = resolve_repo(config.repo)
    _reject_nested_ephemeral(repo)
    preflight(config, repo)
    explicit_session_dir = (
        Path(config.session_root).expanduser().resolve()
        if config.session_root is not None
        else None
    )
    if explicit_session_dir is not None:
        preflight(config, repo, explicit_session_dir)
        admit_session(config, explicit_session_dir)
    elif config.session_mode is SessionMode.RESUME:
        raise ValueError("one-shot resume requires an explicit existing session directory")

    resolved, provider_environment = resolve_provider(config, repo)
    session_dir = (
        explicit_session_dir if explicit_session_dir is not None else allocate_session_dir(repo)
    )
    _LAST_SESSION_DIR.set(session_dir)
    preflight(resolved, repo, session_dir)
    plan = build_plan(resolved, repo, session_dir)
    oneshot_branch = _oneshot_branch_for_cleanup(resolved, plan, session_dir)
    # The usage-debt ledger is repo-scoped by default so real runs keep
    # cross-session burn per repository without touching a user-global file;
    # tests against temporary repos are isolated automatically.
    routing_state_path = _routing_state_path(resolved, repo)
    routing_state_lock_path = Path(routing_state_path).with_name(
        f".{Path(routing_state_path).name}.lock"
    )
    reject_reused = resolved.session_mode is SessionMode.NEW
    if provider_environment:
        result = await supervisor.run_plan(
            session_dir,
            plan,
            on_event=on_event,
            provider_environment=provider_environment,
            routing_state_path=routing_state_path,
            reject_reused_session=reject_reused,
            context_reuse=resolved.context_reuse,
        )
    else:
        result = await supervisor.run_plan(
            session_dir,
            plan,
            on_event=on_event,
            routing_state_path=routing_state_path,
            reject_reused_session=reject_reused,
            context_reuse=resolved.context_reuse,
        )
    if result.exit_code == 0 and oneshot_branch is not None:
        try:
            _delete_oneshot_branch(repo, oneshot_branch)
        except Exception as exc:  # noqa: BLE001 - cleanup must not fail publication
            _warn_oneshot_cleanup(f"one-shot branch {oneshot_branch!r}", exc)
    if result.exit_code == 0:
        try:
            _delete_routing_state_lock(routing_state_lock_path)
        except Exception as exc:  # noqa: BLE001 - cleanup must not fail publication
            _warn_oneshot_cleanup(f"routing-state lock {routing_state_lock_path!s}", exc)
    return result
