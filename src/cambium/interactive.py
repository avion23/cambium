"""Persistent interactive-session coordination for REPL and TUI frontends.

The supervisor still owns one immutable worker session per submitted prompt.
This module links those leaves into one long semantic branch by carrying the
latest immutable context checkpoint forward.  A cache-compatible continuation
uses the exact ``context_fork`` descriptor and provider/model lease; the same
checkpoint is also supplied as ``summary_trunk_ref`` so an incompatible provider
can still recover the provider-neutral semantic trunk without pretending that
its KV cache is warm.

The coordinator is deliberately small and single-writer.  Frontends call
``prepare_turn`` -> ``observe_event`` -> ``complete_turn``.
No worker or renderer mutates the branch head directly.
"""

from __future__ import annotations

import copy
import os
import time
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from typing import TYPE_CHECKING, Any

from . import oneshot
from .interactive_state import (
    BRANCH_GENERATION_FIELD,
    BRANCH_START_TURN_FIELD,
    CONTEXT_KINDS,
    INTERACTIVE_SCHEMA,
    INTERACTIVE_TASK_ID,
    LOCK_NAME,
    MANIFEST_NAME,
    ContextSeed,
    InteractiveSessionError,
    InteractiveSessionLock,
    advance_manifest_anchor,
    atomic_json,
    confined_session_path,
    context_seed_from_event,
    copy_seed,
    durable_mtime,
    durable_turn_evidence,
    event_payload,
    fork_descriptor,
    has_durable_state,
    interactive_plan_task,
    is_reconnectable,
    iter_durable_context_seeds,
    listed_turn_dirs,
    parse_manifest_counters,
    parse_manifest_model_preferences,
    parse_manifest_seed,
    parse_optional_preference,
    read_interactive_manifest,
    read_manifest_document,
    target_generation,
)
from .interactive_state import (
    InteractiveSessionBusyError as InteractiveSessionBusyError,
)
from .oneshot import OneShotConfig, SessionMode
from .provider_config import Protocol, load_providers, normalize_protocol_reasoning_effort
from .store import EventStore, StoreError
from .summary_trunk import (
    SummaryEntry,
    SummaryTrunkError,
    entry_mapping,
    is_k0_entry,
    partition_summary_trunk,
    rollover_summary_trunk,
    summary_entries,
)

if TYPE_CHECKING:
    from .diffundo import ProviderConfig


def _normalized_reasoning(protocol_raw: Any, effort: Any) -> str | None:
    if not isinstance(effort, str) or not effort.strip():
        return None
    stripped = effort.strip()
    if not isinstance(protocol_raw, str):
        return stripped
    try:
        proto = Protocol(protocol_raw)
    except ValueError:
        return stripped
    return normalize_protocol_reasoning_effort(proto, stripped)


def _write_rollover_manifest(
    checkpoint_root: Path,
    *,
    task_id: str,
    generation: int,
    k0: SummaryEntry,
    source_entries: Sequence[SummaryEntry],
    redacted: bool,
) -> Path:
    """Durably retain the exact source projection before publishing K0."""
    from .checkpoints import (
        canonical_json_bytes,
        publish_immutable_checkpoint,
        safe_task_id,
        sha256_hex,
    )

    payload: dict[str, Any] = {
        "schema": "cambium.cast-rollover.v1",
        "task_id": task_id,
        "generation": generation,
        "source_sha256": k0.source_sha256,
        "through_turn": k0.through_turn,
        "entries": [entry_mapping(entry) for entry in source_entries],
        "redacted": redacted,
    }
    content_bytes = canonical_json_bytes(payload)
    content_digest = sha256_hex(content_bytes)[:16]
    path = (
        checkpoint_root
        / safe_task_id(task_id)
        / "rollovers"
        / f"k0-{k0.through_turn:06d}-{k0.source_sha256[:16]}-{content_digest}.json"
    )
    publish_immutable_checkpoint(path, content_bytes.decode("utf-8"))
    return path


@dataclass(frozen=True, slots=True)
class BranchHead:
    """One durable checkpoint head discovered in an interactive turn log."""

    turn: int
    epoch: int
    checkpoint_ref: str
    source_session: Path
    current: bool


@dataclass(frozen=True, slots=True)
class InteractiveTurn:
    """Prepared one-shot leaf belonging to one long interactive branch."""

    number: int
    session_dir: Path
    config: OneShotConfig
    context_fork: dict[str, Any] | None
    summary_trunk_ref: str | None
    branch_generation: int
    branch_start_turn: int


class InteractiveSession:
    """Single-writer semantic branch spanning many one-shot supervisor leaves."""

    def __init__(self, config: OneShotConfig) -> None:
        # Keep the interactive marker at the frontend boundary.  A caller may
        # construct ``InteractiveSession(OneShotConfig())`` directly (without
        # going through the CLI), and those turns must still receive the
        # throughput-aware default instead of the one-shot fallback.
        from .prompts import load_policy, validate_policy

        self._base_config = replace(config, interactive=True)
        self.repo = oneshot.resolve_repo(config.repo)
        if config.session_root is None:
            self.root = oneshot.allocate_session_dir(self.repo)
        else:
            self.root = Path(config.session_root).expanduser().resolve()
        self._manifest_path = self.root / ".cambium" / MANIFEST_NAME
        self._lock = InteractiveSessionLock(self.root / ".cambium" / LOCK_NAME)
        self._reset_durable_state()
        self._lock_acquired = False
        self._load_manifest()
        selected = self._base_config.prompt_policy
        self._base_config = replace(
            self._base_config,
            prompt_policy=validate_policy(selected) if selected is not None else load_policy(),
        )
        self._load_durable_head()
        self._reconcile_provider_preference(persist=False)

    @classmethod
    def latest_for_repo(cls, repo: Path) -> Path | None:
        """Return the newest reconnectable interactive root for ``repo``.

        Ordinary one-shot leaves share the repository session root, so the
        interactive manifest is the type marker.  A manifest alone is not
        enough to resume: at least one durable event database or checkpoint
        must exist, which avoids reopening an abandoned empty allocation.
        """
        repo = Path(repo).expanduser().resolve()
        sessions = oneshot.default_session_root(repo)
        if not sessions.is_dir():
            return None
        candidates: list[tuple[tuple[int, int, str], Path]] = []
        for child in sessions.iterdir():
            if not is_reconnectable(child, repo):
                continue
            document = read_manifest_document(child / ".cambium" / MANIFEST_NAME)
            if document is None:
                continue
            turn = document["turn"]
            candidates.append(((durable_mtime(child), turn, child.name), child.resolve()))
        return max(candidates, key=lambda item: item[0])[1] if candidates else None

    @classmethod
    def resolve_continue_session(cls, repo: str | Path, value: str | Path | None) -> Path:
        """Resolve an explicit continuation target without allocating a session."""
        repo_path = oneshot.resolve_repo(repo)
        if value is None or not str(value).strip():
            latest = cls.latest_for_repo(repo_path)
            if latest is None:
                raise InteractiveSessionError(
                    "no previous interactive session is available to continue"
                )
            return latest

        requested = Path(value).expanduser()
        value_text = os.fspath(value)
        if (
            not requested.is_absolute()
            and requested.parent == Path(".")
            and not value_text.startswith(".")
            and not requested.is_dir()
        ):
            requested = oneshot.default_session_root(repo_path) / requested
        candidate = confined_session_path(requested, oneshot.default_session_root(repo_path))
        if not is_reconnectable(candidate, repo_path):
            raise InteractiveSessionError(f"no resumable interactive session found at {candidate}")
        return candidate

    def acquire(self) -> None:
        """Own the interactive root until :meth:`release` is called."""
        if self._lock_acquired:
            return
        self._lock.acquire()
        try:
            try:
                os.chmod(self.root, 0o700)
            except OSError:
                pass
            self._reload_durable_state()
        except BaseException:
            self._lock.release()
            raise
        self._lock_acquired = True

    def release(self) -> None:
        """Release the interactive root lock, including after normal exit."""
        self._lock.release()
        self._lock_acquired = False

    @property
    def lock_path(self) -> Path:
        return self._lock.path

    @property
    def recovered_stale_lock(self) -> bool:
        return self._lock.recovered_stale

    @property
    def reconnected(self) -> bool:
        return self._reconnected

    @property
    def last_epoch(self) -> int:
        return self._last_epoch

    @property
    def last_checkpoint(self) -> str | None:
        return self._last_checkpoint

    def __enter__(self) -> InteractiveSession:
        self.acquire()
        return self

    def __exit__(self, _exc_type: Any, _exc: Any, _traceback: Any) -> None:
        self.release()

    @property
    def turn(self) -> int:
        return self._turn

    @property
    def seed(self) -> ContextSeed | None:
        return self._seed

    @property
    def branch_generation(self) -> int:
        return self._branch_generation

    @property
    def branch_start_turn(self) -> int:
        return self._branch_start_turn

    def active_turn_dirs(self) -> tuple[Path, ...]:
        """Completed turn leaves belonging to the current semantic branch."""
        return tuple(
            turn_dir
            for number, turn_dir in listed_turn_dirs(self.root)
            if self._branch_start_turn < number <= self._turn
        )

    @property
    def provider(self) -> str | None:
        if self._provider_preference is not None:
            return self._provider_preference
        return self._seed.provider if self._seed is not None else self._base_config.provider

    @property
    def model(self) -> str | None:
        if self._model_preference is not None:
            return self._model_preference
        return self._seed.model if self._seed is not None else self._base_config.model

    def _manifest_document(self) -> dict[str, Any]:
        seed: dict[str, Any] | None = None
        if self._seed is not None:
            seed = {**asdict(self._seed), "source_session": str(self._seed.source_session)}
        return {
            "schema": INTERACTIVE_SCHEMA,
            "repo": str(self.repo),
            "turn": self._turn,
            "branch_generation": self._branch_generation,
            "branch_start_turn": self._branch_start_turn,
            "prompt_policy": self._base_config.prompt_policy,
            "seed": seed,
            "provider_preference": self._provider_preference,
            "model_preference": self._model_preference,
            "model_preferences": dict(self._model_preferences),
        }

    def _write_manifest(self) -> None:
        atomic_json(self._manifest_path, self._manifest_document())

    def _reset_durable_state(self) -> None:
        self._turn = 0
        self._branch_generation = 1
        self._branch_start_turn = 0
        self._seed: ContextSeed | None = None
        self._pending_seed: ContextSeed | None = None
        self._pending_serving_preference: tuple[str, str | None, bool] | None = None
        self._stale_seed_error: str | None = None
        self._last_epoch = 0
        self._last_checkpoint: str | None = None
        self._provider_preference: str | None = None
        self._model_preference: str | None = None
        self._model_preferences: dict[str, str] = {}
        self._serving_turn: int | None = None
        self._reconnected = self._manifest_path.is_file() and has_durable_state(self.root)

    def _reload_durable_state(self) -> None:
        """Refresh state after taking ownership of the frontend lock."""
        self._reset_durable_state()
        self._load_manifest()
        self._reconcile_successful_orphans()
        self._load_durable_head()
        self._reconcile_provider_preference()

    def _load_manifest(self) -> None:
        if not self._manifest_path.is_file():
            return
        document = read_interactive_manifest(self._manifest_path, self.repo)
        max_listed_turn = max(
            (number for number, _turn_dir in listed_turn_dirs(self.root)),
            default=0,
        )
        self._turn, self._branch_generation, self._branch_start_turn = parse_manifest_counters(
            document, max_listed_turn
        )
        if "prompt_policy" in document:
            from .prompts import validate_policy

            self._base_config = replace(
                self._base_config, prompt_policy=validate_policy(document["prompt_policy"])
            )
        self._provider_preference = parse_optional_preference(
            document.get("provider_preference"), "interactive provider preference is invalid"
        )
        self._model_preference = parse_optional_preference(
            document.get("model_preference"), "interactive model preference is invalid"
        )
        self._model_preferences = parse_manifest_model_preferences(
            document.get("model_preferences", {})
        )
        try:
            self._seed = parse_manifest_seed(document.get("seed"))
            self._stale_seed_error = None
        except InteractiveSessionError as exc:
            if str(exc) != "interactive seed checkpoint is missing":
                raise
            self._seed = None
            self._stale_seed_error = str(exc)

    def _reconcile_successful_orphans(self) -> None:
        """Adopt only contiguous turns proven successful before frontend death."""
        adopted = False
        while True:
            turn_dir = self._turn_dir(self._turn + 1)
            if not turn_dir.exists():
                break
            successful, seed = durable_turn_evidence(
                turn_dir,
                branch_generation=self._branch_generation,
                branch_start_turn=self._branch_start_turn,
                require_context=False,
                expected_repo=self.repo,
            )
            if not successful:
                break
            self._turn += 1
            self._seed = seed
            adopted = True
        if adopted:
            self._pending_seed = None
            self._reconnected = True
            self._write_manifest()

    def _load_durable_head(self) -> None:
        """Recover a continuation head only from corroborated durable context events."""
        manifest_seed = self._seed
        self._seed = None
        self._last_epoch = 0
        self._last_checkpoint = None
        if manifest_seed is None:
            return

        listed_sources = {turn_dir.resolve() for _number, turn_dir in listed_turn_dirs(self.root)}
        source_resolved = manifest_seed.source_session.resolve()
        if source_resolved not in listed_sources:
            return

        manifest_anchor: ContextSeed | None = None
        manifest_anchor_seen = False
        anchor_generation: int | None = None
        for event, payload, candidate in iter_durable_context_seeds(manifest_seed.source_session):
            was_seen = manifest_anchor_seen
            manifest_anchor, manifest_anchor_seen = advance_manifest_anchor(
                manifest_seed,
                manifest_anchor,
                manifest_anchor_seen,
                event,
                payload,
                candidate,
                expected_generation=anchor_generation,
            )
            if not was_seen and manifest_anchor_seen:
                anchor_generation = target_generation(event, payload)

        if manifest_anchor is not None:
            self._seed = manifest_anchor
            self._last_epoch = manifest_anchor.epoch
            self._last_checkpoint = manifest_anchor.checkpoint_ref

    def resume_summary(self) -> str:
        """Describe the durable state that will be attached on startup."""
        checkpoint = self._last_checkpoint or "none"
        return (
            "Detected prior interactive session; resuming durable state: "
            f"turns={self._turn} last_epoch={self._last_epoch} "
            f"last_checkpoint={checkpoint}. {self.describe()}"
        )

    def reset(self) -> None:
        """Start a fresh semantic branch while retaining old turn artifacts."""
        from .prompts import load_policy

        self._base_config = replace(self._base_config, prompt_policy=load_policy())
        self._seed = None
        self._pending_seed = None
        self._pending_serving_preference = None
        self._stale_seed_error = None
        self._last_epoch = 0
        self._last_checkpoint = None
        self._branch_generation += 1
        self._branch_start_turn = self._turn
        self._write_manifest()

    def fork(self) -> str:
        """Start a new branch whose first turn reuses the current checkpoint."""
        if self._seed is None:
            raise InteractiveSessionError("cannot fork: no successful checkpoint is available")
        self._pending_seed = None
        self._pending_serving_preference = None
        self._branch_generation += 1
        self._branch_start_turn = self._turn
        self._write_manifest()
        return (
            f"forked branch generation={self._branch_generation} from "
            f"epoch={self._seed.epoch} checkpoint={self._seed.checkpoint_ref}"
        )

    def branch_heads(self) -> tuple[BranchHead, ...]:
        """Return durable checkpoint heads for every completed branch turn."""
        heads: list[BranchHead] = []
        for turn, turn_dir in listed_turn_dirs(self.root):
            plan_path = turn_dir / "plan.json"
            parsed_plan = interactive_plan_task(
                plan_path,
                turn=turn,
            )
            if parsed_plan is None:
                continue
            task, _requires_context = parsed_plan
            generation = task[BRANCH_GENERATION_FIELD]
            branch_start = task[BRANCH_START_TURN_FIELD]
            valid, seed = durable_turn_evidence(
                turn_dir,
                branch_generation=generation,
                branch_start_turn=branch_start,
                turn=turn,
                require_context=True,
                expected_repo=self.repo,
                allow_post_terminal_context=True,
            )
            if not valid or seed is None:
                continue
            current = (
                self._seed is not None
                and self._seed.source_session == turn_dir.resolve()
                and self._seed.checkpoint_ref == seed.checkpoint_ref
            )
            heads.append(
                BranchHead(
                    turn=turn,
                    epoch=seed.epoch,
                    checkpoint_ref=seed.checkpoint_ref,
                    source_session=turn_dir,
                    current=current,
                )
            )
        return tuple(heads)

    def _load_configured_providers(self) -> list[ProviderConfig]:
        return load_providers(oneshot.provider_config_path(self._base_config, self.repo))

    def eligible_provider_models(self) -> tuple[tuple[str, str], ...]:
        """Return enabled, credential-ready provider/model pairs.

        Credential readiness delegates to the same helper used by
        :func:`oneshot.resolve_provider`. This method only exposes provider
        names and configured model ids, never credential values or environment
        variable names.
        """
        authorized = oneshot.authorized_providers(self._load_configured_providers())
        return tuple(
            (candidate.name, candidate.model)
            for candidate in authorized
            if isinstance(candidate.name, str)
            and candidate.name
            and isinstance(candidate.model, str)
            and candidate.model
        )

    def _configured_model(self, provider: str) -> str | None:
        """Return a provider's declared model without checking credentials."""
        try:
            for candidate in self._load_configured_providers():
                if candidate.name == provider and isinstance(candidate.model, str):
                    return candidate.model or None
        except (OSError, ValueError):
            pass
        return None

    def _has_explicit_model_preference(self) -> bool:
        """Return whether the current pair came from an interactive ``/model`` command."""
        provider = self.provider
        model = self.model
        return (
            provider is not None
            and model is not None
            and self._model_preferences.get(provider) == model
        )

    def _set_serving_preference(
        self,
        provider: str,
        model: str | None,
        *,
        force: bool = False,
        persist: bool = True,
    ) -> None:
        """Persist an actual serving pair unless ``/model`` explicitly pinned one."""
        if not isinstance(provider, str) or not provider:
            return
        if self._pending_seed is not None:
            self._pending_seed = replace(self._pending_seed, provider=provider, model=model)
        if not force and self._has_explicit_model_preference():
            return
        changed = self._provider_preference != provider or self._model_preference != model
        self._provider_preference = provider
        self._model_preference = model
        if changed and persist:
            self._write_manifest()

    def _reconcile_provider_preference(self, *, persist: bool = True) -> None:
        """Drop an unavailable or incompatible persisted provider/model pin."""
        provider = self.provider
        if provider is None:
            return
        try:
            configured = self._load_configured_providers()
            configured_names = {
                candidate.name
                for candidate in configured
                if isinstance(candidate.name, str) and candidate.name
            }
            # Checkpoint fixtures and custom callers may carry provider names
            # that are not in the local provider file.  There is no declared
            # replacement model for those names, so leave the pair alone.
            if provider not in configured_names:
                return
            options = self.eligible_provider_models()
        except (OSError, ValueError):
            return
        if not options:
            return
        selected = next(
            ((name, model) for name, model in options if name == provider),
            options[0],
        )
        if selected[0] != provider or self.model is None:
            self._set_serving_preference(*selected, force=True, persist=persist)
        elif (
            selected[1] != self.model
            and not self._has_explicit_model_preference()
            and self._base_config.model is None
        ):
            self._set_serving_preference(*selected, force=True, persist=persist)

    def _record_serving_preference(
        self,
        turn: InteractiveTurn,
        provider: str,
        model: str | None,
        *,
        force: bool = False,
    ) -> None:
        """Record a provider/model that served this turn; persist only on success."""
        self._serving_turn = turn.number
        if (
            isinstance(turn.config.model, str)
            and turn.config.model
            and provider == turn.config.provider
        ):
            model = turn.config.model
        else:
            declared_model = self._configured_model(provider)
            if declared_model is not None:
                model = declared_model
            elif not isinstance(model, str) or not model:
                model = None
        if self._pending_seed is not None:
            self._pending_seed = replace(self._pending_seed, provider=provider, model=model)
        self._pending_serving_preference = (provider, model, force)

    def _serving_observation_allowed(
        self,
        provider: str,
        *,
        call_kind: Any = None,
        failure_reason: Any = None,
        fell_back_from: Any = None,
    ) -> tuple[bool, bool]:
        """Return whether serving evidence may move coding ownership and whether to force it."""
        if failure_reason is not None or call_kind == "summary":
            return False, False
        incumbent = self.provider
        if incumbent is None or provider == incumbent:
            return True, False
        genuine_fallback = (
            call_kind == "agent" and isinstance(fell_back_from, str) and fell_back_from == incumbent
        )
        return genuine_fallback, genuine_fallback

    def observe_result(self, turn: InteractiveTurn, result: Any) -> None:
        """Record only successful root coding service, including genuine fallback."""
        if not isinstance(turn, InteractiveTurn):
            raise InteractiveSessionError("interactive result requires a prepared turn")
        results = getattr(result, "results", None)
        item = results[0] if isinstance(results, tuple | list) and results else result
        if getattr(item, "task_id", None) != turn.config.task_id:
            return
        if getattr(item, "status", None) != "succeeded":
            return
        provider = getattr(item, "provider", None)
        if not isinstance(provider, str) or not provider:
            return
        model = getattr(item, "model", None)
        allowed, force = self._serving_observation_allowed(
            provider,
            call_kind="agent",
            fell_back_from=getattr(item, "fell_back_from", None),
        )
        if allowed and (
            provider != self.provider or (isinstance(model, str) and model != self.model)
        ):
            self._record_serving_preference(turn, provider, model, force=force)

    def set_model_preference(self, value: str) -> str:
        """Validate and persist a provider/model preference for later turns."""
        target = value.strip()
        if not target or any(character.isspace() for character in target):
            return "model: expected PROVIDER or PROVIDER:MODEL"

        requested_provider: str | None = None
        requested_model: str | None = None
        if ":" in target:
            requested_provider, requested_model = target.split(":", 1)
            if not requested_provider or not requested_model:
                return "model: expected PROVIDER or PROVIDER:MODEL"
        else:
            requested_provider = target

        try:
            options = self.eligible_provider_models()
            configured_names = {
                candidate.name
                for candidate in self._load_configured_providers()
                if isinstance(candidate.name, str) and candidate.name
            }
        except (OSError, ValueError) as exc:
            return f"model: provider config/auth unavailable ({exc})"

        provider_config_path = "~/.config/cambium/providers.json"
        try:
            provider_config_path = str(oneshot.provider_config_path(self._base_config, self.repo))
        except (OSError, ValueError):
            pass

        if requested_model is None:
            provider_options = [
                (provider, model) for provider, model in options if provider == requested_provider
            ]
            if provider_options:
                stored_model = self._model_preferences.get(requested_provider)
                requested_model = (
                    stored_model
                    if isinstance(stored_model, str) and stored_model
                    else provider_options[0][1]
                )
            elif requested_provider in configured_names:
                return (
                    f"model: provider {requested_provider!r} is not eligible "
                    f"(disabled or credential unavailable); add/change the entry in "
                    f"{provider_config_path} then rerun /model"
                )
            else:
                current_provider = self.provider
                if current_provider is None:
                    return (
                        "model: expected an eligible provider or PROVIDER:MODEL "
                        "(routing is currently automatic)"
                    )
                requested_provider = current_provider
                requested_model = target

        if requested_provider is None or requested_model is None:
            return "model: expected PROVIDER or PROVIDER:MODEL"
        if not any(provider == requested_provider for provider, _model in options):
            return (
                f"model: provider {requested_provider!r} is not eligible "
                f"(disabled or credential unavailable); add/change the entry in "
                f"{provider_config_path} then rerun /model"
            )

        unchanged = self.provider == requested_provider and self.model == requested_model
        changed = (
            not unchanged
            or self._provider_preference != requested_provider
            or self._model_preference != requested_model
            or self._model_preferences.get(requested_provider) != requested_model
        )
        self._provider_preference = requested_provider
        self._model_preference = requested_model
        self._model_preferences[requested_provider] = requested_model
        if changed:
            self._write_manifest()
        if unchanged:
            return (
                f"model preference unchanged: provider={requested_provider} model={requested_model}"
            )
        return (
            f"model preference set: provider={requested_provider} model={requested_model} "
            "(subsequent turns; existing context may use the semantic-trunk fallback)"
        )

    def compact(self) -> str:
        """Roll the current summary-only checkpoint into a CAST K0 checkpoint.

        This deterministic operation materializes semantic entries and retains
        the recent raw tail unchanged. It never invents a model-free summary
        or requires a paid terminal flush merely to save a usable checkpoint.
        """
        if self._seed is None:
            return "compact: no successful checkpoint is available"
        seed = self._seed
        try:
            from .checkpoints import (
                load_epoch_checkpoint,
                new_cache_identity_for_boundary,
                write_epoch_checkpoint,
            )
            from .worker_config import AgentConfig

            checkpoint_root = seed.source_session / ".cambium" / "checkpoints"
            config = AgentConfig(
                task_id=INTERACTIVE_TASK_ID,
                generation=1,
                task="interactive compaction",
                worktree=None,
                base_commit=None,
                fanout_config=None,
                max_turns=self._base_config.max_turns,
                max_tokens=self._base_config.max_tokens,
                shell_permission=True,
                network_permission=False,
                heartbeat_interval_s=1.0,
                max_wall_s=(
                    self._base_config.max_wall_s or oneshot.DEFAULT_INTERACTIVE_WALL_BUDGET_S
                ),
                checkpoint_root=checkpoint_root,
                provider_env_keys=self._base_config.provider_env_keys,
            )
            checkpoint = load_epoch_checkpoint(config, seed.checkpoint_ref, expect_task_id=False)
            trunk, raw_tail = partition_summary_trunk(checkpoint.full_messages)
            entries = summary_entries(trunk)
            if not entries:
                return "compact: no semantic summary segments are available"
            if len(entries) == 1 and is_k0_entry(entries[0]):
                return f"compact: already at K0 epoch={checkpoint.epoch}"
            rolled_messages, _projection, source_entries = rollover_summary_trunk(trunk)
            k0_entry = summary_entries(rolled_messages)[0]
            cache_key = checkpoint.cache_key
            provider = cache_key.provider
            if not isinstance(provider, str) or not provider:
                return "compact: checkpoint provider is unavailable"
            _write_rollover_manifest(
                checkpoint_root,
                task_id=checkpoint.task_id,
                generation=checkpoint.generation,
                k0=k0_entry,
                source_entries=source_entries,
                redacted=cache_key.redacted,
            )
            provider_compat = {provider: (cache_key.protocol, cache_key.reasoning_effort)}
            rolled = write_epoch_checkpoint(
                replace(config, task_id=checkpoint.task_id, generation=checkpoint.generation),
                turn=checkpoint.turn,
                epoch=checkpoint.epoch + 1,
                provider_messages=rolled_messages,
                continuation_suffix=raw_tail,
                admitted_child_task_ids=checkpoint.admitted_child_task_ids,
                provider=provider,
                model=cache_key.model,
                tools_sha256=cache_key.tools_sha256,
                cache_identity=new_cache_identity_for_boundary(cache_key.provider_boundary),
                provider_compat=provider_compat,
                provider_boundary=cache_key.provider_boundary,
                inherited_redacted=cache_key.redacted,
                code_changed=checkpoint.code_changed,
                verified_after_change=checkpoint.verified_after_change,
                verification_failed=checkpoint.verification_failed,
                no_progress_actions=checkpoint.no_progress_actions,
                budget_new_tokens=checkpoint.budget_new_tokens,
                previous_prompt_tokens=0,
                cumulative_usage=checkpoint.cumulative_usage,
                wall_deadline=checkpoint.wall_deadline,
            )
            if rolled is None:
                return "compact: checkpoint root is unavailable"
            descriptor = fork_descriptor(rolled.checkpoint_ref, asdict(rolled.cache_key))
            new_seed = ContextSeed(
                source_session=seed.source_session,
                checkpoint_ref=rolled.checkpoint_ref,
                descriptor={} if descriptor is None else descriptor,
                provider=rolled.cache_key.provider,
                model=rolled.cache_key.model,
                epoch=rolled.epoch,
                redacted=rolled.cache_key.redacted,
                reasoning_effort=rolled.cache_key.reasoning_effort,
                message_count=rolled.cache_key.message_count,
            )
            event_store = EventStore(seed.source_session / ".cambium" / "events.db")
            try:
                event_store.append(
                    {
                        "kind": "context_epoch_advanced",
                        "ts": time.time(),
                        "task_id": checkpoint.task_id,
                        "generation": checkpoint.generation,
                        "request_id": f"tui-compact-{time.time_ns():x}",
                        "payload": {
                            "checkpoint_ref": rolled.checkpoint_ref,
                            "epoch": rolled.epoch,
                            "turn": rolled.turn,
                            "folded_from_epoch": checkpoint.epoch,
                            "reason": "manual K0 rollover",
                            "cache_key": asdict(rolled.cache_key),
                        },
                    }
                )
            finally:
                event_store.close()
            self._seed = new_seed
            self._last_epoch = new_seed.epoch
            self._last_checkpoint = new_seed.checkpoint_ref
            self._write_manifest()
            tail_note = (
                f" (preserved {len(raw_tail)} trailing raw message(s) untouched)"
                if raw_tail
                else ""
            )
            return (
                f"compacted: K0 rollover epoch={checkpoint.epoch}->{rolled.epoch} "
                f"checkpoint={rolled.checkpoint_ref}{tail_note}"
            )
        except (OSError, StoreError, SummaryTrunkError, ValueError) as exc:
            return f"compact: unavailable ({exc})"

    def _session_reasoning_effort(self, provider: str | None) -> tuple[bool, str | None]:
        """Return ``(specified, effort)`` for the active session configuration."""
        if self._base_config.reasoning_effort is not None:
            return True, self._base_config.reasoning_effort
        fanout = self._base_config.fanout_config
        if isinstance(fanout, Mapping):
            effort = fanout.get("reasoning_effort")
            if isinstance(effort, str) and effort.strip():
                return True, effort.strip()
        if provider is not None:
            try:
                for candidate in self._load_configured_providers():
                    if candidate.name == provider:
                        return True, candidate.reasoning_effort
            except (OSError, ValueError):
                pass
        return False, None

    @staticmethod
    def _boundary_scalar_matches(
        boundary: Mapping[str, Any],
        key: str,
        expected: Any,
        unknown: str,
        *,
        strip_slash: bool = False,
    ) -> bool:
        value = boundary.get(key)
        if not isinstance(value, str) or value in {"", unknown}:
            return True
        if strip_slash:
            return value.rstrip("/") == expected
        return value == expected

    def _find_configured_provider(self, provider_name: str | None) -> ProviderConfig | None:
        if provider_name is None:
            return None
        try:
            return next(
                (item for item in self._load_configured_providers() if item.name == provider_name),
                None,
            )
        except (OSError, ValueError):
            return None

    def _boundary_matches_provider(
        self, boundary: Mapping[str, Any], provider_name: str | None
    ) -> bool:
        candidate = self._find_configured_provider(provider_name)
        if candidate is None:
            return True
        raw_base = getattr(candidate, "base_url", None)
        expected_endpoint = (
            "codex-profile" if raw_base is None or raw_base == "" else raw_base.rstrip("/")
        )
        auth = getattr(candidate, "auth", None)
        proto = getattr(candidate, "protocol", None)
        if not (
            self._boundary_scalar_matches(
                boundary, "endpoint", expected_endpoint, "unknown-endpoint", strip_slash=True
            )
            and self._boundary_scalar_matches(
                boundary, "authmode", getattr(auth, "value", auth), "unknown-auth"
            )
            and self._boundary_scalar_matches(
                boundary, "protocol", getattr(proto, "value", proto), "unknown-protocol"
            )
        ):
            return False
        if "supports_native_tools" in boundary:
            boundary_native = boundary.get("supports_native_tools")
            expected_native = bool(getattr(candidate, "supports_native_tools", False))
            if type(boundary_native) is not bool or boundary_native != expected_native:
                return False
        return True

    def _seed_fork_compatible(self, seed: ContextSeed) -> bool:
        """Return whether ``seed`` can attach an exact ``context_fork`` descriptor."""
        if not seed.descriptor or seed.redacted:
            return False
        if (
            seed.provider is None
            or seed.model is None
            or self.provider != seed.provider
            or self.model != seed.model
        ):
            return False
        boundary = seed.descriptor.get("provider_boundary")
        if isinstance(boundary, Mapping) and not self._boundary_matches_provider(
            boundary, self.provider
        ):
            return False
        specified, session_effort = self._session_reasoning_effort(self.provider)
        if not specified:
            return True
        protocol_raw = boundary.get("protocol") if isinstance(boundary, Mapping) else None
        seed_effort = seed.reasoning_effort
        if seed_effort is None and isinstance(boundary, Mapping):
            raw_boundary_effort = boundary.get("reasoning_effort")
            if isinstance(raw_boundary_effort, str) and raw_boundary_effort.strip():
                seed_effort = raw_boundary_effort.strip()
        return _normalized_reasoning(protocol_raw, session_effort) == _normalized_reasoning(
            protocol_raw, seed_effort
        )

    def _turn_dir(self, number: int) -> Path:
        return self.root / f"turn-{number:04d}"

    def prepare_turn(self, prompt: str) -> InteractiveTurn:
        """Allocate one new supervisor leaf and attach the latest context seed."""
        if not isinstance(prompt, str) or not prompt.strip():
            raise InteractiveSessionError("interactive prompt must be non-empty")
        if self._stale_seed_error is not None:
            raise InteractiveSessionError(self._stale_seed_error)
        self._reconcile_provider_preference()
        max_existing_turn = max(
            (existing for existing, _turn_dir in listed_turn_dirs(self.root)),
            default=0,
        )
        number = max(self._turn, max_existing_turn) + 1
        session_dir = self._turn_dir(number)
        if session_dir.exists():
            raise InteractiveSessionError(
                f"cannot prepare turn {number}: an unreconciled durable turn directory exists"
            )
        session_dir.mkdir(parents=True, exist_ok=False, mode=0o700)
        # Publish the interactive type marker before supervisor work starts.
        # The accepted-turn pointer remains unchanged until complete_turn or
        # conservative reconnect reconciliation proves this leaf succeeded.
        self._write_manifest()
        changes: dict[str, Any] = {}
        context_fork: dict[str, Any] | None = None
        summary_trunk_ref: str | None = None
        if self._seed is not None:
            copy_seed(self._seed, session_dir)
            summary_trunk_ref = self._seed.checkpoint_ref
            if self._seed_fork_compatible(self._seed):
                context_fork = self._seed.descriptor
            if self._seed.provider is not None:
                changes.update(provider=self._seed.provider, assigned_provider=self._seed.provider)
            if self._seed.model is not None:
                changes["model"] = self._seed.model
        if self._provider_preference is not None:
            changes.update(
                provider=self._provider_preference, assigned_provider=self._provider_preference
            )
        if self._model_preference is not None:
            changes["model"] = self._model_preference
        self._pending_seed = None
        self._pending_serving_preference = None
        return InteractiveTurn(
            number=number,
            session_dir=session_dir,
            config=replace(
                self._base_config,
                session_root=session_dir,
                session_mode=SessionMode.NEW,
                prompt=prompt,
                task_id=INTERACTIVE_TASK_ID,
                worktree_path=session_dir / "wt",
                branch=None,
                **changes,
            ),
            context_fork=copy.deepcopy(context_fork),
            summary_trunk_ref=summary_trunk_ref,
            branch_generation=self._branch_generation,
            branch_start_turn=self._branch_start_turn,
        )

    async def run_turn(
        self,
        turn: InteractiveTurn,
        *,
        on_event=None,
        max_concurrent_tasks: int | None = None,
    ):
        """Run one prepared leaf in a supervisor plan.

        This mirrors :func:`oneshot.run_oneshot` only at the frontend adapter
        boundary, then adds the two context-link fields that ordinary one-shot
        callers intentionally do not expose. Provider resolution, credentials,
        admission, workers, events, merge publication, and result construction
        remain owned by the existing oneshot/supervisor path.
        """
        if not isinstance(turn, InteractiveTurn):
            raise InteractiveSessionError("interactive run requires a prepared turn")
        if (
            turn.branch_generation != self._branch_generation
            or turn.branch_start_turn != self._branch_start_turn
        ):
            raise InteractiveSessionError("prepared turn belongs to another interactive branch")
        session_dir = turn.session_dir
        repo = self.repo
        oneshot.preflight(turn.config, repo, session_dir)
        oneshot.admit_session(turn.config, session_dir)
        resolved, provider_environment = oneshot.resolve_provider(turn.config, repo)
        task = oneshot.build_plan(resolved, repo, session_dir)["tasks"][0]
        task[BRANCH_GENERATION_FIELD] = turn.branch_generation
        task[BRANCH_START_TURN_FIELD] = turn.branch_start_turn
        task["context_reuse"] = resolved.context_reuse
        if turn.context_fork is not None:
            task["context_fork"] = copy.deepcopy(turn.context_fork)
        if turn.summary_trunk_ref is not None:
            task["summary_trunk_ref"] = turn.summary_trunk_ref
        result = await oneshot.run_resolved_plan(
            resolved,
            repo,
            session_dir,
            {"tasks": [task]},
            provider_environment,
            reject_reused_session=True,
            on_event=on_event,
            max_concurrent_tasks=max_concurrent_tasks,
        )
        self.observe_result(turn, result)
        return result

    def observe_event(self, turn: InteractiveTurn, event: Mapping[str, Any]) -> None:
        """Capture root coding provenance and the newest durable checkpoint."""
        if not isinstance(turn, InteractiveTurn) or event.get("task_id") != INTERACTIVE_TASK_ID:
            return
        kind = event.get("kind")
        payload = event_payload(event)
        if kind in {"usage_event", "result"}:
            serving = payload.get("provider_metadata") if kind == "result" else payload
            if not isinstance(serving, Mapping):
                serving = payload
            if kind == "result" and payload.get("status") != "succeeded":
                return
            provider = serving.get("provider")
            model = serving.get("model")
            if isinstance(provider, str) and provider:
                call_kind = payload.get("call_kind", serving.get("call_kind"))
                failure_reason = serving.get("failure_reason", payload.get("failure_reason"))
                allowed, force = self._serving_observation_allowed(
                    provider,
                    call_kind=call_kind,
                    failure_reason=failure_reason,
                    fell_back_from=serving.get("fell_back_from"),
                )
                model_value = model if isinstance(model, str) and model else None
                if allowed and (provider != self.provider or model_value != self.model):
                    self._record_serving_preference(
                        turn,
                        provider,
                        model_value,
                        force=force,
                    )
            return
        if kind not in CONTEXT_KINDS:
            return
        if target_generation(event, payload) is None:
            return
        seed = context_seed_from_event(turn.session_dir, event, strict=True)
        if seed is None:
            return
        self._pending_seed = seed
        if (
            self._serving_turn != turn.number
            and self._pending_serving_preference is None
            and seed.provider is not None
            and seed.model is not None
        ):
            self._pending_serving_preference = (seed.provider, seed.model, False)
        if seed.epoch >= self._last_epoch:
            self._last_epoch = seed.epoch
            self._last_checkpoint = seed.checkpoint_ref

    def complete_turn(self, turn: InteractiveTurn, *, succeeded: bool) -> None:
        """Publish the captured checkpoint as the next branch head."""
        if not isinstance(turn, InteractiveTurn):
            raise InteractiveSessionError("interactive completion requires a prepared turn")
        number = turn.number
        if number <= self._turn:
            raise InteractiveSessionError("interactive turns must complete in order")
        self._turn = number
        if succeeded:
            self._seed = self._pending_seed
            if self._pending_serving_preference is not None:
                pref_provider, pref_model, pref_force = self._pending_serving_preference
                self._set_serving_preference(
                    pref_provider, pref_model, force=pref_force, persist=False
                )
        self._pending_seed = None
        self._pending_serving_preference = None
        if self._seed is not None:
            self._last_epoch = self._seed.epoch
            self._last_checkpoint = self._seed.checkpoint_ref
        else:
            self._last_epoch = 0
            self._last_checkpoint = None
        self._write_manifest()

    def describe(self) -> str:
        seed = self._seed
        provider = self.provider or "auto"
        model = self.model or "auto"
        checkpoint = seed.checkpoint_ref if seed is not None else "none"
        epoch = seed.epoch if seed is not None else 0
        return (
            f"session={self.root} turn={self._turn} branch={self._branch_generation} "
            f"provider={provider} model={model} epoch={epoch} checkpoint={checkpoint}"
        )


__all__ = [
    "BranchHead",
    "ContextSeed",
    "InteractiveSession",
    "InteractiveSessionError",
    "InteractiveTurn",
]
