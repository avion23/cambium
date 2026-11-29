"""``cambium doctor`` — harness diagnostics command (architecture.md §13).

A health check modeled on established coding-harness doctor commands. It
surfaces early the drift failure mode Codex's local install exhibits: state
rows pointing at missing or unusable files. The Cambium analogue checked here:
worktree entries whose directory is gone and an event store that fails
``PRAGMA integrity_check``.

Exit status: 0 when no check fails (warnings and skips are allowed), 1 when
any check fails.

Run::

    python -m cambium.doctor [--session-dir <dir>]
    python -m cambium.doctor --cache-report <session-dir>
"""

from __future__ import annotations

import argparse
import enum
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections import Counter
from collections.abc import Callable, Mapping
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import quote

from . import auth
from .auth import AuthError, AuthStore
from .oauth import (
    DEFAULT_ISSUER,
    DEFAULT_REFRESH_MARGIN_S,
    InvalidGrantError,
    OAuthError,
    OAuthMissingError,
    OAuthStore,
    RefreshUnavailableError,
    TokenManager,
    resolve_codex_client_id,
)
from .provider_config import (
    DEFAULT_PROVIDER_PATH,
    DEFAULT_SAMPLE,
    AuthMode,
    load_provider_specs,
    load_providers,
    validate_provider_specs,
)
from .routing import DebtStore, provider_is_quarantined
from .stats import reported_cached, reported_input
from .textutil import format_cache_percentage

MIN_PYTHON = (3, 12)  # pyproject.toml ``requires-python``
MIN_GIT = (2, 40)
EVENTS_DB_REL = ".cambium/events.db"
CONVERSATIONS_DB_REL = ".cambium/conversations.db"
_CONVERSATION_COLUMNS = frozenset(
    {"id", "node_id", "parent_id", "turn", "role", "content", "ts", "seq", "tokens", "kind", "meta"}
)


class Status(enum.StrEnum):
    """Outcome of one diagnostic check."""

    PASS = "pass"
    WARN = "warn"
    FAIL = "fail"
    SKIP = "skip"
    INFO = "info"


@dataclass(frozen=True, slots=True)
class Check:
    """One diagnostic check with its outcome and detail."""

    name: str
    status: Status
    detail: str


@dataclass(slots=True)
class CacheProviderStats:
    """Provider cache evidence accumulated from usage events."""

    calls: int = 0
    cache_hits: int = 0
    cache_known: int = 0
    cached_token_total: int = 0
    input_token_total: int = 0
    token_pairs: int = 0


def record_cache_event(providers: dict[str, CacheProviderStats], event: Mapping[str, Any]) -> None:
    """Fold one usage event into per-provider cache evidence."""
    if event.get("kind") != "usage_event":
        return
    raw_payload = event.get("payload")
    payload = raw_payload if isinstance(raw_payload, Mapping) else {}
    provider = payload.get("provider")
    name = provider if isinstance(provider, str) and provider else "<unknown>"
    stats = providers.setdefault(name, CacheProviderStats())
    stats.calls += 1
    cache_hit = payload.get("provider_cache_hit")
    if type(cache_hit) is bool:
        stats.cache_known += 1
        stats.cache_hits += int(cache_hit)
    usage = payload.get("usage")
    if not isinstance(usage, Mapping):
        return
    input_tokens, cached_tokens = reported_input(usage), reported_cached(usage)
    if input_tokens is None or cached_tokens is None:
        return
    stats.input_token_total += input_tokens
    stats.cached_token_total += cached_tokens
    stats.token_pairs += 1


def cache_provider_status(stats: CacheProviderStats) -> Status:
    """Return WARN when one or more calls lack provider cache evidence."""
    return Status.PASS if stats.cache_known == stats.calls else Status.WARN


def format_cache_provider_detail(stats: CacheProviderStats) -> str:
    """Format the operator-facing metrics for one provider."""
    hit_detail = format_cache_percentage(stats.cache_hits, stats.cache_known)
    token_detail = "n/a"
    if stats.token_pairs and stats.input_token_total > 0:
        share = format_cache_percentage(stats.cached_token_total, stats.input_token_total)
        totals = f"{stats.cached_token_total} cached/{stats.input_token_total} input"
        token_detail = f"{share} ({totals})"
    return (
        f"total calls: {stats.calls}; cache-hit calls: {stats.cache_hits}; "
        f"unknown cache fields: {stats.calls - stats.cache_known}; "
        f"hit %: {hit_detail} ({stats.cache_hits}/{stats.cache_known} known); "
        f"cached-token share: {token_detail}"
    )


def _connect_read_only(db: Path) -> closing[sqlite3.Connection]:
    """Open ``db`` read-only, with the filesystem path URI-encoded."""
    uri = f"file:{quote(str(db.resolve()), safe='/:')}?mode=ro"
    return closing(sqlite3.connect(uri, uri=True))


def _git(cwd: Path | None, *args: str) -> str | None:
    """Return one git command's stdout, or None when git is absent or the command fails."""
    try:
        completed = subprocess.run(
            ["git", *args], cwd=cwd, capture_output=True, text=True, check=True, timeout=30
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return completed.stdout


def check_python() -> tuple[Status, str]:
    status = Status.PASS if sys.version_info[:2] >= MIN_PYTHON else Status.FAIL
    return status, f"{sys.version.split()[0]} (>= {'.'.join(map(str, MIN_PYTHON))})"


def check_uv() -> tuple[Status, str]:
    path = shutil.which("uv")
    return (Status.PASS, path) if path else (Status.FAIL, "uv not found on PATH")


def check_git() -> tuple[Status, str]:
    if shutil.which("git") is None:
        return Status.FAIL, "git not found on PATH"
    match = re.match(r"git version (\d+)\.(\d+)", _git(None, "--version") or "")
    if match is None:
        return Status.FAIL, "could not parse `git --version`"
    version = (int(match[1]), int(match[2]))
    status = Status.PASS if version >= MIN_GIT else Status.FAIL
    return status, f"{version[0]}.{version[1]} (>= {MIN_GIT[0]}.{MIN_GIT[1]})"


def check_worktrees(cwd: Path) -> tuple[Status, str]:
    """Flag worktree entries whose directory is missing — the codex-doctor drift class."""
    if _git(cwd, "rev-parse", "--show-toplevel") is None:
        return Status.SKIP, "not inside a git repository"
    output = _git(cwd, "worktree", "list", "--porcelain")
    if output is None:
        return Status.FAIL, "`git worktree list --porcelain` failed"
    worktrees = [Path(line[9:]) for line in output.splitlines() if line.startswith("worktree ")]
    if not worktrees:
        return Status.PASS, "no linked worktrees"
    missing = [path for path in worktrees if not path.is_dir()]
    if missing:
        shown = ", ".join(str(path) for path in missing[:3])
        return Status.FAIL, (
            f"{len(missing)}/{len(worktrees)} worktree(s) have a missing directory: {shown}"
        )
    return Status.PASS, f"{len(worktrees)} worktree(s), all directories present"


def _check_session_db(
    session_dir: Path | None,
    relative: str,
    inspect: Callable[[Path, sqlite3.Connection], tuple[Status, str]],
) -> tuple[Status, str]:
    """Integrity-check one session database read-only, then run ``inspect`` on it."""
    if session_dir is None:
        return Status.SKIP, "no --session-dir given"
    db = session_dir / relative
    if not db.is_file():
        return Status.SKIP, f"{db} does not exist"
    try:
        with _connect_read_only(db) as conn:
            integrity = [row[0] for row in conn.execute("PRAGMA integrity_check")]
            problems = [line for line in integrity if line != "ok"]
            if problems:
                return Status.FAIL, f"{db}: integrity_check: {problems[:3]}"
            return inspect(db, conn)
    except sqlite3.Error as exc:
        return Status.FAIL, f"{db}: {exc}"


def _event_count(db: Path, conn: sqlite3.Connection) -> tuple[Status, str]:
    count = conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]
    return Status.PASS, f"{db}: integrity ok, {count} events"


def _conversation_schema(db: Path, conn: sqlite3.Connection) -> tuple[Status, str]:
    columns = {row[1] for row in conn.execute("PRAGMA table_info(conversations)")}
    if not columns:
        return Status.FAIL, f"{db}: schema check: missing conversations table"
    missing = ", ".join(sorted(_CONVERSATION_COLUMNS - columns))
    if missing:
        return Status.FAIL, f"{db}: schema check: missing conversations column(s): {missing}"
    return Status.PASS, f"{db}: integrity ok"


def check_event_store(session_dir: Path | None) -> tuple[Status, str]:
    return _check_session_db(session_dir, EVENTS_DB_REL, _event_count)


def check_conversation_store(session_dir: Path | None) -> tuple[Status, str]:
    return _check_session_db(session_dir, CONVERSATIONS_DB_REL, _conversation_schema)


def _scan_cache_report(session_dir: Path) -> tuple[Status, str, dict[str, CacheProviderStats]]:
    """Read cache evidence from a session's event stores without following symlinks."""
    turns = sorted(session_dir.glob("turn-*/.cambium/events.db"))
    candidates = [session_dir / EVENTS_DB_REL, *turns]
    databases = [path for path in candidates if path.is_file() and not path.is_symlink()]
    if not databases:
        return (
            Status.SKIP,
            f"{session_dir}: no event database found (expected .cambium/events.db "
            "or turn-*/.cambium/events.db)",
            {},
        )
    providers: dict[str, CacheProviderStats] = {}
    calls = 0
    query = "SELECT payload FROM events WHERE kind = 'usage_event' ORDER BY seq"
    for db in databases:
        try:
            with _connect_read_only(db) as conn:
                for (payload,) in conn.execute(query):
                    event = {"kind": "usage_event", "payload": json.loads(payload)}
                    record_cache_event(providers, event)
                    calls += 1
        except (OSError, sqlite3.Error, TypeError, ValueError) as exc:
            return Status.FAIL, f"{db}: cache report unavailable: {exc}", providers
    detail = f"{session_dir}: {len(databases)} event database(s)"
    if calls == 0:
        return Status.SKIP, f"{detail}, no usage_event rows", providers
    warn = any(cache_provider_status(stats) is Status.WARN for stats in providers.values())
    return Status.WARN if warn else Status.PASS, f"{detail}, {calls} usage_event call(s)", providers


@dataclass(frozen=True, slots=True)
class _DoctorProvider:
    """Provider fields used by credential diagnostics."""

    name: str
    required: bool
    api_key_env: str
    api_key: str | None
    auth: AuthMode | None
    model: str


def _provider_config_path(cwd: Path) -> tuple[Path, bool]:
    configured = os.environ.get("CAMBIUM_PROVIDERS")
    if configured:
        path = Path(configured)
        return (path if path.is_absolute() else cwd / path), True
    return DEFAULT_PROVIDER_PATH, False


def _doctor_providers(cwd: Path) -> tuple[str, tuple[_DoctorProvider, ...]]:
    """Return (source, providers); raises OSError/ValueError on invalid configuration."""
    path, explicit = _provider_config_path(cwd)
    if path.exists():
        if not path.is_file():
            raise ValueError(f"{path}: provider config path is not a file")
        specs, configured, source = load_provider_specs(path), load_providers(path), str(path)
    elif explicit:
        raise ValueError(f"{path}: configured provider file does not exist")
    else:
        specs = validate_provider_specs(DEFAULT_SAMPLE)
        configured = [
            SimpleNamespace(auth=AuthMode(item.get("auth", "api_key")))
            for item in DEFAULT_SAMPLE["providers"]
        ]
        source = "default sample"
    providers = tuple(
        _DoctorProvider(
            spec.name,
            spec.required,
            spec.api_key_env,
            getattr(provider, "api_key", spec.api_key),
            getattr(provider, "auth", None),
            str(getattr(provider, "model", "") or ""),
        )
        for spec, provider in zip(specs, configured, strict=True)
    )
    return source, providers


def _oauth_session_present(store: OAuthStore, name: str) -> bool:
    """Return whether the OAuth store holds a usable session for ``name``."""
    record = store.read_provider(name)
    if record is None or record.disabled:
        return False
    remaining = record.doc.expires_at - time.time()
    return remaining > DEFAULT_REFRESH_MARGIN_S or bool(record.doc.refresh_token)


def _ready(
    providers: tuple[_DoctorProvider, ...], key_ready: Callable[[_DoctorProvider], bool]
) -> dict[str, bool]:
    """Credential readiness per provider: an OAuth session for ``codex_chatgpt``,
    nothing for ``none``, else ``key_ready``. Raises OAuthError on an unusable store."""
    store = OAuthStore()
    return {
        p.name: _oauth_session_present(store, p.name)
        if p.auth is AuthMode.CODEX_CHATGPT
        else p.auth is AuthMode.NONE or key_ready(p)
        for p in providers
    }


def _missing_verdict(
    source: str, states: str, providers: tuple[_DoctorProvider, ...], ready: dict[str, bool]
) -> tuple[Status, str] | None:
    """FAIL for a missing required credential, WARN for a missing optional one."""
    required = [p.name for p in providers if p.required and not ready[p.name]]
    if required:
        return Status.FAIL, (
            f"{source}: {states}; required provider credential missing for {', '.join(required)}"
        )
    optional = [p.name for p in providers if not ready[p.name]]
    if optional:
        return Status.WARN, (
            f"{source}: {states}; missing provider credential is WARN unless "
            f"required=true ({', '.join(optional)})"
        )
    return None


def _auth_names() -> set[str]:
    try:
        return set(AuthStore().read().provider_names())
    except AuthError:
        return set()  # Insecure or unreadable store metadata is the auth checks' finding.


def check_provider_env(cwd: Path) -> tuple[Status, str]:
    """Check provider credential presence without printing names or values.

    API-key providers are present when their file-backed ``api_key`` is set;
    ``none`` providers need no credential; OAuth (``codex_chatgpt``) providers
    are present when the OAuth store holds a usable session. A missing
    credential is WARN by default; a missing required provider is FAIL.
    Invalid provider configuration always FAILs.
    """
    try:
        source, providers = _doctor_providers(cwd)
    except (OSError, ValueError) as exc:
        return Status.FAIL, f"provider config validation failed: {exc}"
    try:
        debt_store = DebtStore()
        debt_store.load()
        debts = debt_store.as_mapping()
        disabled = {
            name: debt.disable_reason
            for name, debt in debts.items()
            if debt.disable_reason is not None and provider_is_quarantined(name, debts)
        }
    except (OSError, ValueError):
        disabled = {}  # Advisory annotation only; an unreadable routing ledger never fails.
    try:
        ready = _ready(providers, lambda p: bool(p.api_key))
    except OAuthError as exc:
        return Status.FAIL, f"{source}: OAuth store unavailable: {exc}"
    states = ", ".join(
        f"{p.name}(model={p.model})={'set' if ready[p.name] else 'missing'}"
        + (f" (disabled: {disabled[p.name]})" if p.name in disabled else "")
        for p in providers
    )
    verdict = _missing_verdict(source, states, providers, ready)
    return verdict or (Status.PASS, f"{source}: {states or 'no providers'}")


def check_auth_metadata() -> tuple[Status, str]:
    """Check fixed auth directory/file ownership, modes, type, and link count."""
    metadata = auth.inspect_metadata(auth.auth_store_path())
    if not metadata.directory_exists:
        return Status.WARN, "auth store is not configured"
    if metadata.issue is not None:
        return Status.FAIL, f"auth store metadata invalid: {metadata.issue}"
    if not metadata.file_exists:
        return Status.WARN, "auth store file is not present"
    if not metadata.directory_secure or not metadata.file_secure:
        return Status.FAIL, "auth store metadata is not secure"
    return Status.PASS, "auth store directory and file metadata are secure"


def check_auth_schema() -> tuple[Status, str]:
    """Check the exact auth schema without printing a key or a key name."""
    target = auth.auth_store_path()
    metadata = auth.inspect_metadata(target)
    if not metadata.directory_exists:
        return Status.WARN, "auth store schema is unavailable because the directory is absent"
    if metadata.issue is not None or not metadata.directory_secure:
        return Status.FAIL, "auth store schema cannot be checked on insecure metadata"
    if not metadata.file_exists:
        return Status.WARN, "auth store schema is unavailable because the file is absent"
    if not metadata.file_secure:
        return Status.FAIL, "auth store schema cannot be checked on insecure metadata"
    try:
        document = AuthStore(target).read()
    except AuthError as exc:
        return Status.FAIL, f"auth store schema invalid: {exc}"
    return Status.PASS, f"auth store schema valid ({len(document.providers)} provider entries)"


def check_auth_coverage(cwd: Path) -> tuple[Status, str]:
    """Compare configured providers with stored credentials; never use the network.

    API-key providers are covered when the auth store holds their entry; OAuth
    (``codex_chatgpt``) providers are covered when the OAuth store holds a
    usable session (their credential is never an auth-store entry).
    """
    try:
        source, providers = _doctor_providers(cwd)
    except (OSError, ValueError) as exc:
        return Status.SKIP, f"auth coverage skipped: provider config validation failed: {exc}"
    auth_names = _auth_names()
    try:
        ready = _ready(providers, lambda p: p.name in auth_names)
    except OAuthError as exc:
        return Status.FAIL, f"{source}: OAuth store unavailable: {exc}"
    labels = {AuthMode.CODEX_CHATGPT: "oauth", AuthMode.NONE: "none"}
    present = [f"{p.name}={labels.get(p.auth, p.api_key_env)}" for p in providers if ready[p.name]]
    covered = f"; covered: {', '.join(present)}" if present else ""
    states = ", ".join(f"{p.name}={'covered' if ready[p.name] else 'missing'}" for p in providers)
    verdict = _missing_verdict(source, states, providers, ready)
    if verdict is not None:
        return verdict[0], verdict[1] + covered
    extra = sorted(auth_names - {p.name for p in providers})
    if extra:
        return Status.WARN, f"{source}: unconfigured auth entries: {', '.join(extra)}"
    return Status.PASS, f"{source}: auth coverage complete{covered}"


def check_provider_runnable(cwd: Path) -> tuple[Status, str]:
    """Distinguish configured providers from providers the one-shot CLI can run.

    An API-key provider is runnable when its file-backed ``api_key`` is set or
    the auth store holds the provider name; ``none`` providers always are; an
    OAuth (``codex_chatgpt``) provider is when the OAuth store holds a usable
    session. A configured provider that is not runnable is WARN; the
    ``required`` flag decides FAIL in the provider-env check. Only provider
    metadata and store names are reported, never a key value.
    """
    try:
        source, providers = _doctor_providers(cwd)
    except (OSError, ValueError) as exc:
        return Status.SKIP, f"provider runnable skipped: provider config validation failed: {exc}"
    if not providers:
        return Status.PASS, f"{source}: no configured providers"
    auth_names = _auth_names()
    try:
        ready = _ready(providers, lambda p: bool(p.api_key) or p.name in auth_names)
    except OAuthError as exc:
        return Status.FAIL, f"{source}: OAuth store unavailable: {exc}"
    runnable = ", ".join(p.name for p in providers if ready[p.name])
    not_runnable = ", ".join(p.name for p in providers if not ready[p.name])
    if not_runnable:
        detail = f"{source}: configured but not runnable: {not_runnable}"
        return Status.WARN, detail + (f"; runnable: {runnable}" if runnable else "")
    return Status.PASS, f"{source}: all configured providers runnable: {runnable}"


def _mem_available_fraction() -> float | None:
    """``MemAvailable / MemTotal`` from ``/proc/meminfo`` (Linux), else None."""
    try:
        with open("/proc/meminfo", encoding="ascii") as stream:
            fields = dict(line.split(":", 1) for line in stream if ":" in line)
        available, total = (int(fields[name].split()[0]) for name in ("MemAvailable", "MemTotal"))
    except (OSError, UnicodeError, KeyError, IndexError, ValueError):
        return None
    return min(1.0, max(0.0, available / total)) if total > 0 else None


def check_system_health(path: Path) -> tuple[Status, str]:
    """Advisory point-in-time host snapshot; an unavailable probe reads n/a."""
    memory = _mem_available_fraction()
    try:
        load = f"{os.getloadavg()[0]:.1f}"
    except OSError:
        load = "n/a"
    try:
        disk = f"{shutil.disk_usage(path).free / 1024**3:.0f}"
    except OSError:
        disk = "n/a"
    try:
        fds = str(len(os.listdir("/proc/self/fd")))
    except OSError:
        fds = "n/a"
    return Status.INFO, (
        f"Host health: mem {'n/a' if memory is None else f'{memory:.0%}'} avail, "
        f"load {load}/{os.cpu_count() or '?'} cores, disk {disk} GiB free, {fds} open fds"
    )


def check_secrets() -> tuple[Status, str]:
    """WARN (never FAIL) when ~/.omp/agent/models.yml is git-tracked."""
    models = auth.effective_home() / ".omp" / "agent" / "models.yml"
    if not models.is_file():
        return Status.PASS, f"{models} not present"
    if _git(models.parent, "ls-files", "--error-unmatch", models.name) is not None:
        return Status.WARN, (
            f"{models} is git-tracked — plaintext API keys (credential safety invariant)"
        )
    return Status.PASS, f"{models} present but not git-tracked"


def _oauth_live_probe(name: str, store: OAuthStore, client_id: str) -> tuple[str, Status]:
    """One real refresh transaction; rotated tokens persist via the locked TokenManager."""
    try:
        doc = store.validate(name)
    except OAuthMissingError:
        return "no-session", Status.WARN
    except OAuthError:
        return "invalid-store", Status.FAIL
    manager = TokenManager(
        name, store, client_id=client_id, issuer=DEFAULT_ISSUER, refresh_timeout_s=10.0
    )
    try:
        manager.ensure_fresh(rejected=doc.access_token)
    except InvalidGrantError:
        return "refresh-rejected", Status.FAIL
    except RefreshUnavailableError:
        return "refresh-unavailable", Status.WARN
    except OAuthError:
        return "refresh-failed", Status.FAIL
    return "refreshable", Status.PASS


def check_oauth_live(cwd: Path) -> tuple[Status, str]:
    """OPT-IN (``--oauth-live``) issuer reachability plus one refresh per codex provider.

    Consumes quota on the issuer; it never makes a model call.
    """
    try:
        providers = load_providers(_provider_config_path(cwd)[0])
    except (OSError, ValueError) as exc:
        return Status.SKIP, f"oauth live check skipped: provider config failed: {exc}"
    codex = [p.name for p in providers if p.auth is AuthMode.CODEX_CHATGPT]
    if not codex:
        return Status.PASS, "no codex_chatgpt providers configured; nothing to probe live"
    store = OAuthStore()
    client_id = resolve_codex_client_id(os.environ.get("CAMBIUM_CODEX_CLIENT_ID"))
    statuses = [Status.PASS]
    try:  # Any HTTP response proves endpoint reachability.
        with urllib.request.urlopen(DEFAULT_ISSUER, timeout=10.0) as response:
            response.read(256)
            reachability = f"issuer HTTP {response.status}"
    except urllib.error.HTTPError as exc:
        reachability = f"issuer HTTP {exc.code}"
    except Exception as exc:  # TimeoutError, URLError, OSError, http.client errors
        reachability, statuses = f"issuer unreachable: {exc}", [Status.FAIL]
    details = [reachability]
    for name in codex:
        state, status = _oauth_live_probe(name, store, client_id)
        details.append(f"{name}={state}")
        statuses.append(status)
    worst = next(s for s in (Status.FAIL, Status.WARN, Status.PASS) if s in statuses)
    return worst, "; ".join(details)


def run_checks(session_dir: Path | None, cwd: Path, *, oauth_live: bool = False) -> list[Check]:
    checks = [
        Check("Python version", *check_python()),
        Check("uv", *check_uv()),
        Check("git", *check_git()),
        Check("Worktree hygiene", *check_worktrees(cwd)),
        Check("Event store integrity", *check_event_store(session_dir)),
        Check("Secrets hygiene", *check_secrets()),
        Check("Provider env", *check_provider_env(cwd)),
        Check("Auth metadata", *check_auth_metadata()),
        Check("Auth schema", *check_auth_schema()),
        Check("Auth coverage", *check_auth_coverage(cwd)),
        Check("Provider runnable", *check_provider_runnable(cwd)),
        Check("Conversation store", *check_conversation_store(session_dir)),
        Check("System health", *check_system_health(cwd)),
    ]
    if oauth_live:
        checks.append(Check("OAuth live", *check_oauth_live(cwd)))
    return checks


def format_report(
    checks: list[Check], *, title: str = "cambium doctor — Cambium harness diagnostics"
) -> str:
    """Number the checks in order and redact every secret-bearing environment value."""
    environment = dict(os.environ)
    safe_environment = auth.scrub_environment(environment)
    secrets = sorted(
        {value for name, value in environment.items() if name not in safe_environment and value},
        key=lambda value: (-len(value), value),
    )
    lines = [title]
    for number, check in enumerate(checks, start=1):
        detail = check.detail
        for value in secrets:
            detail = detail.replace(value, "***")
        lines.append(f"  {number:>2}. {check.name:<22} {check.status.value.upper():<5} {detail}")
    counts = Counter(check.status for check in checks)
    lines.append(
        f"Summary: {counts[Status.PASS]} pass · {counts[Status.WARN]} warn · "
        f"{counts[Status.SKIP]} skip · {counts[Status.INFO]} info · "
        f"{counts[Status.FAIL]} fail"
    )
    return "\n".join(lines)


def run(args: argparse.Namespace) -> int:
    """Run doctor for parsed ``session_dir``, ``cache_report``, and ``oauth_live``."""
    if args.cache_report is not None:
        status, detail, providers = _scan_cache_report(args.cache_report)
        checks = [Check("Cache report", status, detail)]
        checks.extend(
            Check(
                f"Provider cache ({provider})",
                cache_provider_status(stats),
                format_cache_provider_detail(stats),
            )
            for provider, stats in sorted(providers.items())
        )
        print(format_report(checks, title="cambium doctor — provider cache report"))
        return 1 if status is Status.FAIL else 0
    checks = run_checks(args.session_dir, Path.cwd(), oauth_live=args.oauth_live)
    print(format_report(checks))
    return 1 if any(check.status is Status.FAIL for check in checks) else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="cambium doctor",
        description="Harness diagnostics: python/uv/git availability, worktree "
        "hygiene, provider environment, session artifacts, "
        "secrets hygiene, and advisory system health.",
    )
    parser.add_argument(
        "--session-dir",
        type=Path,
        default=None,
        metavar="DIR",
        help="session dir whose Cambium artifacts are checked (optional)",
    )
    parser.add_argument(
        "--cache-report",
        type=Path,
        metavar="DIR",
        help="report provider cache hits from usage events in a session (read-only)",
    )
    parser.add_argument(
        "--oauth-live",
        action="store_true",
        help="opt-in live oauth probe for codex_chatgpt providers (consumes "
        "quota; never makes a model call)",
    )
    return run(parser.parse_args(argv))


if __name__ == "__main__":
    raise SystemExit(main())
