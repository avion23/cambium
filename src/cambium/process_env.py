"""Least-privilege environments for Cambium subprocesses.

The supervisor is the trust boundary for subprocess environments.  A child
gets a small deterministic base environment, plus values for explicitly
allowlisted names.  The source mapping is passed in by the caller so tests
and callers that construct an environment do not accidentally reintroduce
``os.environ`` wholesale.
"""

from __future__ import annotations

import functools
import os
import re
import shutil
import subprocess
from collections.abc import Iterable, Mapping
from pathlib import Path


def _uv_bin_dir() -> list[str]:
    """Directory of the ``uv`` executable the parent resolved, if any.

    The strict child PATH deliberately never copies the host PATH, but
    workers and doctor subprocesses invoke the same package manager the
    operator uses. Homebrew installs (macOS) keep ``uv`` outside
    ``os.defpath`` and the repo venv, so propagate only the resolved
    tool's directory — not the surrounding environment.
    """
    uv = shutil.which("uv")
    if uv is None:
        return []
    parent = str(Path(uv).resolve().parent)
    return [parent]


_ENV_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")

# These are the only names that trusted supervisor code may set in addition
# to the fixed base.  Provider values still require an explicit allowlist.
_OVERRIDE_NAMES = frozenset(
    {
        "CAMBIUM_GENERATION",
        "CAMBIUM_SESSION_ID",
        "CAMBIUM_TASK_ID",
        "GIT_CONFIG_NOSYSTEM",
        "GIT_EDITOR",
        "GIT_SEQUENCE_EDITOR",
        "GIT_TERMINAL_PROMPT",
        "HOME",
        "LANG",
        "LC_ALL",
        "PATH",
        "PYTHONPATH",
        "PYTHONUNBUFFERED",
    }
)

_FIXED_NAMES = frozenset(
    {
        "GIT_CONFIG_GLOBAL",
        "GIT_CONFIG_COUNT",
        "GIT_CONFIG_KEY_0",
        "GIT_CONFIG_VALUE_0",
    }
)

_GIT_IDENTITY_KEYS = (
    ("user.name", ("GIT_AUTHOR_NAME", "GIT_COMMITTER_NAME")),
    ("user.email", ("GIT_AUTHOR_EMAIL", "GIT_COMMITTER_EMAIL")),
)

_IDENTITY_NAMES = frozenset(name for _key, names in _GIT_IDENTITY_KEYS for name in names)

_PROTECTED_NAMES = _OVERRIDE_NAMES | _FIXED_NAMES | _IDENTITY_NAMES


@functools.cache
def operator_git_identity() -> tuple[tuple[str, str], ...]:
    """The operator's global Git identity as author/committer variables.

    Children never see ``HOME``, so Git cannot read the operator's global
    config and would stamp worker commits with ``user@hostname``. Only the
    identity is forwarded, never the global config itself (credential helpers,
    URL rewrites). An unset key stays unset and Git's own default applies.
    """
    pairs: list[tuple[str, str]] = []
    for key, names in _GIT_IDENTITY_KEYS:
        proc = subprocess.run(
            ["git", "config", "--global", "--get", key],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=5.0,
            check=False,
        )
        if proc.returncode == 1:
            continue
        if proc.returncode != 0:
            raise RuntimeError(f"git config --global --get {key} failed: {proc.stderr.strip()}")
        pairs.extend((name, proc.stdout.strip()) for name in names)
    return tuple(pairs)


def _names(names: Iterable[str] | None) -> tuple[str, ...]:
    if names is None:
        return ()
    if isinstance(names, str | bytes):
        raise TypeError("environment allowlist must be an iterable of names")

    result: list[str] = []
    seen: set[str] = set()
    for name in names:
        if not isinstance(name, str) or _ENV_NAME.fullmatch(name) is None:
            raise ValueError(f"invalid environment-variable name {name!r}")
        if name not in seen:
            seen.add(name)
            result.append(name)
    return tuple(result)


def build_subprocess_env(
    source: Mapping[str, str] | None = None,
    *,
    allowed_keys: Iterable[str] | None = None,
    worktree: Path | None = None,
    overrides: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Build a strict child environment.

    ``source`` supplies values for the explicit allowlist only.  It defaults
    to the supervisor's environment for production use.  No caller-supplied
    source key is copied implicitly.
    """
    source = os.environ if source is None else source
    names = _names(allowed_keys)
    env = {
        # ``os.defpath`` contains the system locations needed by git, sh, and
        # the standard command-line tools.  The host's PATH is never copied,
        # but the project's own tool dirs are appended so repo tools such as
        # ``ruff`` resolve for the worker.
        "PATH": os.pathsep.join(
            [
                os.defpath,
                str(Path(__file__).resolve().parents[2] / ".venv" / "bin"),
                str(Path.home() / ".local" / "bin"),
                *_uv_bin_dir(),
            ]
        ),
        "PYTHONPATH": str(Path(__file__).resolve().parents[1]),
        "PYTHONUNBUFFERED": "1",
        "LANG": "C",
        "LC_ALL": "C",
        "GIT_TERMINAL_PROMPT": "0",
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": "/dev/null",
        "GIT_CONFIG_COUNT": "1",
        "GIT_CONFIG_KEY_0": "core.hooksPath",
        "GIT_CONFIG_VALUE_0": "/dev/null",
        **dict(operator_git_identity()),
    }
    for name in names:
        if name in _PROTECTED_NAMES:
            continue
        value = source.get(name)
        if value is not None:
            if not isinstance(value, str):
                raise TypeError(f"environment value for {name!r} must be a string")
            env[name] = value

    if overrides is not None:
        for name, value in overrides.items():
            if name not in _OVERRIDE_NAMES:
                raise ValueError(f"environment override is not allowlisted: {name!r}")
            if not isinstance(value, str):
                raise TypeError(f"environment override for {name!r} must be a string")
            env[name] = value
    return env


__all__ = ["build_subprocess_env", "operator_git_identity"]
