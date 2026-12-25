"""Run Ruff and turn its findings into worker-context diagnostics.

The intended runtime wiring is explicit: after ``write_file``, the worker's
``lint_diags`` step calls :class:`LintDiag`, formats the returned diagnostics
with ``format_diags``, and appends that string to its context before
compilation.  This module only runs Ruff and returns data.  It does not import
or modify the worker.

Ruff's syntax-error rule is canonically ``E999``.  Recent Ruff JSON output
uses ``invalid-syntax`` as the code for that rule, so this module normalizes
that spelling to ``E999`` for callers.
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
from pathlib import Path
from typing import Any

from .auth import scrub_environment

LINT_TIMEOUT_S = 10
RUFF_LINT_SUFFIXES = frozenset({".py", ".pyi", ".pyw"})
_PYTHON_BIN_RE = re.compile(r"(?:python|pypy)(?:\d+(?:\.\d+)*)?\Z")
_ENV_VALUE_FLAGS = frozenset({"-u", "-C", "-S", "--unset", "--chdir", "--split-string"})
_RUNNER_VALUE_FLAGS = frozenset(
    {
        "-C",
        "-p",
        "--directory",
        "--env-file",
        "--extra",
        "--group",
        "--package",
        "--project",
        "--python",
        "--with",
    }
)


def _skip_env_prefix(cmd: list[str], idx: int) -> int:
    while idx < len(cmd):
        token = cmd[idx]
        if token == "--":
            return idx + 1
        if token in _ENV_VALUE_FLAGS:
            idx += 2
            continue
        if token.startswith("-") or ("=" in token and not token.startswith("/")):
            idx += 1
            continue
        break
    return idx


def _skip_runner_flags(cmd: list[str], idx: int) -> int:
    while idx < len(cmd):
        token = cmd[idx]
        if token == "--":
            return idx + 1
        if token in _RUNNER_VALUE_FLAGS:
            idx += 2
            continue
        if token.startswith("-"):
            idx += 1
            continue
        break
    return idx


def _is_ruff_command(cmd: list[str]) -> bool:
    idx = 0
    while idx < len(cmd):
        head = Path(cmd[idx]).name.casefold().removesuffix(".exe")
        if head == "env":
            idx = _skip_env_prefix(cmd, idx + 1)
            continue
        if head in {"uv", "poetry"} and idx + 1 < len(cmd) and cmd[idx + 1] == "run":
            idx = _skip_runner_flags(cmd, idx + 2)
            continue
        if _PYTHON_BIN_RE.fullmatch(head) is not None:
            probe = idx + 1
            while probe < len(cmd):
                token = cmd[probe]
                if token == "-m":
                    if probe + 1 >= len(cmd):
                        return False
                    return Path(cmd[probe + 1]).stem.casefold() == "ruff"
                if token.startswith("-m") and len(token) > 2:
                    return token[2:].casefold() == "ruff"
                if token in {"-", "--"} or token.startswith("-c") or not token.startswith("-"):
                    return False
                if token in {"-W", "-X", "--check-hash-based-pycs"}:
                    probe += 2
                    continue
                probe += 1
            return False
        return Path(cmd[idx]).stem.casefold() == "ruff"
    return False


def _location_value(diagnostic: dict[str, Any], direct: str, nested: str) -> Any:
    location = diagnostic.get("location")
    if isinstance(location, dict) and nested in location:
        return location[nested]
    return diagnostic.get(direct)


def _normalize_diagnostic(path: Path, diagnostic: dict[str, Any]) -> dict[str, Any]:
    code = diagnostic.get("code")
    if not isinstance(code, str):
        code = diagnostic.get("rule", "")
    if not isinstance(code, str):
        code = str(code)
    if code == "invalid-syntax":
        code = "E999"

    filename = diagnostic.get("filename")
    if not isinstance(filename, str):
        filename = str(path)

    message = diagnostic.get("message", "")
    if not isinstance(message, str):
        message = str(message)

    return {
        "path": filename,
        "line": _location_value(diagnostic, "line", "row"),
        "col": _location_value(diagnostic, "col", "column"),
        "message": message,
        "code": code,
    }


def _parse_diagnostics(path: Path, output: str) -> list[dict[str, Any]]:
    payload = json.loads(output or "[]")
    if not isinstance(payload, list):
        return []
    return [_normalize_diagnostic(path, item) for item in payload[:50] if isinstance(item, dict)]


def format_diags(diags: list[dict], *, max_lines: int = 20) -> str:
    """Format diagnostics for appending to the worker's context.

    The result has at most ``max_lines`` lines.  The caller decides whether
    the diagnostics are validation failures; formatting does not enforce or
    reject anything.
    """
    if max_lines <= 0:
        return ""

    lines: list[str] = []
    for diagnostic in diags[:max_lines]:
        location = diagnostic.get("location")
        line = diagnostic.get("line")
        if line is None and isinstance(location, dict):
            line = location.get("row")
        col = diagnostic.get("col")
        if col is None and isinstance(location, dict):
            col = location.get("column")
        path = diagnostic.get("path", diagnostic.get("filename", ""))
        code = diagnostic.get("code", diagnostic.get("rule", ""))
        message = diagnostic.get("message", "")
        lines.append(f"{path}:{line}:{col}: {code} {message}")
    return "\n".join(lines)


class LintDiag:
    """Small Ruff subprocess adapter used by the worker's edit loop."""

    def __init__(
        self, lint_cmd: list[str] | None = None, *, timeout_s: float = LINT_TIMEOUT_S
    ) -> None:
        self.timeout_s = timeout_s
        if lint_cmd is None:
            ruff = shutil.which("ruff")
            self.lint_cmd = [ruff, "check", "--output-format", "json"] if ruff is not None else None
        else:
            self.lint_cmd = list(lint_cmd)

    def is_available(self) -> bool:
        """Return whether a linter command is configured and runnable."""
        return self.lint_cmd is not None

    def lint_file(self, path: Path) -> list[dict]:
        """Run Ruff against exactly one file and return at most 50 findings."""
        if self.lint_cmd is None:
            return []
        if _is_ruff_command(self.lint_cmd) and path.suffix.casefold() not in RUFF_LINT_SUFFIXES:
            return []
        try:
            result = subprocess.run(
                [*self.lint_cmd, str(path)],
                capture_output=True,
                text=True,
                check=False,
                env=scrub_environment(),
                timeout=self.timeout_s,
            )
        except subprocess.TimeoutExpired:
            return [
                {
                    "path": str(path),
                    "line": None,
                    "col": None,
                    "message": f"lint timed out after {self.timeout_s}s",
                    "code": "lint-timeout",
                }
            ]
        try:
            diagnostics = _parse_diagnostics(path, result.stdout)
        except (TypeError, ValueError, RecursionError) as exc:
            return [
                {
                    "path": str(path),
                    "line": None,
                    "col": None,
                    "message": f"lint output was invalid: {exc}",
                    "code": "lint-error",
                }
            ]
        if result.returncode != 0:
            # Ruff uses exit status 1 for ordinary findings, which are already
            # represented by its JSON list. Other failures (and status 1 with
            # no findings) must not look like a clean lint run.
            stderr = result.stderr.strip()
            if result.returncode != 1 or not diagnostics:
                detail = stderr or f"lint command exited with status {result.returncode}"
                diagnostics.insert(
                    0,
                    {
                        "path": str(path),
                        "line": None,
                        "col": None,
                        "message": detail,
                        "code": "lint-error",
                    },
                )
        return diagnostics[:50]

    @staticmethod
    def format_diags(diags: list[dict], *, max_lines: int = 20) -> str:
        """Expose :func:`format_diags` on the adapter without adding state."""
        return format_diags(diags, max_lines=max_lines)
