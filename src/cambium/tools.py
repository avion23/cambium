"""Executable implementations for the worker tool catalogue.

LLM-facing schemas in ``schemas.py`` are the source of truth for argument
validation; every operation executes inside an injected :class:`ToolContext`.
"""

from __future__ import annotations

import asyncio
import codecs
import difflib
import hashlib
import os
import re
import shlex
import signal
import stat
import subprocess
import tempfile
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from inspect import isawaitable
from itertools import count
from pathlib import Path
from typing import Any, cast

from .auth import scrub_environment
from .child_policy import ChildPolicyError
from .lint_diag import LintDiag
from .schemas import INSPECTION_GIT_OPS, TOOL_SCHEMAS, validate_tool_call
from .tasktree import TaskKind
from .textutil import sanitize_terminal_text

MAX_EDIT_BYTES = 2 * 1024 * 1024
MAX_READ_LINES = 2_000
MAX_OUTPUT_BYTES = 64 * 1024
SHELL_OUTPUT_MAX_BYTES = 16 * 1024
SHELL_OUTPUT_HEAD_BYTES = 4 * 1024
SHELL_OUTPUT_TAIL_BYTES = 4 * 1024
LINT_FEEDBACK_MAX_BYTES = 960
GIT_TIMEOUT_S = 30
BATCH_READ_MAX_CONCURRENCY = 4
READ_BATCH_MAX_FILES = 16
READ_BATCH_MAX_BYTES_PER_FILE = 32 * 1024
READ_TRUNCATION_MARKER = "\n... [file truncated]"
OUTPUT_TRUNCATION_MARKER = "\n... [output truncated]"
LINT_FEEDBACK_TRUNCATION_MARKER = "\n... [lint diagnostics truncated]"
OWN_SESSION_READ_ERROR = (
    "read refused: path is inside the worker's own active session; stay focused on the "
    "assigned task instead of inspecting session artifacts, logs, or spill files"
)
_SPILL_COUNTER = count(1)
_ALLOWED_TASK_KINDS = frozenset(member.value for member in TaskKind)
_ALLOWED_TASK_KINDS_TEXT = ", ".join(member.value for member in TaskKind)
_SCHEMA_BY_NAME: dict[str, dict[str, Any]] = {s["name"]: s for s in TOOL_SCHEMAS}

_PARALLEL_CHECK_EXECUTABLES = frozenset(
    {
        "pytest",
        "py.test",
        "ruff",
        "mypy",
        "pyright",
        "flake8",
        "pylint",
        "black",
        "isort",
        "eslint",
        "shellcheck",
        "clang-tidy",
        "go",
        "cargo",
        "git",
    }
)
_PARALLEL_CHECK_MODULES = frozenset({"pytest", "unittest", "ruff", "mypy", "pyright"})
_PARALLEL_MUTATION_FLAGS = frozenset(
    {
        "--accept",
        "--add-noqa",
        "--basetemp",
        "--cache",
        "--cache-clear",
        "--cache-dir",
        "--cache-location",
        "--createstub",
        "--deploy",
        "--exec",
        "--export-fixes",
        "--ext-diff",
        "--fix",
        "--fix-errors",
        "--fix-only",
        "--html",
        "--in-place",
        "--init",
        "--install",
        "--install-types",
        "--junit-xml",
        "--junitxml",
        "--json-report-file",
        "--out-dir",
        "--output",
        "--output-file",
        "--push",
        "--sqlite-cache",
        "--snapshot-update",
        "--target-dir",
        "--textconv",
        "--update-snapshots",
        "--upload",
        "--write",
        "-coverprofile",
        "-exec",
        "-export-fixes",
        "-fix",
        "-fix-errors",
        "-o",
    }
)
_PARALLEL_CONTROL_TOKENS = frozenset({";", "&&", "||", "|", ">", ">>", "<", "<<"})
_PARALLEL_EXECUTABLE_RULES: dict[str, Callable[[tuple[str, ...]], bool]] = {
    "git": lambda a: len(a) >= 2 and a[0] == "diff" and "--check" in a,
    "go": lambda a: bool(a) and a[0] == "test",
    "cargo": lambda a: bool(a) and a[0] in {"test", "check", "clippy"},
    "ruff": lambda a: bool(a) and a[0] == "check",
    "black": lambda a: "--check" in a,
    "isort": lambda a: any(x in {"--check", "--check-only"} for x in a),
}
_PARALLEL_BATCH_REJECTION = (
    "run_shell parallel batch rejected: every call must set parallel=true and use "
    "an allowlisted local check/test command"
)

ToolEventSink = Callable[[dict[str, Any]], Awaitable[None] | None]
ToolProgressSink = Callable[[str, str], Awaitable[None] | None]


@dataclass(frozen=True, slots=True)
class ToolPermissionPolicy:
    shell: bool = True
    network: bool = True


@dataclass(slots=True)
class ToolContext:
    """Dependencies needed by one tool invocation."""

    cwd: Path | str
    lint: LintDiag | None = None
    init: Mapping[str, Any] | None = None
    emit: ToolEventSink | None = None
    progress: ToolProgressSink | None = None
    policy: ToolPermissionPolicy | None = None
    hard_deadline: float | None = None
    task_id: str | None = None

    def __post_init__(self) -> None:
        self.cwd = Path(self.cwd).resolve()

    def close(self) -> None:
        return None

    def __enter__(self) -> ToolContext:
        return self

    def __exit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> None:
        self.close()


@dataclass(frozen=True, slots=True)
class ToolResult:
    ok: bool
    output: str = ""
    error: str | None = None
    duration_ms: int = 0
    output_ref: str | None = None
    output_sha256: str | None = None
    output_bytes: int | None = None
    deadline_exceeded: bool = False


class _ToolFailure(Exception):
    """An expected tool-level failure that belongs in ``ToolResult.error``."""


ToolImplementation = Callable[[dict[str, Any], ToolContext], Awaitable[ToolResult]]


def _duration_ms(started_ns: int) -> int:
    return max(0, (time.monotonic_ns() - started_ns) // 1_000_000)


def _truncate_bytes(raw: bytes, limit: int, marker: str) -> str:
    if len(raw) <= limit:
        return raw.decode("utf-8")
    marker_bytes = marker.encode("utf-8")
    return raw[: max(0, limit - len(marker_bytes))].decode("utf-8", errors="ignore") + marker


def _decode_utf8(raw: bytes, display_path: str) -> str:
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise _ToolFailure(f"file is not valid UTF-8: {display_path}") from exc


def _truncate_text(text: str, limit: int, marker: str) -> str:
    return _truncate_bytes(text.encode("utf-8"), limit, marker)


def _display_path(ctx: ToolContext, path: Path) -> str:
    try:
        return path.relative_to(Path(ctx.cwd)).as_posix() or "."
    except ValueError:
        return str(path)


def _assigned_worktree_file(path: Path, worktree: Path) -> bool:
    try:
        relative = path.relative_to(worktree)
    except ValueError:
        return False
    return not any(part in {".git", ".cambium"} for part in relative.parts)


def _mutation_path(ctx: ToolContext, raw_path: str) -> Path:
    worktree = Path(ctx.cwd).resolve()
    path = (worktree / Path(raw_path).expanduser()).resolve()
    if not _assigned_worktree_file(path, worktree):
        raise _ToolFailure(
            "mutation path must stay inside the assigned worktree and outside "
            f"reserved .git/.cambium metadata: {raw_path}"
        )
    return path


def _reject_active_session_read(
    ctx: ToolContext, requested_path: Path, resolved_path: Path
) -> None:
    session_id = os.environ.get("CAMBIUM_SESSION_ID")
    if not session_id:
        return
    session_dir = Path(session_id).expanduser().resolve()
    requested_abs = requested_path.absolute()
    in_session = requested_abs.is_relative_to(session_dir) or resolved_path.is_relative_to(
        session_dir
    )
    worktree = Path(ctx.cwd).resolve()
    assigned_worktree = (
        worktree != session_dir
        and worktree.is_relative_to(session_dir)
        and (worktree / ".git").exists()
        and _assigned_worktree_file(requested_abs, worktree)
        and _assigned_worktree_file(resolved_path, worktree)
    )
    if in_session and not assigned_worktree:
        raise _ToolFailure(f"{OWN_SESSION_READ_ERROR}: {requested_abs}")


def _ensure_regular_file(path: Path, label: str) -> None:
    mode = path.stat().st_mode
    if stat.S_ISDIR(mode):
        raise IsADirectoryError(path)
    if not stat.S_ISREG(mode):
        raise _ToolFailure(f"path is not a regular file: {label}")


def _read_text(path: Path) -> str:
    try:
        _ensure_regular_file(path, str(path))
        with path.open("rb") as handle:
            raw = handle.read(MAX_EDIT_BYTES + 1)
    except FileNotFoundError as exc:
        raise _ToolFailure(f"file not found: {path}") from exc
    except IsADirectoryError as exc:
        raise _ToolFailure(f"path is a directory: {path}") from exc
    except OSError as exc:
        raise _ToolFailure(f"could not read {path}: {exc}") from exc
    if len(raw) > MAX_EDIT_BYTES:
        raise _ToolFailure(
            f"edit_file source exceeds MAX_EDIT_BYTES ({MAX_EDIT_BYTES} bytes): {path}"
        )
    return _decode_utf8(raw, str(path))


def _atomic_write(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        mode = stat.S_IMODE(path.stat().st_mode)
    except FileNotFoundError:
        mode = None
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=path.parent
    )
    temporary_path: Path | None = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="") as handle:
            handle.write(content)
            handle.flush()
            if mode is not None:
                os.fchmod(handle.fileno(), mode)
            os.fsync(handle.fileno())
        os.replace(temporary_name, path)
        temporary_path = None
    finally:
        if temporary_path is not None:
            try:
                temporary_path.unlink()
            except FileNotFoundError:
                pass


_READ_WINDOW_CHUNK_BYTES = 64 * 1024
_READ_WINDOW_MAX_SCAN_BYTES = MAX_EDIT_BYTES
_LINE_BREAK_RE = re.compile(r"\r\n|\r|\n")


@dataclass(slots=True)
class _WindowScanState:
    start_line: int
    end_line: int
    cap: int
    line_no: int = 0
    in_line: bool = False
    pending_cr: bool = False
    selected_count: int = 0
    selected_bytes: int = 0
    selected_chunks: list[str] | None = None

    def __post_init__(self) -> None:
        if self.selected_chunks is None:
            self.selected_chunks = []

    def _append_selected(self, segment: str) -> None:
        if (
            not segment
            or not (self.start_line <= self.line_no < self.end_line)
            or self.selected_bytes >= self.cap
        ):
            return
        raw = segment.encode("utf-8")
        remaining = self.cap - self.selected_bytes
        if len(raw) <= remaining:
            piece = segment
            added_bytes = len(raw)
        else:
            piece = raw[:remaining].decode("utf-8", errors="ignore")
            added_bytes = len(piece.encode("utf-8"))
        assert self.selected_chunks is not None
        self.selected_chunks.append(piece)
        self.selected_bytes += added_bytes

    def _begin_line(self) -> None:
        if not self.in_line:
            self.line_no += 1
            self.in_line = True
            if self.start_line <= self.line_no < self.end_line:
                self.selected_count += 1

    def feed(self, text: str) -> None:
        if not text:
            return
        pos = 0
        if self.pending_cr:
            self.pending_cr = False
            if text[0] == "\n":
                self._append_selected("\r\n")
                self.in_line = False
                pos = 1
            else:
                self._append_selected("\r")
                self.in_line = False
        if text.endswith("\r"):
            body = text[pos:-1]
            trailing_cr = True
        else:
            body = text[pos:]
            trailing_cr = False
        cursor = 0
        for match in _LINE_BREAK_RE.finditer(body):
            self._begin_line()
            self._append_selected(body[cursor : match.end()])
            self.in_line = False
            cursor = match.end()
        if cursor < len(body):
            self._begin_line()
            self._append_selected(body[cursor:])
        if trailing_cr:
            self._begin_line()
            self.pending_cr = True

    def finish(self) -> None:
        if self.pending_cr:
            self.pending_cr = False
            self._append_selected("\r")
            self.in_line = False


def _stream_line_window(path: Path, start_line: int, max_lines: int) -> str:
    scan = _WindowScanState(
        start_line=start_line,
        end_line=start_line + max_lines,
        cap=READ_BATCH_MAX_BYTES_PER_FILE + 1,
    )
    decoder = codecs.getincrementaldecoder("utf-8")()
    scanned_bytes = 0
    truncated_scan = False
    with path.open("rb") as handle:
        while chunk := handle.read(_READ_WINDOW_CHUNK_BYTES):
            scanned_bytes += len(chunk)
            scan.feed(decoder.decode(chunk, final=False))
            if scanned_bytes >= _READ_WINDOW_MAX_SCAN_BYTES and (
                scan.line_no >= scan.end_line
                or scan.selected_bytes >= scan.cap
                or scan.selected_count == 0
            ):
                if handle.read(1):
                    truncated_scan = True
                    break
        if not truncated_scan:
            scan.feed(decoder.decode(b"", final=True))
        scan.finish()
    qual = "at least " if truncated_scan else ""
    if not scan.selected_count:
        header = f"showing no lines from {start_line}; file has {qual}{scan.line_no} lines\n"
        return _truncate_text(header, READ_BATCH_MAX_BYTES_PER_FILE, READ_TRUNCATION_MARKER)
    header = (
        f"showing lines {start_line}-{start_line + scan.selected_count - 1} "
        f"of {qual}{scan.line_no}\n"
    )
    assert scan.selected_chunks is not None
    return _truncate_text(
        header + "".join(scan.selected_chunks),
        READ_BATCH_MAX_BYTES_PER_FILE,
        READ_TRUNCATION_MARKER,
    )


def _read_file_sync(
    path: Path,
    display_path: str,
    offset: int | None = None,
    limit: int | None = None,
) -> ToolResult:
    try:
        _ensure_regular_file(path, display_path)
        if offset is not None or limit is not None:
            return ToolResult(
                ok=True,
                output=_stream_line_window(
                    path,
                    offset if offset is not None else 1,
                    limit if limit is not None else MAX_READ_LINES,
                ),
            )
        with path.open("rb") as handle:
            raw = handle.read(READ_BATCH_MAX_BYTES_PER_FILE + 1)
        codecs.getincrementaldecoder("utf-8")().decode(
            raw, final=len(raw) <= READ_BATCH_MAX_BYTES_PER_FILE
        )
    except FileNotFoundError as exc:
        raise _ToolFailure(f"file not found: {display_path}") from exc
    except IsADirectoryError as exc:
        raise _ToolFailure(f"path is a directory: {display_path}") from exc
    except UnicodeDecodeError as exc:
        raise _ToolFailure(f"file is not valid UTF-8: {display_path}") from exc
    except OSError as exc:
        raise _ToolFailure(f"could not read {display_path}: {exc}") from exc

    output = (
        _truncate_bytes(raw, READ_BATCH_MAX_BYTES_PER_FILE, READ_TRUNCATION_MARKER)
        if len(raw) > READ_BATCH_MAX_BYTES_PER_FILE
        else _decode_utf8(raw, display_path)
    )
    return ToolResult(ok=True, output=output)


async def _read_file(args: dict[str, Any], ctx: ToolContext) -> ToolResult:
    requested_path = Path(ctx.cwd) / Path(args["path"]).expanduser()
    path = requested_path.resolve()
    _reject_active_session_read(ctx, requested_path, path)
    return await asyncio.to_thread(
        _read_file_sync, path, _display_path(ctx, path), args.get("offset"), args.get("limit")
    )


def _is_lint_warning(diagnostic: dict[str, Any]) -> bool:
    severity = diagnostic.get("severity", diagnostic.get("level"))
    if isinstance(severity, str):
        return severity.casefold() in {"warning", "warn", "w"}
    if isinstance(severity, int):
        return severity == 2
    code = diagnostic.get("code", diagnostic.get("rule", ""))
    return isinstance(code, str) and code.upper().startswith("W")


def _lint_feedback(ctx: ToolContext, path: Path) -> str:
    if ctx.lint is None:
        return "lint: clean"
    try:
        raw_diags = ctx.lint.lint_file(path)
        diagnostics = [
            item
            for item in (raw_diags if isinstance(raw_diags, list) else list(raw_diags))
            if isinstance(item, dict)
        ]
        if not diagnostics:
            return "lint: clean"
        warnings = sum(_is_lint_warning(d) for d in diagnostics)
        errors = len(diagnostics) - warnings
        summary = (
            f"lint: {errors} error{'s' if errors != 1 else ''}, "
            f"{warnings} warning{'s' if warnings != 1 else ''}"
        )
        error_lines = [d for d in diagnostics if not _is_lint_warning(d)][:3]
        if error_lines:
            details = str(ctx.lint.format_diags(error_lines))
            if details:
                summary += f"\nLint diagnostics:\n{details}"
        return _truncate_text(summary, LINT_FEEDBACK_MAX_BYTES, LINT_FEEDBACK_TRUNCATION_MARKER)
    except Exception:
        return "lint: unavailable"


async def _write_or_edit_finish(ctx: ToolContext, path: Path, verb: str) -> ToolResult:
    output = f"{verb} {_display_path(ctx, path)}"
    feedback = await asyncio.to_thread(_lint_feedback, ctx, path)
    if feedback:
        output += f"\n{feedback}"
    return ToolResult(ok=True, output=output)


async def _write_file(args: dict[str, Any], ctx: ToolContext) -> ToolResult:
    path = _mutation_path(ctx, args["path"])
    try:
        await asyncio.to_thread(_atomic_write, path, args["content"])
    except OSError as exc:
        raise _ToolFailure(f"could not write {_display_path(ctx, path)}: {exc}") from exc
    return await _write_or_edit_finish(ctx, path, "wrote")


_EDIT_CONTEXT_MAX_CHARS = 480
_EDIT_CONTEXT_MAX_LINES = 8
_EDIT_CONTEXT_ANCHORS = 5
_EDIT_CONTEXT_FUZZY_LIMIT = 2_000
_EDIT_CONTEXT_FUZZY_MAX_QUERY = 240


def _format_numbered_window(lines: list[str], start: int, end: int) -> str:
    lo = max(0, start)
    hi = min(len(lines), end, lo + _EDIT_CONTEXT_MAX_LINES)
    snippet = "\n".join(f"{idx + 1}: {lines[idx]}" for idx in range(lo, hi))
    if len(snippet) > _EDIT_CONTEXT_MAX_CHARS:
        return snippet[: _EDIT_CONTEXT_MAX_CHARS - 1] + "…"
    return snippet


def _score_anchor_window(
    lines: list[str], start: int, window_len: int, target_set: set[str], first_target: str
) -> tuple[int, int, int]:
    hi = min(len(lines), start + window_len)
    matched = {
        stripped for idx in range(start, hi) if (stripped := lines[idx].strip()) in target_set
    }
    first_match = 1 if 0 <= start < len(lines) and lines[start].strip() == first_target else 0
    return (sum(len(item) for item in matched), len(matched), first_match)


def _best_anchor_range(lines: list[str], target_lines: list[str]) -> tuple[int, int] | None:
    target_set = set(target_lines)
    first_target = target_lines[0]
    first_index: dict[str, int] = {}
    for offset, target in enumerate(target_lines):
        first_index.setdefault(target, offset)
    # Pick up to the 5 longest distinct target lines as anchors so repeated
    # braces or short keywords cannot trigger quadratic window re-scoring.
    anchors = set(
        sorted(first_index, key=lambda item: (-len(item), first_index[item]))[
            :_EDIT_CONTEXT_ANCHORS
        ]
    )
    window_len = min(len(target_lines) + 2, _EDIT_CONTEXT_MAX_LINES)
    best_score = (0, 0, 0)
    best_start: int | None = None
    seen_starts: set[int] = set()
    for idx, line in enumerate(lines):
        stripped = line.strip()
        if stripped not in anchors:
            continue
        offset = first_index[stripped]
        start = max(0, idx - offset) if offset < window_len else max(0, idx - window_len // 2)
        if start in seen_starts:
            continue
        seen_starts.add(start)
        score = _score_anchor_window(lines, start, window_len, target_set, first_target)
        if score > best_score:
            best_score = score
            best_start = start
    if best_start is None:
        return None
    return max(0, best_start - 1), min(len(lines), best_start + window_len)


def _best_fuzzy_range(lines: list[str], target_lines: list[str]) -> tuple[int, int] | None:
    if len(lines) > _EDIT_CONTEXT_FUZZY_LIMIT:
        return None
    query = max(target_lines, key=len)[:_EDIT_CONTEXT_FUZZY_MAX_QUERY]
    query_len = len(query)
    if query_len < 4:
        return None
    max_cand_len = max(_EDIT_CONTEXT_FUZZY_MAX_QUERY, query_len * 2)
    matcher = difflib.SequenceMatcher(None, query, "")
    best_ratio = 0.5
    best_idx: int | None = None
    for idx, line in enumerate(lines):
        stripped_full = line.strip()
        full_len = len(stripped_full)
        if not full_len or 2 * min(query_len, full_len) <= best_ratio * (query_len + full_len):
            continue
        stripped = stripped_full[:max_cand_len]
        matcher.set_seq2(stripped)
        if matcher.quick_ratio() <= best_ratio:
            continue
        ratio = matcher.ratio()
        if ratio > best_ratio:
            best_ratio = ratio
            best_idx = idx
    if best_idx is None:
        return None
    return max(0, best_idx - 2), min(len(lines), best_idx + 4)


def _edit_context(content: str, old_string: str) -> str:
    if not content:
        return "<empty file>"
    if old_string and (pos := content.find(old_string)) >= 0:
        preview = repr(content[max(0, pos - 80) : min(len(content), pos + len(old_string) + 80)])
        if len(preview) > _EDIT_CONTEXT_MAX_CHARS:
            return preview[: _EDIT_CONTEXT_MAX_CHARS - 1] + "…"
        return preview
    lines = _LINE_BREAK_RE.split(content)
    target_lines = [line.strip() for line in _LINE_BREAK_RE.split(old_string) if line.strip()]
    if target_lines:
        bounds = _best_anchor_range(lines, target_lines) or _best_fuzzy_range(lines, target_lines)
        if bounds is not None:
            return f"nearest lines:\n{_format_numbered_window(lines, bounds[0], bounds[1])}"
    return f"file head:\n{_format_numbered_window(lines, 0, 4)}"


async def _edit_file(args: dict[str, Any], ctx: ToolContext) -> ToolResult:
    path = _mutation_path(ctx, args["path"])
    content = await asyncio.to_thread(_read_text, path)
    old_string = args["old_string"]
    occurrences = content.count(old_string)
    if occurrences != 1:
        context = await asyncio.to_thread(_edit_context, content, old_string)
        raise _ToolFailure(
            "edit_file requires exactly one occurrence of old_string; "
            f"found {occurrences}. Context: {context}"
        )
    try:
        await asyncio.to_thread(
            _atomic_write, path, content.replace(old_string, args["new_string"], 1)
        )
    except OSError as exc:
        raise _ToolFailure(f"could not edit {_display_path(ctx, path)}: {exc}") from exc
    return await _write_or_edit_finish(ctx, path, "edited")


def _process_output(stdout: Any, stderr: Any) -> str:
    out = (
        stdout.decode("utf-8", errors="replace") if isinstance(stdout, bytes) else str(stdout or "")
    )
    err = (
        stderr.decode("utf-8", errors="replace") if isinstance(stderr, bytes) else str(stderr or "")
    )
    if out and err:
        return out + ("" if out.endswith("\n") else "\n") + err
    return out or err


_PROCESS_CAPTURE_BYTES = MAX_OUTPUT_BYTES + 1
_PROCESS_MAX_TEMP_BYTES = 16 * 1024 * 1024
_PROCESS_READ_CHUNK_BYTES = 8192
_PROCESS_DRAIN_TIMEOUT_S = 0.5
_PROCESS_PROGRESS_MAX_BYTES = 2048
_PROCESS_PROGRESS_MAX_LINES = 2


def _bounded_process_delta(raw: bytes) -> str:
    text = sanitize_terminal_text(raw.decode("utf-8", errors="replace"))
    lines = text.splitlines()
    if len(lines) > _PROCESS_PROGRESS_MAX_LINES:
        text = "\n".join(lines[-_PROCESS_PROGRESS_MAX_LINES:])
    encoded = text.encode("utf-8")
    if len(encoded) > _PROCESS_PROGRESS_MAX_BYTES:
        text = encoded[-_PROCESS_PROGRESS_MAX_BYTES:].decode("utf-8", errors="ignore")
    return text


async def _notify_progress(
    progress: ToolProgressSink | None,
    stream_name: str,
    raw: bytes,
) -> None:
    if progress is None or not (delta := _bounded_process_delta(raw)):
        return
    try:
        result = progress(stream_name, delta)
        if isawaitable(result):
            await asyncio.wait_for(result, _PROCESS_DRAIN_TIMEOUT_S)
    except asyncio.CancelledError:
        raise
    except Exception:
        return


def _spill_directory(ctx: ToolContext) -> Path:
    session_id = os.environ.get("CAMBIUM_SESSION_ID")
    root = Path(session_id).expanduser() if session_id else Path(ctx.cwd)
    return root.resolve() / ".cambium" / "spill"


def _read_logical_slice(
    stdout: Any,
    stdout_size: int,
    separator: bytes,
    stderr: Any,
    stderr_size: int,
    start: int,
    length: int,
) -> bytes:
    if length <= 0:
        return b""
    wanted_end = start + length
    cursor = 0
    pieces: list[bytes] = []
    for source, size in ((stdout, stdout_size), (separator, len(separator)), (stderr, stderr_size)):
        lo, hi = max(start, cursor), min(wanted_end, cursor + size)
        if lo < hi:
            offset, span = lo - cursor, hi - lo
            if isinstance(source, bytes):
                pieces.append(source[offset : offset + span])
            else:
                source.seek(offset)
                pieces.append(source.read(span))
        cursor += size
    return b"".join(pieces)


def _write_spill(
    stdout: Any,
    stderr: Any,
    separator: bytes,
    directory: Path,
) -> tuple[Path, str] | None:
    try:
        directory.mkdir(parents=True, exist_ok=True)
    except OSError:
        return None

    while True:
        path = directory / f"run-{os.getpid()}-{next(_SPILL_COUNTER)}.txt"
        try:
            descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError:
            continue
        except OSError:
            return None
        try:
            digest = hashlib.sha256()
            with os.fdopen(descriptor, "wb") as handle:
                descriptor = -1
                for stream, sep in ((stdout, separator), (stderr, b"")):
                    stream.seek(0)
                    while chunk := stream.read(64 * 1024):
                        handle.write(chunk)
                        digest.update(chunk)
                    if sep:
                        handle.write(sep)
                        digest.update(sep)
                handle.flush()
                os.fsync(handle.fileno())
        except OSError:
            if descriptor >= 0:
                os.close(descriptor)
            try:
                path.unlink()
            except FileNotFoundError:
                pass
            return None
        return path, digest.hexdigest()


def _shell_output(
    stdout: Any,
    stderr: Any,
    ctx: ToolContext,
    output_limit: int = SHELL_OUTPUT_MAX_BYTES,
) -> tuple[str, str | None, str | None, int | None]:
    stdout.seek(0, os.SEEK_END)
    stdout_size = stdout.tell()
    stderr.seek(0, os.SEEK_END)
    stderr_size = stderr.tell()

    separator = b""
    if stdout_size and stderr_size:
        stdout.seek(stdout_size - 1)
        separator = b"" if stdout.read(1) == b"\n" else b"\n"
    total = stdout_size + len(separator) + stderr_size
    if total <= output_limit:
        raw = _read_logical_slice(stdout, stdout_size, separator, stderr, stderr_size, 0, total)
        return raw.decode("utf-8", errors="replace"), None, None, None

    directory = _spill_directory(ctx)
    spilled = _write_spill(stdout, stderr, separator, directory)
    spill_path, output_sha256 = spilled if spilled is not None else (None, None)
    output_ref = (
        spill_path.relative_to(directory.parent.parent).as_posix()
        if spill_path is not None
        else None
    )
    head = _read_logical_slice(
        stdout, stdout_size, separator, stderr, stderr_size, 0, SHELL_OUTPUT_HEAD_BYTES
    )
    tail = _read_logical_slice(
        stdout,
        stdout_size,
        separator,
        stderr,
        stderr_size,
        total - SHELL_OUTPUT_TAIL_BYTES,
        SHELL_OUTPUT_TAIL_BYTES,
    )
    marker = f"\n[... {total} bytes truncated, full output: {output_ref or 'unavailable'} ...]\n"
    output = (
        head.decode("utf-8", errors="replace") + marker + tail.decode("utf-8", errors="replace")
    )
    return output, output_ref, output_sha256, total if output_ref is not None else None


def _timeout_expired(
    command: list[str],
    timeout: float,
    ctx: ToolContext,
    hard_limited: bool,
    output: str | None = None,
    meta: tuple[str | None, str | None, int | None] = (None, None, None),
) -> subprocess.TimeoutExpired:
    err = subprocess.TimeoutExpired(command, timeout, output=output)
    err.output_ref, err.output_sha256, err.output_bytes = meta  # type: ignore[attr-defined]
    err.hard_deadline = hard_limited or (  # type: ignore[attr-defined]
        ctx.hard_deadline is not None and time.monotonic() >= ctx.hard_deadline
    )
    return err


def _cap_timeout(
    command: list[str],
    timeout: float,
    ctx: ToolContext,
    *,
    raise_immediately: bool,
) -> tuple[float, bool]:
    if ctx.hard_deadline is None:
        return timeout, False
    remaining = ctx.hard_deadline - time.monotonic()
    if remaining <= 0:
        if raise_immediately:
            raise _timeout_expired(command, 0, ctx, True)
        return 0.0, True
    return min(timeout, remaining), remaining <= timeout


def _kill_process_group(pid: int) -> None:
    try:
        os.killpg(pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError, OSError):
        pass


async def _run_shell_process(
    command: list[str],
    cwd: Path,
    timeout_s: int,
    ctx: ToolContext,
    output_limit: int = SHELL_OUTPUT_MAX_BYTES,
) -> subprocess.CompletedProcess[str]:
    timeout, hard_limited = _cap_timeout(command, float(timeout_s), ctx, raise_immediately=True)
    with tempfile.TemporaryFile() as stdout, tempfile.TemporaryFile() as stderr:
        process = await asyncio.create_subprocess_exec(
            *command,
            cwd=cwd,
            env=scrub_environment(),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
            limit=_PROCESS_CAPTURE_BYTES,
        )
        completion = asyncio.gather(
            asyncio.create_task(process.wait()),
            asyncio.create_task(
                _capture_process_stream(process.stdout, stdout, "stdout", ctx.progress)
            ),
            asyncio.create_task(
                _capture_process_stream(process.stderr, stderr, "stderr", ctx.progress)
            ),
        )
        timeout, capped = _cap_timeout(command, timeout, ctx, raise_immediately=False)
        hard_limited = hard_limited or capped
        try:
            try:
                await asyncio.wait_for(asyncio.shield(completion), timeout)
            except (TimeoutError, asyncio.CancelledError) as exc:
                _kill_process_group(process.pid)
                await _bounded_process_drain(completion)
                if isinstance(exc, asyncio.CancelledError):
                    raise
                stdout.flush()
                stderr.flush()
                output, output_ref, output_sha256, output_bytes = await asyncio.to_thread(
                    _shell_output, stdout, stderr, ctx, output_limit
                )
                raise _timeout_expired(
                    command,
                    timeout,
                    ctx,
                    hard_limited,
                    output,
                    (output_ref, output_sha256, output_bytes),
                ) from exc

            stdout.flush()
            stderr.flush()
            output, *meta = await asyncio.to_thread(
                _shell_output, stdout, stderr, ctx, output_limit
            )
            if process.returncode is None:
                raise _timeout_expired(command, timeout, ctx, hard_limited, output, tuple(meta))  # type: ignore[arg-type]
            completed = subprocess.CompletedProcess(command, process.returncode, output, "")
            completed.output_ref, completed.output_sha256, completed.output_bytes = meta  # type: ignore[attr-defined]
            completed.stderr_bytes = os.fstat(stderr.fileno()).st_size  # type: ignore[attr-defined]
            return completed
        finally:
            _kill_process_group(process.pid)


async def _capture_process_stream(
    stream: Any,
    target: Any,
    stream_name: str,
    progress: ToolProgressSink | None,
) -> None:
    captured = 0
    while chunk := await stream.read(_PROCESS_READ_CHUNK_BYTES):
        remaining = _PROCESS_MAX_TEMP_BYTES - captured
        if remaining > 0:
            portion = chunk[:remaining]
            target.write(portion)
            captured += len(portion)
        await _notify_progress(progress, stream_name, chunk)


async def _bounded_process_drain(completion: asyncio.Future[Any]) -> None:
    try:
        await asyncio.wait_for(asyncio.shield(completion), _PROCESS_DRAIN_TIMEOUT_S)
    except (TimeoutError, asyncio.CancelledError):
        completion.cancel()
        await asyncio.gather(completion, return_exceptions=True)


def _process_artifacts(source: Any) -> dict[str, Any]:
    return {
        "output_ref": getattr(source, "output_ref", None),
        "output_sha256": getattr(source, "output_sha256", None),
        "output_bytes": getattr(source, "output_bytes", None),
    }


GIT_OPS: frozenset[str] = frozenset(
    v
    for v in _SCHEMA_BY_NAME["git_op"]["parameters"]["properties"]["op"]["enum"]
    if isinstance(v, str)
)


def _normalize_git_op_tokens(op: str, raw_args: str, cwd: Path) -> list[str]:
    try:
        tokens = shlex.split(raw_args)
    except ValueError as exc:
        raise _ToolFailure(f"invalid git arguments: {exc}") from exc
    if len(tokens) >= 2 and tokens[0] == "git" and tokens[1] == op:
        return tokens[2:]
    if tokens and tokens[0] == op and not (len(tokens) == 1 and (cwd / op).exists()):
        return tokens[1:]
    return tokens


def _has_no_index_option(options: Sequence[str]) -> bool:
    return any(
        token == "--no-index" or (token.startswith("--no-in") and "--no-index".startswith(token))
        for token in options
    )


def _validate_single_diff_path(raw_path: str, worktree: Path, ctx: ToolContext) -> None:
    if not raw_path:
        return
    requested = worktree / Path(raw_path).expanduser()
    resolved = requested.resolve()
    _reject_active_session_read(ctx, requested, resolved)
    if raw_path.startswith(("/", "~")):
        raise _ToolFailure(f"git diff path must stay inside the assigned worktree: {raw_path}")
    if any(part in {"..", ".git", ".cambium"} for part in Path(raw_path).parts):
        raise _ToolFailure(
            "git diff path must stay inside the assigned worktree and outside "
            f"reserved .git/.cambium metadata: {raw_path}"
        )
    if not _assigned_worktree_file(resolved, worktree):
        raise _ToolFailure(
            "git diff path must stay inside the assigned worktree and outside "
            f"reserved .git/.cambium metadata: {raw_path}"
        )


def _validate_git_diff_token(
    raw_path: str, worktree: Path, ctx: ToolContext, *, allow_revspec: bool
) -> None:
    _validate_single_diff_path(raw_path, worktree, ctx)
    if not allow_revspec or ":" not in raw_path:
        return
    for idx, ch in enumerate(raw_path):
        if ch != ":":
            continue
        suffix = raw_path[idx + 1 :]
        _validate_single_diff_path(suffix, worktree, ctx)
        if suffix.startswith("(") and ")" in suffix:
            _validate_single_diff_path(suffix.split(")", 1)[1], worktree, ctx)


def _validate_git_diff_paths(
    tokens: Sequence[str], options: Sequence[str], ctx: ToolContext
) -> None:
    worktree = Path(ctx.cwd).resolve()
    after = list(tokens[tokens.index("--") + 1 :]) if "--" in tokens else []
    before = [token for token in options if not token.startswith("-")]
    for raw_path in before:
        _validate_git_diff_token(raw_path, worktree, ctx, allow_revspec=True)
    for raw_path in after:
        _validate_git_diff_token(raw_path, worktree, ctx, allow_revspec=False)


def _is_forbidden_git_flag(op: str, flag: str) -> bool:
    if flag in {"--output", "--ext-diff", "--textconv", "--show-signature"}:
        return True
    if op in {"diff", "log"} and (
        flag == "-o"
        or (flag.startswith("-o") and not flag.startswith("--"))
        or flag.startswith("--output")
        or (flag.startswith("--out") and "--output".startswith(flag))
    ):
        return True
    return (
        op == "diff"
        and flag.startswith("--")
        and flag != "--text"
        and any(opt.startswith(flag) for opt in ("--ext-diff", "--textconv"))
    )


def _build_git_command(op: str, argument_tokens: list[str]) -> tuple[list[str], list[str]]:
    options = (
        argument_tokens[: argument_tokens.index("--")]
        if "--" in argument_tokens
        else argument_tokens
    )
    if op not in {"status", "diff", "log"}:
        return ["git", "-c", "core.hooksPath=/dev/null", op, *argument_tokens], options
    for token in options:
        flag = token.partition("=")[0]
        if _is_forbidden_git_flag(op, flag):
            raise _ToolFailure(f"git inspection does not permit {flag}")
    flags = ["--no-ext-diff", "--no-textconv"] if op in {"diff", "log"} else []
    if op == "log":
        flags.append("--no-show-signature")
    cmd = [
        "git",
        "--no-pager",
        "--no-optional-locks",
        "-c",
        "core.fsmonitor=false",
        "-c",
        "core.hooksPath=/dev/null",
        op,
        *flags,
    ]
    return [*cmd, *argument_tokens], options


async def _git_op(args: dict[str, Any], ctx: ToolContext) -> ToolResult:
    op = args["op"]
    if op not in GIT_OPS:
        raise _ToolFailure(f"git operation is not allowlisted: {op!r}")
    if ctx.policy is not None and not ctx.policy.shell and op not in INSPECTION_GIT_OPS:
        return ToolResult(ok=False, error="permission_denied:shell")
    cwd = Path(ctx.cwd)
    tokens = _normalize_git_op_tokens(op, args.get("args", ""), cwd)
    command, options = _build_git_command(op, tokens)
    if op == "diff":
        _validate_git_diff_paths(tokens, options, ctx)
    try:
        result = await _run_shell_process(command, cwd, GIT_TIMEOUT_S, ctx, MAX_OUTPUT_BYTES)
    except subprocess.TimeoutExpired as exc:
        output = _truncate_text(
            _process_output(exc.stdout, exc.stderr), MAX_OUTPUT_BYTES, OUTPUT_TRUNCATION_MARKER
        )
        hard_deadline = bool(getattr(exc, "hard_deadline", False))
        reason = (
            "git operation exceeded the task hard wall deadline"
            if hard_deadline
            else f"git {op} timed out after {GIT_TIMEOUT_S}s"
        )
        return ToolResult(
            False, output, reason, deadline_exceeded=hard_deadline, **_process_artifacts(exc)
        )
    except OSError as exc:
        raise _ToolFailure(f"could not run git {op}: {exc}") from exc

    output = _truncate_text(
        _process_output(result.stdout, result.stderr), MAX_OUTPUT_BYTES, OUTPUT_TRUNCATION_MARKER
    )
    artifacts = _process_artifacts(result)
    if (
        op == "diff"
        and result.returncode == 1
        and _has_no_index_option(options)
        and getattr(result, "stderr_bytes", None) == 0
        and not any(
            t.startswith("--")
            and any(f.startswith(t.partition("=")[0]) for f in ("--quiet", "--exit-code"))
            for t in options
        )
    ):
        output = _truncate_text(
            "git diff found differences (exit status 1)\n" + output,
            MAX_OUTPUT_BYTES,
            OUTPUT_TRUNCATION_MARKER,
        )
        return ToolResult(True, output, **artifacts)
    if result.returncode != 0:
        return ToolResult(
            False, output, f"git {op} exited with status {result.returncode}", **artifacts
        )
    return ToolResult(True, output, **artifacts)


async def _run_shell(args: dict[str, Any], ctx: ToolContext) -> ToolResult:
    command = args["cmd"]
    if not command:
        raise _ToolFailure("run_shell command must contain at least one token")
    timeout_s = args.get("timeout_s", 120)
    if timeout_s <= 0:
        raise _ToolFailure("run_shell timeout_s must be greater than zero")
    try:
        result = await _run_shell_process(command, Path(ctx.cwd), timeout_s, ctx)
    except subprocess.TimeoutExpired as exc:
        output = (
            exc.output if isinstance(exc.output, str) else _process_output(exc.stdout, exc.stderr)
        )
        hard_deadline = bool(getattr(exc, "hard_deadline", False))
        reason = (
            "run_shell exceeded the task hard wall deadline"
            if hard_deadline
            else f"run_shell timed out after {timeout_s}s"
        )
        return ToolResult(
            False, output, reason, deadline_exceeded=hard_deadline, **_process_artifacts(exc)
        )
    except FileNotFoundError as exc:
        raise _ToolFailure(f"command not found: {command[0]!r}") from exc
    except OSError as exc:
        raise _ToolFailure(f"could not run command {command[0]!r}: {exc}") from exc

    artifacts = _process_artifacts(result)
    if result.returncode != 0:
        return ToolResult(
            False, result.stdout, f"run_shell exited with status {result.returncode}", **artifacts
        )
    return ToolResult(True, result.stdout, **artifacts)


def _python_executable(name: str) -> bool:
    if name in {"python", "python3", "pypy", "pypy3"}:
        return True
    suffix = name.removeprefix("python") if name.startswith("python") else ""
    return bool(suffix) and all(ch.isdigit() or ch == "." for ch in suffix)


def _python_parallel_check(arguments: tuple[str, ...]) -> bool:
    if len(arguments) < 2 or arguments[0] != "-m" or arguments[1] not in _PARALLEL_CHECK_MODULES:
        return False
    return arguments[1] != "ruff" or (len(arguments) >= 3 and arguments[2] == "check")


def _is_parallel_mutation_token(token: str) -> bool:
    if token in _PARALLEL_CONTROL_TOKENS:
        return True
    flag = token.partition("=")[0]
    if flag in _PARALLEL_MUTATION_FLAGS or flag.startswith("--cov"):
        return True
    return flag.startswith("-o") and not flag.startswith("--")


def is_parallel_shell_command(command: object) -> bool:
    """Return whether ``command`` has a known local check/test shape."""
    if not isinstance(command, Sequence) or isinstance(command, str | bytes | bytearray):
        return False
    tokens = tuple(command)
    if not tokens or any(not isinstance(t, str) or not t for t in tokens):
        return False
    if any(_is_parallel_mutation_token(t) for t in tokens):
        return False
    executable = Path(tokens[0]).name.lower().removesuffix(".exe")
    arguments = tokens[1:]
    if _python_executable(executable):
        return _python_parallel_check(arguments)
    if executable not in _PARALLEL_CHECK_EXECUTABLES:
        return False
    rule = _PARALLEL_EXECUTABLE_RULES.get(executable)
    return rule(arguments) if rule is not None else True


def is_parallel_shell_check(arguments: Mapping[str, Any] | object) -> bool:
    """Return whether run-shell arguments explicitly opt into a safe check."""
    return (
        isinstance(arguments, Mapping)
        and arguments.get("parallel") is True
        and is_parallel_shell_command(arguments.get("cmd"))
    )


def _shell_batch_arguments(call: Mapping[str, Any]) -> Mapping[str, Any] | None:
    arguments = call.get("arguments")
    if isinstance(arguments, Mapping):
        return arguments
    if call.get("name") == "run_shell":
        return {key: value for key, value in call.items() if key != "name"}
    return call


def is_parallel_shell_call(call: Mapping[str, Any]) -> bool:
    """Return whether one normalized tool call opts into safe overlap."""
    if "name" in call and call.get("name") != "run_shell":
        return False
    arguments = _shell_batch_arguments(call)
    return arguments is not None and is_parallel_shell_check(arguments)


async def run_shell_batch(
    calls: Sequence[Mapping[str, Any]],
    ctx: ToolContext,
) -> tuple[ToolResult, ...]:
    """Execute an explicitly eligible shell-check batch concurrently."""
    batch = tuple(calls)
    if not batch:
        return ()
    if not all(is_parallel_shell_call(call) for call in batch):
        return tuple(ToolResult(ok=False, error=_PARALLEL_BATCH_REJECTION) for _ in batch)

    async def _run(call: Mapping[str, Any]) -> ToolResult:
        arguments = dict(cast(Mapping[str, Any], _shell_batch_arguments(call)))
        arguments.pop("parallel", None)
        return await run_tool("run_shell", arguments, ctx)

    gathered = await asyncio.gather(*(_run(call) for call in batch), return_exceptions=True)
    results: list[ToolResult] = []
    for item in gathered:
        if isinstance(item, asyncio.CancelledError):
            raise item
        results.append(
            ToolResult(ok=False, error=f"run_shell failed: {item}")
            if isinstance(item, Exception)
            else cast(ToolResult, item)
        )
    return tuple(results)


async def _read_batch(args: dict[str, Any], ctx: ToolContext) -> ToolResult:
    requested_paths = args["paths"]
    paths = requested_paths[:READ_BATCH_MAX_FILES]
    if not paths:
        raise _ToolFailure("read_batch requires at least one path")
    semaphore = asyncio.Semaphore(BATCH_READ_MAX_CONCURRENCY)
    window_args: dict[str, Any] = {key: args[key] for key in ("offset", "limit") if key in args}

    async def _bounded_read(path: str) -> ToolResult:
        async with semaphore:
            try:
                return await _read_file({"path": path, **window_args}, ctx)
            except _ToolFailure as exc:
                return ToolResult(ok=False, error=str(exc))
            except Exception as exc:
                return ToolResult(ok=False, error=f"read_batch failed: {exc}")

    results = await asyncio.gather(*(_bounded_read(path) for path in paths))
    parts: list[str] = []
    if omitted := len(requested_paths) - len(paths):
        parts.append(
            f"[read_batch capped at {READ_BATCH_MAX_FILES} files; {omitted} file(s) omitted]"
        )
    ok = True
    for path, result in zip(paths, results, strict=True):
        body = result.output if result.ok else (result.error or "read failed")
        parts.append(f"--- {path} ---\n{body}")
        ok = ok and result.ok
    return ToolResult(
        ok=ok,
        output=_truncate_text("\n\n".join(parts), MAX_OUTPUT_BYTES, OUTPUT_TRUNCATION_MARKER),
    )


async def _repo_query(args: dict[str, Any], ctx: ToolContext) -> ToolResult:
    from .code_index import query_repository

    output = await asyncio.to_thread(query_repository, ctx.cwd, args)
    return ToolResult(True, _truncate_text(output, 16 * 1024, OUTPUT_TRUNCATION_MARKER))


async def _branch_history(args: dict[str, Any], ctx: ToolContext) -> ToolResult:
    from .branch_history import query_branch_history

    session_dir = os.environ.get("CAMBIUM_SESSION_ID")
    if not session_dir:
        raise _ToolFailure("branch history requires a supervised session")
    return ToolResult(True, await asyncio.to_thread(query_branch_history, session_dir, args))


async def _inspect_state(args: dict[str, Any], ctx: ToolContext) -> ToolResult:
    from .state_view import state_text

    session_dir = os.environ.get("CAMBIUM_SESSION_ID")
    if not session_dir:
        raise _ToolFailure("state inspection requires a supervised session")
    task_id = args.get("task_id") or ctx.task_id or os.environ.get("CAMBIUM_TASK_ID")
    return ToolResult(True, await asyncio.to_thread(state_text, session_dir, task_id))


async def _delegate(args: dict[str, Any], ctx: ToolContext) -> ToolResult:
    """Validate and register one child proposal for supervisor admission."""
    child_task_id = args["child_task_id"]
    if any(ch.isspace() for ch in child_task_id):
        return ToolResult(
            ok=False,
            error="validation failed: child_task_id must not contain whitespace",
        )
    kind = args.get("kind", "feature")
    if kind not in _ALLOWED_TASK_KINDS:
        return ToolResult(
            ok=False,
            error=(
                f"validation failed: unknown task kind {kind} (allowed: {_ALLOWED_TASK_KINDS_TEXT})"
            ),
        )
    from .child_policy import complete_child_policy

    try:
        complete_child_policy(args["spec"], read_only=kind == "investigation")
    except ChildPolicyError as exc:
        return ToolResult(ok=False, error=f"validation failed: {exc}")
    return ToolResult(
        ok=True, output=f"child {child_task_id} proposed; supervisor admission pending"
    )


TOOL_DISPATCH: dict[str, ToolImplementation] = {
    "repo_query": _repo_query,
    "branch_history": _branch_history,
    "inspect_state": _inspect_state,
    "delegate": _delegate,
    "read_batch": _read_batch,
    "write_file": _write_file,
    "edit_file": _edit_file,
    "git_op": _git_op,
    "run_shell": _run_shell,
}
_TOOL_PERMISSION_REQUIREMENTS = {"run_shell": "shell"}


async def run_tool(name: str, args: dict[str, Any], ctx: ToolContext) -> ToolResult:
    """Validate and execute one named worker tool."""
    started_ns = time.monotonic_ns()
    schema = _SCHEMA_BY_NAME.get(name) if isinstance(name, str) else None
    if schema is None:
        return ToolResult(
            ok=False, error=f"unknown tool: {name!r}", duration_ms=_duration_ms(started_ns)
        )

    validation_errors = validate_tool_call(schema, {"name": name, "arguments": args})
    if validation_errors:
        return ToolResult(
            ok=False, error="\n".join(validation_errors), duration_ms=_duration_ms(started_ns)
        )

    required_permission = _TOOL_PERMISSION_REQUIREMENTS.get(name)
    if (
        required_permission is not None
        and ctx.policy is not None
        and not getattr(ctx.policy, required_permission)
    ):
        return ToolResult(
            ok=False,
            error=f"permission_denied:{required_permission}",
            duration_ms=_duration_ms(started_ns),
        )

    try:
        result = await TOOL_DISPATCH[name](args, ctx)
    except _ToolFailure as exc:
        return ToolResult(ok=False, error=str(exc), duration_ms=_duration_ms(started_ns))
    except Exception as exc:
        return ToolResult(
            ok=False, error=f"{name} failed: {exc}", duration_ms=_duration_ms(started_ns)
        )
    return replace(result, duration_ms=_duration_ms(started_ns))


__all__ = [
    "BATCH_READ_MAX_CONCURRENCY",
    "LINT_FEEDBACK_MAX_BYTES",
    "MAX_OUTPUT_BYTES",
    "MAX_READ_LINES",
    "OWN_SESSION_READ_ERROR",
    "READ_BATCH_MAX_BYTES_PER_FILE",
    "READ_BATCH_MAX_FILES",
    "SHELL_OUTPUT_HEAD_BYTES",
    "SHELL_OUTPUT_MAX_BYTES",
    "SHELL_OUTPUT_TAIL_BYTES",
    "TOOL_DISPATCH",
    "TOOL_SCHEMAS",
    "ToolContext",
    "ToolPermissionPolicy",
    "ToolResult",
    "is_parallel_shell_call",
    "is_parallel_shell_check",
    "is_parallel_shell_command",
    "run_shell_batch",
    "run_tool",
]
