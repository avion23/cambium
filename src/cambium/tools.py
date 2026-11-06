"""Executable implementations for the worker tool catalogue.

The LLM-facing schemas remain the source of truth for argument validation.
Every operation runs inside an injected :class:`ToolContext`; this keeps
linting and dependency wiring out of process-global state.
"""

from __future__ import annotations

import asyncio
import codecs
import hashlib
import html
import io
import os
import re
import shlex
import signal
import stat
import subprocess
import tempfile
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from inspect import isawaitable
from itertools import count
from pathlib import Path
from typing import Any, cast

from .auth import scrub_environment
from .child_policy import ChildPolicyError
from .lint_diag import LintDiag
from .redact import PersistenceProjection, Redactor
from .schemas import TOOL_SCHEMAS, validate_tool_call
from .tasktree import TaskKind
from .terminal import sanitize_terminal_text

MAX_READ_BYTES = 100 * 1024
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

# ``run_shell`` is deliberately conservative when a worker asks to overlap
# commands.  The command still runs under the normal shell permission and
# environment policy; this allowlist only decides whether two *already
# requested* calls may share a turn.  Keep wrappers (``sh -c``, package
# managers, ``sudo``) out because their command shape is opaque here.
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
_PARALLEL_CHECK_MODULES = frozenset(
    {
        "pytest",
        "unittest",
        "ruff",
        "mypy",
        "pyright",
    }
)
_PARALLEL_MUTATION_FLAGS = frozenset(
    {
        "--accept",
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
    }
)
_PARALLEL_CONTROL_TOKENS = frozenset({";", "&&", "||", "|", ">", ">>", "<", "<<"})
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
    redactor: Redactor = field(default_factory=Redactor)
    hard_deadline: float | None = None
    projection: PersistenceProjection | None = None

    def __post_init__(self) -> None:
        self.cwd = Path(self.cwd).resolve()
        if self.projection is None:
            self.projection = PersistenceProjection(self.redactor)

    def close(self) -> None:
        return None

    def __enter__(self) -> ToolContext:
        return self

    def __exit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> None:
        self.close()


@dataclass(frozen=True, slots=True)
class ToolResult:
    """Model projection plus its independent safe persistence projection."""

    ok: bool
    output: str = ""
    error: str | None = None
    duration_ms: int = 0
    output_ref: str | None = None
    output_sha256: str | None = None
    output_bytes: int | None = None
    # Safe projection is redacted before any output slicing; None means absent.
    safe_output: str | None = None
    fragments: frozenset[str] = frozenset()


@dataclass(frozen=True, slots=True)
class _Outcome:
    ok: bool
    output: str = ""
    error: str | None = None
    output_ref: str | None = None
    output_sha256: str | None = None
    output_bytes: int | None = None
    safe_output: str | None = None
    fragments: frozenset[str] = frozenset()


class _ToolFailure(Exception):
    """An expected tool-level failure that belongs in ``ToolResult.error``."""


ToolImplementation = Callable[[dict[str, Any], ToolContext], Awaitable[_Outcome]]


def _duration_ms(started_ns: int) -> int:
    return max(0, (time.monotonic_ns() - started_ns) // 1_000_000)


def _truncate_bytes(
    raw: bytes, limit: int, marker: str, projection: PersistenceProjection | None = None,
) -> str:
    marker_bytes = marker.encode("utf-8")
    if len(raw) <= limit:
        return raw.decode("utf-8")
    prefix_limit = max(0, limit - len(marker_bytes))
    prefix = raw[:prefix_limit].decode("utf-8", errors="ignore")
    if projection is not None:
        projection.observe_slice(raw.decode("utf-8", errors="replace"), 0, len(prefix))
    return prefix + marker


def _utf8_failure(display_path: str, exc: UnicodeDecodeError) -> _ToolFailure:
    return _ToolFailure(f"file is not valid UTF-8: {display_path}")


def _decode_utf8(raw: bytes, display_path: str) -> str:
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise _utf8_failure(display_path, exc) from exc


def _truncate_text(
    text: str, limit: int, marker: str, projection: PersistenceProjection | None = None,
) -> str:
    return _truncate_bytes(text.encode("utf-8"), limit, marker, projection)


def _display_path(ctx: ToolContext, path: Path) -> str:
    try:
        relative = path.relative_to(Path(ctx.cwd))
    except ValueError:
        return str(path)
    return relative.as_posix() or "."


def _inside(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
    except ValueError:
        return False
    return True


def _assigned_worktree_file(path: Path, worktree: Path) -> bool:
    try:
        relative = path.relative_to(worktree)
    except ValueError:
        return False
    return not relative.parts or relative.parts[0] not in {".git", ".cambium"}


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
    requested_absolute = requested_path.absolute()
    in_session = _inside(requested_absolute, session_dir) or _inside(resolved_path, session_dir)
    worktree = Path(ctx.cwd).resolve()
    assigned_worktree = (
        worktree != session_dir
        and _inside(worktree, session_dir)
        and (worktree / ".git").exists()
        and _assigned_worktree_file(requested_absolute, worktree)
        and _assigned_worktree_file(resolved_path, worktree)
    )
    if in_session and not assigned_worktree:
        # Report the path as submitted (symlinks intact). The resolved form
        # would leak host-internal spellings (macOS /tmp -> /private/tmp)
        # into tool output and downstream redacted artifacts.
        raise _ToolFailure(f"{OWN_SESSION_READ_ERROR}: {requested_absolute}")


def _read_text(path: Path) -> str:
    try:
        mode = path.stat().st_mode
        if stat.S_ISDIR(mode):
            raise IsADirectoryError(path)
        if not stat.S_ISREG(mode):
            raise _ToolFailure(f"path is not a regular file: {path}")
        with path.open("rb") as handle:
            raw = handle.read(MAX_EDIT_BYTES + 1)
    except FileNotFoundError as exc:
        raise _ToolFailure(f"file not found: {path}") from exc
    except IsADirectoryError as exc:
        raise _ToolFailure(f"path is a directory: {path}") from exc
    except UnicodeDecodeError as exc:
        raise _ToolFailure(f"file is not valid UTF-8: {path}") from exc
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


def _line_window(
    text: str,
    start_line: int,
    max_lines: int,
) -> tuple[str, int]:
    # Keep one selected range, not a second full-file list of line strings.
    selected_start: int | None = None
    selected_end = 0
    selected_count = selected_chars = 0
    begin = total_lines = line_start = 0
    for newline in re.finditer(r"\r\n|\r|\n", text):
        line_end = newline.end()
        line_number = total_lines + 1
        if line_number < start_line:
            begin = line_end
        elif line_number < start_line + max_lines:
            selected_count += 1
            if selected_start is None:
                selected_start = line_start
            if selected_chars <= READ_BATCH_MAX_BYTES_PER_FILE + 1:
                selected_end = min(
                    line_end, selected_start + READ_BATCH_MAX_BYTES_PER_FILE + 1
                )
            selected_chars += line_end - line_start
        total_lines = line_number
        line_start = line_end

    if line_start < len(text):
        line_number = total_lines + 1
        if line_number < start_line:
            begin = len(text)
        elif line_number < start_line + max_lines:
            selected_count += 1
            if selected_start is None:
                selected_start = line_start
            if selected_chars <= READ_BATCH_MAX_BYTES_PER_FILE + 1:
                selected_end = min(
                    len(text), selected_start + READ_BATCH_MAX_BYTES_PER_FILE + 1
                )
            selected_chars += len(text) - line_start
        total_lines = line_number

    if not selected_count:
        header = f"showing no lines from {start_line}; file has {total_lines} lines\n"
        return (
            _truncate_text(header, READ_BATCH_MAX_BYTES_PER_FILE, READ_TRUNCATION_MARKER),
            begin,
        )

    assert selected_start is not None
    end_line = start_line + selected_count - 1
    header = f"showing lines {start_line}-{end_line} of {total_lines}\n"
    # Cap by characters: UTF-8 uses at least one byte per character, so this
    # prefix is sufficient for the byte trimmer without copying the whole window.
    window = header + text[selected_start:selected_end]
    return (
        _truncate_text(window, READ_BATCH_MAX_BYTES_PER_FILE, READ_TRUNCATION_MARKER),
        begin,
    )


def _read_file_sync(
    path: Path,
    display_path: str,
    offset: int | None = None,
    limit: int | None = None,
    projection: PersistenceProjection | None = None,
) -> _Outcome:
    projection = projection or PersistenceProjection(Redactor())
    try:
        mode = path.stat().st_mode
        if stat.S_ISDIR(mode):
            raise IsADirectoryError(path)
        if not stat.S_ISREG(mode):
            raise _ToolFailure(f"path is not a regular file: {display_path}")

        if offset is not None or limit is not None:
            start_line = offset if offset is not None else 1
            max_lines = limit if limit is not None else MAX_READ_LINES
            with path.open("r", encoding="utf-8", newline="") as handle:
                text = handle.read()
            output, begin = _line_window(text, start_line, max_lines)
            header = output.partition("\n")[0] + "\n"
            visible = output.removesuffix(READ_TRUNCATION_MARKER)[len(header) :]
            projection.observe_slice(text, begin, begin + len(visible))
            safe_text = projection.redact_text(text)
            safe_output, _ = _line_window(safe_text, start_line, max_lines)
            return _Outcome(
                ok=True,
                output=output,
                safe_output=safe_output,
                fragments=projection.fragments,
            )

        with path.open("rb") as handle:
            # Recognition must see the source before the first sampling cut.
            # The raw source lives only in this call, never in a spill/checkpoint.
            source = handle.read()
            raw = source[: READ_BATCH_MAX_BYTES_PER_FILE + 1]
        # Validate the sampled bytes; only a cut-off final character may be incomplete.
        codecs.getincrementaldecoder("utf-8")().decode(
            raw, final=len(raw) <= READ_BATCH_MAX_BYTES_PER_FILE
        )
    except FileNotFoundError as exc:
        raise _ToolFailure(f"file not found: {display_path}") from exc
    except IsADirectoryError as exc:
        raise _ToolFailure(f"path is a directory: {display_path}") from exc
    except UnicodeDecodeError as exc:
        raise _utf8_failure(display_path, exc) from exc
    except OSError as exc:
        raise _ToolFailure(f"could not read {display_path}: {exc}") from exc

    truncated = len(raw) > READ_BATCH_MAX_BYTES_PER_FILE
    if truncated:
        output = _truncate_bytes(raw, READ_BATCH_MAX_BYTES_PER_FILE, READ_TRUNCATION_MARKER)
    else:
        output = _decode_utf8(raw, display_path)
    text = source.decode("utf-8", errors="replace")
    # Recognition uses the complete decoded source; don't pin its bytes during projection.
    del source, raw
    visible = output.removesuffix(READ_TRUNCATION_MARKER) if truncated else output
    projection.observe_slice(text, 0, len(visible))
    safe = _truncate_text(
        projection.redact_text(text), READ_BATCH_MAX_BYTES_PER_FILE, READ_TRUNCATION_MARKER
    )
    return _Outcome(ok=True, output=output, safe_output=safe, fragments=projection.fragments)


async def _read_file(args: dict[str, Any], ctx: ToolContext) -> _Outcome:
    requested_path = Path(ctx.cwd) / Path(args["path"]).expanduser()
    path = requested_path.resolve()
    display_path = _display_path(ctx, path)
    _reject_active_session_read(ctx, requested_path, path)
    offset = args.get("offset")
    limit = args.get("limit")
    assert ctx.projection is not None
    return await asyncio.to_thread(
        _read_file_sync, path, display_path, offset, limit, ctx.projection.fork()
    )


def _lint_feedback(ctx: ToolContext, path: Path) -> str:
    if ctx.lint is None:
        return "lint: clean"
    try:
        diagnostics = ctx.lint.lint_file(path)
        if not isinstance(diagnostics, list):
            diagnostics = list(diagnostics)
        diagnostics = [item for item in diagnostics if isinstance(item, dict)]
        if not diagnostics:
            return "lint: clean"

        def is_warning(diagnostic: dict[str, Any]) -> bool:
            severity = diagnostic.get("severity", diagnostic.get("level"))
            if isinstance(severity, str):
                return severity.casefold() in {"warning", "warn", "w"}
            if isinstance(severity, int):
                return severity == 2
            code = diagnostic.get("code", diagnostic.get("rule", ""))
            return isinstance(code, str) and code.upper().startswith("W")

        warnings = sum(is_warning(diagnostic) for diagnostic in diagnostics)
        errors = len(diagnostics) - warnings
        summary = (
            f"lint: {errors} error{'s' if errors != 1 else ''}, "
            f"{warnings} warning{'s' if warnings != 1 else ''}"
        )
        error_lines = [diagnostic for diagnostic in diagnostics if not is_warning(diagnostic)][:3]
        if error_lines:
            details = ctx.lint.format_diags(error_lines)
            if not isinstance(details, str):
                details = str(details)
            if details:
                summary += f"\nLint diagnostics:\n{details}"
        return _truncate_text(summary, LINT_FEEDBACK_MAX_BYTES, LINT_FEEDBACK_TRUNCATION_MARKER)
    except Exception:
        # Lint is advisory: a broken/missing linter must never turn a durable
        # write into a failed tool call.
        return "lint: unavailable"


async def _write_file(args: dict[str, Any], ctx: ToolContext) -> _Outcome:
    path = _mutation_path(ctx, args["path"])
    try:
        await asyncio.to_thread(_atomic_write, path, args["content"])
    except OSError as exc:
        raise _ToolFailure(f"could not write {_display_path(ctx, path)}: {exc}") from exc

    output = f"wrote {_display_path(ctx, path)}"
    feedback = await asyncio.to_thread(_lint_feedback, ctx, path)
    if feedback:
        output += f"\n{feedback}"
    return _Outcome(ok=True, output=output)


def _edit_context(content: str, old_string: str) -> str:
    if old_string:
        position = content.find(old_string)
        if position >= 0:
            start = max(0, position - 80)
            end = min(len(content), position + len(old_string) + 80)
            return repr(content[start:end])
    return repr(content[:160]) if content else "<empty file>"


async def _edit_file(args: dict[str, Any], ctx: ToolContext) -> _Outcome:
    path = _mutation_path(ctx, args["path"])
    content = await asyncio.to_thread(_read_text, path)
    old_string = args["old_string"]
    occurrences = content.count(old_string)
    if occurrences != 1:
        context = _edit_context(content, old_string)
        raise _ToolFailure(
            "edit_file requires exactly one occurrence of old_string; "
            f"found {occurrences}. Context: {context}"
        )

    replacement = content.replace(old_string, args["new_string"], 1)
    try:
        await asyncio.to_thread(_atomic_write, path, replacement)
    except OSError as exc:
        raise _ToolFailure(f"could not edit {_display_path(ctx, path)}: {exc}") from exc
    output = f"edited {_display_path(ctx, path)}"
    feedback = await asyncio.to_thread(_lint_feedback, ctx, path)
    if feedback:
        output += f"\n{feedback}"
    return _Outcome(ok=True, output=output)


def _process_output(stdout: Any, stderr: Any) -> str:
    standard_output = (
        stdout.decode("utf-8", errors="replace") if isinstance(stdout, bytes) else str(stdout or "")
    )
    standard_error = (
        stderr.decode("utf-8", errors="replace") if isinstance(stderr, bytes) else str(stderr or "")
    )
    if standard_output and standard_error:
        separator = "" if standard_output.endswith("\n") else "\n"
        return standard_output + separator + standard_error
    return standard_output or standard_error


_PROCESS_CAPTURE_BYTES = MAX_OUTPUT_BYTES + 1
_PROCESS_READ_CHUNK_BYTES = 8192
_PROCESS_DRAIN_TIMEOUT_S = 0.5
_PROCESS_PROGRESS_MAX_BYTES = 2048
_PROCESS_PROGRESS_MAX_LINES = 2


def _bounded_process_delta(raw: bytes) -> str:
    """Return a small, terminal-safe tail of already-redacted process output."""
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
    if progress is None:
        return
    delta = _bounded_process_delta(raw)
    if not delta:
        return
    try:
        result = progress(stream_name, delta)
        if isawaitable(result):
            await asyncio.wait_for(result, _PROCESS_DRAIN_TIMEOUT_S)
    except asyncio.CancelledError:
        raise
    except Exception:
        # Progress is advisory. A broken observer must not change the command
        # result or stop us draining the child process.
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
        overlap_start = max(start, cursor)
        overlap_end = min(wanted_end, cursor + size)
        if overlap_start < overlap_end:
            source_start = overlap_start - cursor
            source_length = overlap_end - overlap_start
            if isinstance(source, bytes):
                pieces.append(source[source_start : source_start + source_length])
            else:
                source.seek(source_start)
                pieces.append(source.read(source_length))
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
            descriptor = os.open(
                path,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL,
                0o600,
            )
        except FileExistsError:
            continue
        except OSError:
            return None
        try:
            digest = hashlib.sha256()
            with os.fdopen(descriptor, "wb") as handle:
                descriptor = -1
                for source in (stdout,):
                    source.seek(0)
                    while chunk := source.read(64 * 1024):
                        handle.write(chunk)
                        digest.update(chunk)
                if separator:
                    handle.write(separator)
                    digest.update(separator)
                stderr.seek(0)
                while chunk := stderr.read(64 * 1024):
                    handle.write(chunk)
                    digest.update(chunk)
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
    stdout: Any, stderr: Any, ctx: ToolContext, output_limit: int = SHELL_OUTPUT_MAX_BYTES
) -> tuple[str, str, str | None, str | None, int | None]:
    stdout.seek(0, os.SEEK_END)
    stdout_size = stdout.tell()
    stderr.seek(0, os.SEEK_END)
    stderr_size = stderr.tell()

    separator = b""
    if stdout_size and stderr_size:
        stdout.seek(stdout_size - 1)
        separator = b"" if stdout.read(1) == b"\n" else b"\n"
    total = stdout_size + len(separator) + stderr_size
    # Redact the complete logical output before persistence or slicing: a
    # credential may cross pipe reads, stream joins, or projection boundaries.
    raw = _read_logical_slice(stdout, stdout_size, separator, stderr, stderr_size, 0, total)
    assert ctx.projection is not None
    text = raw.decode("utf-8", errors="replace")
    safe = ctx.projection.redact_text(text).encode("utf-8")
    if len(raw) > output_limit:
        # Surrogateescape preserves original byte coordinates even when a
        # process emits invalid UTF-8 before the head/tail boundary.
        cut_source = raw.decode("utf-8", errors="surrogateescape")
        ctx.projection.observe_slice(cut_source, 0, SHELL_OUTPUT_HEAD_BYTES,
                                     byte_offsets=True, errors="replace",
                                     source_errors="surrogateescape")
        ctx.projection.observe_slice(
            cut_source, max(0, len(raw) - SHELL_OUTPUT_TAIL_BYTES), len(raw),
            byte_offsets=True, errors="replace", source_errors="surrogateescape",
        )

    output_ref: str | None = None
    output_sha256: str | None = None
    output_bytes: int | None = None
    if len(raw) > output_limit or len(safe) > output_limit:
        directory = _spill_directory(ctx)
        spilled = _write_spill(io.BytesIO(safe), io.BytesIO(), b"", directory)
        spill_path, output_sha256 = spilled if spilled is not None else (None, None)
        output_ref = (
            spill_path.relative_to(directory.parent.parent).as_posix()
            if spill_path is not None
            else None
        )
        output_bytes = len(safe) if output_ref is not None else None

    def projection(data: bytes, *, redacted: bool) -> str:
        if len(data) <= output_limit:
            return data.decode("utf-8", errors="replace")
        full_output = output_ref or "unavailable"
        label = "redacted output" if redacted else "full redacted output"
        marker = f"\n[... {len(data)} bytes truncated, {label}: {full_output} ...]\n"
        head = data[:SHELL_OUTPUT_HEAD_BYTES]
        tail = data[max(0, len(data) - SHELL_OUTPUT_TAIL_BYTES) :]
        return (
            head.decode("utf-8", errors="replace")
            + marker
            + tail.decode("utf-8", errors="replace")
        )

    return (
        projection(raw, redacted=False),
        projection(safe, redacted=True),
        output_ref,
        output_sha256,
        output_bytes,
    )


async def _run_shell_process(
    command: list[str],
    cwd: Path,
    timeout_s: int,
    ctx: ToolContext,
    output_limit: int = SHELL_OUTPUT_MAX_BYTES,
) -> subprocess.CompletedProcess[str]:
    # Drain incrementally into the existing spool, but withhold process TEXT
    # until complete-output redaction. Independently redacted chunks can expose
    # a credential split across reads. Worker activity/heartbeats are unchanged;
    # completion, timeout and cancellation emit one bounded, combined-output tail.
    timeout = float(timeout_s)
    hard_limited = False
    if ctx.hard_deadline is not None:
        remaining = ctx.hard_deadline - time.monotonic()
        if remaining <= 0:
            timeout_error = subprocess.TimeoutExpired(command, 0)
            timeout_error.hard_deadline = True
            raise timeout_error
        hard_limited = remaining <= timeout
        timeout = min(timeout, remaining)
    with tempfile.TemporaryFile() as stdout, tempfile.TemporaryFile() as stderr:
        if ctx.hard_deadline is not None:
            remaining = ctx.hard_deadline - time.monotonic()
            if remaining <= 0:
                timeout_error = subprocess.TimeoutExpired(command, 0)
                timeout_error.hard_deadline = True
                raise timeout_error
            hard_limited = hard_limited or remaining <= timeout
            timeout = min(timeout, remaining)
        process = await asyncio.create_subprocess_exec(
            *command,
            cwd=cwd,
            env=scrub_environment(),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
            limit=_PROCESS_CAPTURE_BYTES,
        )
        stdout_task = asyncio.create_task(_capture_process_stream(process.stdout, stdout))
        stderr_task = asyncio.create_task(_capture_process_stream(process.stderr, stderr))
        wait_task = asyncio.create_task(process.wait())
        completion = asyncio.gather(wait_task, stdout_task, stderr_task)
        if ctx.hard_deadline is not None:
            remaining = ctx.hard_deadline - time.monotonic()
            if remaining <= 0:
                hard_limited = True
                timeout = 0.0
            elif remaining < timeout:
                hard_limited = True
                timeout = remaining
        try:
            await asyncio.wait_for(asyncio.shield(completion), timeout)
        except (TimeoutError, asyncio.CancelledError) as exc:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            await _bounded_process_drain(completion)
            stdout.flush()
            stderr.flush()
            output, safe_output, output_ref, output_sha256, output_bytes = _shell_output(
                stdout, stderr, ctx, output_limit
            )
            await _notify_progress(
                ctx.progress,
                "stdout",
                safe_output.encode("utf-8")[-_PROCESS_PROGRESS_MAX_BYTES:],
            )
            if isinstance(exc, asyncio.CancelledError):
                raise
            timeout_error = subprocess.TimeoutExpired(command, timeout, output=output)
            timeout_error.safe_output = safe_output
            timeout_error.output_ref = output_ref
            timeout_error.output_sha256 = output_sha256
            timeout_error.output_bytes = output_bytes
            timeout_error.hard_deadline = hard_limited or (
                ctx.hard_deadline is not None and time.monotonic() >= ctx.hard_deadline
            )
            raise timeout_error from exc

        stdout.flush()
        stderr.flush()
        output, safe_output, output_ref, output_sha256, output_bytes = _shell_output(
            stdout, stderr, ctx, output_limit
        )
        await _notify_progress(
            ctx.progress,
            "stdout",
            safe_output.encode("utf-8")[-_PROCESS_PROGRESS_MAX_BYTES:],
        )
        returncode = process.returncode
        if returncode is None:  # the process has exited; None would mean still running
            timeout_error = subprocess.TimeoutExpired(command, timeout, output=output)
            timeout_error.safe_output = safe_output
            timeout_error.output_ref = output_ref
            timeout_error.output_sha256 = output_sha256
            timeout_error.output_bytes = output_bytes
            timeout_error.hard_deadline = hard_limited or (
                ctx.hard_deadline is not None and time.monotonic() >= ctx.hard_deadline
            )
            raise timeout_error
        completed = subprocess.CompletedProcess(command, returncode, output, "")
        completed.safe_output = safe_output
        completed.output_ref = output_ref
        completed.output_sha256 = output_sha256
        completed.output_bytes = output_bytes
        completed.stderr_bytes = os.fstat(stderr.fileno()).st_size
        return completed


async def _capture_process_stream(stream: Any, target: Any) -> None:
    while True:
        chunk = await stream.read(_PROCESS_READ_CHUNK_BYTES)
        if not chunk:
            return
        target.write(chunk)


async def _bounded_process_drain(completion: asyncio.Future[Any]) -> None:
    try:
        await asyncio.wait_for(asyncio.shield(completion), _PROCESS_DRAIN_TIMEOUT_S)
    except (TimeoutError, asyncio.CancelledError):
        completion.cancel()
        await asyncio.gather(completion, return_exceptions=True)


def _git_schema_ops() -> frozenset[str]:
    schema = next(schema for schema in TOOL_SCHEMAS if schema["name"] == "git_op")
    values = schema["parameters"]["properties"]["op"]["enum"]
    return frozenset(value for value in values if isinstance(value, str))


GIT_OPS = _git_schema_ops()


async def _git_op(args: dict[str, Any], ctx: ToolContext) -> _Outcome:
    op = args["op"]
    if op not in GIT_OPS:
        raise _ToolFailure(f"git operation is not allowlisted: {op!r}")
    try:
        argument_tokens = shlex.split(args["args"])
    except ValueError as exc:
        raise _ToolFailure(f"invalid git arguments: {exc}") from exc

    command = ["git", op, *argument_tokens]
    if op in {"status", "diff", "log"}:
        # Inspection authority does not authorize redirected writes or commands
        # selected by repository config, attributes, or the caller's options.
        options = (
            argument_tokens[: argument_tokens.index("--")]
            if "--" in argument_tokens
            else argument_tokens
        )
        forbidden = {"--output", "--ext-diff", "--textconv", "--show-signature"}
        for token in options:
            flag = token.partition("=")[0]
            # diff --no-index uses Git's abbreviation-aware option parser.
            # --text is itself a supported option, not a textconv abbreviation.
            callback_abbreviation = (
                op == "diff"
                and flag.startswith("--")
                and flag != "--text"
                and any(option.startswith(flag) for option in ("--ext-diff", "--textconv"))
            )
            if flag in forbidden or callback_abbreviation:
                raise _ToolFailure(f"git inspection does not permit {flag}")
        inspection_flags = []
        if op in {"diff", "log"}:
            inspection_flags = ["--no-ext-diff", "--no-textconv"]
        if op == "log":
            inspection_flags.append("--no-show-signature")
        command = [
            "git",
            "--no-pager",
            "--no-optional-locks",
            "-c",
            "core.fsmonitor=false",
            op,
            *inspection_flags,
            *argument_tokens,
        ]

    try:
        result = await _run_shell_process(
            command, Path(ctx.cwd), GIT_TIMEOUT_S, ctx, MAX_OUTPUT_BYTES
        )
    except subprocess.TimeoutExpired as exc:
        output = _truncate_text(
            _process_output(exc.stdout, exc.stderr), MAX_OUTPUT_BYTES, OUTPUT_TRUNCATION_MARKER,
            ctx.projection,
        )
        return _Outcome(
            False,
            output,
            (
                "git operation exceeded the task hard wall deadline"
                if getattr(exc, "hard_deadline", False)
                else f"git {op} timed out after {GIT_TIMEOUT_S}s"
            ),
            output_ref=getattr(exc, "output_ref", None),
            output_sha256=getattr(exc, "output_sha256", None),
            output_bytes=getattr(exc, "output_bytes", None),
            safe_output=getattr(exc, "safe_output", None),
        )
    except OSError as exc:
        raise _ToolFailure(f"could not run git {op}: {exc}") from exc

    output = _truncate_text(
        _process_output(result.stdout, result.stderr), MAX_OUTPUT_BYTES, OUTPUT_TRUNCATION_MARKER,
        ctx.projection,
    )
    artifact = {
        "output_ref": getattr(result, "output_ref", None),
        "output_sha256": getattr(result, "output_sha256", None),
        "output_bytes": getattr(result, "output_bytes", None),
        "safe_output": getattr(result, "safe_output", None),
    }
    if (
        op == "diff"
        and result.returncode == 1
        and "--no-index" in options
        and getattr(result, "stderr_bytes", None) == 0
        and not any(
            token.startswith("--")
            and any(flag.startswith(token.partition("=")[0]) for flag in ("--quiet", "--exit-code"))
            for token in options
        )
    ):
        # --no-index implies exit-code semantics even for ordinary inspection.
        # Keep explicit predicates and stderr diagnostics on the failure path.
        output = _truncate_text(
            "git diff found differences (exit status 1)\n" + output,
            MAX_OUTPUT_BYTES,
            OUTPUT_TRUNCATION_MARKER,
            ctx.projection,
        )
        safe_output = artifact["safe_output"]
        artifact["safe_output"] = (
            _truncate_text(
                "git diff found differences (exit status 1)\n" + safe_output,
                MAX_OUTPUT_BYTES,
                OUTPUT_TRUNCATION_MARKER,
            )
            if isinstance(safe_output, str)
            else None
        )
        return _Outcome(True, output, **artifact)
    if result.returncode != 0:
        return _Outcome(
            False, output, f"git {op} exited with status {result.returncode}", **artifact
        )
    return _Outcome(True, output, **artifact)


async def _run_shell(args: dict[str, Any], ctx: ToolContext) -> _Outcome:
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
        return _Outcome(
            False,
            output,
            (
                "run_shell exceeded the task hard wall deadline"
                if getattr(exc, "hard_deadline", False)
                else f"run_shell timed out after {timeout_s}s"
            ),
            output_ref=getattr(exc, "output_ref", None),
            output_sha256=getattr(exc, "output_sha256", None),
            output_bytes=getattr(exc, "output_bytes", None),
            safe_output=getattr(exc, "safe_output", None),
        )
    except FileNotFoundError as exc:
        raise _ToolFailure(f"command not found: {command[0]!r}") from exc
    except OSError as exc:
        raise _ToolFailure(f"could not run command {command[0]!r}: {exc}") from exc

    output = result.stdout
    artifact = {
        "output_ref": getattr(result, "output_ref", None),
        "output_sha256": getattr(result, "output_sha256", None),
        "output_bytes": getattr(result, "output_bytes", None),
        "safe_output": getattr(result, "safe_output", None),
    }
    if result.returncode != 0:
        return _Outcome(
            False,
            output,
            f"run_shell exited with status {result.returncode}",
            **artifact,
        )
    return _Outcome(True, output, **artifact)


def _executable_name(raw: str) -> str:
    """Return a platform-neutral basename for one argv executable token."""
    name = Path(raw).name.lower()
    return name.removesuffix(".exe")


def _python_executable(name: str) -> bool:
    if name in {"python", "python3", "pypy", "pypy3"}:
        return True
    if not name.startswith("python"):
        return False
    suffix = name.removeprefix("python")
    return bool(suffix) and all(character.isdigit() or character == "." for character in suffix)


def _python_parallel_check(arguments: tuple[str, ...]) -> bool:
    if len(arguments) < 2 or arguments[0] != "-m":
        return False
    module = arguments[1]
    if module not in _PARALLEL_CHECK_MODULES:
        return False
    if module == "ruff":
        return len(arguments) >= 3 and arguments[2] == "check"
    return True


def is_parallel_shell_command(command: object) -> bool:
    """Return whether ``command`` has a known local check/test shape.

    This is an allowlist, not a promise that a test has no side effects.  It
    excludes command interpreters, package managers, mutating flags, and
    arbitrary executable names.  Unknown shapes remain serial.
    """
    if not isinstance(command, Sequence) or isinstance(command, str | bytes | bytearray):
        return False
    tokens = tuple(command)
    if not tokens or any(not isinstance(token, str) or not token for token in tokens):
        return False
    if any(token in _PARALLEL_CONTROL_TOKENS for token in tokens):
        return False
    if any(
        token in _PARALLEL_MUTATION_FLAGS
        or any(token.startswith(f"{flag}=") for flag in _PARALLEL_MUTATION_FLAGS)
        for token in tokens
    ):
        return False
    if any(token.startswith("--cov") for token in tokens):
        # Coverage output is shared by default and can race across siblings.
        return False

    executable = _executable_name(tokens[0])
    arguments = tokens[1:]
    if _python_executable(executable):
        return _python_parallel_check(arguments)
    if executable not in _PARALLEL_CHECK_EXECUTABLES:
        return False
    if executable == "git":
        return len(arguments) >= 2 and arguments[0] == "diff" and "--check" in arguments
    if executable == "go":
        return bool(arguments) and arguments[0] == "test"
    if executable == "cargo":
        return bool(arguments) and arguments[0] in {"test", "check", "clippy"}
    if executable == "ruff":
        return bool(arguments) and arguments[0] == "check"
    if executable == "black":
        return "--check" in arguments
    if executable == "isort":
        return any(argument in {"--check", "--check-only"} for argument in arguments)
    return True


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
    calls: Sequence[Mapping[str, Any]], ctx: ToolContext
) -> tuple[ToolResult, ...]:
    """Execute an explicitly eligible shell-check batch concurrently.

    The returned tuple follows input order.  Each process uses the existing
    process-group timeout and cancellation cleanup in ``_run_shell_process``.
    Callers must perform their durable start barrier before invoking this
    helper; this function owns execution only.
    """
    batch = tuple(calls)
    if not batch:
        return ()
    if not all(is_parallel_shell_call(call) for call in batch):
        return tuple(ToolResult(ok=False, error=_PARALLEL_BATCH_REJECTION) for _ in batch)

    async def _run(call: Mapping[str, Any]) -> ToolResult:
        arguments = dict(cast(Mapping[str, Any], _shell_batch_arguments(call)))
        # ``parallel`` is a scheduling hint, not a run_shell process argument.
        arguments.pop("parallel", None)
        return await run_tool("run_shell", arguments, ctx)

    gathered = await asyncio.gather(*(_run(call) for call in batch), return_exceptions=True)
    results: list[ToolResult] = []
    for result in gathered:
        if isinstance(result, asyncio.CancelledError):
            raise result
        if isinstance(result, Exception):
            results.append(ToolResult(ok=False, error=f"run_shell failed: {result}"))
        else:
            results.append(cast(ToolResult, result))
    return tuple(results)


async def _read_batch(args: dict[str, Any], ctx: ToolContext) -> _Outcome:
    requested_paths = args["paths"]
    paths = requested_paths[:READ_BATCH_MAX_FILES]
    if not paths:
        raise _ToolFailure("read_batch requires at least one path")
    semaphore = asyncio.Semaphore(BATCH_READ_MAX_CONCURRENCY)

    async def _bounded_read(path: str) -> ToolResult:
        async with semaphore:
            read_args: dict[str, Any] = {"path": path}
            for key in ("offset", "limit"):
                if key in args:
                    read_args[key] = args[key]
            return await _run_read_result(read_args, ctx)

    results = await asyncio.gather(*(_bounded_read(path) for path in paths))
    parts: list[str] = []
    safe_parts: list[str] = []
    assert ctx.projection is not None
    omitted = len(requested_paths) - len(paths)
    if omitted:
        parts.append(
            f"[read_batch capped at {READ_BATCH_MAX_FILES} files; {omitted} file(s) omitted]"
        )
        safe_parts.append(parts[-1])
    ok = True
    for path, result in zip(paths, results, strict=True):
        ctx.projection.remember(result.fragments)
        body = result.output if result.ok else (result.error or "read failed")
        parts.append(f"--- {path} ---\n{body}")
        safe_body = result.safe_output if result.ok else ctx.projection.redact_text(body)
        safe_parts.append(f"--- {ctx.projection.redact_text(path)} ---\n{safe_body}")
        if not result.ok:
            ok = False
    output = _truncate_text("\n\n".join(parts), MAX_OUTPUT_BYTES, OUTPUT_TRUNCATION_MARKER,
                            ctx.projection)
    safe_output = _truncate_text(
        "\n\n".join(safe_parts), MAX_OUTPUT_BYTES, OUTPUT_TRUNCATION_MARKER
    )
    return _Outcome(ok=ok, output=output, safe_output=safe_output,
                    fragments=ctx.projection.fragments)


async def _repo_query(args: dict[str, Any], ctx: ToolContext) -> _Outcome:
    from .code_index import query_repository

    output = await asyncio.to_thread(query_repository, ctx.cwd, args)
    assert ctx.projection is not None
    safe = ctx.projection.redact_text(output)
    return _Outcome(
        True, _truncate_text(output, 16 * 1024, OUTPUT_TRUNCATION_MARKER, ctx.projection),
        safe_output=_truncate_text(safe, 16 * 1024, OUTPUT_TRUNCATION_MARKER),
    )


async def _branch_history(args: dict[str, Any], ctx: ToolContext) -> _Outcome:
    from .branch_history import query_branch_history

    session_dir = os.environ.get("CAMBIUM_SESSION_ID")
    if not session_dir:
        raise _ToolFailure("branch history requires a supervised session")
    model_output, safe_output = await asyncio.to_thread(
        query_branch_history,
        session_dir,
        args,
        redactor=ctx.redactor,
        model_context=True,
        projection=ctx.projection,
    )
    return _Outcome(True, model_output, safe_output=safe_output)


def _redact_situation_frame(
    frame: str, redactor: Redactor, projection: PersistenceProjection | None = None,
) -> str:
    safe = redactor.redact(frame)
    if projection is not None:
        # These are the renderer's prose leaves, not its header, child IDs,
        # lifecycle enums, source coordinates, hashes or field names.
        prose = {"objective", "constraint", "done_when", "verification_contract", "verification",
                 "last_meaningful_delta", "failure_reason", "summary", "obligation", "blocker",
                 "context_status"}
        rows = safe.splitlines(keepends=True)
        for index, row in enumerate(rows):
            match = re.match(r"(  ([a-z_]+)(?:\[\d+\])?: )(.*?)(\n?)$", row)
            if match is None or match[2] not in prose:
                continue
            value = html.unescape(match[3])
            projected = projection.redact_text(value)
            if projected != value:
                rows[index] = match[1] + html.escape(projected, quote=False) + match[4]
        safe = "".join(rows)
    if safe == frame:
        return safe
    lines = safe.rstrip("\n").splitlines()
    digest = hashlib.sha256("\n".join(lines[1:-1]).encode("utf-8")).hexdigest()
    lines[0], replacements = re.subn(
        r'frame_sha256="[0-9a-f]{64}"', f'frame_sha256="{digest}"', lines[0], count=1
    )
    if replacements != 1:
        raise ValueError("inspect_state safe projection has an invalid frame digest")
    return "\n".join(lines) + "\n"


async def _inspect_state(args: dict[str, Any], ctx: ToolContext) -> _Outcome:
    from .state_view import state_text

    session_dir = os.environ.get("CAMBIUM_SESSION_ID")
    if not session_dir:
        raise _ToolFailure("state inspection requires a supervised session")
    task_id = args.get("task_id") or os.environ.get("CAMBIUM_TASK_ID")
    output = await asyncio.to_thread(state_text, session_dir, task_id)
    return _Outcome(True, output, safe_output=_redact_situation_frame(
        output, ctx.redactor, ctx.projection
    ))


async def _delegate(args: dict[str, Any], ctx: ToolContext) -> _Outcome:
    """Validate and register one child proposal for supervisor admission.

    The tool never touches the worktree. The worker emits the proposal after
    this call succeeds; the supervisor independently validates identity,
    task-tree bounds, policy, authority, and budgets before durable admission
    and spawn.
    """
    child_task_id = args["child_task_id"]
    kind = args.get("kind", "feature")
    if kind not in _ALLOWED_TASK_KINDS:
        return _Outcome(
            ok=False,
            error=(
                f"validation failed: unknown task kind {kind} (allowed: {_ALLOWED_TASK_KINDS_TEXT})"
            ),
        )
    from .child_policy import complete_child_policy

    try:
        complete_child_policy(args["spec"], read_only=kind == "investigation")
    except ChildPolicyError as exc:
        return _Outcome(ok=False, error=f"validation failed: {exc}")
    return _Outcome(
        ok=True,
        output=f"child {child_task_id} proposed; supervisor admission pending",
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


async def _run_read_result(args: dict[str, Any], ctx: ToolContext) -> ToolResult:
    started_ns = time.monotonic_ns()
    try:
        outcome = await _read_file(args, ctx)
    except _ToolFailure as exc:
        return ToolResult(
            ok=False,
            error=str(exc),
            duration_ms=_duration_ms(started_ns),
        )
    except Exception as exc:
        return ToolResult(
            ok=False,
            error=f"read_batch failed: {exc}",
            duration_ms=_duration_ms(started_ns),
        )
    return ToolResult(
        ok=outcome.ok,
        output=outcome.output,
        error=outcome.error,
        duration_ms=_duration_ms(started_ns),
        safe_output=outcome.safe_output,
        fragments=outcome.fragments,
    )


def _read_batch_arguments(call: dict[str, Any]) -> dict[str, Any]:
    if "arguments" in call:
        return call["arguments"]
    if "name" in call:
        return {key: value for key, value in call.items() if key != "name"}
    return call


def _batch_failure_results(batch_size: int, reason: str) -> tuple[ToolResult, ...]:
    return tuple(ToolResult(ok=False, error=reason) for _ in range(batch_size))


def _read_batch_limit_errors(batch_size: int) -> tuple[str, ...]:
    if batch_size <= READ_BATCH_MAX_FILES:
        return ()
    return (
        f"read_batch batch rejected atomically: maximum {READ_BATCH_MAX_FILES} files per batch",
    )


async def _emit_read_batch_event(
    ctx: ToolContext, batch_index: int, batch_size: int, result: ToolResult
) -> None:
    if ctx.emit is None:
        return
    event = {
        "type": "tool_event",
        "tool": "read_batch",
        "batch_index": batch_index,
        "batch_size": batch_size,
        "ok": result.ok,
        "duration_ms": result.duration_ms,
    }
    emitted = ctx.emit(event)
    if isawaitable(emitted):
        await emitted


async def run_read_batch(
    calls: Sequence[dict[str, Any]], ctx: ToolContext
) -> tuple[ToolResult, ...]:
    """Validate and execute a batch of reads in one ``read_batch`` call.

    Validation covers the complete input before any file is opened. Relative
    paths use the worker cwd and absolute paths are allowed. Eligible reads run
    concurrently within a bounded limit, while results and completion events
    retain input order.
    """
    batch = tuple(calls)
    batch_size = len(batch)
    if batch_size == 0:
        return ()

    schema = next(
        (candidate for candidate in TOOL_SCHEMAS if candidate.get("name") == "read_batch"),
        None,
    )
    if schema is None:
        return _batch_failure_results(
            batch_size, "read_batch batch rejected atomically: read_batch schema is unavailable"
        )

    offered_tools = ctx.init.get("tools") if isinstance(ctx.init, Mapping) else None
    read_offered = (
        isinstance(offered_tools, Sequence)
        and not isinstance(offered_tools, str | bytes | bytearray)
        and "read_batch" in offered_tools
    )

    preflight_errors: list[str] = list(_read_batch_limit_errors(batch_size))
    if not read_offered:
        preflight_errors.append("read_batch is not offered in init.tools")
    for batch_index, call in enumerate(batch):
        if not isinstance(call, dict):
            preflight_errors.append(
                f"batch_index {batch_index}: validation failed: tool call must be an object"
            )
            continue
        arguments = _read_batch_arguments(call)
        if not isinstance(arguments, dict):
            preflight_errors.append(
                f"batch_index {batch_index}: validation failed: arguments must be an object"
            )
            continue
        raw_path = arguments.get("path")
        schema_arguments: dict[str, Any] = {"paths": [raw_path]}
        for key in ("offset", "limit"):
            if key in arguments:
                schema_arguments[key] = arguments[key]
        errors = validate_tool_call(schema, schema_arguments)
        preflight_errors.extend(f"batch_index {batch_index}: {error}" for error in errors)
    if preflight_errors:
        reason = "read_batch batch rejected atomically: " + "\n".join(preflight_errors)
        return _batch_failure_results(batch_size, reason)

    semaphore = asyncio.Semaphore(BATCH_READ_MAX_CONCURRENCY)

    async def _bounded_read(args: dict[str, Any]) -> ToolResult:
        async with semaphore:
            return await _run_read_result(args, ctx)

    tasks = [asyncio.create_task(_bounded_read(_read_batch_arguments(call))) for call in batch]
    gathered = await asyncio.gather(*tasks, return_exceptions=True)
    results: list[ToolResult] = []
    for gathered_result in gathered:
        if isinstance(gathered_result, asyncio.CancelledError):
            raise gathered_result
        if isinstance(gathered_result, Exception):
            results.append(ToolResult(ok=False, error=f"read_batch failed: {gathered_result}"))
        else:
            results.append(cast(ToolResult, gathered_result))

    ordered_results = tuple(results)
    for batch_index, result in enumerate(ordered_results):
        await _emit_read_batch_event(ctx, batch_index, batch_size, result)
    return ordered_results


async def run_tool(name: str, args: dict[str, Any], ctx: ToolContext) -> ToolResult:
    """Validate and execute one named worker tool."""
    started_ns = time.monotonic_ns()
    schema_by_name = {schema["name"]: schema for schema in TOOL_SCHEMAS}
    schema = schema_by_name.get(name) if isinstance(name, str) else None
    if schema is None:
        return ToolResult(
            ok=False,
            error=f"unknown tool: {name!r}",
            duration_ms=_duration_ms(started_ns),
        )

    validation_errors = validate_tool_call(schema, {"name": name, "arguments": args})
    if validation_errors:
        return ToolResult(
            ok=False,
            error="\n".join(validation_errors),
            duration_ms=_duration_ms(started_ns),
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

    assert ctx.projection is not None
    ctx = replace(ctx, projection=ctx.projection.fork())
    implementation = TOOL_DISPATCH[name]
    try:
        outcome = await implementation(args, ctx)
    except _ToolFailure as exc:
        return ToolResult(
            ok=False,
            error=str(exc),
            duration_ms=_duration_ms(started_ns),
        )
    except Exception as exc:
        return ToolResult(
            ok=False,
            error=f"{name} failed: {exc}",
            duration_ms=_duration_ms(started_ns),
        )
    return ToolResult(
        ok=outcome.ok,
        output=outcome.output,
        error=outcome.error,
        duration_ms=_duration_ms(started_ns),
        output_ref=outcome.output_ref,
        output_sha256=outcome.output_sha256,
        output_bytes=outcome.output_bytes,
        safe_output=outcome.safe_output,
        fragments=frozenset(
            fragment for fragment in outcome.fragments | ctx.projection.fragments
            if fragment in outcome.output or fragment in (outcome.error or "")
        ),
    )


__all__ = [
    "BATCH_READ_MAX_CONCURRENCY",
    "LINT_FEEDBACK_MAX_BYTES",
    "MAX_OUTPUT_BYTES",
    "MAX_READ_BYTES",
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
    "run_read_batch",
    "run_shell_batch",
    "run_tool",
]
