"""Bounded structured code navigation and one-shot LSP query boundary.

Iterative ``os.scandir`` traversal caps files, bytes, and results without a
daemon or global index. Operator-configured ``CAMBIUM_LSP_COMMAND`` (JSON
string array) runs one fresh bounded JSON-RPC session per ``action="lsp"`` query.
"""

from __future__ import annotations

import ast
import contextlib
import io
import json
import os
import re
import selectors
import signal
import stat
import subprocess
import time
import tokenize
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

_MAX_FILE_BYTES = 2 * 1024 * 1024
_MAX_LSP_BYTES = 4 * 1024 * 1024
_SOURCE_SUFFIXES = frozenset(
    {
        ".py",
        ".pyi",
        ".rs",
        ".go",
        ".c",
        ".h",
        ".cc",
        ".cpp",
        ".hpp",
        ".java",
        ".kt",
        ".kts",
        ".js",
        ".jsx",
        ".ts",
        ".tsx",
        ".rb",
        ".php",
        ".swift",
        ".scala",
        ".sh",
        ".bash",
        ".zsh",
        ".toml",
        ".yaml",
        ".yml",
        ".json",
        ".md",
    }
)
_SKIP_DIRS = frozenset(
    {
        ".git",
        ".cambium",
        ".venv",
        "venv",
        "node_modules",
        "target",
        "dist",
        "build",
        "__pycache__",
        ".mypy_cache",
        ".pytest_cache",
        ".ruff_cache",
    }
)
_LSP_ENV_ALLOWLIST = frozenset(
    {
        "PATH",
        "HOME",
        "LANG",
        "LC_ALL",
        "TMPDIR",
        "GOPATH",
        "GOROOT",
        "CARGO_HOME",
        "RUSTUP_HOME",
        "JAVA_HOME",
        "NODE_PATH",
    }
)
_LSP_METHODS = {
    "definition": "textDocument/definition",
    "references": "textDocument/references",
    "hover": "textDocument/hover",
    "document_symbols": "textDocument/documentSymbol",
    "diagnostics": "textDocument/diagnostic",
}
_LSP_LANGUAGE_IDS = {
    ".py": "python",
    ".pyi": "python",
    ".rs": "rust",
    ".go": "go",
    ".js": "javascript",
    ".jsx": "javascriptreact",
    ".ts": "typescript",
    ".tsx": "typescriptreact",
    ".c": "c",
    ".h": "c",
    ".cc": "cpp",
    ".cpp": "cpp",
    ".hpp": "cpp",
    ".java": "java",
    ".kt": "kotlin",
}
_GENERIC_SYMBOL = re.compile(
    r"^\s*(?:(?:pub|public|private|protected|static|async|export|default|final|sealed)\s+)*"
    r"(?P<kind>class|struct|enum|interface|trait|type|fn|function|def|module|namespace)\s+"
    r"(?P<name>[A-Za-z_][A-Za-z0-9_]*)",
    re.MULTILINE,
)
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
_LINE_BREAK_RE = re.compile(r"\r\n|\r|\n")
_GENERIC_STRING = re.compile(r"""(?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|`(?:\\.|[^`\\])*`)""")
_GENERIC_COMMENT = re.compile(r"(?:#|//|/\*|--).*$")


class LspQueryError(RuntimeError):
    """Expected protocol, configuration, or timeout failure from an LSP query."""


@dataclass(frozen=True, slots=True)
class SourceLocation:
    path: str
    line: int
    column: int
    kind: str
    name: str
    preview: str


def _inside(root: Path, candidate: Path, message: str = "path escapes the worktree") -> Path:
    resolved_root = root.resolve()
    resolved = candidate.resolve()
    if not resolved.is_relative_to(resolved_root):
        raise ValueError(message)
    relative = resolved.relative_to(resolved_root)
    if any(part in {".git", ".cambium"} for part in relative.parts):
        raise ValueError("path is inside reserved .git/.cambium metadata")
    return resolved


def _walk_source_files(
    root: Path,
    *,
    max_files: int = 10_000,
    max_total_bytes: int = 64 * 1024 * 1024,
):
    stack = [root.resolve()]
    files = total = 0
    while stack:
        try:
            entries = sorted(os.scandir(stack.pop()), key=lambda e: e.name, reverse=True)
        except OSError:
            continue
        for entry in entries:
            try:
                if entry.is_dir(follow_symlinks=False):
                    if entry.name not in _SKIP_DIRS:
                        stack.append(Path(entry.path))
                    continue
                if not entry.is_file(follow_symlinks=False):
                    continue
                path = Path(entry.path)
                if path.suffix.lower() not in _SOURCE_SUFFIXES:
                    continue
                size = entry.stat(follow_symlinks=False).st_size
            except OSError:
                continue
            if size > _MAX_FILE_BYTES:
                continue
            files += 1
            total += size
            if files > max_files or total > max_total_bytes:
                return
            yield path


def _query_files(root: Path, scope: str | None):
    selected = _inside(root, root / (scope or "."))
    try:
        info = selected.stat()
    except FileNotFoundError as exc:
        raise ValueError(f"source path does not exist: {scope}") from exc
    if stat.S_ISDIR(info.st_mode):
        return _walk_source_files(selected)
    if stat.S_ISREG(info.st_mode):
        return [selected]
    raise ValueError(f"source path is not a regular file or directory: {scope}")


def _read(path: Path) -> str | None:
    try:
        info = path.stat()
        if not stat.S_ISREG(info.st_mode) or info.st_size > _MAX_FILE_BYTES:
            return None
        with path.open("rb") as source:
            data = source.read(_MAX_FILE_BYTES + 1)
        return data.decode("utf-8") if len(data) <= _MAX_FILE_BYTES else None
    except (OSError, UnicodeError):
        return None


def _preview(line: str, *, limit: int = 240) -> str:
    value = " ".join(line.strip().split())
    return value if len(value) <= limit else value[: limit - 1] + "…"


def _python_symbols(path: Path, text: str, root: Path) -> list[SourceLocation]:
    try:
        tree = ast.parse(text)
    except (SyntaxError, ValueError):
        return []
    lines = _LINE_BREAK_RE.split(text)
    rel = str(path.relative_to(root))
    result: list[SourceLocation] = []
    for node in ast.walk(tree):
        kind = name = None
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            kind, name = "function", node.name
        elif isinstance(node, ast.ClassDef):
            kind, name = "class", node.name
        elif isinstance(node, ast.Assign | ast.AnnAssign):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            if len(targets) == 1 and isinstance(targets[0], ast.Name):
                kind, name = "variable", targets[0].id
        if kind is None or name is None or not hasattr(node, "lineno"):
            continue
        line_no = int(node.lineno)
        source_line = lines[line_no - 1] if 0 < line_no <= len(lines) else ""
        byte_col = int(getattr(node, "col_offset", 0))
        col = len(source_line.encode("utf-8")[:byte_col].decode("utf-8")) + 1
        result.append(SourceLocation(rel, line_no, col, kind, name, _preview(source_line)))
    return result


def _generic_symbols(path: Path, text: str, root: Path) -> list[SourceLocation]:
    lines = text.splitlines()
    rel = str(path.relative_to(root))
    return [
        SourceLocation(
            rel,
            line_no := text.count("\n", 0, match.start("name")) + 1,
            match.start("name") - text.rfind("\n", 0, match.start("name")),
            match.group("kind"),
            match.group("name"),
            _preview(lines[line_no - 1] if line_no <= len(lines) else ""),
        )
        for match in _GENERIC_SYMBOL.finditer(text)
    ]


def search_symbols(
    root: str | Path,
    query: str,
    *,
    exact: bool = False,
    max_results: int = 50,
    scope: str | None = None,
) -> list[SourceLocation]:
    """Search declarations with bounded portable syntax extraction."""
    if not isinstance(query, str) or not query.strip():
        raise ValueError("symbol query must be non-empty")
    if not 0 < max_results <= 500:
        raise ValueError("max_results must be in [1, 500]")
    needle = query.strip()
    folded = needle.casefold()
    resolved = Path(root).resolve()
    matches: list[SourceLocation] = []
    for path in _query_files(resolved, scope):
        text = _read(path)
        if text is None:
            continue
        extractor = _python_symbols if path.suffix.lower() in {".py", ".pyi"} else _generic_symbols
        for loc in extractor(path, text, resolved):
            if (loc.name == needle) if exact else (folded in loc.name.casefold()):
                matches.append(loc)
    if not exact:
        matches.sort(
            key=lambda loc: (
                0 if (cf := loc.name.casefold()) == folded else 1 if cf.startswith(folded) else 2
            )
        )
    return matches[:max_results]


def _reference_positions(path: Path, text: str, symbol: str) -> list[tuple[int, int]]:
    if path.suffix.lower() in {".py", ".pyi"}:
        positions: list[tuple[int, int]] = []
        try:
            for token in tokenize.generate_tokens(io.StringIO(text).readline):
                if token.type == tokenize.NAME and token.string == symbol:
                    positions.append((token.start[0], token.start[1] + 1))
        except (IndentationError, SyntaxError, tokenize.TokenError):
            pass
        return positions
    pattern = re.compile(rf"\b{re.escape(symbol)}\b")
    positions = []
    for line_no, line in enumerate(text.splitlines(), start=1):
        code = _GENERIC_STRING.sub(lambda m: " " * len(m.group(0)), line)
        code = _GENERIC_COMMENT.sub(lambda m: " " * len(m.group(0)), code)
        positions.extend((line_no, m.start() + 1) for m in pattern.finditer(code))
    return positions


def find_references(
    root: str | Path,
    symbol: str,
    *,
    max_results: int = 100,
    scope: str | None = None,
) -> list[SourceLocation]:
    """Find bounded exact-identifier references across source files."""
    if not isinstance(symbol, str) or _IDENTIFIER.fullmatch(symbol) is None:
        raise ValueError("symbol must be one identifier")
    if not 0 < max_results <= 1000:
        raise ValueError("max_results must be in [1, 1000]")
    resolved = Path(root).resolve()
    matches: list[SourceLocation] = []
    for path in _query_files(resolved, scope):
        text = _read(path)
        if text is None:
            continue
        lines = text.splitlines()
        rel = str(path.relative_to(resolved))
        for line_no, col in _reference_positions(path, text, symbol):
            line = lines[line_no - 1] if line_no <= len(lines) else ""
            matches.append(SourceLocation(rel, line_no, col, "reference", symbol, _preview(line)))
            if len(matches) >= max_results:
                return matches
    return matches


def read_symbol(
    root: str | Path,
    path: str,
    line: int,
    *,
    context_lines: int = 40,
) -> dict[str, Any]:
    """Return one bounded source window around a declaration/reference."""
    if type(line) is not int or line <= 0:
        raise ValueError("line must be a positive integer")
    if type(context_lines) is not int or not 0 < context_lines <= 200:
        raise ValueError("context_lines must be an integer in [1, 200]")
    resolved_root = Path(root).resolve()
    target = _inside(resolved_root, resolved_root / path)
    text = _read(target)
    if text is None:
        raise ValueError("source file is not readable UTF-8")
    lines = text.splitlines()
    if line > len(lines):
        raise ValueError(f"line {line} is past the end of the file ({len(lines)} lines)")
    start = max(1, line - context_lines // 2)
    end = min(len(lines), start + context_lines - 1)
    return {
        "path": str(target.relative_to(resolved_root)),
        "start_line": start,
        "end_line": end,
        "content": "\n".join(f"{idx:>6}  {lines[idx - 1]}" for idx in range(start, end + 1)),
    }


def _lsp_command() -> list[str]:
    raw = os.environ.get("CAMBIUM_LSP_COMMAND")
    if not raw:
        raise LspQueryError("CAMBIUM_LSP_COMMAND is not configured")
    try:
        value = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise LspQueryError("CAMBIUM_LSP_COMMAND must be a JSON string array") from exc
    if not isinstance(value, list) or not value or not all(isinstance(s, str) and s for s in value):
        raise LspQueryError("CAMBIUM_LSP_COMMAND must be a non-empty JSON string array")
    return value


class _LspTransport:
    def __init__(self, stdin: Any, stdout_fd: int, deadline: float) -> None:
        self.stdin = stdin
        self.fd = stdout_fd
        self.deadline = deadline
        self.buffer = bytearray()
        self.selector = selectors.DefaultSelector()
        self.selector.register(stdout_fd, selectors.EVENT_READ)

    def close(self) -> None:
        self.selector.close()

    def send(self, payload: dict[str, Any]) -> None:
        body = json.dumps(
            payload, separators=(",", ":"), ensure_ascii=False, allow_nan=False
        ).encode("utf-8")
        if len(body) > _MAX_LSP_BYTES:
            raise LspQueryError("LSP request exceeds the message cap")
        self.stdin.write(f"Content-Length: {len(body)}\r\n\r\n".encode("ascii") + body)
        self.stdin.flush()

    def _fill(self) -> None:
        remaining = self.deadline - time.monotonic()
        if remaining <= 0 or not self.selector.select(remaining):
            raise TimeoutError
        chunk = os.read(self.fd, 65536)
        if not chunk:
            raise LspQueryError("language server closed stdout")
        self.buffer.extend(chunk)
        if len(self.buffer) > _MAX_LSP_BYTES * 2:
            raise LspQueryError("language server response buffer exceeds the cap")

    def recv(self) -> dict[str, Any]:
        while b"\r\n\r\n" not in self.buffer:
            self._fill()
        header_end = self.buffer.index(b"\r\n\r\n")
        headers = bytes(self.buffer[:header_end]).decode("ascii", "strict")
        del self.buffer[: header_end + 4]
        length = None
        for line in headers.split("\r\n"):
            name, sep, value = line.partition(":")
            if sep and name.lower() == "content-length":
                try:
                    length = int(value.strip())
                except ValueError as exc:
                    raise LspQueryError("invalid LSP Content-Length") from exc
        if length is None or not 0 <= length <= _MAX_LSP_BYTES:
            raise LspQueryError("missing or invalid LSP Content-Length")
        while len(self.buffer) < length:
            self._fill()
        body = bytes(self.buffer[:length])
        del self.buffer[:length]
        try:
            msg = json.loads(body)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise LspQueryError("language server returned invalid JSON") from exc
        if not isinstance(msg, dict):
            raise LspQueryError("language server returned a non-object message")
        return msg


def _terminate_lsp(process: subprocess.Popen[bytes]) -> None:
    if process.poll() is not None:
        return
    for sig, wait_s in ((signal.SIGTERM, 1.0), (signal.SIGKILL, 2.0)):
        try:
            os.killpg(process.pid, sig)
        except OSError:
            process.terminate() if sig == signal.SIGTERM else process.kill()
        try:
            process.wait(timeout=wait_s)
            return
        except subprocess.TimeoutExpired:
            continue


def _run_lsp_exchange(
    transport: _LspTransport,
    worktree: Path,
    target: Path,
    text: str,
    method: str,
    protocol_method: str,
    line: int,
    column: int,
    diagnostics: list[Any],
    published: list[bool],
) -> Any:
    root_uri, uri = worktree.as_uri(), target.as_uri()
    transport.send(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "processId": None,
                "rootUri": root_uri,
                "workspaceFolders": [{"uri": root_uri, "name": worktree.name}],
                "capabilities": {},
            },
        }
    )
    while (msg := transport.recv()).get("id") != 1:
        pass
    if "error" in msg:
        raise LspQueryError(f"language server initialize failed: {msg['error']!r}")
    transport.send({"jsonrpc": "2.0", "method": "initialized", "params": {}})
    transport.send(
        {
            "jsonrpc": "2.0",
            "method": "textDocument/didOpen",
            "params": {
                "textDocument": {
                    "uri": uri,
                    "languageId": _LSP_LANGUAGE_IDS.get(target.suffix.lower(), "plaintext"),
                    "version": 1,
                    "text": text,
                }
            },
        }
    )
    params: dict[str, Any] = {"textDocument": {"uri": uri}}
    if method not in {"document_symbols", "diagnostics"}:
        params["position"] = {"line": line - 1, "character": column - 1}
    if method == "references":
        params["context"] = {"includeDeclaration": True}
    transport.send({"jsonrpc": "2.0", "id": 2, "method": protocol_method, "params": params})
    while True:
        msg = transport.recv()
        if msg.get("method") == "textDocument/publishDiagnostics":
            p = msg.get("params")
            if isinstance(p, dict) and p.get("uri") == uri:
                if isinstance(diags := p.get("diagnostics"), list):
                    diagnostics[:] = diags
                    published[0] = True
            continue
        if msg.get("id") == 2:
            if "error" in msg:
                raise LspQueryError(f"language server query failed: {msg['error']!r}")
            return msg.get("result")


def _shutdown_lsp(transport: _LspTransport) -> None:
    try:
        transport.send({"jsonrpc": "2.0", "id": 3, "method": "shutdown", "params": {}})
        while transport.recv().get("id") != 3:
            pass
        transport.send({"jsonrpc": "2.0", "method": "exit", "params": {}})
    except (BrokenPipeError, OSError, ValueError, LspQueryError, TimeoutError):
        pass


def query_lsp(
    root: str | Path,
    *,
    method: str,
    path: str,
    line: int = 1,
    column: int = 1,
    timeout_s: float = 8.0,
) -> dict[str, Any]:
    """Run one bounded LSP query against an operator-configured server."""
    protocol_method = _LSP_METHODS.get(method)
    if protocol_method is None:
        raise ValueError(f"unsupported LSP query method {method!r}")
    if type(line) is not int or line <= 0 or type(column) is not int or column <= 0:
        raise ValueError("LSP line and column are one-based positive integers")
    if not 0 < timeout_s <= 60:
        raise ValueError("LSP timeout_s must be in (0, 60]")
    worktree = Path(root).resolve()
    target = _inside(worktree, worktree / path, "LSP path escapes the worktree")
    text = _read(target)
    if text is None:
        raise ValueError("LSP target is not readable UTF-8")
    command = _lsp_command()
    env = {k: v for k, v in os.environ.items() if k in _LSP_ENV_ALLOWLIST and isinstance(v, str)}
    process = subprocess.Popen(
        command,
        cwd=worktree,
        env=env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    if process.stdin is None or process.stdout is None:
        _terminate_lsp(process)
        raise LspQueryError("language server stdio pipes are unavailable")
    transport = _LspTransport(process.stdin, process.stdout.fileno(), time.monotonic() + timeout_s)
    diagnostics: list[Any] = []
    published = [False]
    rel_path = str(target.relative_to(worktree))
    try:
        result = _run_lsp_exchange(
            transport,
            worktree,
            target,
            text,
            method,
            protocol_method,
            line,
            column,
            diagnostics,
            published,
        )
        return {
            "method": method,
            "path": rel_path,
            "result": result,
            "published_diagnostics": diagnostics,
        }
    except TimeoutError as exc:
        if method == "diagnostics" and published[0]:
            return {
                "method": method,
                "path": rel_path,
                "result": {"items": diagnostics},
                "published_diagnostics": diagnostics,
            }
        raise LspQueryError("language server query timed out") from exc
    finally:
        _shutdown_lsp(transport)
        transport.close()
        _terminate_lsp(process)
        for stream in (process.stdin, process.stdout):
            if stream is not None:
                with contextlib.suppress(OSError):
                    stream.close()


def locations_json(locations: list[SourceLocation]) -> str:
    return json.dumps([asdict(loc) for loc in locations], ensure_ascii=False)


def _scan_tree_or_search(root: Path, scope: str | None, query: str | None, limit: int) -> str:
    rows: list[str] = []
    for path in _query_files(root, scope):
        relative = str(path.relative_to(root))
        if query is None:
            rows.append(relative)
        else:
            text = _read(path)
            if text is None:
                continue
            for line_no, content in enumerate(text.splitlines(), 1):
                if query in content:
                    rows.append(f"{relative}:{line_no}: {_preview(content)}")
                    if len(rows) > limit:
                        break
        if len(rows) > limit:
            break
    if len(rows) > limit:
        rows[limit:] = ["[more results; narrow the path or query]"]
    return "\n".join(rows) or "No matches in the bounded source scan."


def query_repository(root: str | Path, arguments: dict[str, Any]) -> str:
    """Dispatch the model's bounded navigation query using the existing scanners."""
    resolved = Path(root).resolve()
    action = arguments["action"]
    required = {
        "search": ("query",),
        "symbols": ("query",),
        "references": ("query",),
        "window": ("path",),
        "lsp": ("path", "method"),
    }.get(action, ())
    missing = [field for field in required if field not in arguments]
    if missing:
        raise ValueError(f"{action} requires {', '.join(missing)}")
    limit = arguments.get("limit", 40)
    if action == "symbols":
        return locations_json(
            search_symbols(
                resolved,
                arguments["query"],
                exact=arguments.get("exact", False),
                max_results=limit,
                scope=arguments.get("path"),
            )
        )
    if action == "references":
        return locations_json(
            find_references(
                resolved, arguments["query"], max_results=limit, scope=arguments.get("path")
            )
        )
    if action == "window":
        return json.dumps(
            read_symbol(resolved, arguments["path"], arguments.get("line", 1), context_lines=limit),
            ensure_ascii=False,
        )
    if action == "lsp":
        return json.dumps(
            query_lsp(
                resolved,
                method=arguments["method"],
                path=arguments["path"],
                line=arguments.get("line", 1),
                column=arguments.get("column", 1),
            ),
            ensure_ascii=False,
        )
    if action not in {"tree", "search"}:
        raise ValueError(f"unknown repository query: {action}")
    return _scan_tree_or_search(
        resolved, arguments.get("path"), arguments["query"] if action == "search" else None, limit
    )


__all__ = [
    "LspQueryError",
    "SourceLocation",
    "find_references",
    "locations_json",
    "query_lsp",
    "query_repository",
    "read_symbol",
    "search_symbols",
]
