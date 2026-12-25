#!/usr/bin/env python3
"""Deterministic architecture and hygiene checks for src/cambium.

Stdlib only and fast enough for a pre-commit hook.  Building an AST for the
whole package costs ~0.8 s, so sources are scanned with str.find and a few
anchored regexes instead; only small fragments (__all__, export tables, the
tool tables) go through the ast module.  The scan relies on ruff-formatted
layout: continuation lines are indented deeper than their statement or start
with a closing bracket, and a multi-line module-level literal closes at column 0.

Checks:
  1. acyclic import-time module graph and layer rules (static + dynamic imports)
  2. no cross-module _private imports
  3. no "noqa: C901" suppressions
  4. schemas.TOOL_SCHEMAS names == tools.TOOL_DISPATCH keys
  5. every __all__ entry is defined (or exported through __getattr__)
  6. module paths, dotted cambium.* names, relative links, and #anchors in
     README.md, agents.md, and docs/**/*.md resolve (skip with --skip-docs)

Exit status 1 and one line per violation on stderr when any check fails.
"""

from __future__ import annotations

import argparse
import ast
import enum
import os
import re
import subprocess
import sys

PACKAGE = "cambium"

# (lower modules, the upper coordinators they must never import)
UPWARD_RULES: tuple[tuple[frozenset[str], frozenset[str]], ...] = (
    (
        frozenset({"diffundo_types", "diffundo_errors", "diffundo_wire", "diffundo_runtime"}),
        frozenset({"diffundo"}),
    ),
    (
        frozenset(
            {
                "supervisor_plan",
                "supervisor_wire",
                "supervisor_worktree",
                "supervisor_children",
                "supervisor_merge",
                "supervisor_generation",
            }
        ),
        frozenset({"supervisor"}),
    ),
    (
        frozenset({"worker_config", "worker_wire", "worker_context", "worker_actions"}),
        frozenset({"worker"}),
    ),
    (frozenset({"interactive_state"}), frozenset({"interactive", "oneshot"})),
    (
        frozenset({"event_replay", "stats"}),
        frozenset(
            {
                "supervisor",
                "worker",
                "cli",
                "oneshot",
                "interactive",
                "eval_harness",
                "observability",
                "doctor",
                "benchmark",
                "prompt_optimize",
            }
        ),
    ),
)
# worker_config is the spawn contract (AgentConfig, envelope limits) both sides
# share; every other worker* module is worker-process implementation.
SHARED_WORKER_CONTRACT = "worker_config"
# Entry points that may pull in frontends; every other top-level module is headless core.
FRONTEND_ENTRYPOINTS = frozenset({f"{PACKAGE}.cli", f"{PACKAGE}.__main__"})
DSPY_LAZY_MODULES = frozenset({f"{PACKAGE}.lm", f"{PACKAGE}.prompt_optimize"})
UI_PACKAGE = f"{PACKAGE}.ui"

_NOQA_C901_RE = re.compile(r"#\s*noqa\b[^\n]*\bC901\b")
# String literals that close on their own line, removed before looking for a comment.
_LINE_STRINGS_RE = re.compile(
    r'"""[^\n]*?"""' r"|'''[^\n]*?'''" r'|"(?:\\.|[^"\\\n])*"' r"|'(?:\\.|[^'\\\n])*'"
)
_LEX_SPAN_RE = re.compile(
    r'"""(?:\\.|[^\\])*?(?:"""|\Z)'
    r"|'''(?:\\.|[^\\])*?(?:'''|\Z)"
    r'|"(?:\\.|[^"\\\n])*"'
    r"|'(?:\\.|[^'\\\n])*'"
    r"|#[^\n]*",
    re.S,
)
_STRIP_COMMENT_RE = re.compile(r'("(?:\\.|[^"\\\n])*"|\'(?:\\.|[^\'\\\n])*\'|#[^\n]*)')
_DYN_IMPORT_RE = re.compile(
    r"""\b(?:import_module|__import__|_import_or_fail)\(\s*(?:name\s*=\s*)?['"]([\w.]+)['"]""",
    re.S,
)
_TYPE_CHECKING_RE = re.compile(r"if\s+(?:typing\.)?TYPE_CHECKING\s*:")
_DEF_RE = re.compile(r"(?:async\s+def|def|class)\s+(\w+)")
_ALL_AUG_RE = re.compile(r"__all__\s*\+=\s*")
_TARGET_RE = re.compile(r"(\w+(?:\s*,\s*\w+)*)\s*,?\s*(?::[^=]*)?(?<![=!<>+\-*/%&|^@])=(?!=)")
_IMPORT_RE = re.compile(r"import\s+(.+)", re.S)
_FROM_RE = re.compile(r"from\s+(\.*)([\w.]*)\s+import\s+(.+)", re.S)
_IDENTIFIER_START = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz_")
_TRIPLE_QUOTES = ('"""', "'''")
_CLOSERS = (")", "]", "}")


class Context(enum.Enum):
    RUNTIME = "runtime"  # executed when the module is imported
    TYPE_ONLY = "type_only"  # inside "if TYPE_CHECKING:"
    NESTED = "nested"  # inside a function or class body


class Import:
    __slots__ = ("line", "context", "target", "internal", "names")

    def __init__(
        self, line: int, context: Context, target: str, internal: bool, names: tuple[str, ...] = ()
    ) -> None:
        self.line = line
        self.context = context
        self.target = target  # absolute module (internal) or top-level package (external)
        self.internal = internal
        self.names = names  # attribute names bound by "from X import ..."


class Module:
    __slots__ = (
        "name",
        "path",
        "is_package",
        "imports",
        "dynamic_imports",
        "defined",
        "has_getattr",
        "noqa",
        "ast_violations",
        "tables",
    )

    def __init__(self, name: str, path: str) -> None:
        self.name = name
        self.path = path
        self.is_package = path.endswith("__init__.py")
        self.imports: list[Import] = []
        self.dynamic_imports: list[Import] = []
        self.defined: set[str] = set()
        self.has_getattr = False
        self.noqa: list[int] = []
        self.ast_violations: list[tuple[int, str]] = []
        # Text of module-level __all__ / list / dict statements for the checks that parse them.
        self.tables: dict[str, str] = {}

    @property
    def all_names(self) -> list[str] | None:
        text = self.tables.get("__all__")
        if text is None:
            return None
        names: list[str] = []
        for statement in text.split("\n__all__"):
            value = _literal(statement)
            if not isinstance(value, list | tuple):
                names.append("<non-literal __all__>")
                continue
            names += [item for item in value if isinstance(item, str)]
        return names


# ---------------------------------------------------------------------------- scanning


class _LineCounter:
    """Map increasing source offsets to 0-based line indices in O(len(source)) total."""

    __slots__ = ("source", "position", "line")

    def __init__(self, source: str) -> None:
        self.source = source
        self.position = 0
        self.line = 0

    def __call__(self, position: int) -> int:
        self.line += self.source.count("\n", self.position, position)
        self.position = position
        return self.line


def _scan_lex(source: str, count: int) -> tuple[bytearray, list[int], dict[int, int]]:
    """Mark triple-quoted interiors, real # noqa: C901 lines, and opening triple-quote columns."""
    inside = bytearray(count)
    noqa: list[int] = []
    triple_starts: dict[int, int] = {}
    has_triple = '"""' in source or "'''" in source
    has_c901 = "C901" in source
    if not has_triple and not has_c901:
        return inside, noqa, triple_starts
    line_of = _LineCounter(source)
    for match in _LEX_SPAN_RE.finditer(source):
        span = match.group(0)
        if span[:3] in _TRIPLE_QUOTES and match.end() > match.start():
            first, last = line_of(match.start()), line_of(match.end() - 1)
            if last > first:
                inside[first + 1 : last + 1] = b"\x01" * (last - first)
                line_start = source.rfind("\n", 0, match.start()) + 1
                triple_starts.setdefault(first, match.start() - line_start)
        elif has_c901 and span[0] == "#" and "C901" in span and _NOQA_C901_RE.search(span):
            noqa.append(line_of(match.start()) + 1)
    return inside, noqa, triple_starts


def _triple_quoted_lines(source: str, count: int) -> bytearray:
    """Mark lines inside a triple-quoted string, ignoring quotes in comments or 1-line strings."""
    return _scan_lex(source, count)[0]


def _strip_line_comment(line: str) -> str:
    return _STRIP_COMMENT_RE.sub(lambda m: "" if m.group(0).startswith("#") else m.group(0), line)


def _line_indices(source: str, needle: str) -> set[int]:
    line_of = _LineCounter(source)
    found: set[int] = set()
    position = source.find(needle)
    while position >= 0:
        found.add(line_of(position))
        position = source.find(needle, position + len(needle))
    return found


def _bracket_delta(line: str) -> int:
    code = _strip_line_comment(line) if "#" in line else line
    if '"' in code or "'" in code:
        code = _LINE_STRINGS_RE.sub("", code)
        if '"""' in code:
            code = code.split('"""', 1)[0]
        if "'''" in code:
            code = code.split("'''", 1)[0]
    return sum(map(code.count, "([{")) - sum(map(code.count, ")]}"))


def _statement(lines: list[str], index: int, indent: int, inside: bytearray | None = None) -> str:
    """Text of the statement starting at line index (indented by indent)."""
    first = _strip_line_comment(lines[index])
    if first.rstrip().endswith("\\"):
        end = index
        while end + 1 < len(lines) and lines[end].rstrip().endswith("\\"):
            end += 1
        return " ".join(line.rstrip().rstrip("\\") for line in lines[index : end + 1])
    depth = _bracket_delta(lines[index])
    if depth <= 0:
        return first
    end = index + 1
    while end < len(lines):
        line = lines[end]
        if inside is None or not inside[end]:
            depth += _bracket_delta(line)
            if depth <= 0:
                break
            text = line.lstrip()
            if text.startswith(_CLOSERS) and len(line) - len(text) <= indent:
                break
        end += 1
    return "\n".join(lines[index : end + 1])


def _header(lines: list[str], index: int) -> tuple[str, int]:
    """Text and indent of the statement whose closing-bracket line is index."""
    depth = 0
    while index > 0:
        line = lines[index].split("#", 1)[0]
        depth += sum(map(line.count, ")]}")) - sum(map(line.count, "([{"))
        if depth <= 0:
            break
        index -= 1
    text = lines[index].lstrip()
    return text, len(lines[index]) - len(text)


def _context(lines: list[str], inside: bytearray, index: int) -> Context:
    """Classify line index by its enclosing def/class and TYPE_CHECKING blocks."""
    line = lines[index]
    indent = len(line) - len(line.lstrip())
    context = Context.RUNTIME
    while indent > 0 and index > 0:
        index -= 1
        if inside[index]:
            continue
        line = lines[index]
        text = line.lstrip()
        outer = len(line) - len(text)
        if not text or text[0] == "#" or outer >= indent:
            continue
        if text.startswith(_CLOSERS):
            text, outer = _header(lines, index)
            if outer >= indent:
                continue
        if _TYPE_CHECKING_RE.match(text):
            return Context.TYPE_ONLY
        if text.startswith(("def ", "async def ", "class ")):
            context = Context.NESTED
        indent = outer
    return context


def _split_names(clause: str) -> list[tuple[str, str]]:
    """(imported name, bound name) pairs of an import clause."""
    names = []
    for item in re.sub(r"#[^\n]*", "", clause).replace("(", " ").replace(")", " ").split(","):
        words = item.split()
        if words:
            names.append((words[0], words[2] if len(words) == 3 and words[1] == "as" else words[0]))
    return names


def _is_internal(name: str) -> bool:
    return name == PACKAGE or name.startswith(PACKAGE + ".")


def _resolve(module: Module, level: int, base: str) -> str:
    if level == 0:
        return base
    parts = (module.name if module.is_package else module.name.rpartition(".")[0]).split(".")
    anchor = ".".join(parts[: max(0, len(parts) - (level - 1))])
    return f"{anchor}.{base}" if anchor and base else (base or anchor)


def _scan_import(module: Module, line: int, context: Context, text: str, modules: set[str]):
    if match := _FROM_RE.match(text):
        target = _resolve(module, len(match.group(1)), match.group(2))
        names = _split_names(match.group(3))
        if context is Context.RUNTIME:
            module.defined.update(bound for _, bound in names if bound != "*")
        if not _is_internal(target):
            imported = tuple(name for name, _ in names)
            module.imports.append(Import(line, context, target.split(".")[0], False, imported))
            return
        attributes = []
        for name, _bound in names:
            if f"{target}.{name}" in modules:
                module.imports.append(Import(line, context, f"{target}.{name}", True))
            else:
                attributes.append(name)
        if attributes:
            module.imports.append(Import(line, context, target, True, tuple(attributes)))
    elif match := _IMPORT_RE.match(text):
        for name, bound in _split_names(match.group(1)):
            internal = _is_internal(name)
            module.imports.append(
                Import(line, context, name if internal else name.split(".")[0], internal)
            )
            if context is Context.RUNTIME:
                module.defined.add(bound.split(".")[0])


def _scan_definition(
    module: Module, lines: list[str], index: int, inside: bytearray | None = None
) -> None:
    """Record a column-0 definition; keep the text of table-like statements."""
    text = lines[index]
    if match := _DEF_RE.match(text):
        module.defined.add(match.group(1))
        module.has_getattr |= match.group(1) == "__getattr__"
        return
    if _ALL_AUG_RE.match(text):
        module.defined.add("__all__")
        statement = _statement(lines, index, 0, inside)
        previous = module.tables.get("__all__")
        module.tables["__all__"] = statement if previous is None else f"{previous}\n{statement}"
        return
    if not (match := _TARGET_RE.match(text)):
        return
    targets = [name.strip() for name in match.group(1).split(",")]
    module.defined.update(targets)
    if len(targets) == 1 and (targets[0] == "__all__" or "[" in text or "{" in text or "(" in text):
        statement = _statement(lines, index, 0, inside)
        previous = module.tables.get(targets[0])
        module.tables[targets[0]] = statement if previous is None else f"{previous}\n{statement}"


def _resolve_dynamic_target(module: Module, raw: str) -> str:
    stripped = raw.lstrip(".")
    level = len(raw) - len(stripped)
    return _resolve(module, level, stripped) if level else raw


def _scan_dynamic_imports(
    module: Module,
    source: str,
    lines: list[str],
    inside: bytearray,
    triple_starts: dict[int, int],
) -> None:
    dyn_lines: set[int] = set()
    for needle in ("import_module", "__import__", "_import_or_fail"):
        if needle in source:
            dyn_lines |= _line_indices(source, needle)
    seen: set[tuple[int, str]] = set()
    for index in sorted(dyn_lines):
        if inside[index]:
            continue
        indent = len(lines[index]) - len(lines[index].lstrip())
        statement = _statement(lines, index, indent, inside)
        stmt_lines = statement.split("\n")
        cleaned = []
        for offset, raw_line in enumerate(stmt_lines):
            cut = triple_starts.get(index + offset)
            if cut is not None:
                raw_line = raw_line[:cut]
            cleaned.append(_strip_line_comment(raw_line))
        code = "\n".join(cleaned)
        for match in _DYN_IMPORT_RE.finditer(code):
            line_no = index + 1 + code.count("\n", 0, match.start())
            target = _resolve_dynamic_target(module, match.group(1))
            if (line_no, target) in seen:
                continue
            seen.add((line_no, target))
            internal = _is_internal(target)
            context = _context(lines, inside, line_no - 1)
            module.dynamic_imports.append(
                Import(line_no, context, target if internal else target.split(".")[0], internal)
            )


def _scan_semicolon_imports(
    module: Module,
    lines: list[str],
    inside: bytearray,
    modules: set[str],
    import_lines: set[int],
) -> None:
    """Parse semicolon-joined statements containing import/from via ast."""
    for index, line in enumerate(lines):
        if inside[index] or ";" not in line or "import" not in line:
            continue
        code = _strip_line_comment(line).lstrip()
        try:
            tree = ast.parse(code)
        except SyntaxError:
            continue
        context = Context.RUNTIME if not line[:1].isspace() else _context(lines, inside, index)
        for node in tree.body:
            if not isinstance(node, ast.Import | ast.ImportFrom):
                continue
            import_lines.add(index)
            _record_ast_import(module, index + 1, context, node, modules)


def _record_ast_import(
    module: Module,
    line_no: int,
    context: Context,
    node: ast.Import | ast.ImportFrom,
    modules: set[str],
) -> None:
    if isinstance(node, ast.Import):
        for alias in node.names:
            internal = _is_internal(alias.name)
            module.imports.append(
                Import(
                    line_no, context, alias.name if internal else alias.name.split(".")[0], internal
                )
            )
            if context is Context.RUNTIME:
                bound = alias.asname or alias.name.split(".")[0]
                module.defined.add(bound)
        return
    target = _resolve(module, node.level, node.module or "")
    if context is Context.RUNTIME:
        for alias in node.names:
            if alias.name != "*":
                module.defined.add(alias.asname or alias.name)
    if not _is_internal(target):
        imported = tuple(alias.name for alias in node.names)
        module.imports.append(Import(line_no, context, target.split(".")[0], False, imported))
        return
    attributes = []
    for alias in node.names:
        if f"{target}.{alias.name}" in modules:
            module.imports.append(Import(line_no, context, f"{target}.{alias.name}", True))
        else:
            attributes.append(alias.name)
    if attributes:
        module.imports.append(Import(line_no, context, target, True, tuple(attributes)))


def _is_dynamic_import_callee(
    func: ast.expr,
    import_module_aliases: set[str],
    importlib_aliases: set[str],
    builtins_aliases: set[str],
) -> bool:
    if isinstance(func, ast.Name):
        return func.id in import_module_aliases
    if isinstance(func, ast.Attribute) and isinstance(func.value, ast.Name):
        return (func.value.id in importlib_aliases and func.attr == "import_module") or (
            func.value.id in builtins_aliases and func.attr == "__import__"
        )
    return False


def _record_alias_import(
    node: ast.Import | ast.ImportFrom,
    import_module_aliases: set[str],
    importlib_aliases: set[str],
    builtins_aliases: set[str],
    shadows: list[tuple[int, str]],
) -> None:
    msg = "TYPE_CHECKING assignment shadows typing.TYPE_CHECKING"
    if isinstance(node, ast.Import):
        for alias in node.names:
            bound = alias.asname or alias.name.split(".")[0]
            if alias.name == "importlib":
                importlib_aliases.add(bound)
            elif alias.name == "builtins":
                builtins_aliases.add(bound)
            if bound == "TYPE_CHECKING":
                shadows.append((node.lineno, msg))
        return
    for alias in node.names:
        bound = alias.asname or alias.name
        if node.module == "importlib" and alias.name == "import_module":
            import_module_aliases.add(bound)
        if bound == "TYPE_CHECKING" and not (
            node.module == "typing" and alias.name == "TYPE_CHECKING"
        ):
            shadows.append((node.lineno, msg))


def _collect_ast_aliases(
    tree: ast.Module,
) -> tuple[set[str], set[str], set[str], list[tuple[int, str]]]:
    import_module_aliases: set[str] = {"__import__", "_import_or_fail", "import_module"}
    importlib_aliases: set[str] = set()
    builtins_aliases: set[str] = set()
    shadows: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import | ast.ImportFrom):
            _record_alias_import(
                node, import_module_aliases, importlib_aliases, builtins_aliases, shadows
            )
        elif (
            isinstance(node, ast.Name)
            and node.id == "TYPE_CHECKING"
            and isinstance(node.ctx, ast.Store)
        ):
            shadows.append((node.lineno, "TYPE_CHECKING assignment shadows typing.TYPE_CHECKING"))
    # Propagate simple variable aliases like `loader = importlib.import_module`
    for _ in range(2):
        for node in ast.walk(tree):
            if isinstance(node, ast.Assign) and _is_dynamic_import_callee(
                node.value, import_module_aliases, importlib_aliases, builtins_aliases
            ):
                for tgt in node.targets:
                    if isinstance(tgt, ast.Name):
                        import_module_aliases.add(tgt.id)
    return import_module_aliases, importlib_aliases, builtins_aliases, shadows


def _walk_ast_dynamic_calls(
    module: Module,
    node: ast.AST,
    *,
    lines: list[str],
    inside: bytearray,
    import_module_aliases: set[str],
    importlib_aliases: set[str],
    builtins_aliases: set[str],
    enclosing_func: str | None = None,
) -> None:
    if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
        enclosing_func = node.name
    if isinstance(node, ast.Call) and _is_dynamic_import_callee(
        node.func, import_module_aliases, importlib_aliases, builtins_aliases
    ):
        arg: ast.expr | None = node.args[0] if node.args else None
        if arg is None:
            arg = next((kw.value for kw in node.keywords if kw.arg == "name"), None)
        if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
            target = _resolve_dynamic_target(module, arg.value)
            internal = _is_internal(target)
            resolved_target = target if internal else target.split(".")[0]
            if not any(
                imp.line == node.lineno and imp.target == resolved_target
                for imp in module.dynamic_imports
            ):
                context = _context(lines, inside, node.lineno - 1)
                module.dynamic_imports.append(
                    Import(node.lineno, context, resolved_target, internal)
                )
        elif not (
            (module.name == PACKAGE and enclosing_func == "__getattr__")
            or (module.name == f"{PACKAGE}.cli" and enclosing_func == "_import_or_fail")
        ):
            module.ast_violations.append((node.lineno, "non-literal dynamic import target"))
    for child in ast.iter_child_nodes(node):
        _walk_ast_dynamic_calls(
            module,
            child,
            lines=lines,
            inside=inside,
            import_module_aliases=import_module_aliases,
            importlib_aliases=importlib_aliases,
            builtins_aliases=builtins_aliases,
            enclosing_func=enclosing_func,
        )


def _scan_ast_hygiene(module: Module, source: str, lines: list[str], inside: bytearray) -> None:
    need_ast = any(
        token in source
        for token in ("import_module", "__import__", "_import_or_fail", "TYPE_CHECKING")
    )
    if not need_ast:
        return
    try:
        tree = ast.parse(source)
    except SyntaxError:
        return
    import_module_aliases, importlib_aliases, builtins_aliases, shadows = _collect_ast_aliases(tree)
    module.ast_violations.extend(shadows)
    _walk_ast_dynamic_calls(
        module,
        tree,
        lines=lines,
        inside=inside,
        import_module_aliases=import_module_aliases,
        importlib_aliases=importlib_aliases,
        builtins_aliases=builtins_aliases,
    )


def scan_module(module: Module, source: str, modules: set[str]) -> None:
    lines = source.split("\n")
    inside, noqa, triple_starts = _scan_lex(source, len(lines))
    module.noqa.extend(noqa)
    import_lines = _line_indices(source, "import ")
    semicolon_lines: set[int] = set()
    _scan_semicolon_imports(module, lines, inside, modules, semicolon_lines)
    for index in sorted(import_lines):
        if index in semicolon_lines:
            continue
        line = lines[index]
        text = line.lstrip()
        if inside[index] or not text.startswith(("import ", "from ")):
            continue
        context = Context.RUNTIME if text is line else _context(lines, inside, index)
        statement = _statement(lines, index, len(line) - len(text), inside).lstrip()
        _scan_import(module, index + 1, context, statement, modules)
    _scan_dynamic_imports(module, source, lines, inside, triple_starts)
    _scan_ast_hygiene(module, source, lines, inside)
    import_lines |= semicolon_lines
    for index, line in enumerate(lines):
        if line[:1] in _IDENTIFIER_START and not inside[index] and index not in import_lines:
            _scan_definition(module, lines, index, inside)


def _python_files(directory: str) -> list[str]:
    found = []
    for base, dirs, files in os.walk(directory):
        dirs[:] = sorted(name for name in dirs if name != "__pycache__")
        found += [os.path.join(base, name) for name in sorted(files) if name.endswith(".py")]
    return found


def _module_name(src: str, path: str) -> str:
    parts = os.path.relpath(path, src)[:-3].split(os.sep)
    return ".".join(parts[:-1] if parts[-1] == "__init__" else parts)


def load_modules(src: str | os.PathLike[str]) -> dict[str, Module]:
    """Scan every module under <src>/cambium once."""
    src = os.fspath(src)
    paths = _python_files(os.path.join(src, PACKAGE))
    names = {path: _module_name(src, path) for path in paths}
    known = set(names.values())
    modules: dict[str, Module] = {}
    for path, name in names.items():
        module = Module(name, path)
        with open(path, "rb") as handle:
            scan_module(module, handle.read().decode("utf-8"), known)
        modules[name] = module
    return modules


def _literal(statement: str) -> object:
    try:
        return ast.literal_eval(statement.split("=", 1)[1].strip())
    except (ValueError, SyntaxError, IndexError):
        return None


def _defined_in_block(path: str, name: str) -> bool:
    """Whether name is bound inside a module-level if/try block (rare, so rescanned)."""
    with open(path, encoding="utf-8") as handle:
        source = handle.read()
    lines = source.split("\n")
    inside = _triple_quoted_lines(source, len(lines))
    line_of = _LineCounter(source)
    escaped = re.escape(name)
    pattern = rf"^[ \t]+(?:(?:async\s+)?def\s+{escaped}\b|class\s+{escaped}\b|{escaped}\s*[:=])"
    for match in re.finditer(pattern, source, re.M):
        index = line_of(match.start())
        if not inside[index] and _context(lines, inside, index) is Context.RUNTIME:
            return True
    return False


# ---------------------------------------------------------------------------- checks


def _short(name: str) -> str:
    return name.removeprefix(PACKAGE + ".")


def _is_core(name: str) -> bool:
    return (
        _under(name, PACKAGE) and name not in FRONTEND_ENTRYPOINTS and not _under(name, UI_PACKAGE)
    )


def _under(target: str, prefix: str) -> bool:
    return target == prefix or target.startswith(prefix + ".")


def _rel(path: str, root: str) -> str:
    return os.path.relpath(path, root)


def _core_isolation_errors(module: Module, imp: Import, where: str) -> list[str]:
    if not _is_core(module.name) or imp.context is Context.TYPE_ONLY:
        return []
    errors: list[str] = []
    if _under(imp.target, UI_PACKAGE):
        scope = " at top level" if imp.context is Context.RUNTIME else ""
        errors.append(f"{where}:{imp.line}: headless core imports {UI_PACKAGE}{scope}")
    if _under(imp.target, "dspy"):
        if imp.context is Context.RUNTIME:
            errors.append(f"{where}:{imp.line}: headless core imports dspy at top level")
        elif module.name not in DSPY_LAZY_MODULES:
            errors.append(
                f"{where}:{imp.line}: headless core imports dspy outside lm/prompt_optimize"
            )
    return errors


def _layer_errors(module: Module, imp: Import, where: str) -> list[str]:
    errors = _core_isolation_errors(module, imp, where)
    if not imp.internal or imp.context is Context.TYPE_ONLY:
        return errors
    source, target = _short(module.name), _short(imp.target)
    if source.startswith("supervisor") and target.startswith("worker"):
        if target != SHARED_WORKER_CONTRACT:
            errors.append(f"{where}:{imp.line}: supervisor layer imports {imp.target}")
    if source.startswith("worker") and target.startswith("supervisor"):
        errors.append(f"{where}:{imp.line}: worker layer imports {imp.target}")
    errors += [
        f"{where}:{imp.line}: {source} imports its coordinator {target}"
        for lower, upper in UPWARD_RULES
        if source in lower and target in upper
    ]
    return errors


def _cycles(graph: dict[str, set[str]]) -> list[str]:
    """Iterative three-colour DFS; report each back edge's cycle once."""
    white, grey, black = 0, 1, 2
    color = dict.fromkeys(graph, white)
    seen: set[frozenset[str]] = set()
    errors: list[str] = []
    for start in sorted(graph):
        if color[start] != white:
            continue
        color[start] = grey
        path, stack = [start], [iter(sorted(graph[start]))]
        while stack:
            target = next(stack[-1], None)
            if target is None:
                color[path.pop()] = black
                stack.pop()
            elif color[target] == grey:
                cycle = [*path[path.index(target) :], target]
                if (key := frozenset(cycle)) not in seen:
                    seen.add(key)
                    errors.append("import cycle: " + " -> ".join(map(_short, cycle)))
            elif color[target] == white:
                color[target] = grey
                path.append(target)
                stack.append(iter(sorted(graph[target])))
    return errors


def check_import_graph(modules: dict[str, Module], root: str) -> list[str]:
    """Layer rules on every non-TYPE_CHECKING import; cycles over import-time edges."""
    errors: list[str] = []
    graph: dict[str, set[str]] = {name: set() for name in modules}
    for module in modules.values():
        where = _rel(module.path, root)
        for line, message in module.ast_violations:
            errors.append(f"{where}:{line}: {message}")
        for imp in (*module.imports, *module.dynamic_imports):
            if imp.context is Context.RUNTIME and imp.target in modules:
                if imp.target != module.name:
                    graph[module.name].add(imp.target)
            errors += _layer_errors(module, imp, where)
    return errors + _cycles(graph)


def _is_private(name: str) -> bool:
    return name.startswith("_") and not (name.startswith("__") and name.endswith("__"))


def check_private_imports(modules: dict[str, Module], root: str) -> list[str]:
    return [
        f"{_rel(module.path, root)}:{imp.line}: private import {name} from {imp.target}"
        for module in modules.values()
        for imp in module.imports
        if imp.internal and imp.target != module.name
        for name in imp.names
        if _is_private(name)
    ]


def check_noqa_c901(modules: dict[str, Module], root: str) -> list[str]:
    return [
        f"{_rel(module.path, root)}:{line}: noqa C901 suppression (refactor under the limit)"
        for module in modules.values()
        for line in module.noqa
    ]


def _table(module: Module | None, name: str) -> ast.expr | None:
    text = None if module is None else module.tables.get(name)
    if text is None:
        return None
    try:
        node = ast.parse(text).body[0]
    except (SyntaxError, IndexError):
        return None
    return node.value if isinstance(node, ast.Assign | ast.AnnAssign) else None


def _schema_name(element: ast.expr) -> str | None:
    if not isinstance(element, ast.Dict):
        return None
    for key, value in zip(element.keys, element.values, strict=True):
        if isinstance(key, ast.Constant) and key.value == "name":
            if isinstance(value, ast.Constant) and isinstance(value.value, str):
                return value.value
    return None


def check_tool_tables(modules: dict[str, Module]) -> list[str]:
    """Active tool schema names and dispatch table keys form one bijection."""
    schemas = _table(modules.get(f"{PACKAGE}.schemas"), "TOOL_SCHEMAS")
    dispatch = _table(modules.get(f"{PACKAGE}.tools"), "TOOL_DISPATCH")
    if not isinstance(schemas, ast.List | ast.Tuple):
        return ["schemas.py: TOOL_SCHEMAS is not a literal list"]
    if not isinstance(dispatch, ast.Dict):
        return ["tools.py: TOOL_DISPATCH is not a literal dict"]
    names = [_schema_name(element) for element in schemas.elts]
    keys = [key.value if isinstance(key, ast.Constant) else None for key in dispatch.keys]
    schema_names = {name for name in names if isinstance(name, str)}
    dispatch_names = {key for key in keys if isinstance(key, str)}
    errors = []
    if len(schema_names) != len(names):
        errors.append("schemas.py: TOOL_SCHEMAS has a repeated or non-literal tool name")
    if len(dispatch_names) != len(keys):
        errors.append("tools.py: TOOL_DISPATCH has a non-literal key")
    if missing := sorted(schema_names - dispatch_names):
        errors.append(f"tools.py: schema tools without a dispatcher: {', '.join(missing)}")
    if extra := sorted(dispatch_names - schema_names):
        errors.append(f"tools.py: dispatchers without a schema: {', '.join(extra)}")
    return errors


def _exports(module: Module) -> dict[str, tuple[str, str]]:
    """name -> (module, attribute) tables of a module that defines __getattr__."""
    exports: dict[str, tuple[str, str]] = {}
    if not module.has_getattr:
        return exports
    for text in module.tables.values():
        value = _literal(text)
        if not isinstance(value, dict):
            continue
        for key, target in value.items():
            if isinstance(target, tuple) and len(target) == 2:
                if all(isinstance(part, str) for part in target):
                    exports[key] = target
    return exports


def check_public_all(modules: dict[str, Module], root: str) -> list[str]:
    errors = []
    for module in modules.values():
        where = _rel(module.path, root)
        exports = _exports(module)
        for name in module.all_names or ():
            target = exports.get(name)
            if target is not None:
                owner = modules.get(target[0])
                if owner is None or target[1] not in owner.defined:
                    errors.append(
                        f"{where}: __all__ export {name!r} -> {'.'.join(target)} is missing"
                    )
                continue
            if name not in module.defined and not _defined_in_block(module.path, name):
                errors.append(f"{where}: __all__ lists undefined {name!r}")
    return errors


_FENCE_RE = re.compile(r"^(`{3,}|~{3,}).*?^\1", re.M | re.S)
_SPAN_RE = re.compile(r"`([^`\n]+)`")
_LINK_RE = re.compile(r"(?<!!)\[[^\]]*\]\(([^)\s]+)\)")
_PY_PATH_RE = re.compile(r"(?<![\w/.-])((?:[\w.-]+/)*[\w-]+\.py)\b")
_DOTTED_RE = re.compile(rf"(?<![\w/.-])({PACKAGE}(?:\.[A-Za-z_]\w*)+)(?!\.py\b)")
_HEADING_RE = re.compile(r"^#{1,6}[ \t]+(.+?)[ \t]*#*[ \t]*$", re.M)
_INLINE_LINK_RE = re.compile(r"\[([^\]]*)\]\([^)]*\)")
_SLUG_STRIP_RE = re.compile(r"[^\w\s-]")


def _doc_files(root: str) -> list[str]:
    docs = [
        path
        for name in ("README.md", "agents.md")
        if os.path.isfile(path := os.path.join(root, name))
    ]
    for base, dirs, files in os.walk(os.path.join(root, "docs")):
        dirs.sort()
        docs += [os.path.join(base, name) for name in sorted(files) if name.endswith(".md")]
    return docs


def _known_files(root: str) -> tuple[set[str], set[str]]:
    """(src/cambium-relative module paths, basenames of every repo *.py file outside .git)."""
    package_dir = os.path.join(root, "src", PACKAGE)
    modules = {
        os.path.relpath(path, package_dir).replace(os.sep, "/")
        for path in _python_files(package_dir)
    }
    basenames = {path.rsplit("/", 1)[-1] for path in modules}
    for directory in ("scripts", "tests"):
        basenames.update(map(os.path.basename, _python_files(os.path.join(root, directory))))
    basenames.update(name for name in os.listdir(root) if name.endswith(".py"))
    return modules, basenames


def _doc_reference_error(root: str, token: str, modules: set[str], basenames: set[str]) -> bool:
    """Whether a backticked *.py token names a file that does not exist."""
    if "*" in token or "<" in token:
        return False
    marker = f"{PACKAGE}/"
    if marker in token:
        return token.rsplit(marker, 1)[1] not in modules
    if token.startswith("ui/"):
        return token not in modules
    if token.startswith(("src/", "scripts/", "tests/", ".githooks/")):
        return not os.path.isfile(os.path.join(root, token))
    return "/" not in token and token not in basenames


def _dotted_resolves(token: str, loaded: dict[str, Module]) -> bool:
    if token in loaded:
        return True
    parent_name, _, attr = token.rpartition(".")
    parent = loaded.get(parent_name)
    if parent is None:
        return False
    return (
        attr in parent.defined or attr in _exports(parent) or _defined_in_block(parent.path, attr)
    )


def _heading_slugs(path: str, cache: dict[str, set[str]]) -> set[str]:
    if (cached := cache.get(path)) is not None:
        return cached
    with open(path, encoding="utf-8") as handle:
        clean = _FENCE_RE.sub("", handle.read())
    counts: dict[str, int] = {}
    slugs: set[str] = set()
    for raw in _HEADING_RE.findall(clean):
        plain = _INLINE_LINK_RE.sub(r"\1", raw).replace("`", "")
        base = _SLUG_STRIP_RE.sub("", plain.lower()).strip().replace(" ", "-")
        if not base:
            continue
        seen = counts.get(base, 0)
        counts[base] = seen + 1
        slugs.add(base if seen == 0 else f"{base}-{seen}")
    cache[path] = slugs
    return slugs


def _check_doc_link(doc: str, where: str, link: str, slug_cache: dict[str, set[str]]) -> str | None:
    if "://" in link or link.startswith("mailto:"):
        return None
    path_part, _, anchor = link.partition("#")
    target = (
        doc if not path_part else os.path.normpath(os.path.join(os.path.dirname(doc), path_part))
    )
    if not os.path.exists(target):
        return f"{where}: links to missing file {path_part or link}"
    if anchor and target.endswith(".md") and os.path.isfile(target):
        if anchor not in _heading_slugs(target, slug_cache):
            return f"{where}: links to missing anchor {link}"
    return None


def check_docs(root: str, loaded: dict[str, Module] | None = None) -> list[str]:
    """Module paths, dotted cambium.* names, and relative links/anchors in docs must resolve."""
    modules, basenames = _known_files(root)
    if loaded is None:
        loaded = load_modules(os.path.join(root, "src"))
    slug_cache: dict[str, set[str]] = {}
    errors = []
    for doc in _doc_files(root):
        with open(doc, encoding="utf-8") as handle:
            text = handle.read()
        where = _rel(doc, root)
        clean = _FENCE_RE.sub("", text)
        for span in _SPAN_RE.findall(clean):
            for token in _PY_PATH_RE.findall(span):
                if _doc_reference_error(root, token, modules, basenames):
                    errors.append(f"{where}: references missing module {token}")
            for dotted in _DOTTED_RE.findall(span):
                if not _dotted_resolves(dotted, loaded):
                    errors.append(f"{where}: references missing module {dotted}")
        for link in _LINK_RE.findall(clean):
            if err := _check_doc_link(doc, where, link, slug_cache):
                errors.append(err)
    return errors


_FAST_RUNTIME_PROBE = (
    f"import sys; sys.path.insert(0, sys.argv[1]); import {PACKAGE}; "
    "print(' '.join(sorted(m for m in sys.modules "
    f"if m == 'dspy' or m.startswith(('dspy.', '{PACKAGE}.ui')))))"
)
_FULL_RUNTIME_PROBE = (
    "import importlib, os, sys; src = sys.argv[1]; sys.path.insert(0, src); "
    f"pkg = os.path.join(src, '{PACKAGE}'); skip = {{'cli', '__main__', '__init__'}}; "
    f"importlib.import_module('{PACKAGE}'); "
    "[importlib.import_module(f'" + PACKAGE + ".{f[:-3]}') "
    "for f in sorted(os.listdir(pkg)) if f.endswith('.py') and f[:-3] not in skip]; "
    "print(' '.join(sorted(m for m in sys.modules "
    f"if m == 'dspy' or m.startswith(('dspy.', '{PACKAGE}.ui')))))"
)


def _start_runtime_probe(src: str, *, full: bool = True) -> subprocess.Popen[str]:
    """Import headless core in a fresh -S interpreter while the static scan runs."""
    probe = _FULL_RUNTIME_PROBE if full else _FAST_RUNTIME_PROBE
    return subprocess.Popen(
        [sys.executable, "-S", "-c", probe, src],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def _finish_runtime_probe(probe: subprocess.Popen[str]) -> list[str]:
    out, err = probe.communicate(timeout=60)
    if probe.returncode != 0:
        lines = err.strip().splitlines()
        return [f"fresh 'import {PACKAGE}' failed: {lines[-1] if lines else probe.returncode}"]
    if loaded := out.split():
        return [f"fresh 'import {PACKAGE}' loads {', '.join(loaded)}"]
    return []


def check(
    root: str | os.PathLike[str],
    *,
    docs: bool = True,
    runtime: bool = True,
    full_runtime: bool = True,
) -> list[str]:
    """Every violation for the repository at root (which contains src/cambium)."""
    root = os.path.abspath(root)
    src = os.path.join(root, "src")
    probe = _start_runtime_probe(src, full=full_runtime) if runtime else None
    try:
        modules = load_modules(src)
        errors = [
            *check_import_graph(modules, root),
            *check_private_imports(modules, root),
            *check_noqa_c901(modules, root),
            *check_tool_tables(modules),
            *check_public_all(modules, root),
        ]
        if docs:
            errors += check_docs(root, modules)
    except BaseException:
        if probe is not None:
            probe.kill()
            probe.communicate()
        raise
    if probe is not None:
        errors += _finish_runtime_probe(probe)
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Cambium architecture and hygiene checks.")
    parser.add_argument(
        "--root", default=os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    )
    parser.add_argument("--skip-docs", action="store_true", help="skip the doc module-path check")
    parser.add_argument(
        "--fast-probe",
        action="store_true",
        help="probe top-level package import only (static scan still checks dynamic imports)",
    )
    args = parser.parse_args(argv)
    errors = check(args.root, docs=not args.skip_docs, full_runtime=not args.fast_probe)
    for error in errors:
        print(error, file=sys.stderr)
    if errors:
        print(f"check_architecture: {len(errors)} violation(s)", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
