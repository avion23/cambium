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
)
# worker_config is the spawn contract (AgentConfig, envelope limits) both sides
# share; every other worker* module is worker-process implementation.
SHARED_WORKER_CONTRACT = "worker_config"
# Entry points that may pull in frontends; every other top-level module is headless core.
FRONTEND_ENTRYPOINTS = frozenset({f"{PACKAGE}.cli", f"{PACKAGE}.__main__"})
FORBIDDEN_IN_CORE = (f"{PACKAGE}.ui", "dspy")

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
    r"""\b(?:import_module|__import__|_import_or_fail)\(\s*['"]([\w.]+)['"]"""
)
_TYPE_CHECKING_RE = re.compile(r"if\s+(?:typing\.)?TYPE_CHECKING\s*:")
_DEF_RE = re.compile(r"(?:async\s+def|def|class)\s+(\w+)")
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


def _triple_quoted_lines(source: str, count: int) -> bytearray:
    """Mark lines inside a triple-quoted string, ignoring quotes in comments or 1-line strings."""
    inside = bytearray(count)
    if '"""' not in source and "'''" not in source:
        return inside
    line_of = _LineCounter(source)
    for match in _LEX_SPAN_RE.finditer(source):
        span = match.group(0)
        if span[:3] in _TRIPLE_QUOTES and match.end() > match.start():
            first, last = line_of(match.start()), line_of(match.end() - 1)
            inside[first + 1 : last + 1] = b"\x01" * (last - first)
    return inside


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


def _balanced(text: str) -> bool:
    return sum(map(text.count, "([{")) <= sum(map(text.count, ")]}"))


def _statement(lines: list[str], index: int, indent: int) -> str:
    """Text of the statement starting at line index (indented by indent)."""
    first = lines[index].split("#", 1)[0]
    if first.rstrip().endswith("\\"):
        end = index
        while end + 1 < len(lines) and lines[end].rstrip().endswith("\\"):
            end += 1
        return " ".join(line.rstrip().rstrip("\\") for line in lines[index : end + 1])
    if _balanced(first):
        return first
    end = index + 1
    while end < len(lines):
        line = lines[end]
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
        if text.startswith(("def ", "async def ", "class ")):
            return Context.NESTED
        if _TYPE_CHECKING_RE.match(text):
            context = Context.TYPE_ONLY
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
    anchor = ".".join(parts[: len(parts) - (level - 1)])
    return f"{anchor}.{base}" if base else anchor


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


def _scan_definition(module: Module, lines: list[str], index: int) -> None:
    """Record a column-0 definition; keep the text of table-like statements."""
    text = lines[index]
    if match := _DEF_RE.match(text):
        module.defined.add(match.group(1))
        module.has_getattr |= match.group(1) == "__getattr__"
        return
    if not (match := _TARGET_RE.match(text)):
        return
    targets = [name.strip() for name in match.group(1).split(",")]
    module.defined.update(targets)
    if len(targets) == 1 and (targets[0] == "__all__" or "[" in text or "{" in text):
        statement = _statement(lines, index, 0)
        previous = module.tables.get(targets[0])
        module.tables[targets[0]] = statement if previous is None else f"{previous}\n{statement}"


def _scan_dynamic_imports(module: Module, source: str, lines: list[str], inside: bytearray) -> None:
    dyn_lines: set[int] = set()
    for needle in ("import_module", "__import__", "_import_or_fail"):
        if needle in source:
            dyn_lines |= _line_indices(source, needle)
    for index in sorted(dyn_lines):
        if inside[index]:
            continue
        code = _strip_line_comment(lines[index])
        for match in _DYN_IMPORT_RE.finditer(code):
            target = match.group(1)
            internal = _is_internal(target)
            context = _context(lines, inside, index)
            module.dynamic_imports.append(
                Import(index + 1, context, target if internal else target.split(".")[0], internal)
            )


def scan_module(module: Module, source: str, modules: set[str]) -> None:
    lines = source.split("\n")
    inside = _triple_quoted_lines(source, len(lines))
    for index in sorted(_line_indices(source, "C901")):
        code = _LINE_STRINGS_RE.sub("", lines[index])
        if not inside[index] and _NOQA_C901_RE.search(code):
            module.noqa.append(index + 1)
    import_lines = _line_indices(source, "import ")
    for index in sorted(import_lines):
        line = lines[index]
        text = line.lstrip()
        if inside[index] or not text.startswith(("import ", "from ")):
            continue
        context = Context.RUNTIME if text is line else _context(lines, inside, index)
        statement = _statement(lines, index, len(line) - len(text)).lstrip()
        _scan_import(module, index + 1, context, statement, modules)
    _scan_dynamic_imports(module, source, lines, inside)
    for index, line in enumerate(lines):
        if line[:1] in _IDENTIFIER_START and not inside[index] and index not in import_lines:
            _scan_definition(module, lines, index)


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
    return (name == PACKAGE or name.count(".") == 1) and name not in FRONTEND_ENTRYPOINTS


def _under(target: str, prefix: str) -> bool:
    return target == prefix or target.startswith(prefix + ".")


def _rel(path: str, root: str) -> str:
    return os.path.relpath(path, root)


def _layer_errors(module: Module, imp: Import, where: str) -> list[str]:
    errors = []
    if _is_core(module.name) and imp.context is Context.RUNTIME:
        errors += [
            f"{where}:{imp.line}: headless core imports {banned} at top level"
            for banned in FORBIDDEN_IN_CORE
            if _under(imp.target, banned)
        ]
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
    f"pkg = os.path.join(src, '{PACKAGE}'); skip = {{'cli', '__main__'}}; "
    f"importlib.import_module('{PACKAGE}'); "
    "[importlib.import_module(f'" + PACKAGE + ".{f[:-3]}') "
    "for f in sorted(os.listdir(pkg)) if f.endswith('.py') and f != '__init__.py' and f[:-3] not in skip]; "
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
