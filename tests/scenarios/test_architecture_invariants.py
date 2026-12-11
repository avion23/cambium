"""Executable architecture invariants: the AST-free checker and the git hooks."""

from __future__ import annotations

import ast
import importlib.util
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path
from types import ModuleType

import pytest

ROOT = Path(__file__).resolve().parents[2]
CHECKER_PATH = ROOT / "scripts" / "check_architecture.py"
HOOKS = ROOT / ".githooks"


def _load_checker() -> ModuleType:
    spec = importlib.util.spec_from_file_location("check_architecture", CHECKER_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


checker = _load_checker()

BASE_TREE = {
    "src/cambium/__init__.py": '"""Package."""\n',
    "src/cambium/schemas.py": 'TOOL_SCHEMAS = [\n    {"name": "read", "parameters": {}},\n]\n',
    "src/cambium/tools.py": (
        "async def _read(args, ctx):\n    return None\n\n\n"
        'TOOL_DISPATCH = {\n    "read": _read,\n}\n'
    ),
    "src/cambium/ui/__init__.py": "",
    "src/cambium/ui/view.py": "def show():\n    return None\n",
}


def _tree(tmp_path: Path, files: dict[str, str]) -> Path:
    for relative, text in {**BASE_TREE, **files}.items():
        path = tmp_path / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    return tmp_path


def _violations(tmp_path: Path, files: dict[str, str], **options: bool) -> list[str]:
    return checker.check(_tree(tmp_path, files), **options)


def test_real_repository_passes() -> None:
    assert checker.check(ROOT) == []


def _is_type_checking_test(test: ast.expr) -> bool:
    if isinstance(test, ast.Name):
        return test.id == "TYPE_CHECKING"
    if isinstance(test, ast.Attribute):
        return test.attr == "TYPE_CHECKING"
    return "TYPE_CHECKING" in ast.unparse(test)


def _child_stmt_blocks(stmt: ast.stmt, context: str) -> list[tuple[list[ast.stmt], str]]:
    if isinstance(stmt, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
        return [(stmt.body, "type_only" if context == "type_only" else "nested")]
    if isinstance(stmt, ast.If):
        body_ctx = "type_only" if _is_type_checking_test(stmt.test) else context
        return [(stmt.body, body_ctx), (stmt.orelse, context)]
    if isinstance(stmt, ast.For | ast.AsyncFor | ast.While):
        return [(stmt.body, context), (stmt.orelse, context)]
    if isinstance(stmt, ast.With | ast.AsyncWith):
        return [(stmt.body, context)]
    if isinstance(stmt, ast.Try | ast.TryStar):
        blocks = [(stmt.body, context), *[(h.body, context) for h in stmt.handlers]]
        return [*blocks, (stmt.orelse, context), (stmt.finalbody, context)]
    if isinstance(stmt, ast.Match):
        return [(case.body, context) for case in stmt.cases]
    return []


def _ast_imports(module) -> set[tuple]:
    """Ground truth for the line scanner: (line, context, target, name) from a full AST."""
    tree = ast.parse(Path(module.path).read_text(encoding="utf-8"))
    found: set[tuple] = set()
    stack: list[tuple[list[ast.stmt], str]] = [(tree.body, "runtime")]
    while stack:
        stmts, context = stack.pop()
        for stmt in stmts:
            if isinstance(stmt, ast.ImportFrom):
                base = checker._resolve(module, stmt.level, stmt.module or "")
                found.update((stmt.lineno, context, base, alias.name) for alias in stmt.names)
            elif isinstance(stmt, ast.Import):
                found.update((stmt.lineno, context, alias.name, None) for alias in stmt.names)
            else:
                stack.extend(_child_stmt_blocks(stmt, context))
    return found


def test_line_scanner_matches_the_ast_on_the_real_package() -> None:
    modules = checker.load_modules(ROOT / "src")
    for module in modules.values():
        scanned = set()
        for imp in module.imports:
            for name in imp.names or (None,):
                scanned.add((imp.line, imp.context.value, imp.target, name))
        expected = set()
        for line, context, target, name in _ast_imports(module):
            internal = checker._is_internal(target)
            if name is not None and internal and f"{target}.{name}" in modules:
                target, name = f"{target}.{name}", None
            if not internal:
                target = target.split(".")[0]
            expected.add((line, context, target, name))
        assert scanned == expected, module.name


def test_real_repository_scan_is_fast_enough_for_a_hook() -> None:
    started = time.perf_counter()
    checker.load_modules(ROOT / "src")
    assert time.perf_counter() - started < 1.0


def test_synthetic_baseline_passes(tmp_path: Path) -> None:
    assert _violations(tmp_path, {"README.md": "See `src/cambium/tools.py`.\n"}) == []


def test_import_cycle_is_reported(tmp_path: Path) -> None:
    errors = _violations(
        tmp_path,
        {
            "src/cambium/alpha.py": "from . import beta\n",
            "src/cambium/beta.py": "from .alpha import VALUE\n\nVALUE = 1\n",
        },
        runtime=False,
    )
    assert any(error.startswith("import cycle: alpha -> beta -> alpha") for error in errors)


def test_lazy_and_type_checking_imports_do_not_form_cycles(tmp_path: Path) -> None:
    errors = _violations(
        tmp_path,
        {
            "src/cambium/alpha.py": "from . import beta\n",
            "src/cambium/beta.py": (
                "from typing import TYPE_CHECKING\n\n"
                "if TYPE_CHECKING:\n    from . import alpha\n\n\n"
                "def later():\n    from . import alpha\n\n    return alpha\n"
            ),
        },
        runtime=False,
    )
    assert errors == []


def test_cross_module_private_import_is_reported(tmp_path: Path) -> None:
    errors = _violations(
        tmp_path,
        {
            "src/cambium/alpha.py": "def _helper():\n    return 1\n",
            "src/cambium/beta.py": (
                "from cambium.alpha import __doc__\n\n\n"
                "def use():\n    from .alpha import (\n        _helper,\n    )\n\n"
                "    return _helper()\n"
            ),
        },
        runtime=False,
    )
    assert errors == ["src/cambium/beta.py:5: private import _helper from cambium.alpha"]


@pytest.mark.parametrize(
    ("lower", "upper"),
    [
        ("supervisor_plan", "supervisor"),
        ("diffundo_wire", "diffundo"),
        ("worker_actions", "worker"),
        ("interactive_state", "oneshot"),
        ("event_replay", "supervisor"),
        ("event_replay", "worker"),
        ("event_replay", "cli"),
        ("stats", "supervisor"),
        ("stats", "worker"),
        ("stats", "oneshot"),
        ("stats", "interactive"),
    ],
)
def test_lower_layer_importing_its_coordinator_is_reported(
    tmp_path: Path, lower: str, upper: str
) -> None:
    errors = _violations(
        tmp_path,
        {
            f"src/cambium/{upper}.py": "VALUE = 1\n",
            f"src/cambium/{lower}.py": (
                f"def f():\n    from .{upper} import VALUE\n\n    return VALUE\n"
            ),
        },
        runtime=False,
    )
    assert f"src/cambium/{lower}.py:2: {lower} imports its coordinator {upper}" in errors


def test_supervisor_and_worker_layers_stay_apart(tmp_path: Path) -> None:
    errors = _violations(
        tmp_path,
        {
            "src/cambium/worker_config.py": "LIMIT = 1\n",
            "src/cambium/worker.py": "from .supervisor import X\n",
            "src/cambium/supervisor.py": "from .worker_config import LIMIT\n\nX = LIMIT\n",
            "src/cambium/supervisor_merge.py": "import cambium.worker\n",
        },
        runtime=False,
    )
    assert "src/cambium/worker.py:1: worker layer imports cambium.supervisor" in errors
    assert "src/cambium/supervisor_merge.py:1: supervisor layer imports cambium.worker" in errors
    assert not any("worker_config" in error for error in errors)


def test_headless_core_must_not_import_ui_or_dspy(tmp_path: Path) -> None:
    errors = _violations(
        tmp_path,
        {
            "src/cambium/core.py": "from .ui import view\nimport dspy\n",
            "src/cambium/lazy_ui.py": (
                "def run():\n    from .ui.view import show\n\n    return show\n"
            ),
            "src/cambium/lazy_dspy.py": "def run():\n    import dspy\n\n    return dspy\n",
            "src/cambium/lm.py": "def _load():\n    import dspy\n\n    return dspy\n",
            "src/cambium/prompt_optimize.py": ("def _opt():\n    import dspy\n\n    return dspy\n"),
            "src/cambium/ui/__init__.py": "from .view import show\n\n__all__ = ['show']\n",
            "src/cambium/cli.py": "from .ui import view\n",
        },
        runtime=False,
    )
    assert sorted(errors) == [
        "src/cambium/core.py:1: headless core imports cambium.ui at top level",
        "src/cambium/core.py:2: headless core imports dspy at top level",
        "src/cambium/lazy_dspy.py:2: headless core imports dspy outside lm/prompt_optimize",
        "src/cambium/lazy_ui.py:2: headless core imports cambium.ui",
    ]


def test_multiline_and_relative_dynamic_imports_are_enforced(tmp_path: Path) -> None:
    errors = _violations(
        tmp_path,
        {
            "src/cambium/supervisor.py": "VALUE = 1\n",
            "src/cambium/event_replay.py": (
                "import importlib\n\n\n"
                "def load_all():\n"
                "    importlib.import_module(\n"
                '        ".ui.view",\n'
                "        package=__package__,\n"
                "    )\n"
                "    importlib.import_module(\n"
                '        ".supervisor")\n'
            ),
            "src/cambium/doc_only.py": (
                '"""Example: import_module("cambium.ui.view")\nMore docstring lines.\n"""\n'
            ),
        },
        runtime=False,
    )
    assert sorted(errors) == [
        "src/cambium/event_replay.py:5: headless core imports cambium.ui",
        "src/cambium/event_replay.py:9: event_replay imports its coordinator supervisor",
    ]


def test_class_inside_type_checking_stays_type_only(tmp_path: Path) -> None:
    errors = _violations(
        tmp_path,
        {
            "src/cambium/alpha.py": (
                "from typing import TYPE_CHECKING\n\n"
                "if TYPE_CHECKING:\n"
                "    class _Stub:\n"
                "        from .ui import view\n\n"
                "    def _fn():\n"
                "        import dspy\n"
            )
        },
        runtime=False,
    )
    assert errors == []


def test_fresh_import_probe_reports_loaded_frontends(tmp_path: Path) -> None:
    errors = _violations(
        tmp_path,
        {
            "src/cambium/__init__.py": "def __getattr__(name):\n    raise AttributeError(name)\n",
            "src/cambium/ui/__init__.py": "",
            "src/dspy/__init__.py": "",
            "src/cambium/schemas.py": BASE_TREE["src/cambium/schemas.py"] + "import dspy\n",
        },
    )
    assert errors == [
        "src/cambium/schemas.py:4: headless core imports dspy at top level",
        "fresh 'import cambium' loads dspy",
    ]
    errors = _violations(
        tmp_path,
        {
            "src/cambium/__init__.py": "def __getattr__(name):\n    raise AttributeError(name)\n",
            "src/dspy/__init__.py": "",
            "src/cambium/render.py": (
                "import importlib\n"
                '_UI = importlib.import_module("cambium.ui.view")\n'
                '_DSPY = __import__("dspy")\n'
            ),
        },
    )
    assert errors == [
        "src/cambium/render.py:2: headless core imports cambium.ui at top level",
        "src/cambium/render.py:3: headless core imports dspy at top level",
        "fresh 'import cambium' loads cambium.ui, cambium.ui.view, dspy",
    ]


def test_triple_quotes_in_comments_or_strings_do_not_blind_scanner(tmp_path: Path) -> None:
    errors = _violations(
        tmp_path,
        {
            "src/cambium/diffundo.py": "VALUE = 1\n",
            "src/cambium/diffundo_types.py": (
                '# Docstrings below use """ quotes.\n'
                '_Q = \'"""\'\n'
                "from cambium.diffundo import VALUE\n"
            ),
        },
        runtime=False,
    )
    assert (
        "src/cambium/diffundo_types.py:3: diffundo_types imports its coordinator diffundo" in errors
    )


def test_noqa_c901_is_reported_but_not_inside_strings(tmp_path: Path) -> None:
    errors = _violations(
        tmp_path,
        {
            "src/cambium/alpha.py": (
                '"""Never write # noqa: C901 here."""\n\n'
                '"""Opening line with # noqa: C901\n'
                'and closing line.\n"""\n\n\n'
                "def f():  # noqa: C901\n    return 1\n\n\n"
                'S = """multiline\n"""  # noqa: C901\n'
            )
        },
        runtime=False,
    )
    assert errors == [
        "src/cambium/alpha.py:8: noqa C901 suppression (refactor under the limit)",
        "src/cambium/alpha.py:13: noqa C901 suppression (refactor under the limit)",
    ]


def test_tool_schema_tuple_table_and_all_augmented_assignment(tmp_path: Path) -> None:
    errors = _violations(
        tmp_path,
        {
            "src/cambium/schemas.py": (
                'TOOL_SCHEMAS = (\n    {"name": "read"},\n    {"name": "write"},\n)\n'
            ),
            "src/cambium/tools.py": 'TOOL_DISPATCH = {\n    "read": None,\n}\n',
            "src/cambium/alpha.py": (
                'DEFINED = 1\n__all__ = ["DEFINED"]\n__all__ += ["ALSO_MISSING"]\n'
            ),
        },
        runtime=False,
    )
    assert sorted(errors) == [
        "src/cambium/alpha.py: __all__ lists undefined 'ALSO_MISSING'",
        "tools.py: schema tools without a dispatcher: write",
    ]


def test_profile_overhead_json_uses_unit_neutral_fields() -> None:
    spec = importlib.util.spec_from_file_location(
        "profile_overhead_check", ROOT / "scripts" / "profile_overhead.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)

    sample = module.Measurement("mem", (1024.0, 2048.0), "fixture", unit="bytes/session")
    payload = sample.as_json()
    assert payload["unit"] == "bytes/session"
    assert payload["median"] == 1536.0
    assert payload["mean"] == 1536.0
    assert payload["p95"] == 2048.0
    for stale_key in ("median_ms", "p95_ms", "mean_ms"):
        assert stale_key not in payload
    assert "codex_request_body" in vars(module)
    assert "_codex_request_body" not in vars(module)


def test_conftest_isolates_default_auth_and_oauth_stores(tmp_path: Path) -> None:
    import cambium.auth as auth_mod
    import cambium.oauth as oauth_mod

    auth_store = auth_mod.AuthStore()
    oauth_store = oauth_mod.OAuthStore()
    assert auth_store.path.is_relative_to(tmp_path)
    assert oauth_store.path.is_relative_to(tmp_path)
    assert oauth_mod.codex_cli_auth_path().is_relative_to(tmp_path)
    assert auth_mod.effective_home().is_relative_to(tmp_path)


def test_tool_schema_dispatch_bijection(tmp_path: Path) -> None:
    errors = _violations(
        tmp_path,
        {
            "src/cambium/schemas.py": (
                'TOOL_SCHEMAS: list[dict] = [\n    {"name": "read"},\n    {"name": "write"},\n]\n'
            ),
            "src/cambium/tools.py": 'TOOL_DISPATCH = {\n    "read": None,\n    "shell": None,\n}\n',
        },
        runtime=False,
    )
    assert errors == [
        "tools.py: schema tools without a dispatcher: write",
        "tools.py: dispatchers without a schema: shell",
    ]


def test_public_all_must_resolve(tmp_path: Path) -> None:
    errors = _violations(
        tmp_path,
        {
            "src/cambium/alpha.py": (
                "try:\n    import fcntl\nexcept ImportError:\n    fcntl = None\n\n"
                "if True:\n\n    def guarded():\n        return 1\n\n\n"
                "class Shown:\n    hidden = 1\n\n\n"
                '__all__ = [\n    "Shown",\n    "fcntl",\n    "guarded",\n    "hidden",\n]\n'
            ),
            "src/cambium/__init__.py": (
                '_EXPORTS = {"Shown": ("cambium.alpha", "Shown"),'
                ' "Gone": ("cambium.alpha", "Gone")}\n'
                '__all__ = ["Shown", "Gone", "Missing"]\n\n\n'
                "def __getattr__(name):\n    raise AttributeError(name)\n"
            ),
        },
        runtime=False,
    )
    assert sorted(errors) == [
        "src/cambium/__init__.py: __all__ export 'Gone' -> cambium.alpha.Gone is missing",
        "src/cambium/__init__.py: __all__ lists undefined 'Missing'",
        "src/cambium/alpha.py: __all__ lists undefined 'hidden'",
    ]


def test_docs_must_not_reference_missing_modules(tmp_path: Path) -> None:
    errors = _violations(
        tmp_path,
        {
            "README.md": (
                "Uses `src/cambium/gone.py` and `ui/view.py` and `tools.py:12`.\n\n"
                "```sh\npython `deleted.py`\n```\n"
            ),
            "agents.md": "Never import `cambium.conversations` or [old](docs/missing.md).\n",
            "docs/architecture/map.md": (
                "# Map\n\n"
                "| `conversations.py` | `ui/missing.py` | [x](../../src/cambium/tools.py) |\n"
                "[gone](../../src/cambium/gone.py) and [bad](#no-such-anchor)\n"
            ),
        },
        runtime=False,
    )
    assert errors == [
        "README.md: references missing module src/cambium/gone.py",
        "agents.md: references missing module cambium.conversations",
        "agents.md: links to missing file docs/missing.md",
        "docs/architecture/map.md: references missing module conversations.py",
        "docs/architecture/map.md: references missing module ui/missing.py",
        "docs/architecture/map.md: links to missing file ../../src/cambium/gone.py",
        "docs/architecture/map.md: links to missing anchor #no-such-anchor",
    ]
    assert checker.check(tmp_path, docs=False, runtime=False) == []


def test_cli_exit_status(tmp_path: Path) -> None:
    _tree(
        tmp_path,
        {"src/cambium/alpha.py": "from .beta import _x\n", "src/cambium/beta.py": "_x = 1\n"},
    )
    result = subprocess.run(
        [sys.executable, str(CHECKER_PATH), "--root", str(tmp_path), "--skip-docs"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 1
    assert "private import _x from cambium.beta" in result.stderr
    assert "1 violation(s)" in result.stderr


# ---------------------------------------------------------------------------- git hooks


def _ruff() -> str | None:
    found = shutil.which("ruff")
    fallback = Path.home() / ".local" / "bin" / "ruff"
    return found or (str(fallback) if os.access(fallback, os.X_OK) else None)


requires_ruff = pytest.mark.skipif(_ruff() is None, reason="ruff is not installed")


@pytest.fixture
def hook_repo(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    shutil.copytree(HOOKS, repo / ".githooks")
    (repo / "scripts").mkdir()
    shutil.copy2(CHECKER_PATH, repo / "scripts" / "check_architecture.py")
    shutil.copy2(ROOT / "pyproject.toml", repo / "pyproject.toml")
    _tree(repo, {})
    _git(repo, "init", "-q", "-b", "main")
    _git(repo, "config", "core.hooksPath", ".githooks")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "--no-verify", "-m", "base")
    return repo


def _git_env(path: str | None = None) -> dict[str, str]:
    env = {
        "HOME": os.environ.get("HOME", "/nonexistent"),
        "PATH": path or os.environ.get("PATH", "/usr/bin:/bin"),
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_AUTHOR_NAME": "Test",
        "GIT_AUTHOR_EMAIL": "test@example.invalid",
        "GIT_COMMITTER_NAME": "Test",
        "GIT_COMMITTER_EMAIL": "test@example.invalid",
    }
    return env


def _git(repo: Path, *args: str, path: str | None = None) -> subprocess.CompletedProcess[str]:
    git = shutil.which("git") or "/usr/bin/git"
    return subprocess.run(
        [git, *args], cwd=repo, env=_git_env(path), capture_output=True, text=True, check=False
    )


def _commit(repo: Path, files: dict[str, str], *, path: str | None = None):
    for relative, text in files.items():
        target = repo / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")
    _git(repo, "add", *files)
    started = time.perf_counter()
    result = _git(repo, "commit", "-q", "-m", "change", path=path)
    return result, time.perf_counter() - started


VALID = '"""Valid module."""\n\n\ndef add(left: int, right: int) -> int:\n    return left + right\n'


def test_hooks_are_executable_posix_scripts() -> None:
    paths = [
        HOOKS / "pre-commit",
        HOOKS / "pre-merge-commit",
        HOOKS / "pre-push",
        ROOT / "scripts" / "install_hooks.sh",
    ]
    for path in paths:
        assert path.read_text(encoding="utf-8").startswith("#!/bin/sh\n")
        assert os.access(path, os.X_OK), f"{path} is not executable"
    ls_out = subprocess.run(
        ["git", "ls-files", "-s", "--", *[str(p.relative_to(ROOT)) for p in paths]],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    ).stdout
    for line in ls_out.strip().splitlines():
        assert line.startswith("100755 "), f"expected git mode 100755, got: {line}"


@requires_ruff
def test_valid_commit_is_fast(hook_repo: Path) -> None:
    result, elapsed = _commit(hook_repo, {"lib/valid.py": VALID})
    assert result.returncode == 0, result.stdout + result.stderr
    assert elapsed < 1.0


@requires_ruff
def test_valid_commit_succeeds_under_scrubbed_path(hook_repo: Path) -> None:
    result, _elapsed = _commit(hook_repo, {"lib/valid.py": VALID}, path="/usr/bin:/bin")
    assert result.returncode == 0, result.stdout + result.stderr
    assert _git(hook_repo, "status", "--porcelain").stdout == ""


def test_commit_without_python_changes_skips_python_checks(hook_repo: Path) -> None:
    result, elapsed = _commit(hook_repo, {"notes.txt": "plain text\n"}, path="/usr/bin:/bin")
    assert result.returncode == 0, result.stderr
    assert elapsed < 1.0


@requires_ruff
def test_unformatted_commit_is_rejected_without_rewriting(hook_repo: Path) -> None:
    text = "def add(left,right):\n    return left+right\n"
    result, _elapsed = _commit(hook_repo, {"lib/ugly.py": text})
    assert result.returncode != 0
    assert "run: ruff format lib/ugly.py" in result.stderr
    assert (hook_repo / "lib" / "ugly.py").read_text(encoding="utf-8") == text


@requires_ruff
def test_complex_function_is_rejected(hook_repo: Path) -> None:
    branches = "".join(f"    if value == {n}:\n        return {n}\n" for n in range(16))
    result, _elapsed = _commit(
        hook_repo, {"lib/complex.py": f"def pick(value: int) -> int:\n{branches}    return -1\n"}
    )
    assert result.returncode != 0
    assert "C901" in result.stdout + result.stderr


@requires_ruff
def test_noqa_c901_bypass_and_partial_stage_index_check(hook_repo: Path) -> None:
    branches = "".join(f"    if value == {n}:\n        return {n}\n" for n in range(16))
    bypass = f"def pick(value: int) -> int:  # noqa\n{branches}    return -1\n"
    result, _elapsed = _commit(hook_repo, {"lib/bypass.py": bypass})
    assert result.returncode != 0
    assert "C901" in result.stdout + result.stderr
    _git(hook_repo, "rm", "-f", "lib/bypass.py")

    # Partial stage: clean formatted file in index, unformatted unstaged edit in working tree.
    target = hook_repo / "lib" / "partial.py"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text("VALUE = 1\n", encoding="utf-8")
    _git(hook_repo, "add", "lib/partial.py")
    target.write_text("def ugly(a,b):\n    return a+b\n", encoding="utf-8")
    ok = _git(hook_repo, "commit", "-m", "partial clean index")
    assert ok.returncode == 0, ok.stdout + ok.stderr


def test_trailing_whitespace_is_rejected(hook_repo: Path) -> None:
    result, _elapsed = _commit(hook_repo, {"lib/space.py": "VALUE = 1   \n"})
    assert result.returncode != 0
    assert "trailing whitespace" in result.stdout + result.stderr


@requires_ruff
def test_architecture_violation_in_package_is_rejected(hook_repo: Path) -> None:
    result, _elapsed = _commit(
        hook_repo,
        {"src/cambium/alpha.py": 'from cambium.ui.view import show\n\n__all__ = ["show"]\n'},
    )
    assert result.returncode != 0
    assert "headless core imports cambium.ui at top level" in result.stderr


@requires_ruff
def test_staged_architecture_violation_reverted_in_worktree_is_rejected(hook_repo: Path) -> None:
    (hook_repo / "src" / "cambium" / "diffundo.py").write_text("VALUE = 1\n", encoding="utf-8")
    _git(hook_repo, "add", "src/cambium/diffundo.py")
    _git(hook_repo, "commit", "-q", "-m", "add diffundo")

    types_file = hook_repo / "src" / "cambium" / "diffundo_types.py"
    types_file.write_text("from cambium.diffundo import VALUE  # noqa: F401\n", encoding="utf-8")
    _git(hook_repo, "add", "src/cambium/diffundo_types.py")
    # Revert working tree copy to clean code while index still stages the upward import.
    types_file.write_text("CLEAN = 1\n", encoding="utf-8")
    bad = _git(hook_repo, "commit", "-m", "sneaky index violation")
    assert bad.returncode != 0
    assert "diffundo_types imports its coordinator diffundo" in bad.stderr


@requires_ruff
def test_non_ascii_staged_py_path_and_merge_hook_and_prepush_sha(
    hook_repo: Path, tmp_path: Path
) -> None:
    # 1. Non-ASCII filename quoted by default git diff must pass when valid.
    res, _elapsed = _commit(hook_repo, {"tests/ä.py": VALID})
    assert res.returncode == 0, res.stdout + res.stderr

    # 2. Merge commit introducing a cross-branch cycle must be blocked by pre-merge-commit.
    _git(hook_repo, "checkout", "-q", "-b", "side")
    res_side, _ = _commit(hook_repo, {"src/cambium/beta.py": "from . import tools  # noqa: F401\n"})
    assert res_side.returncode == 0, res_side.stderr
    _git(hook_repo, "checkout", "-q", "main")
    res_main, _ = _commit(
        hook_repo,
        {
            "src/cambium/tools.py": (
                "from . import beta  # noqa: F401\n\n\n" + BASE_TREE["src/cambium/tools.py"]
            )
        },
    )
    # Wait: beta doesn't exist on main yet, so static cycle only forms on merge!
    assert res_main.returncode == 0, res_main.stderr
    merge_res = _git(hook_repo, "merge", "--no-ff", "-m", "merge cycle", "side")
    assert merge_res.returncode != 0
    assert "import cycle" in merge_res.stderr
    _git(hook_repo, "merge", "--abort")
    _git(hook_repo, "reset", "--hard", "HEAD~1")

    # 3. pre-push must inspect the pushed branch SHA even when checked-out main is clean.
    _git(hook_repo, "checkout", "-q", "-b", "broken-push")
    (hook_repo / "src" / "cambium" / "core_bad.py").write_text(
        "from .ui import view  # noqa: F401\n", encoding="utf-8"
    )
    _git(hook_repo, "add", "src/cambium/core_bad.py")
    _git(hook_repo, "commit", "-q", "--no-verify", "-m", "bypassed bad commit")
    _git(hook_repo, "checkout", "-q", "main")
    remote = tmp_path / "remote.git"
    _git(tmp_path, "init", "--bare", "-q", str(remote))
    push_bad = _git(hook_repo, "push", str(remote), "broken-push:refs/heads/broken-push")
    assert push_bad.returncode != 0
    assert "headless core imports cambium.ui" in push_bad.stderr
    push_good = _git(hook_repo, "push", str(remote), "main:refs/heads/main")
    assert push_good.returncode == 0, push_good.stderr


def test_install_hooks_sets_hooks_path(hook_repo: Path) -> None:
    _git(hook_repo, "config", "--unset", "core.hooksPath")
    (hook_repo / "scripts" / "install_hooks.sh").write_bytes(
        (ROOT / "scripts" / "install_hooks.sh").read_bytes()
    )
    result = subprocess.run(
        ["/bin/sh", "scripts/install_hooks.sh"],
        cwd=hook_repo,
        env=_git_env(),
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert _git(hook_repo, "config", "core.hooksPath").stdout.strip() == ".githooks"
