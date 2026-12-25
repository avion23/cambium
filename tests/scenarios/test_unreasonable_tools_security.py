"""Regression tests for slice-4 tools, schemas, code_index, and lint_diag hardening."""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import pytest

from cambium import code_index, tools
from cambium.lint_diag import _is_ruff_command
from cambium.schemas import TOOL_SCHEMAS, validate_tool_call
from cambium.tools import (
    OWN_SESSION_READ_ERROR,
    ToolContext,
    ToolPermissionPolicy,
    is_parallel_shell_command,
    run_tool,
)


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        text=True,
        capture_output=True,
        check=True,
    ).stdout.strip()


def _init_repo(repo: Path) -> None:
    repo.mkdir(parents=True, exist_ok=True)
    _git(repo, "init", "-q")
    _git(repo, "config", "user.name", "tester")
    _git(repo, "config", "user.email", "tester@example.invalid")
    (repo / "a.txt").write_text("v1\n", encoding="utf-8")
    (repo / "deleted.txt").write_text("gone soon\n", encoding="utf-8")
    _git(repo, "add", "a.txt", "deleted.txt")
    _git(repo, "commit", "-qm", "c1")
    _git(repo, "branch", "feature")
    (repo / "a.txt").write_text("v2\n", encoding="utf-8")
    _git(repo, "add", "a.txt")
    _git(repo, "commit", "-qm", "c2")
    _git(repo, "checkout", "-q", "feature")
    (repo / "feat.txt").write_text("feature\n", encoding="utf-8")
    _git(repo, "add", "feat.txt")
    _git(repo, "commit", "-qm", "c-feat")
    _git(repo, "checkout", "-q", "-")
    (repo / "a.txt").write_text("v3\n", encoding="utf-8")
    (repo / "deleted.txt").unlink()


def _schema(name: str) -> dict[str, Any]:
    return next(item for item in TOOL_SCHEMAS if item["name"] == name)


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def test_git_op_diff_always_validates_paths_and_preserves_revspecs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    session_dir = tmp_path / "session"
    repo = session_dir / "wt"
    _init_repo(repo)
    outside = tmp_path / "outside.txt"
    outside.write_text("secret\n", encoding="utf-8")
    session_file = session_dir / ".cambium" / "secret.json"
    session_file.parent.mkdir(parents=True, exist_ok=True)
    session_file.write_text('{"secret": 1}\n', encoding="utf-8")
    (repo / "link_out").symlink_to(outside)
    (repo / "link_sess").symlink_to(session_file)
    (repo / "sub" / ".git").mkdir(parents=True)
    (repo / "sub" / ".git" / "config").write_text("x\n", encoding="utf-8")
    (repo / "sub" / ".cambium").mkdir(parents=True)
    (repo / "sub" / ".cambium" / "state.json").write_text("{}\n", encoding="utf-8")
    monkeypatch.setenv("CAMBIUM_SESSION_ID", str(session_dir))

    ctx = ToolContext(repo, policy=ToolPermissionPolicy(shell=False))

    rejected = [
        f"{outside} a.txt",
        "~/nonexistent a.txt",
        "../outside.txt a.txt",
        "sub/.git/config",
        "sub/.cambium/state.json",
        "link_out",
        "link_sess",
        f"-- {outside}",
        "-- ../outside.txt",
        "-- link_out",
        "HEAD:../outside.txt",
        "HEAD:.git/config",
        f"HEAD:{outside}",
        "HEAD:sub/.cambium/state.json",
        "HEAD:link_out",
        ":0:.git/config",
    ]
    for bad_args in rejected:
        res = asyncio.run(run_tool("git_op", {"op": "diff", "args": bad_args}, ctx))
        assert not res.ok, f"expected rejection for diff {bad_args!r}"
        if "link_sess" in bad_args:
            assert OWN_SESSION_READ_ERROR in (res.error or "")

    allowed = [
        "HEAD~1",
        "HEAD^",
        "HEAD~1..HEAD",
        "HEAD~1...feature",
        "HEAD~1:a.txt HEAD:a.txt",
        "-- deleted.txt",
    ]
    for ok_args in allowed:
        res = asyncio.run(run_tool("git_op", {"op": "diff", "args": ok_args}, ctx))
        assert res.ok, f"expected success for diff {ok_args!r}: {res.error}"


def test_git_op_enforces_shell_policy_and_forbids_output_flags(tmp_path: Path) -> None:
    repo = tmp_path / "wt"
    _init_repo(repo)
    target = tmp_path / "out.patch"

    no_shell = ToolContext(repo, policy=ToolPermissionPolicy(shell=False))
    for op in ("add", "commit", "stash"):
        res = asyncio.run(run_tool("git_op", {"op": op, "args": "a.txt"}, no_shell))
        assert not res.ok and res.error == "permission_denied:shell"

    with_shell = ToolContext(repo, policy=ToolPermissionPolicy(shell=True))
    add_res = asyncio.run(run_tool("git_op", {"op": "add", "args": "a.txt"}, with_shell))
    assert add_res.ok, add_res.error

    for op in ("diff", "log"):
        for flag in (
            f"-o {target}",
            f"-o{target}",
            f"--output={target}",
            f"--output {target}",
            "--output-indicator-new=+",
        ):
            res = asyncio.run(run_tool("git_op", {"op": op, "args": flag}, with_shell))
            assert not res.ok, f"expected {op} {flag!r} to be rejected"
            assert not target.exists()


def test_fuzzy_context_performance_line_breaks_cap_and_thread_offload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 2,000 x 20,000-char lines sharing characters must finish well under 50 ms.
    lines = [("a" * 19_990) + f"{i:010d}" for i in range(2_000)]
    target_lines = [("a" * 19_999) + "z"]
    started = time.perf_counter()
    tools._best_fuzzy_range(lines, target_lines)
    elapsed_ms = (time.perf_counter() - started) * 1000.0
    assert elapsed_ms < 50.0, f"_best_fuzzy_range took {elapsed_ms:.2f} ms"

    # Line breaks \x0c and \u2028 must not skew line numbers.
    content = "first\nsecond\x0cstill_second\u2028also_second\nthird_target_func()\nfourth\n"
    ctx_text = tools._edit_context(content, "third_target_funx()")
    assert "3: third_target_func()" in ctx_text

    # Multiple-occurrence preview must be capped at _EDIT_CONTEXT_MAX_CHARS.
    repeated = ("x" * 900) + "\n" + ("x" * 900) + "\n"
    dup_preview = tools._edit_context(repeated, "x" * 700)
    assert len(dup_preview) <= tools._EDIT_CONTEXT_MAX_CHARS

    # _edit_file offloads _edit_context via asyncio.to_thread.
    target = tmp_path / "sample.py"
    target.write_text("alpha = 1\nbeta = 2\n", encoding="utf-8")
    calls: list[Any] = []
    real_to_thread = asyncio.to_thread

    async def _recording_to_thread(func: Any, *args: Any, **kwargs: Any) -> Any:
        calls.append(func)
        return await real_to_thread(func, *args, **kwargs)

    monkeypatch.setattr(asyncio, "to_thread", _recording_to_thread)
    res = asyncio.run(
        run_tool(
            "edit_file",
            {"path": "sample.py", "old_string": "missing", "new_string": "x"},
            ToolContext(tmp_path),
        )
    )
    assert not res.ok
    assert tools._edit_context in calls


def test_nested_reserved_metadata_and_grandchild_cleanup(tmp_path: Path) -> None:
    wt = tmp_path / "wt"
    (wt / "sub" / ".git").mkdir(parents=True)
    (wt / "sub" / ".cambium").mkdir(parents=True)
    assert not tools._assigned_worktree_file(wt / "sub" / ".git" / "config", wt)
    assert not tools._assigned_worktree_file(wt / "sub" / ".cambium" / "data", wt)

    for rel in ("sub/.git/config", "sub/.cambium/data"):
        res = asyncio.run(run_tool("write_file", {"path": rel, "content": "nope"}, ToolContext(wt)))
        assert not res.ok
        assert not (wt / rel).exists()

    pid_file = tmp_path / "grandchild.pid"
    spawner = (
        "import pathlib, subprocess, sys\n"
        f"p = subprocess.Popen([{sys.executable!r}, '-c', 'import time; time.sleep(60)'], "
        "stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)\n"
        f"pathlib.Path({str(pid_file)!r}).write_text(str(p.pid))\n"
    )
    res = asyncio.run(
        run_tool("run_shell", {"cmd": [sys.executable, "-c", spawner]}, ToolContext(wt))
    )
    assert res.ok, res.error
    child_pid = int(pid_file.read_text(encoding="utf-8"))
    deadline = time.monotonic() + 2.0
    while _pid_alive(child_pid) and time.monotonic() < deadline:
        time.sleep(0.05)
    assert not _pid_alive(child_pid), f"grandchild PID {child_pid} survived run_shell"


def test_parallel_shell_classifier_blocks_new_mutating_flags() -> None:
    blocked = [
        ["ruff", "check", "--add-noqa", "src"],
        ["pytest", "-o", "addopts=-x"],
        ["eslint", "-o", "report.json", "app.js"],
        ["eslint", "-oreport.json", "app.js"],
        ["go", "test", "-o=testbin", "./..."],
        ["go", "test", "-coverprofile", "c.out", "./..."],
        ["go", "test", "-coverprofile=c.out", "./..."],
        ["clang-tidy", "-fix", "a.cpp"],
        ["clang-tidy", "-fix-errors", "a.cpp"],
        ["clang-tidy", "-export-fixes=f.yaml", "a.cpp"],
        ["eslint", "-exec", "a.js"],
    ]
    for cmd in blocked:
        assert not is_parallel_shell_command(cmd), f"expected blocked: {cmd!r}"

    allowed = [
        ["pytest", "-q"],
        ["ruff", "check", "src"],
        ["go", "test", "-v", "./..."],
        ["git", "diff", "--check"],
    ]
    for cmd in allowed:
        assert is_parallel_shell_command(cmd), f"expected allowed: {cmd!r}"


def test_is_ruff_command_unwraps_runner_prefixes() -> None:
    for cmd in (
        ["ruff", "check"],
        ["/usr/local/bin/ruff.exe", "check"],
        ["env", "ruff", "check"],
        ["env", "FOO=1", "-u", "BAR", "ruff", "check"],
        ["uv", "run", "ruff", "check"],
        ["uv", "run", "--no-sync", "--python", "3.12", "ruff", "check"],
        ["poetry", "run", "ruff", "check"],
        ["python3", "-m", "ruff", "check"],
        ["/opt/venv/bin/python3.12", "-I", "-m", "ruff", "check"],
        ["env", "FOO=1", "uv", "run", "python3", "-m", "ruff", "check"],
    ):
        assert _is_ruff_command(cmd), f"expected ruff command: {cmd!r}"

    for cmd in (
        [],
        ["env"],
        ["mypy", "src"],
        ["python3", "-m", "mypy", "src"],
        ["python3", "script.py"],
        ["uv", "run", "pytest"],
    ):
        assert not _is_ruff_command(cmd), f"expected non-ruff command: {cmd!r}"


def test_code_index_strict_int_validation_and_line_breaks(tmp_path: Path) -> None:
    mod = tmp_path / "mod.py"
    mod.write_text(
        'DOC = """line1\x0cstill\u2028also"""\n\ndef target():\n    return 1\n',
        encoding="utf-8",
    )
    symbols = code_index.search_symbols(tmp_path, "target")
    assert len(symbols) == 1
    assert symbols[0].line == 3
    assert symbols[0].preview == "def target():"

    for bad in (True, False, 1.5, 0, -1):
        with pytest.raises(ValueError):
            code_index.read_symbol(tmp_path, "mod.py", bad)  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            code_index.read_symbol(tmp_path, "mod.py", 1, context_lines=bad)  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            code_index.query_lsp(tmp_path, method="hover", path="mod.py", line=bad)  # type: ignore[arg-type]
        with pytest.raises(ValueError):
            code_index.query_lsp(tmp_path, method="hover", path="mod.py", column=bad)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        code_index.read_symbol(tmp_path, "mod.py", 1, context_lines=201)


def test_schema_constraints_tightened() -> None:
    delegate = _schema("delegate")
    assert delegate["parameters"]["properties"]["child_task_id"]["pattern"] == r"^\S+\Z"
    assert validate_tool_call(
        delegate,
        {"name": "delegate", "arguments": {"child_task_id": "bad\n", "spec": {"task": "t"}}},
    )

    repo_query = _schema("repo_query")
    for ws in ("", "   ", "\t\n"):
        assert validate_tool_call(
            repo_query, {"name": "repo_query", "arguments": {"action": "search", "query": ws}}
        )

    run_shell = _schema("run_shell")
    assert validate_tool_call(run_shell, {"name": "run_shell", "arguments": {"cmd": [""]}})
    assert validate_tool_call(run_shell, {"name": "run_shell", "arguments": {"cmd": ["echo", ""]}})

    edit_file = _schema("edit_file")
    assert validate_tool_call(
        edit_file,
        {"name": "edit_file", "arguments": {"path": "a.py", "old_string": "", "new_string": "x"}},
    )

    read_batch = _schema("read_batch")
    assert (
        validate_tool_call(
            read_batch, {"name": "read_batch", "arguments": {"paths": [f"f{i}" for i in range(16)]}}
        )
        == []
    )
    assert validate_tool_call(
        read_batch, {"name": "read_batch", "arguments": {"paths": [f"f{i}" for i in range(17)]}}
    )


def test_is_ruff_command_rejects_python_double_dash_and_compact_c() -> None:
    from cambium.lint_diag import _is_ruff_command

    assert _is_ruff_command(["python", "--", "-m", "ruff"]) is False
    assert _is_ruff_command(["python", "-cimport sys", "-m", "ruff"]) is False
    assert _is_ruff_command(["python", "-m", "ruff", "check", "a.py"]) is True
    assert _is_ruff_command(["python", "-mruff", "check", "a.py"]) is True
