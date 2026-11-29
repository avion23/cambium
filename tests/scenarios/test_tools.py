"""Data-driven scenarios for the public worker tool boundary."""

from __future__ import annotations

import asyncio
import json
import shlex
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from cambium.schemas import validate_tool_call
from cambium.tools import (
    ToolContext,
    ToolPermissionPolicy,
    run_tool,
)


def _run(name: str, args: dict, ctx: ToolContext):
    return asyncio.run(run_tool(name, args, ctx))


def _git(repo: Path, *args: str, input: str | None = None) -> str:
    return subprocess.run(
        ["git", "-C", str(repo), *args], input=input, text=True, capture_output=True, check=True
    ).stdout.strip()


@pytest.fixture(scope="module")
def _inspection_seed(tmp_path_factory: pytest.TempPathFactory) -> Path:
    repo = tmp_path_factory.mktemp("inspection-seed")
    _git(repo, "init", "-q")
    for name in ("a", "--output", "--ext"):
        (repo / name).write_text("old\n")
    _git(repo, "add", "--", "a", "--output", "--ext")
    _git(
        repo,
        "-c",
        "user.name=agent-local",
        "-c",
        "user.email=agent-local@example.invalid",
        "commit",
        "-qm",
        "initial",
    )
    for name in ("a", "--output", "--ext"):
        (repo / name).write_text("new\n")
    (repo / "b").write_text("different\n")
    return repo


@pytest.fixture
def inspection_repo(tmp_path: Path, _inspection_seed: Path) -> Path:
    # Copy the complete standalone repository, never a shared worktree or index.
    return Path(shutil.copytree(_inspection_seed, tmp_path / "repo"))


@pytest.mark.slow
@pytest.mark.parametrize("op, prefix", [("diff", ""), ("diff", "--no-index a b"), ("log", "-p")])
@pytest.mark.parametrize("flag", ["--output", "--out"])
@pytest.mark.parametrize("separator", ["=", " "])
def test_git_inspection_cannot_redirect_output_outside_worktree(
    tmp_path: Path, inspection_repo: Path, op: str, prefix: str, flag: str, separator: str
) -> None:
    outside = tmp_path / "outside"
    outside.mkdir()
    target = outside / "must-not-exist"
    result = _run(
        "git_op",
        {"op": op, "args": f"{prefix} {flag}{separator}{shlex.quote(str(target))}"},
        ToolContext(inspection_repo, policy=ToolPermissionPolicy(shell=False)),
    )
    assert not result.ok
    assert not target.exists()


@pytest.mark.slow
@pytest.mark.parametrize(
    "config, op, arguments",
    [
        ("diff.external", "diff", ""),
        ("diff.external", "diff", "--ext-diff"),
        ("diff.external", "diff", "--no-index --ext a b"),
        ("diff.external", "diff", "--no-index --ext-di a b"),
        ("diff.synthetic.textconv", "diff", ""),
        ("diff.synthetic.textconv", "diff", "--textconv"),
        ("diff.synthetic.textconv", "diff", "--no-index --textc a b"),
        ("diff.synthetic.textconv", "log", "-p"),
        ("diff.synthetic.textconv", "log", "-p --textconv"),
        ("core.fsmonitor", "status", "--short"),
    ],
)
def test_git_inspection_does_not_execute_configured_callbacks(
    tmp_path: Path, inspection_repo: Path, config: str, op: str, arguments: str
) -> None:
    marker = tmp_path / "callback-called"
    helper = tmp_path / "callback"
    helper.write_text(
        f"#!/bin/sh\necho called >> {shlex.quote(str(marker))}\necho synthetic-output\n"
    )
    helper.chmod(0o700)
    _git(inspection_repo, "config", config, str(helper))
    (inspection_repo / ".gitattributes").write_text("* diff=synthetic\n")
    result = _run(
        "git_op",
        {"op": op, "args": arguments},
        ToolContext(inspection_repo, policy=ToolPermissionPolicy(shell=False)),
    )
    if not arguments or arguments in {"-p", "--short"}:
        assert result.ok, result.error
    else:
        assert not result.ok
    assert not marker.exists()


@pytest.mark.slow
def test_git_inspection_disables_configured_signature_verification(
    tmp_path: Path, inspection_repo: Path
) -> None:
    marker = tmp_path / "gpg-called"
    helper = tmp_path / "gpg"
    helper.write_text(f"#!/bin/sh\necho called >> {shlex.quote(str(marker))}\n")
    helper.chmod(0o700)
    _git(inspection_repo, "config", "gpg.program", str(helper))
    _git(inspection_repo, "config", "log.showSignature", "true")
    tree = _git(inspection_repo, "rev-parse", "HEAD^{tree}")
    commit = (
        f"tree {tree}\nauthor agent-local <agent-local@example.invalid> 1 +0000\n"
        "committer agent-local <agent-local@example.invalid> 1 +0000\n"
        "gpgsig -----BEGIN PGP SIGNATURE-----\n \n U1lOVEhFVElDT05MWQ==\n"
        " -----END PGP SIGNATURE-----\n\nsynthetic signature\n"
    )
    oid = _git(inspection_repo, "hash-object", "-t", "commit", "-w", "--stdin", input=commit)
    for flag in ("", "--show-signature"):
        result = _run(
            "git_op",
            {"op": "log", "args": f"{flag} {oid}"},
            ToolContext(inspection_repo, policy=ToolPermissionPolicy(shell=False)),
        )
        assert result.ok is (not flag)
        assert not marker.exists()


def test_tool_boundary_validates_executed_arguments_not_nested_envelope(tmp_path: Path) -> None:
    result = _run(
        "write_file",
        {
            "path": "unexpected.txt",
            "content": "must not be written",
            "arguments": {"path": "validated.txt", "content": "validated"},
        },
        ToolContext(tmp_path),
    )
    assert not result.ok
    assert "unknown argument 'arguments'" in result.error
    assert not (tmp_path / "unexpected.txt").exists()


@pytest.mark.parametrize(
    ("tool", "path", "arguments"),
    [
        ("write_file", "ABSOLUTE", {"content": "outside"}),
        ("edit_file", "../outside.txt", {"old_string": "one", "new_string": "two"}),
        ("write_file", ".git/config", {"content": "unsafe"}),
        ("write_file", "escape/outside.txt", {"content": "unsafe"}),
    ],
)
def test_mutating_tools_stay_inside_normal_worktree_files(
    tmp_path: Path,
    tool: str,
    path: str,
    arguments: dict[str, str],
) -> None:
    outside = tmp_path.parent / "outside.txt"
    outside.write_text("one\n", encoding="utf-8")
    (tmp_path / ".git").mkdir()
    (tmp_path / "escape").symlink_to(tmp_path.parent, target_is_directory=True)
    requested = str(outside) if path == "ABSOLUTE" else path

    result = _run(tool, {"path": requested, **arguments}, ToolContext(tmp_path))

    assert not result.ok
    assert "mutation path must stay inside the assigned worktree" in (result.error or "")
    assert outside.read_text(encoding="utf-8") == "one\n"
    assert not (tmp_path / ".git/config").exists()


@pytest.mark.parametrize("bad_number", [float("nan"), float("inf"), float("-inf")])
def test_schema_numeric_validation_rejects_non_finite_floats(bad_number: float) -> None:
    schema = {
        "name": "sample",
        "parameters": {
            "type": "object",
            "properties": {
                "limit": {"type": "number", "minimum": 0, "maximum": 10},
            },
            "required": ["limit"],
            "additionalProperties": False,
        },
    }
    assert validate_tool_call(schema, {"name": "sample", "arguments": {"limit": bad_number}}) == [
        "validation failed: 'limit' must be finite"
    ]


def test_repo_query_and_lsp_one_shot_boundary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "mod.py").write_text("def greet(name: str) -> str:\n    return name\n")
    ctx = ToolContext(tmp_path)
    symbols = _run("repo_query", {"action": "symbols", "query": "greet"}, ctx)
    assert symbols.ok and '"name": "greet"' in symbols.output

    lsp_stub = (
        "import json, sys\n"
        "def recv():\n"
        "    hdr = b''\n"
        "    while b'\\r\\n\\r\\n' not in hdr:\n"
        "        hdr += sys.stdin.buffer.read(1)\n"
        "    n = int(hdr.decode().split(':')[1].strip())\n"
        "    return json.loads(sys.stdin.buffer.read(n))\n"
        "def send(obj):\n"
        "    b = json.dumps(obj).encode()\n"
        "    sys.stdout.buffer.write(f'Content-Length: {len(b)}\\r\\n\\r\\n'.encode() + b)\n"
        "    sys.stdout.buffer.flush()\n"
        "while True:\n"
        "    m = recv()\n"
        "    if m.get('id') == 1:\n"
        "        send({'jsonrpc': '2.0', 'id': 1, 'result': {'capabilities': {}}})\n"
        "    elif m.get('id') == 2:\n"
        "        send({'jsonrpc': '2.0', 'id': 2, 'result': {'contents': 'greet(name: str)'}})\n"
        "    elif m.get('id') == 3:\n"
        "        send({'jsonrpc': '2.0', 'id': 3, 'result': None})\n"
        "        break\n"
    )
    monkeypatch.setenv("CAMBIUM_LSP_COMMAND", json.dumps([sys.executable, "-c", lsp_stub]))
    lsp_res = _run("repo_query", {"action": "lsp", "path": "mod.py", "method": "hover"}, ctx)
    assert lsp_res.ok
    assert json.loads(lsp_res.output)["result"] == {"contents": "greet(name: str)"}
