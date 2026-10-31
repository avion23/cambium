"""Data-driven scenarios for the public worker tool boundary."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import shlex
import shutil
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from cambium.lint_diag import LintDiag
from cambium.redact import Redactor
from cambium.tools import (
    MAX_OUTPUT_BYTES,
    ToolContext,
    ToolPermissionPolicy,
    run_tool,
)


def _run(name: str, args: dict, ctx: ToolContext):
    return asyncio.run(run_tool(name, args, ctx))


async def _persist_tool_deltas(
    tmp_path: Path, messages: list[dict], redactor: Redactor
) -> list[dict]:
    from cambium.store import EventStore, read_events_file
    from cambium.supervisor import _Runtime

    store = EventStore(tmp_path / "events.db", redactor=redactor)
    # Exercise only the existing message/persistence boundary, without starting
    # a session or loading any provider configuration or credentials.
    runtime = _Runtime.__new__(_Runtime)
    runtime._redactor = redactor
    runtime._store = store
    runtime._event_append_lock = asyncio.Lock()
    runtime._on_event = None
    state = SimpleNamespace(task_id="synthetic", generation=1, turn=0)
    try:
        for message in messages:
            await runtime._handle_tool_or_pong_message(state, message)
    finally:
        store.close()
    return read_events_file(tmp_path / "events.db")


@pytest.mark.slow
@pytest.mark.parametrize("completion", ["success", "timeout", "cancel"])
@pytest.mark.parametrize("padding", [0, 100_000])
def test_process_output_fragments_cannot_reassemble_secrets_in_durable_deltas(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, completion: str, padding: int
) -> None:
    from cambium.worker import _tool_progress_callback

    monkeypatch.setenv("CAMBIUM_SESSION_ID", str(tmp_path))
    shaped = "sk-" + "SYNTHETICONLY" * 3
    registered = "SYNTHETIC-REGISTERED-ONLY-93827"
    redactor = Redactor(secret_values=[registered])
    parts = [
        shaped[:8],
        shaped[8:] + "\n",
        registered[:10],
        registered[10:] + "\ntail-diagnostic\n",
    ]
    ready = tmp_path / "ready"
    prefix = "head-diagnostic\n" + "x" * padding + "\n"
    script = (
        "import json,os,sys,time\n"
        "os.write(1,sys.argv[1].encode())\n"
        "for part in json.loads(sys.argv[2]):\n"
        " os.write(1,part.encode());time.sleep(.12)\n"
        "with open(sys.argv[3]+'.tmp','w') as ready: ready.write(str(os.getpid()))\n"
        "os.replace(sys.argv[3]+'.tmp',sys.argv[3])\n"
        "if sys.argv[4]!='success': time.sleep(60)\n"
    )
    messages = []
    writer = SimpleNamespace(write=lambda data: messages.append(json.loads(data)))
    progress = _tool_progress_callback(
        writer, SimpleNamespace(task_id="synthetic", generation=1), "run_shell", 1
    )

    async def exercise() -> None:
        task = asyncio.create_task(
            run_tool(
                "run_shell",
                {
                    "cmd": [
                        sys.executable,
                        "-u",
                        "-c",
                        script,
                        prefix,
                        json.dumps(parts),
                        str(ready),
                        completion,
                    ],
                    "timeout_s": 1 if completion == "timeout" else 10,
                },
                ToolContext(tmp_path, redactor=redactor, progress=progress),
            )
        )
        result = None
        try:
            if completion == "cancel":
                async with asyncio.timeout(5):
                    while not ready.exists():
                        await asyncio.sleep(0.01)
                assert not messages  # Process text is withheld until capture completes.
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(task, 5)
            else:
                result = await asyncio.wait_for(task, 5)
                assert result.ok is (completion == "success")
                assert "tail-diagnostic" in result.output
                assert shaped not in result.output and registered not in result.output
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        await progress.flush()
        with pytest.raises(ProcessLookupError):
            os.kill(int(ready.read_text()), 0)
        events = await _persist_tool_deltas(tmp_path, messages, redactor)
        joined = "".join(event["payload"]["delta"] for event in events)
        assert shaped not in joined and registered not in joined
        assert "tail-diagnostic" in joined
        assert len(events) == 1 and len(joined.encode()) <= 2048
        if padding:
            spills = list((tmp_path / ".cambium/spill").glob("*.txt"))
            assert len(spills) == 1
            expected = redactor.redact_escaped(prefix + "".join(parts)).encode()
            assert spills[0].read_bytes() == expected
            if result is not None:
                assert result.output_bytes == len(expected)
                assert result.output_sha256 == hashlib.sha256(expected).hexdigest()

    asyncio.run(exercise())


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
def test_git_output_uses_complete_redaction_before_bounded_progress_and_spill(
    tmp_path: Path, inspection_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("CAMBIUM_SESSION_ID", str(tmp_path))
    shaped = "sk-" + "SYNTHETICONLY" * 3
    registered = "SYNTHETIC-REGISTERED-ONLY-93827"
    (inspection_repo / "a").write_text(
        "x" * (MAX_OUTPUT_BYTES - 8) + "\n" + shaped + "\n" + registered + "\ntail-diagnostic\n"
    )
    deltas = []
    result = _run(
        "git_op",
        {"op": "diff", "args": "-- a"},
        ToolContext(
            inspection_repo,
            redactor=Redactor(secret_values=[registered]),
            progress=lambda stream, text: deltas.append(text),
        ),
    )
    assert result.ok and result.output_ref is not None
    persisted = (tmp_path / result.output_ref).read_bytes()
    assert result.output_sha256 == hashlib.sha256(persisted).hexdigest()
    assert result.output_bytes == len(persisted)
    assert len(deltas) == 1 and len(deltas[0].encode()) <= 2048
    assert "tail-diagnostic" in deltas[0]
    for marker in (shaped, registered):
        assert marker not in "".join(deltas)
        assert marker not in result.output
        assert marker.encode() not in persisted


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


@pytest.mark.slow
def test_run_shell_timeout_kills_background_grandchild(tmp_path: Path) -> None:
    pid_file = tmp_path / "grandchild.pid"
    script = (
        "import os, sys, time\n"
        "pid = os.fork()\n"
        "if pid == 0:\n"
        "    pid = os.fork()\n"
        "    if pid == 0:\n"
        "        open(sys.argv[1], 'w').write(str(os.getpid()))\n"
        "        time.sleep(60)\n"
        "    os._exit(0)\n"
        "os.waitpid(pid, 0)\n"
        "time.sleep(60)\n"
    )

    result = _run(
        "run_shell",
        {"cmd": [sys.executable, "-c", script, str(pid_file)], "timeout_s": 1},
        ToolContext(tmp_path),
    )

    assert not result.ok
    assert "timed out" in (result.error or "")
    grandchild_pid = int(pid_file.read_text())
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        try:
            os.kill(grandchild_pid, 0)
        except ProcessLookupError:
            break
        time.sleep(0.05)
    else:
        pytest.fail(f"grandchild {grandchild_pid} survived the process-group kill")


@pytest.mark.slow
def test_tool_subprocess_boundaries_do_not_leak_provider_credentials(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("CAMBIUM_PROVIDER_OPENAI_API_KEY", "provider-secret")
    shell = _run(
        "run_shell",
        {
            "cmd": [
                sys.executable,
                "-c",
                "import os; print(os.environ.get('CAMBIUM_PROVIDER_OPENAI_API_KEY', 'clean'))",
            ]
        },
        ToolContext(tmp_path),
    )
    lint_script = (
        "import json, os, sys\n"
        "secret = os.environ.get('CAMBIUM_PROVIDER_OPENAI_API_KEY', 'clean')\n"
        "print(json.dumps([{'code': 'E001', 'message': secret, "
        "'filename': sys.argv[1], 'location': {'row': 1, 'column': 1}}]))\n"
    )
    lint = _run(
        "write_file",
        {"path": "new.py", "content": "ok\n"},
        ToolContext(tmp_path, lint=LintDiag(lint_cmd=[sys.executable, "-c", lint_script])),
    )

    assert shell.ok and shell.output == "clean\n"
    assert lint.ok
    assert "provider-secret" not in lint.output
    assert "clean" in lint.output
