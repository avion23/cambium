"""Data-driven scenarios for the public worker tool boundary."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from cambium.redact import Redactor
from cambium.store import EventStore
from cambium.tools import (
    SHELL_OUTPUT_HEAD_BYTES,
    SHELL_OUTPUT_TAIL_BYTES,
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
def test_process_output_fragments_cannot_reassemble_secrets_in_durable_deltas(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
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
    prefix = "head-diagnostic\n" + "x" * 100_000 + "\n"
    script = (
        "import json,os,sys,time\n"
        "os.write(1,sys.argv[1].encode())\n"
        "for part in json.loads(sys.argv[2]):\n"
        " os.write(1,part.encode());time.sleep(.12)\n"
        "with open(sys.argv[3]+'.tmp','w') as ready: ready.write(str(os.getpid()))\n"
        "os.replace(sys.argv[3]+'.tmp',sys.argv[3])\n"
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
                    ],
                    "timeout_s": 10,
                },
                ToolContext(tmp_path, redactor=redactor, progress=progress),
            )
        )
        try:
            result = await asyncio.wait_for(task, 5)
            assert result.ok
            assert "tail-diagnostic" in result.output
            assert shaped in result.output and registered in result.output
            assert result.safe_output is not None
            assert shaped not in result.safe_output and registered not in result.safe_output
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
        assert shaped not in json.dumps(messages) and registered not in json.dumps(messages)
        spills = list((tmp_path / ".cambium/spill").glob("*.txt"))
        assert len(spills) == 1
        expected = redactor.redact_escaped(prefix + "".join(parts)).encode()
        assert spills[0].read_bytes() == expected
        assert result.output_bytes == len(expected)
        assert result.output_sha256 == hashlib.sha256(expected).hexdigest()

    asyncio.run(exercise())


def test_shell_safe_persistence_projection_precedes_head_tail_slicing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("CAMBIUM_SESSION_ID", str(tmp_path))
    marker = "SYNTHETIC-LONG-REGISTERED-93827" + "Q" * 20_000
    redactor = Redactor(secret_values=[marker])
    result = _run(
        "run_shell",
        {"cmd": [sys.executable, "-c", "import sys;sys.stdout.write(sys.argv[1])", marker]},
        ToolContext(tmp_path, redactor=redactor),
    )

    prefix = marker[:SHELL_OUTPUT_HEAD_BYTES]
    suffix = marker[-SHELL_OUTPUT_TAIL_BYTES:]
    assert result.ok
    assert prefix in result.output and suffix in result.output
    # Redacting the already-sliced LLM projection cannot recognize the source token.
    persisted_raw_projection = redactor.redact_escaped(result.output)
    assert prefix in persisted_raw_projection and suffix in persisted_raw_projection
    assert result.safe_output == "***"
    assert result.output_ref is not None
    assert b"Q" not in (tmp_path / result.output_ref).read_bytes()


def test_timed_out_shell_keeps_raw_and_safe_projections_separate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("CAMBIUM_SESSION_ID", str(tmp_path))
    marker = "SYNTHETIC-TIMEOUT-REGISTERED-93827" + "R" * 20_000
    redactor = Redactor(secret_values=[marker])
    script = "import sys,time;sys.stdout.write(sys.argv[1]);sys.stdout.flush();time.sleep(10)"

    result = _run(
        "run_shell",
        {"cmd": [sys.executable, "-c", script, marker], "timeout_s": 1},
        ToolContext(tmp_path, redactor=redactor),
    )

    assert not result.ok and "timed out" in (result.error or "")
    assert marker[:SHELL_OUTPUT_HEAD_BYTES] in result.output
    assert marker[-SHELL_OUTPUT_TAIL_BYTES:] in result.output
    assert result.safe_output == "***"
    assert result.output_ref is not None
    assert marker.encode() not in (tmp_path / result.output_ref).read_bytes()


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


def test_git_model_projection_is_raw_while_spill_is_redacted(
    tmp_path: Path, inspection_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    marker = "SYNTHETIC-GIT-OUTPUT-93827"
    monkeypatch.setenv("CAMBIUM_SESSION_ID", str(tmp_path))
    redactor = Redactor(secret_values=[marker])
    (inspection_repo / "a").write_text("x" * 80_000 + marker + "\n", encoding="utf-8")

    result = _run(
        "git_op",
        {"op": "diff", "args": "-- a"},
        ToolContext(inspection_repo, redactor=redactor),
    )

    assert marker in result.output
    assert result.safe_output is not None and marker not in result.safe_output
    assert result.output_ref is not None
    spill = tmp_path / result.output_ref
    assert marker.encode() not in spill.read_bytes()


def test_inspect_state_keeps_raw_model_view_and_separate_safe_projection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    marker = "SYNTHETIC-STATE-93827"
    session = tmp_path / "session"
    store = EventStore(session / ".cambium/events.db")
    store.append({"kind": "task_assigned", "task_id": "root", "payload": {"task": marker}})
    store.close()
    monkeypatch.setenv("CAMBIUM_SESSION_ID", str(session))

    result = _run(
        "inspect_state",
        {"task_id": "root"},
        ToolContext(tmp_path, redactor=Redactor(secret_values=[marker])),
    )

    assert result.ok
    assert marker in result.output
    assert result.safe_output is not None and marker not in result.safe_output
    for frame in (result.output, result.safe_output):
        lines = frame.rstrip("\n").splitlines()
        digest = re.search(r'frame_sha256="([0-9a-f]{64})"', lines[0])
        assert digest is not None
        assert digest.group(1) == hashlib.sha256("\n".join(lines[1:-1]).encode()).hexdigest()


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
