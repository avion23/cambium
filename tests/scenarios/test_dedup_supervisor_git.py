"""Shared checkpoint, Git, and generation-boundary regression contracts."""

from __future__ import annotations

import asyncio
import os
import shlex
import signal
import subprocess
import sys
from dataclasses import asdict, replace
from pathlib import Path
from typing import Any, cast

import pytest

from cambium import checkpoints as cp
from cambium import supervisor_generation as generation
from cambium import supervisor_worktree as worktree
from cambium.merge import GitError, run_git
from cambium.supervisor import _Runtime
from cambium.supervisor_wire import invalid_context_checkpoint_fields
from cambium.worker_config import AgentConfig

_REF = f"task/epoch-001-{'a' * 16}-{'b' * 16}.json"


@pytest.fixture
def checkpoint(tmp_path):
    config = AgentConfig(
        task_id="task",
        generation=1,
        task="test",
        worktree=tmp_path,
        base_commit=None,
        fanout_config=None,
        max_turns=10,
        max_tokens=0,
        shell_permission=False,
        network_permission=False,
        heartbeat_interval_s=1,
        max_wall_s=60,
        checkpoint_root=tmp_path / ".cambium" / "checkpoints",
    )
    saved = cp.write_epoch_checkpoint(
        config,
        turn=1,
        epoch=1,
        messages=[{"role": "system", "content": "test"}],
        provider="test",
        model="test",
        tools_sha256="0" * 64,
    )
    assert saved is not None
    return config, saved


@pytest.mark.parametrize("content", ['{"a":1,"a":2}', '{"a":NaN}', '{"a":Infinity}', '"\udcff"'])
def test_checkpoint_readers_reject_non_strict_json(tmp_path, content):
    path = cp.epoch_checkpoint_path(tmp_path, "task", _REF)
    path.parent.mkdir(parents=True)
    path.write_bytes(content.encode("utf-8", errors="surrogateescape"))
    with pytest.raises(cp.ContextForkError, match="^checkpoint unreadable:"):
        cp.read_checkpoint_json(path.parent.parent, _REF)
    with pytest.raises(ValueError, match="^checkpoint unreadable$"):
        cp.load_epoch_checkpoint_data(tmp_path, "task", _REF)


def test_checkpoint_readers_enforce_paths_size_and_object(tmp_path):
    root = tmp_path / ".cambium" / "checkpoints"
    path = cp.epoch_checkpoint_path(tmp_path, "task", _REF)
    path.parent.mkdir(parents=True)
    with pytest.raises(ValueError, match="^checkpoint_ref task mismatch$"):
        cp.epoch_checkpoint_path(tmp_path, "other", _REF)
    with pytest.raises(ValueError, match="^invalid checkpoint_ref path$"):
        cp.epoch_checkpoint_path(tmp_path, "task", "../escape.json")
    with pytest.raises(cp.ContextForkError, match="escapes"):
        cp.read_checkpoint_json(root, "../escape.json")
    for link in (path, path.parent):
        if link == path.parent:
            path.parent.rmdir()
        link.symlink_to(tmp_path / "missing")
        with pytest.raises(ValueError, match="^checkpoint path is a symlink$"):
            cp.load_epoch_checkpoint_data(tmp_path, "task", _REF)
        link.unlink()
    path.parent.mkdir()
    with path.open("wb") as stream:
        stream.truncate(cp.MAX_LINE_BYTES * 4 + 1)
    with pytest.raises(cp.ContextForkError, match="^checkpoint exceeds the size cap$"):
        cp.read_checkpoint_json(root, _REF)
    with pytest.raises(ValueError, match="^checkpoint unreadable$"):
        cp.load_epoch_checkpoint_data(tmp_path, "task", _REF)
    path.write_text("[]")
    with pytest.raises(ValueError, match="^checkpoint is not an object$"):
        cp.load_epoch_checkpoint_data(tmp_path, "task", _REF)


def test_checkpoint_identity_legacy_and_cache_rejections(tmp_path, checkpoint):
    config, saved = checkpoint
    assert cp.load_epoch_checkpoint(config, saved.checkpoint_ref, expect_task_id=True) == saved
    data = cp.load_epoch_checkpoint_data(tmp_path, config.task_id, saved.checkpoint_ref)
    assert cp.validate_epoch_checkpoint_data(data, saved.checkpoint_ref) == saved
    with pytest.raises(cp.ContextForkError, match="^checkpoint generation mismatch$"):
        cp.load_epoch_checkpoint(
            replace(config, generation=2), saved.checkpoint_ref, expect_task_id=True
        )
    assert (
        cp.load_epoch_checkpoint(
            replace(config, task_id="child", generation=2),
            saved.checkpoint_ref,
            expect_task_id=False,
        )
        == saved
    )
    legacy = asdict(saved)
    legacy["schema"] = 4
    del legacy["cache_key"]["cache_identity"]
    legacy["checkpoint_ref"] = f"task/epoch-001-{'a' * 16}-{cp.checkpoint_address(legacy)}.json"
    assert (
        cp.validate_epoch_checkpoint_data(legacy, legacy["checkpoint_ref"]).cache_key.cache_identity
        == ""
    )
    key = asdict(saved.cache_key)
    assert cp.invalid_cache_key_fields(key) == []
    key.update(
        z_extra=1,
        a_extra=2,
        prefix_bytes=True,
        message_count=-1,
        model="",
        tools_sha256="0" * 64 + "\n",
        redacted=0,
    )
    del key["provider"]
    key["provider_boundary"] = {}
    expected = [
        "cache_key.a_extra",
        "cache_key.z_extra",
        "cache_key.prefix_bytes",
        "cache_key.message_count",
        "cache_key.provider",
        "cache_key.model",
        "cache_key.tools_sha256",
        "cache_key.redacted",
        "cache_key.provider_boundary",
    ]
    assert cp.invalid_cache_key_fields(key) == expected
    assert (
        invalid_context_checkpoint_fields(
            {
                "type": "context_checkpoint",
                "epoch": 1,
                "turn": 1,
                "checkpoint_ref": _REF,
                "cache_key": key,
            }
        )
        == expected
    )


@pytest.mark.parametrize("schema", [4, cp.CHECKPOINT_EPOCH_SCHEMA])
@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("provider", ""),
        ("model", ""),
        ("tools_sha256", "0" * 64 + "\n"),
        ("message_count", True),
        ("redacted", 0),
    ],
)
def test_epoch_cache_validation_keeps_exact_errors(checkpoint, schema, field, value):
    _, saved = checkpoint
    data = asdict(saved)
    data["schema"] = schema
    if schema == 4:
        del data["cache_key"]["cache_identity"]
    data["cache_key"][field] = value
    ref = f"task/epoch-001-{'a' * 16}-{cp.checkpoint_address(data)}.json"
    data["checkpoint_ref"] = ref
    with pytest.raises(cp.ContextForkError, match=f"^checkpoint cache_key {field} invalid$"):
        cp.validate_epoch_checkpoint_data(data, ref)


def test_git_runner_real_environment_hooks_session_and_failures(tmp_path, monkeypatch):
    monkeypatch.setenv("CAMBIUM_TEST_UNTRUSTED", "must-not-reach-git")
    run_git(tmp_path, "init", "-b", "main")
    hooks = tmp_path / "hooks"
    hooks.mkdir()
    hook = hooks / "pre-commit"
    hook.write_text("#!/bin/sh\ntouch hook-ran\nexit 1\n")
    hook.chmod(0o700)
    run_git(tmp_path, "config", "core.hooksPath", str(hooks))
    run_git(
        tmp_path,
        "-c",
        "user.name=Test",
        "-c",
        "user.email=test@example.invalid",
        "-c",
        "commit.gpgsign=false",
        "commit",
        "--allow-empty",
        "-m",
        "test",
    )
    assert not (tmp_path / "hook-ran").exists()
    probe = (
        "import os; assert 'CAMBIUM_TEST_UNTRUSTED' not in os.environ; "
        "assert 'HOME' not in os.environ; assert os.environ['GIT_EDITOR']=='true'; "
        "assert os.environ['GIT_SEQUENCE_EDITOR']=='true'; print(os.getsid(0))"
    )
    result = run_git(
        tmp_path,
        "-c",
        f"alias.probe=!{shlex.quote(sys.executable)} -c {shlex.quote(probe)}",
        "probe",
        env={
            "GIT_EDITOR": "true",
            "GIT_SEQUENCE_EDITOR": "true",
            "CAMBIUM_TEST_UNTRUSTED": "ignored",
        },
    )
    assert int(result.stdout.strip()) != os.getsid(0)
    failed = run_git(tmp_path, "rev-parse", "--verify", "missing", check=False)
    assert failed.returncode != 0
    with pytest.raises(GitError) as caught:
        run_git(tmp_path, "rev-parse", "--verify", "missing")
    assert issubclass(GitError, RuntimeError)
    assert (caught.value.returncode, caught.value.stdout, caught.value.stderr) == (
        failed.returncode,
        failed.stdout,
        failed.stderr,
    )
    runtime = _Runtime(tmp_path, None)
    with pytest.raises(GitError):
        asyncio.run(runtime._git(tmp_path, "rev-parse", "--verify", "missing"))
    for check in (True, False):
        with pytest.raises(GitError) as caught:
            run_git(hook, "status", check=check)
        assert caught.value.returncode is None and isinstance(caught.value.__cause__, OSError)


def test_worktree_process_discovery_is_fresh_and_respects_skips(tmp_path):
    with subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"], cwd=tmp_path, start_new_session=True
    ) as proc:
        try:
            assert worktree.worktree_processes_remain(tmp_path) is True
            assert worktree.worktree_processes_remain(tmp_path, frozenset({proc.pid})) is False
            worktree.kill_worktree_process_groups(tmp_path, frozenset({proc.pid}))
            assert proc.poll() is None
            worktree.kill_worktree_process_groups(tmp_path)
            assert proc.wait(timeout=5) == -signal.SIGKILL
            assert worktree.worktree_processes_remain(tmp_path) is False
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)


def test_worktree_discovery_unavailable_is_not_empty(tmp_path, monkeypatch):
    def unavailable(_path):
        raise PermissionError("/proc unavailable")

    monkeypatch.setattr(Path, "iterdir", unavailable)
    assert worktree.worktree_processes_remain(tmp_path) is None
    worktree.kill_worktree_process_groups(tmp_path)


@pytest.mark.parametrize(
    "kind",
    [
        "context_checkpoint",
        "context_epoch_advanced",
        "compaction_failed",
        "compaction_deferred",
        "provider_boundary_degraded",
    ],
)
def test_generation_rejections_keep_notes_and_field_precedence(tmp_path, checkpoint, kind):
    _, saved = checkpoint

    async def exercise():
        observed: list[dict[str, Any]] = []
        runtime = _Runtime(tmp_path, None, observed.append)
        loop = asyncio.get_running_loop()
        state = generation.GenerationState(
            task_id="task",
            spec={},
            handle=generation.WorkerHandle("task", 1),
            worktree=tmp_path,
            generation=1,
            loop=loop,
            wall_admission_deadline=loop.time() + 60,
            wall_deadline=loop.time() + 70,
            cmd=[],
            env={},
            init_rid="init",
            init_msg={},
            proc=cast(asyncio.subprocess.Process, None),
            messages=asyncio.Queue(),
            heartbeat_timeout=30,
            run_rid="run",
        )
        msg: dict[str, Any] = {
            "type": kind,
            "task_id": "other",
            "generation": 1,
            "request_id": "run",
        }
        if kind.startswith("context_"):
            msg.update(
                epoch=1,
                turn=1,
                checkpoint_ref=saved.checkpoint_ref,
                cache_key=asdict(saved.cache_key),
            )
            if kind == "context_epoch_advanced":
                msg.update(folded_from_epoch=0, reason="test")
        elif kind.startswith("compaction_"):
            msg.update(epoch=1, reason="test")
        else:
            msg.update(error_type="test")
        handler = generation._handle_generation_protocol_message
        host = runtime._generation_host()
        await handler(host, state, {**msg, "unexpected": True})
        assert observed[-1]["payload"]["note"] == f"{kind} rejected: invalid field(s)"
        assert observed[-1]["payload"]["fields"] == ["unexpected"]
        # Advanced epochs require a positive folded_from_epoch before checking identity.
        if kind == "context_epoch_advanced":
            msg.update(epoch=2, folded_from_epoch=1)
        await handler(host, state, msg)
        payload = observed[-1]["payload"]
        assert payload["note"] == f"{kind} rejected: identity mismatch"
        assert (payload["expected_task_id"], payload["expected_generation"]) == ("task", 1)
        assert not host.task_epochs
        assert state.response_chunks == {} and state.response_durable_chunks == {}

    asyncio.run(exercise())
