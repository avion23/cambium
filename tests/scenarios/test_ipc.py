"""Real worker processes cannot write across generation fences."""

from __future__ import annotations

import asyncio
import json
import os
import signal
import subprocess
import sys
import threading
from pathlib import Path
from typing import Any, cast

import pytest

from cambium.fencing import read_generation, write_generation
from cambium.ipc import (
    MAX_LINE_BYTES,
    read_message,
)

MARKER = "// cambium-ipc"
DIFF_CAP_BYTES = 64 * 1024
# Worker tasks wait for the heartbeat loop to observe the stop flag before
# emitting the result envelope. The default 1s interval makes every happy-path
# run cost ~1s of pure drain time; a short interval keeps the repeated
# stress-loop signal of the 20x regression test while making the drain
# negligible.
TEST_HEARTBEAT_INTERVAL_S = 0.02
FAKE_WORKER = Path(__file__).resolve().parents[2] / "scripts" / "fake_worker.py"


def _make_scratch(repo: Path) -> str:
    subprocess.run(["git", "init", "-b", "main", str(repo)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "ipc-test"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "ipc@test"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "gc.auto", "0"], check=True)
    (repo / "hello.txt").write_text("hello from the ipc test\n")
    subprocess.run(["git", "-C", str(repo), "add", "hello.txt"], check=True)
    subprocess.run(
        ["git", "-C", str(repo), "commit", "-m", "initial"], check=True, capture_output=True
    )
    return subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"], check=True, capture_output=True, text=True
    ).stdout.strip()


def _run_task_msg(session_dir: Path, *, run_rid: str, **overrides: object) -> dict:
    msg: dict = {
        "type": "run_task",
        "request_id": run_rid,
        "task_id": "ipc-001",
        "scratch_repo": str(session_dir / "scratch"),
        "worktree_path": str(session_dir / "wt"),
        "branch": "wt-ipc-001",
        "target_file": "hello.txt",
        "marker": MARKER,
        "write_marker": True,
    }
    msg.update(overrides)
    return msg


class WorkerSupervisor:
    """Scripted supervisor side: drives one fake-worker subprocess."""

    def __init__(self, env: dict[str, str] | None = None) -> None:
        self.proc: asyncio.subprocess.Process | None = None
        self.stderr_lines: list[str] = []
        self._stderr_task: asyncio.Task | None = None
        self._env = env
        self._generation = 1

    @property
    def process(self) -> asyncio.subprocess.Process:
        return cast(asyncio.subprocess.Process, self.proc)

    @property
    def stdin(self) -> asyncio.StreamWriter:
        return cast(asyncio.StreamWriter, self.process.stdin)

    @property
    def stdout(self) -> asyncio.StreamReader:
        return cast(asyncio.StreamReader, self.process.stdout)

    @property
    def stderr(self) -> asyncio.StreamReader:
        return cast(asyncio.StreamReader, self.process.stderr)

    async def start(self) -> None:
        self.proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-u",
            str(FAKE_WORKER),
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env={**os.environ, "PYTHONUNBUFFERED": "1", **(self._env or {})},
            start_new_session=True,
        )
        self._stderr_task = asyncio.create_task(self._drain_stderr())

    async def _drain_stderr(self) -> None:
        assert self.proc is not None
        while True:
            raw = await self.stderr.readline()
            if not raw:
                break
            self.stderr_lines.append(raw.decode("utf-8", "replace").rstrip())

    async def send(self, msg: dict) -> None:
        assert self.proc is not None
        if msg.get("type") == "init":
            self._generation = int(msg.get("generation", 1))
            msg = {
                **msg,
                "heartbeat": msg.get("heartbeat") or {"interval_s": TEST_HEARTBEAT_INTERVAL_S},
            }
        if msg.get("type") == "run_task":
            scratch = Path(msg["scratch_repo"]).resolve()
            worktree = Path(msg["worktree_path"]).resolve()
            if not worktree.exists():
                subprocess.run(
                    [
                        "git",
                        "-C",
                        str(scratch),
                        "worktree",
                        "add",
                        "-b",
                        msg["branch"],
                        str(worktree),
                        "main",
                    ],
                    check=True,
                    capture_output=True,
                )
            if read_generation(worktree) < self._generation:
                write_generation(worktree, self._generation)
        self.stdin.write((json.dumps(msg) + "\n").encode("utf-8"))
        await self.stdin.drain()

    async def recv(self, timeout: float = 30.0) -> dict[str, Any]:
        assert self.proc is not None
        message = await asyncio.wait_for(read_message(self.stdout, limit=MAX_LINE_BYTES), timeout)
        return cast(dict[str, Any], message)

    async def recv_result(self, timeout: float = 30.0) -> tuple[dict, list[dict]]:
        """Read until result_envelope; assert intervening messages are heartbeats."""
        assert self.proc is not None
        deadline = asyncio.get_running_loop().time() + timeout
        heartbeats: list[dict] = []
        while True:
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                raise AssertionError("timed out waiting for result_envelope")
            msg = await asyncio.wait_for(read_message(self.stdout, limit=MAX_LINE_BYTES), remaining)
            if msg is None:
                raise AssertionError(
                    f"EOF while waiting for result_envelope; stderr={self.stderr_lines!r}"
                )
            mtype = msg["type"]
            if mtype == "result_envelope":
                return msg, heartbeats
            if mtype != "heartbeat":
                raise AssertionError(
                    f"unexpected {mtype!r} while waiting for result_envelope; "
                    f"stderr={self.stderr_lines!r}"
                )
            heartbeats.append(msg)

    async def stop(self) -> None:
        if self.proc is not None:
            if self.proc.returncode is None:
                try:
                    os.killpg(self.proc.pid, signal.SIGKILL)
                except (ProcessLookupError, PermissionError):
                    pass
                await self.proc.wait()
            if self._stderr_task is not None:
                try:
                    await asyncio.wait_for(self._stderr_task, 5.0)
                except (TimeoutError, asyncio.CancelledError):
                    pass


# ── framing ────────────────────────────────────────────────────────────────


@pytest.mark.slow
def test_real_worker_rejects_generation_change_before_state_and_git_writes(tmp_path) -> None:
    session_dir = tmp_path / "session"
    _make_scratch(session_dir / "scratch")
    worktree = session_dir / "wt"

    async def scenario() -> None:
        w = WorkerSupervisor()
        await w.start()
        try:
            await w.send(
                {
                    "type": "init",
                    "request_id": "init-fence-1",
                    "task_id": "ipc-fence",
                    "generation": 2,
                }
            )
            assert (await w.recv())["type"] == "ready"
            await w.send(
                _run_task_msg(
                    session_dir,
                    run_rid="run-fence-1",
                    work_delay_s=0.3,
                    task_id="ipc-fence",
                    generation=2,
                )
            )
            assert (await w.recv())["type"] == "heartbeat"
            write_generation(worktree, 3)
            result, _ = await w.recv_result()
            assert result["status"] == "failed"
            assert result["failure_reason"]
            assert "// cambium-ipc" not in (worktree / "hello.txt").read_text()
            assert await w.process.wait() == 0  # failed verdict delivered cleanly
        finally:
            await w.stop()

    asyncio.run(scenario())


@pytest.mark.slow
def test_stale_worker_never_mutates_newer_generations_staged_work(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session_dir = tmp_path / "session"
    scratch = session_dir / "scratch"
    base = _make_scratch(scratch)
    worktree = session_dir / "wt"
    subprocess.run(
        [
            "git",
            "-C",
            str(scratch),
            "worktree",
            "add",
            "-b",
            "wt-stale",
            str(worktree),
            base,
        ],
        check=True,
        capture_output=True,
    )
    write_generation(worktree, 1)

    from cambium import worker as worker_module

    hook_started = threading.Event()
    hook_release = threading.Event()
    real_fenced_git = worker_module._fenced_git

    def blocking_fenced_git(
        worktree: Path, generation: int, *args: str, cwd: str | Path | None = None
    ) -> tuple[int, str, str]:
        # Block BEFORE any git subprocess runs (no index lock held), so the
        # test can stage generation-2 work without colliding. On release the
        # real _fenced_git runs its generation pre-check and raises
        # GenerationFenceError for the now-stale worker.
        hook_started.set()
        hook_release.wait(10.0)
        return real_fenced_git(worktree, generation, *args, cwd=cwd)

    result_holder: list[dict] = []
    (worktree / "hello.txt").write_text("hello from the ipc test\n" + MARKER + "\n")

    worker_thread = threading.Thread(
        target=lambda: result_holder.append(
            worker_module._finalize_worktree(
                run={"scratch_repo": str(scratch)},
                config=worker_module.AgentConfig(
                    task_id="stale-generation-1",
                    generation=1,
                    task="finalize staged work",
                    worktree=worktree,
                    base_commit=base,
                    fanout_config={"tier": "fast", "model": "fixture"},
                    max_turns=1,
                    max_tokens=1,
                    shell_permission=False,
                    network_permission=False,
                    heartbeat_interval_s=0.05,
                    max_wall_s=5.0,
                    checkpoint_root=None,
                    context_reuse=False,
                    requires_commit=True,
                ),
                worktree=worktree,
                generation=1,
                worker_identity="stale-generation-worker",
                stop=threading.Event(),
                loop_outcome={"summary": "fixture finalize"},
            )
        ),
        daemon=True,
    )
    monkeypatch.setattr(worker_module, "_fenced_git", blocking_fenced_git)
    worker_thread.start()
    assert hook_started.wait(5.0)

    # Generation 2 takes ownership and stages in-progress work before generation
    # 1 observes the invalidated fence.
    write_generation(worktree, 2)
    generation_2_file = worktree / "generation-2.txt"
    generation_2_file.write_text("generation 2 in progress\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(worktree), "add", "generation-2.txt"], check=True)
    head_before_stale_detection = subprocess.run(
        ["git", "-C", str(worktree), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    staged_before_stale_detection = subprocess.run(
        ["git", "-C", str(worktree), "diff", "--cached", "--name-only"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.splitlines()

    hook_release.set()
    worker_thread.join(timeout=5.0)

    assert not worker_thread.is_alive()
    assert result_holder[0]["status"] == "failed"
    assert result_holder[0]["failure_reason"]
    assert read_generation(worktree) == 2
    assert (
        subprocess.run(
            ["git", "-C", str(worktree), "rev-parse", "HEAD"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        == head_before_stale_detection
    )
    assert (
        subprocess.run(
            ["git", "-C", str(worktree), "diff", "--cached", "--name-only"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.splitlines()
        == staged_before_stale_detection
        == ["generation-2.txt"]
    )
    assert generation_2_file.read_text(encoding="utf-8") == "generation 2 in progress\n"
