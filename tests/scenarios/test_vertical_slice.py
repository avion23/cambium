"""Vertical-slice end-to-end scenario: real supervisor + real worker process.

Drives the real spawn path (asyncio subprocess + pipes + git) through
the public ``cambium.supervisor.run_session`` adapter (a one-task
``run_plan``), with the fake worker script as the worker process. No
mocks, no network.

S01-aligned happy path: ready -> run_task -> result_envelope
(status=succeeded) -> exit_message, the canonical sequencer publishes
the edit onto ``refs/heads/main``, supervisor exits 0. There is no
pre-merge gate; the worker verdict alone decides merge eligibility.
"""

from __future__ import annotations

import asyncio
import json
import subprocess
from pathlib import Path

import pytest

import cambium.supervisor as supervisor_module
from cambium.state_view import load_state
from cambium.supervisor import read_events, run_session

pytestmark = pytest.mark.slow  # real worker subprocess spawn + real git merge

WORKER = str(Path(__file__).resolve().parents[2] / "scripts" / "fake_worker.py")
MARKER = "// cambium-slice"


def _make_scratch(repo: Path) -> str:
    subprocess.run(["git", "init", "-b", "main", str(repo)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "slice-test"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "slice@test"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "gc.auto", "0"], check=True)
    (repo / "hello.txt").write_text("hello from the vertical slice\n")
    subprocess.run(["git", "-C", str(repo), "add", "hello.txt"], check=True)
    subprocess.run(
        ["git", "-C", str(repo), "commit", "-m", "initial"],
        check=True,
        capture_output=True,
    )
    return subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"], check=True, capture_output=True, text=True
    ).stdout.strip()


def _spec(session_dir: Path, *, write_marker: bool) -> dict:
    return {
        "task_id": "slice-001",
        "worker": WORKER,
        "scratch_repo": str(session_dir / "scratch"),
        "worktree_path": str(session_dir / "wt"),
        "branch": "wt-slice-001",
        "target_file": "hello.txt",
        "marker": MARKER,
        "write_marker": write_marker,
        "spec": "append the cambium-slice marker line to the target file",
        "provider_env_keys": ["FAKE_MODE"],
    }


def _protocol_sequence(events: list[dict]) -> list[str]:
    kinds = {"init", "ready", "run_task", "result", "exit"}
    return [e["kind"] for e in events if e["kind"] in kinds]


def _show_main(repo: Path, path: str) -> str:
    return subprocess.run(
        ["git", "-C", str(repo), "show", f"refs/heads/main:{path}"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout


def _assert_no_events_jsonl(session_dir: Path) -> None:
    assert not (session_dir / ".cambium" / "events.jsonl").exists()


def test_vertical_slice_happy_path(tmp_path) -> None:
    session_dir = tmp_path / "session"
    scratch = session_dir / "scratch"
    _make_scratch(scratch)
    spec = _spec(session_dir, write_marker=True)

    result = asyncio.run(run_session(session_dir, spec))

    assert result.status == "succeeded"
    assert result.exit_code == 0
    assert result.merge_sha is not None
    assert _show_main(scratch, "hello.txt") == ("hello from the vertical slice\n// cambium-slice\n")
    _assert_no_events_jsonl(session_dir)
    assert _protocol_sequence(read_events(session_dir)) == [
        "init",
        "ready",
        "run_task",
        "result",
        "exit",
    ]


def test_publish_resynchronizes_clean_primary_main_worktree(tmp_path) -> None:
    session_dir = tmp_path / "session"
    scratch = session_dir / "scratch"
    base = _make_scratch(scratch)

    result = asyncio.run(run_session(session_dir, _spec(session_dir, write_marker=True)))

    assert result.status == "succeeded"
    assert result.merge_sha is not None and result.merge_sha != base
    assert _show_main(scratch, "hello.txt") == "hello from the vertical slice\n// cambium-slice\n"
    assert (scratch / "hello.txt").read_text() == _show_main(scratch, "hello.txt")
    assert (
        subprocess.run(
            [
                "git",
                "-C",
                str(scratch),
                "status",
                "--porcelain=v1",
                "--untracked-files=all",
                "--ignored=matching",
            ],
            check=True,
            capture_output=True,
            text=True,
        ).stdout
        == ""
    )
    events = read_events(session_dir)
    assert not [event for event in events if event["kind"] == "main_worktree_stale"]


@pytest.mark.parametrize("dirty_kind", ["staged", "unstaged", "untracked"])
def test_publish_preserves_dirty_primary_and_reports_truthful_result(
    tmp_path, dirty_kind: str
) -> None:
    session_dir = tmp_path / f"session-{dirty_kind}"
    scratch = session_dir / "scratch"
    base = _make_scratch(scratch)
    caller_file = scratch / "caller.txt"
    caller_content = f"caller {dirty_kind}\n"
    if dirty_kind == "untracked":
        caller_file.write_text(caller_content)
    else:
        (scratch / "hello.txt").write_text(caller_content)
        if dirty_kind == "staged":
            subprocess.run(["git", "-C", str(scratch), "add", "hello.txt"], check=True)

    result = asyncio.run(run_session(session_dir, _spec(session_dir, write_marker=True)))

    assert result.status == "succeeded"
    assert result.merge_sha is not None
    if dirty_kind == "untracked":
        assert caller_file.read_text() == caller_content
    else:
        assert (scratch / "hello.txt").read_text() == caller_content
        if dirty_kind == "staged":
            staged = subprocess.run(
                ["git", "-C", str(scratch), "diff", "--cached", "--", "hello.txt"],
                check=True,
                capture_output=True,
                text=True,
            ).stdout
            assert caller_content in staged

    stale_events = [
        event for event in read_events(session_dir) if event["kind"] == "main_worktree_stale"
    ]
    assert len(stale_events) == 1
    payload = stale_events[0]["payload"]
    assert payload["primary_path"] == str(scratch.resolve())
    assert payload["old"] == base
    assert payload["new"] == result.merge_sha
    assert payload["status"]
    assert payload["files_changed"]
    result_json = json.loads(
        (session_dir / ".cambium" / "result.json").read_text(encoding="utf-8")
    )
    assert result_json["files_changed"] == payload["files_changed"]
    assert result_json["summary"] == payload["summary"]
    assert "content matches HEAD exactly" not in result_json["summary"]
    inspected = load_state(session_dir, "slice-001")
    assert inspected.result is not None
    assert list(inspected.result.files_changed) == payload["files_changed"]
    assert inspected.result.summary == payload["summary"]


def test_worker_nonzero_exit_fails(tmp_path, monkeypatch) -> None:
    # Reviewer case worker_exit5.py: envelope says succeeded, exit_message present,
    # but the worker process exits 5. Must FAIL with the canonical exit code 1.
    monkeypatch.setenv("FAKE_MODE", "exit5")
    session_dir = tmp_path / "session"
    scratch = session_dir / "scratch"
    base = _make_scratch(scratch)
    spec = _spec(session_dir, write_marker=True)

    result = asyncio.run(run_session(session_dir, spec))

    assert result.status == "failed"
    assert result.exit_code == 1  # canonical supervisor verdict
    assert result.worker_exit_code is None  # not retained by the canonical runtime
    assert result.merge_sha is None
    tip = subprocess.run(
        ["git", "-C", str(scratch), "rev-parse", "main"], check=True, capture_output=True, text=True
    ).stdout.strip()
    assert tip == base  # no merge


def test_early_worker_failure_preserves_exit_code_and_stderr_tail(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("FAKE_MODE", "early_crash")
    monkeypatch.setattr(supervisor_module, "EOF_GRACE_S", 0.01)
    session_dir = tmp_path / "session"
    scratch = session_dir / "scratch"
    _make_scratch(scratch)
    spec = _spec(session_dir, write_marker=True)

    from cambium.supervisor import _slice_to_plan_task, run_plan

    result = asyncio.run(run_plan(session_dir, {"tasks": [_slice_to_plan_task(spec)]}))

    assert result.results[0].status == "failed"
    reason = result.results[0].reason or ""
    assert "worker_exit_7" in reason
    assert "stderr: worker bootstrap failed: provider setup exploded" in reason
    root_result = json.loads((session_dir / ".cambium" / "result.json").read_text(encoding="utf-8"))
    assert root_result["failure_reason"] == reason
    failed_events = [
        event for event in read_events(session_dir) if event["kind"] == "worker_failed"
    ]
    assert failed_events
    assert reason.endswith(failed_events[-1]["payload"]["reason"])


def test_failed_worker_stderr_tail_is_redacted_in_failure_reason(tmp_path, monkeypatch) -> None:
    provider_key = "CAMBIUM_TEST_PROVIDER_KEY"
    secret = "correct horse battery staple"
    monkeypatch.setenv(provider_key, secret)
    worker = tmp_path / "failed_worker.py"
    worker.write_text(
        "import json, os, sys\n"
        "init = json.loads(sys.stdin.readline())\n"
        f"print(os.environ[{provider_key!r}], file=sys.stderr, flush=True)\n"
        "generation = init.get('generation', 1)\n"
        "print(json.dumps({'type': 'ready', 'request_id': init['request_id'], "
        "'task_id': init['task_id'], 'generation': generation, 'proto': 1}), flush=True)\n"
        "run = json.loads(sys.stdin.readline())\n"
        "print(json.dumps({'type': 'result_envelope', 'request_id': run['request_id'], "
        "'task_id': init['task_id'], 'generation': generation, 'status': 'failed', "
        "'failure_reason': 'worker rejected task'}), flush=True)\n"
        "print(json.dumps({'type': 'exit_message', 'task_id': init['task_id'], "
        "'generation': generation, 'reason': 'done'}), flush=True)\n",
        encoding="utf-8",
    )
    session_dir = tmp_path / "session"
    scratch = session_dir / "scratch"
    _make_scratch(scratch)
    spec = _spec(session_dir, write_marker=True)
    spec["worker"] = str(worker)
    spec["provider_env_keys"] = [provider_key]

    from cambium.supervisor import _slice_to_plan_task, run_plan

    result = asyncio.run(run_plan(session_dir, {"tasks": [_slice_to_plan_task(spec)]}))

    assert result.results[0].status == "failed"
    reason = result.results[0].reason or ""
    assert reason == "worker rejected task; stderr: ***"
    assert secret not in reason
    root_result = json.loads((session_dir / ".cambium" / "result.json").read_text(encoding="utf-8"))
    assert root_result["failure_reason"] == reason
    assert secret not in json.dumps(root_result)


def test_missing_exit_message_fails(tmp_path, monkeypatch) -> None:
    # Reviewer case worker_noexit.py: envelope succeeded, exit_message omitted.
    monkeypatch.setenv("FAKE_MODE", "noexit")
    monkeypatch.setattr(supervisor_module, "EOF_GRACE_S", 0.05)
    session_dir = tmp_path / "session"
    scratch = session_dir / "scratch"
    base = _make_scratch(scratch)
    spec = _spec(session_dir, write_marker=True)

    result = asyncio.run(run_session(session_dir, spec))

    assert result.status == "failed"
    assert result.exit_code == 1
    assert result.merge_sha is None
    tip = subprocess.run(
        ["git", "-C", str(scratch), "rev-parse", "main"], check=True, capture_output=True, text=True
    ).stdout.strip()
    assert tip == base


def test_missing_result_envelope_fails(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("FAKE_MODE", "noresult")
    session_dir = tmp_path / "session"
    scratch = session_dir / "scratch"
    _make_scratch(scratch)
    spec = _spec(session_dir, write_marker=True)

    result = asyncio.run(run_session(session_dir, spec))

    assert result.status == "failed"
    assert result.exit_code == 1
    assert result.merge_sha is None


def test_misrouted_result_envelope_fails(tmp_path, monkeypatch) -> None:
    # Undeliverable result: the envelope does not echo run_task's request_id.
    monkeypatch.setenv("FAKE_MODE", "badrid")
    session_dir = tmp_path / "session"
    scratch = session_dir / "scratch"
    base = _make_scratch(scratch)
    spec = _spec(session_dir, write_marker=True)

    result = asyncio.run(run_session(session_dir, spec))

    assert result.status == "failed"
    assert result.exit_code == 1
    assert result.merge_sha is None
    tip = subprocess.run(
        ["git", "-C", str(scratch), "rev-parse", "main"], check=True, capture_output=True, text=True
    ).stdout.strip()
    assert tip == base
    assert any(e["kind"] == "protocol" for e in read_events(session_dir))


def test_result_envelope_echoes_run_task_request_id(tmp_path) -> None:
    session_dir = tmp_path / "session"
    scratch = session_dir / "scratch"
    _make_scratch(scratch)
    spec = _spec(session_dir, write_marker=True)

    result = asyncio.run(run_session(session_dir, spec))

    assert result.status == "succeeded"
    events = read_events(session_dir)
    by_kind = {e["kind"]: e for e in events}
    init_rid = by_kind["init"]["request_id"]
    run_rid = by_kind["run_task"]["request_id"]
    assert by_kind["ready"]["request_id"] == init_rid  # ready echoes init
    assert by_kind["result"]["request_id"] == run_rid  # envelope echoes run_task
    assert by_kind["exit"]["request_id"] is None  # exit_message carries no request_id


def test_ready_timeout_fails_within_budget(tmp_path, monkeypatch) -> None:
    # A worker that never sends ready must be killed within the (env-configured) budget.
    monkeypatch.setenv("FAKE_MODE", "noready")
    monkeypatch.setenv("CAMBIUM_READY_TIMEOUT_S", "0.5")
    session_dir = tmp_path / "session"
    scratch = session_dir / "scratch"
    _make_scratch(scratch)
    spec = _spec(session_dir, write_marker=True)

    result = asyncio.run(run_session(session_dir, spec))

    assert result.status == "failed"
    assert result.exit_code == 1  # canonical exit code (timeout is a failed verdict)
    assert result.timed_out is True
    assert result.timeout_phase == "ready"
    assert result.merge_sha is None
    events = read_events(session_dir)
    assert any(e["kind"] == "timeout" and e["payload"].get("phase") == "ready" for e in events)


def test_result_json_records_successful_publication(tmp_path) -> None:
    session_dir = tmp_path / "session"
    scratch = session_dir / "scratch"
    _make_scratch(scratch)
    spec = _spec(session_dir, write_marker=True)

    result = asyncio.run(run_session(session_dir, spec))

    assert result.status == "succeeded"
    record = json.loads((session_dir / ".cambium" / "result.json").read_text())
    assert record["status"] == "done"
    assert record["exit_code"] == 0
    assert record["commits"] and record["files_changed"] == ["hello.txt"]
    assert record["unified_diff"]
    assert record["parent_task_id"] is None
    assert record["session_id"] == str(session_dir.resolve())


def test_spawned_worker_env_has_only_authorized_provider_keys(tmp_path, monkeypatch) -> None:
    """The actual spawned worker process sees the authorized provider key and
    no generic credential-shaped variable (regression: the spawn used to pass
    the env through a stripper that removed the explicitly authorized key)."""
    monkeypatch.setenv("CAMBIUM_PROVIDER_OPENAI_API_KEY", "authorized-secret")
    monkeypatch.setenv("CAMBIUM_PROVIDER_ANTHROPIC_API_KEY", "undeclared-secret")
    monkeypatch.setenv("OPENAI_API_KEY", "generic-secret")
    monkeypatch.setenv("CAMBIUM_PROVIDER_bad_API_KEY", "noncanonical-secret")
    dump_path = tmp_path / "worker-env.json"
    monkeypatch.setenv("ENV_DUMP_PATH", str(dump_path))

    env_worker = str(Path(__file__).resolve().parents[2] / "tests" / "fixtures" / "env_worker.py")
    session_dir = tmp_path / "session"
    scratch = session_dir / "scratch"
    _make_scratch(scratch)
    spec = _spec(session_dir, write_marker=True)
    spec["worker"] = env_worker
    spec["provider_env_keys"] = ["CAMBIUM_PROVIDER_OPENAI_API_KEY", "ENV_DUMP_PATH"]

    result = asyncio.run(run_session(session_dir, spec))

    assert result.status == "succeeded"
    assert result.exit_code == 0
    spawned_env = json.loads(dump_path.read_text(encoding="utf-8"))
    assert spawned_env["CAMBIUM_PROVIDER_OPENAI_API_KEY"] == "authorized-secret"
    assert "CAMBIUM_PROVIDER_ANTHROPIC_API_KEY" not in spawned_env
    assert "OPENAI_API_KEY" not in spawned_env
    assert "CAMBIUM_PROVIDER_bad_API_KEY" not in spawned_env
    assert spawned_env["CAMBIUM_TASK_ID"] == "slice-001"
