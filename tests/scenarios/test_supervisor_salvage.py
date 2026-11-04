import asyncio
import json
import subprocess
import sys
from pathlib import Path

import pytest

import cambium.supervisor as supervisor_module
import cambium.worker as worker_module
from cambium.fencing import read_generation, write_generation
from cambium.redact import Redactor
from cambium.store import EventStore
from cambium.supervisor import MAX_SALVAGE_BYTES, TaskResult, WorktreeRecoveryError, _Runtime
from cambium.worker import _workspace_hash


@pytest.mark.parametrize("force", [False, True])
def test_private_base_is_not_pruned_when_unpublished(tmp_path, force):
    repo, session, worktree, published_base, spec, *_details = _dirty_worktree(tmp_path)
    _git(worktree, "reset", "--hard", published_base)
    _git(worktree, "clean", "-fd")
    private_file = worktree / "private-base.bin"
    private_bytes = b"private base bytes\x00\xff"
    private_file.write_bytes(private_bytes)
    _git(worktree, "add", "private-base.bin")
    _git(worktree, "commit", "-m", "private task base")

    private_base = _git(worktree, "rev-parse", "HEAD")
    spec["base_commit"] = private_base
    spec["_base_is_published"] = False
    branch_ref = f"refs/heads/{spec['branch']}"
    assert _git(repo, "rev-parse", branch_ref) == private_base
    assert _git(worktree, "status", "--porcelain") == ""
    generation = 7
    write_generation(worktree, generation)
    runtime = _Runtime(session, None, redactor=Redactor())

    async def prune_with_owned_worker():
        proc = None
        try:
            if force:
                proc = await asyncio.create_subprocess_exec(
                    sys.executable,
                    "-c",
                    "import time; time.sleep(60)",
                    cwd=worktree,
                    start_new_session=True,
                )
                runtime._handles[spec["task_id"]] = supervisor_module.WorkerHandle(
                    spec["task_id"], generation, proc=proc, state="RUNNING"
                )
            await runtime._prune_worktree(spec, force=force)
            if force:
                assert proc is not None
                assert proc.returncode is not None
        finally:
            if proc is not None and proc.returncode is None:
                await supervisor_module._kill_worker(proc)
                await proc.wait()

    asyncio.run(prune_with_owned_worker())

    assert worktree.is_dir()
    assert _git(worktree, "rev-parse", "HEAD") == private_base
    assert _git(repo, "rev-parse", branch_ref) == private_base
    assert private_file.read_bytes() == private_bytes
    assert read_generation(worktree) == (generation + 1 if force else generation)


def _git(path, *args):
    return subprocess.run(
        ["git", "-C", str(path), *args], check=True, capture_output=True, text=True
    ).stdout.strip()


def _resume_fixture(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-q")
    _git(repo, "config", "user.name", "FP-4 Test")
    _git(repo, "config", "user.email", "fp4@example.invalid")
    (repo / "tracked.txt").write_text("base\n")
    (repo / "binary.bin").write_bytes(b"base\x00binary")
    _git(repo, "add", "tracked.txt", "binary.bin")
    _git(repo, "commit", "-m", "base")
    session = tmp_path / "session"
    session.mkdir()
    worktree = session / "worktree"
    branch = "main"
    if _git(repo, "rev-parse", "--abbrev-ref", "HEAD") != branch:
        _git(repo, "branch", branch)
    # Detach the main repo so the task branch is exclusively owned by the
    # worktree, exactly like a supervisor-spawned task worktree.
    _git(repo, "checkout", "-q", "--detach")
    _git(repo, "worktree", "add", str(worktree), branch)
    task_id = "fp4-resume"
    checkpoint_dir = session / ".cambium" / "checkpoints" / task_id
    checkpoint_dir.mkdir(parents=True)
    checkpoint = checkpoint_dir / "turn-001.json"
    checkpoint.write_text(
        json.dumps({
            "task_id": task_id, "turn": 1,
            "workspace_hash": worker_module._workspace_hash(worktree),
        })
    )
    spec = {
        "task_id": task_id,
        "repo": str(repo),
        "worktree_path": str(worktree),
        "base_commit": _git(repo, "rev-parse", "HEAD"),
        "branch": "main",
    }
    return worktree, session, spec, checkpoint


def test_workspace_hash_allows_unchanged_exact_resume(tmp_path):
    worktree, session, spec, _checkpoint = _resume_fixture(tmp_path)
    runtime = _Runtime(session, None, redactor=Redactor())

    payload = asyncio.run(runtime._checkpoint_resume_payload(spec))

    assert payload is not None
    assert payload["workspace_changed"] is False
    assert _git(worktree, "symbolic-ref", "--short", "HEAD") == "main"


@pytest.mark.parametrize("head", ["alias", "detached"])
def test_resume_rejects_worktree_not_on_the_exact_task_branch(tmp_path, head):
    worktree, session, spec, _checkpoint = _resume_fixture(tmp_path)
    generation = 4
    write_generation(worktree, generation)
    if head == "alias":
        # Same commit, different branch: only the branch guard can reject it.
        _git(worktree, "branch", "alias", spec["base_commit"])
        _git(worktree, "checkout", "-q", "alias")
        assert _git(worktree, "rev-parse", "HEAD") == spec["base_commit"]
    else:
        _git(worktree, "checkout", "-q", "--detach", "HEAD")
        assert _git(worktree, "rev-parse", "--abbrev-ref", "HEAD") == "HEAD"
    runtime = _Runtime(session, None, redactor=Redactor())

    assert asyncio.run(runtime._checkpoint_resume_payload(spec)) is None
    assert read_generation(worktree) == generation
    assert not runtime._handles


@pytest.mark.parametrize("branch", [None, ""])
def test_resume_rejects_absent_or_empty_expected_branch(tmp_path, branch):
    worktree, session, spec, _checkpoint = _resume_fixture(tmp_path)
    generation = 6
    write_generation(worktree, generation)
    if branch is None:
        del spec["branch"]
    else:
        spec["branch"] = branch
    runtime = _Runtime(session, None, redactor=Redactor())

    assert asyncio.run(runtime._checkpoint_resume_payload(spec)) is None
    assert read_generation(worktree) == generation
    assert not runtime._handles


def test_workspace_hash_rejects_changed_head_and_recovery_preserves_work(tmp_path):
    repo, session, spec, _checkpoint = _resume_fixture(tmp_path)
    runtime = _Runtime(session, None, redactor=Redactor())
    (repo / "head-change.txt").write_text("new HEAD\n")
    _git(repo, "add", "head-change.txt")
    _git(repo, "commit", "-m", "advance HEAD")
    preserved = repo / "untracked-work.bin"
    preserved_bytes = b"preserve this binary work\x00\xff"
    preserved.write_bytes(preserved_bytes)

    assert asyncio.run(runtime._checkpoint_resume_payload(spec)) is None
    with pytest.raises(WorktreeRecoveryError, match="changes left"):
        asyncio.run(runtime._recover_worktree(spec, generation=2))

    assert _git(repo, "rev-parse", "HEAD") != spec["base_commit"]
    assert preserved.read_bytes() == preserved_bytes
    assert (repo / "head-change.txt").read_text() == "new HEAD\n"


@pytest.mark.parametrize("change", ["modified", "missing"])
def test_workspace_hash_rejects_changed_checkpoint_untracked_file(tmp_path, change):
    repo, session, spec, _checkpoint = _resume_fixture(tmp_path)
    untracked = repo / "checkpoint-untracked.bin"
    original = b"checkpoint bytes\x00\xff"
    untracked.write_bytes(original)
    checkpoint = session / ".cambium" / "checkpoints" / spec["task_id"] / "turn-001.json"
    checkpoint.write_text(
        json.dumps({
            "task_id": spec["task_id"], "turn": 1,
            "workspace_hash": worker_module._workspace_hash(repo),
        })
    )
    if change == "modified":
        untracked.write_bytes(b"changed bytes\x00\xff")
    else:
        untracked.unlink()
    runtime = _Runtime(session, None, redactor=Redactor())

    assert asyncio.run(runtime._checkpoint_resume_payload(spec)) is None


def test_workspace_hash_rejects_same_path_binary_content_change(tmp_path):
    repo, session, spec, _checkpoint = _resume_fixture(tmp_path)
    runtime = _Runtime(session, None, redactor=Redactor())
    (repo / "binary.bin").write_bytes(b"revision A\x00\xff")
    _git(repo, "add", "binary.bin")
    checkpoint = session / ".cambium" / "checkpoints" / spec["task_id"] / "turn-001.json"
    checkpoint.write_text(
        json.dumps({
            "task_id": spec["task_id"], "turn": 1,
            "workspace_hash": worker_module._workspace_hash(repo),
        })
    )
    (repo / "binary.bin").write_bytes(b"revision B\x00\xff")
    _git(repo, "add", "binary.bin")

    assert asyncio.run(runtime._checkpoint_resume_payload(spec)) is None


def _interrupt_before_retention_ref(runtime):
    original_git = runtime._git

    async def interrupted_git(path, *args, check=True):
        if args and args[0] == "update-ref":
            raise asyncio.CancelledError
        return await original_git(path, *args, check=check)

    runtime._git = interrupted_git


def _stash_oid_for_marker(repo, marker):
    reflog = _git(repo, "reflog", "show", "refs/stash", "--format=%H%x00%gs")
    return next(
        record.partition("\0")[0]
        for record in reflog.splitlines()
        if marker in record.partition("\0")[2]
    )


def _rebased_publication_worktree(tmp_path):
    repo, session, worktree, base_commit, spec, *_details = _dirty_worktree(tmp_path)
    _git(worktree, "reset", "--hard", base_commit)
    _git(worktree, "clean", "-fd")
    task_file = worktree / "task-only.txt"
    task_bytes = b"published task work\n"
    task_file.write_bytes(task_bytes)
    _git(worktree, "add", "task-only.txt")
    _git(worktree, "commit", "-m", "task-only work")
    source_head = _git(worktree, "rev-parse", "HEAD")

    main_worktree = session / "main"
    _git(repo, "worktree", "add", str(main_worktree), "main")
    (main_worktree / "main-only.txt").write_bytes(b"disjoint main work\n")
    _git(main_worktree, "add", "main-only.txt")
    _git(main_worktree, "commit", "-m", "advance main")

    staging = session / "staging"
    _git(repo, "worktree", "add", "--detach", str(staging), source_head)
    _git(staging, "rebase", "main")
    rebased_tip = _git(staging, "rev-parse", "HEAD")
    _git(main_worktree, "merge", "--ff-only", rebased_tip)
    not_ancestor = subprocess.run(
        ["git", "-C", str(repo), "merge-base", "--is-ancestor", source_head, "main"],
        capture_output=True,
        text=True,
    )
    assert not_ancestor.returncode == 1
    _git(repo, "worktree", "remove", str(staging))
    _git(repo, "worktree", "remove", str(main_worktree))

    store = EventStore(session / ".cambium" / "events.db")
    runtime = _Runtime(session, store, redactor=Redactor())
    runtime.set_session_tasks([spec])
    runtime._results[spec["task_id"]] = TaskResult(
        task_id=spec["task_id"],
        status="succeeded",
        exit_code=0,
        merge_sha=rebased_tip,
    )
    asyncio.run(
        runtime.emit(
            "merge_committed",
            task_id=spec["task_id"],
            branch=spec["branch"],
            new=rebased_tip,
            source_head=source_head,
        )
    )
    return (
        repo,
        session,
        worktree,
        spec,
        task_file,
        task_bytes,
        source_head,
        rebased_tip,
        runtime,
        store,
    )


@pytest.mark.parametrize("advance_task_branch", [False, True])
def test_prune_uses_exact_durable_rebased_publication_evidence(
    tmp_path, advance_task_branch
):
    (
        repo,
        _session,
        worktree,
        spec,
        task_file,
        task_bytes,
        source_head,
        rebased_tip,
        runtime,
        store,
    ) = _rebased_publication_worktree(tmp_path)
    events = []
    runtime._on_event = events.append
    branch_ref = f"refs/heads/{spec['branch']}"

    if advance_task_branch:
        task_bytes = b"published task work\nnewer task-only change\n"
        task_file.write_bytes(task_bytes)
        _git(worktree, "add", "task-only.txt")
        _git(worktree, "commit", "-m", "newer task-only work")
    expected_head = _git(worktree, "rev-parse", "HEAD")
    expected_ref = _git(repo, "rev-parse", branch_ref)
    assert expected_head == expected_ref
    if advance_task_branch:
        assert expected_head != source_head

    try:
        asyncio.run(runtime._prune_worktree(spec))

        if advance_task_branch:
            assert worktree.is_dir()
            assert _git(worktree, "rev-parse", "HEAD") == expected_head
            assert _git(repo, "rev-parse", branch_ref) == expected_ref
            assert task_file.read_bytes() == task_bytes
            deferred = [event for event in events if event["kind"] == "worktree_cleanup_deferred"]
            assert deferred
            assert deferred[-1]["payload"]["reason"] == "unaccepted_commit"
        else:
            assert expected_head == source_head
            assert rebased_tip != source_head
            assert not worktree.exists()
            assert subprocess.run(
                ["git", "-C", str(repo), "show-ref", "--verify", "--quiet", branch_ref],
                capture_output=True,
                text=True,
            ).returncode == 1
    finally:
        store.close()


def _dirty_worktree(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-q")
    _git(repo, "config", "user.name", "Salvage Test")
    _git(repo, "config", "user.email", "salvage@example.invalid")
    (repo / ".git" / "info" / "exclude").write_text(".cambium/\n")
    (repo / "tracked.py").write_text('base = "initial"\n')
    (repo / "tracked.bin").write_bytes(b"\0base\xff")
    _git(repo, "add", "tracked.py", "tracked.bin")
    _git(repo, "commit", "-m", "base")
    base_commit = _git(repo, "rev-parse", "HEAD")
    _git(repo, "branch", "-f", "main", base_commit)

    session = tmp_path / "session"
    session.mkdir()
    worktree = session / "wt"
    _git(repo, "worktree", "add", "-b", "task/fp3", str(worktree), base_commit)
    tracked_credential = "ghp_" + "A" * 36
    untracked_credential = "sk-" + "B" * 24
    tracked = worktree / "tracked.py"
    tracked.write_text('staged_work_marker = "keep-staged-content"\n')
    _git(worktree, "add", "tracked.py")
    tracked.write_text(
        'staged_work_marker = "keep-staged-content"\n'
        'unstaged_work_marker = "keep-unstaged-content"\n'
        f'credential = "{tracked_credential}"\n'
    )
    (worktree / "tracked.bin").write_bytes(b"\0changed\xfe")
    (worktree / "untracked.txt").write_text(
        f"untracked_work_marker keep-untracked-content\n{untracked_credential}\n"
    )
    (worktree / "untracked.bin").write_bytes(b"\0untracked\xfd")
    large_content = b"".join(f"large-work-{line:08d}\n".encode() for line in range(60_000))
    (worktree / "zz-large.txt").write_bytes(large_content)
    spec = {
        "task_id": "fp3-sanitize",
        "repo": str(repo),
        "worktree_path": str(worktree),
        "base_commit": base_commit,
        "branch": "task/fp3",
    }
    return (
        repo,
        session,
        worktree,
        base_commit,
        spec,
        tracked_credential,
        untracked_credential,
        large_content,
    )


def _write_turn_checkpoint(session, spec, workspace_hash):
    checkpoint_dir = session / ".cambium" / "checkpoints" / spec["task_id"]
    checkpoint_dir.mkdir(parents=True, exist_ok=True)
    checkpoint = checkpoint_dir / "turn-003.json"
    checkpoint.write_text(
        json.dumps({"task_id": spec["task_id"], "turn": 3, "workspace_hash": workspace_hash}),
        encoding="utf-8",
    )
    return checkpoint


def test_workspace_checkpoint_resumes_when_identity_is_unchanged(tmp_path):
    _repo, session, worktree, _base, spec, *_details = _dirty_worktree(tmp_path)
    workspace_hash = _workspace_hash(worktree)
    assert workspace_hash is not None
    _write_turn_checkpoint(session, spec, workspace_hash)
    runtime = _Runtime(session, None, redactor=Redactor())

    resume = asyncio.run(runtime._checkpoint_resume_payload(spec))

    assert resume is not None
    assert resume["epoch"] == 3
    assert resume["checkpoint_ref"].endswith("turn-003.json")


def test_changed_head_refuses_resume_and_recovery_preserves_work(tmp_path):
    _repo, session, worktree, base_commit, spec, *_details = _dirty_worktree(tmp_path)
    _git(worktree, "reset", "--hard", base_commit)
    _git(worktree, "clean", "-fd")
    before_hash = _workspace_hash(worktree)
    assert before_hash is not None
    _write_turn_checkpoint(session, spec, before_hash)
    task_file = worktree / "task-only.bin"
    task_bytes = b"unaccepted changed HEAD\x00\xff"
    task_file.write_bytes(task_bytes)
    _git(worktree, "add", "task-only.bin")
    _git(worktree, "commit", "-m", "unaccepted task work")
    changed_head = _git(worktree, "rev-parse", "HEAD")
    untracked_file = worktree / "untracked-after-head.bin"
    untracked_bytes = b"untracked work after changed HEAD\x00\xfe"
    untracked_file.write_bytes(untracked_bytes)
    runtime = _Runtime(session, None, redactor=Redactor())

    assert asyncio.run(runtime._checkpoint_resume_payload(spec)) is None
    with pytest.raises(WorktreeRecoveryError, match="unaccepted_commit"):
        asyncio.run(runtime._recover_worktree(spec, generation=1))

    assert _git(worktree, "rev-parse", "HEAD") == changed_head
    assert task_file.read_bytes() == task_bytes
    assert untracked_file.read_bytes() == untracked_bytes


@pytest.mark.parametrize("change", ["modify", "remove"])
def test_untracked_workspace_changes_refuse_checkpoint_resume(tmp_path, change):
    _repo, session, worktree, _base, spec, *_details = _dirty_worktree(tmp_path)
    untracked = worktree / "untracked.bin"
    workspace_hash = _workspace_hash(worktree)
    assert workspace_hash is not None
    _write_turn_checkpoint(session, spec, workspace_hash)
    if change == "modify":
        untracked.write_bytes(b"changed same file path\x00\xfe")
    else:
        untracked.unlink()
    runtime = _Runtime(session, None, redactor=Redactor())

    assert asyncio.run(runtime._checkpoint_resume_payload(spec)) is None


def test_same_path_binary_content_change_refuses_checkpoint_resume(tmp_path):
    _repo, session, worktree, _base, spec, *_details = _dirty_worktree(tmp_path)
    binary = worktree / "tracked.bin"
    binary.write_bytes(b"first staged binary revision\x00\xfe")
    _git(worktree, "add", "tracked.bin")
    first = _workspace_hash(worktree)
    assert first is not None
    _write_turn_checkpoint(session, spec, first)

    binary.write_bytes(b"second staged binary revision\x00\xff")
    _git(worktree, "add", "tracked.bin")
    second = _workspace_hash(worktree)
    assert second is not None and second != first
    runtime = _Runtime(session, None, redactor=Redactor())
    assert asyncio.run(runtime._checkpoint_resume_payload(spec)) is None


@pytest.mark.parametrize("cleanup", ["recovery", "cancellation"])
def test_destructive_salvage_retains_full_work_and_sanitizes_diagnostics(tmp_path, cleanup):
    (
        repo,
        session,
        worktree,
        _base_commit,
        spec,
        tracked_credential,
        untracked_credential,
        large_content,
    ) = _dirty_worktree(tmp_path)
    events = []

    async def observe(event):
        events.append(json.dumps(event))

    runtime = _Runtime(session, None, on_event=observe, redactor=Redactor())

    if cleanup == "recovery":
        generation = 2
        with pytest.raises(WorktreeRecoveryError, match="changes left"):
            asyncio.run(runtime._recover_worktree(spec, generation=generation))
        assert (worktree / "tracked.py").read_text() == (
            'staged_work_marker = "keep-staged-content"\n'
            'unstaged_work_marker = "keep-unstaged-content"\n'
            f'credential = "{tracked_credential}"\n'
        )
        assert (worktree / "tracked.bin").read_bytes() == b"\0changed\xfe"
        assert (worktree / "untracked.txt").read_text() == (
            f"untracked_work_marker keep-untracked-content\n{untracked_credential}\n"
        )
        assert (worktree / "untracked.bin").read_bytes() == b"\0untracked\xfd"
        assert (worktree / "zz-large.txt").read_bytes() == large_content
    else:
        generation = 5
        write_generation(worktree, generation)
        asyncio.run(runtime._prune_worktree(spec, force=True))
        assert read_generation(worktree) == 6
        assert worktree.is_dir()
        assert (worktree / "tracked.py").read_text() == (
            'staged_work_marker = "keep-staged-content"\n'
            'unstaged_work_marker = "keep-unstaged-content"\n'
            f'credential = "{tracked_credential}"\n'
        )
        assert (worktree / "tracked.bin").read_bytes() == b"\0changed\xfe"
        assert (worktree / "untracked.txt").read_text() == (
            f"untracked_work_marker keep-untracked-content\n{untracked_credential}\n"
        )
        assert (worktree / "untracked.bin").read_bytes() == b"\0untracked\xfd"
        assert (worktree / "zz-large.txt").read_bytes() == large_content

    artifacts_dir = session / "salvage" / "fp3-sanitize" / str(generation)
    diff = (artifacts_dir / "workspace.diff").read_bytes()
    metadata_bytes = (artifacts_dir / "salvage.json").read_bytes()
    metadata = json.loads(metadata_bytes)
    artifacts = diff + metadata_bytes
    assert tracked_credential.encode() not in artifacts
    assert untracked_credential.encode() not in artifacts
    assert diff.count(b"***") >= 2
    assert b"keep-staged-content" in diff
    assert b"keep-unstaged-content" in diff
    assert b"keep-untracked-content" in diff
    assert metadata["sanitized"] is True
    assert metadata["truncated"] is True
    assert len(diff) <= MAX_SALVAGE_BYTES
    assert metadata["sanitization_rule_class"] == (
        "Redactor registered secret values and configured patterns"
    )
    assert tracked_credential not in "\n".join(events)
    assert untracked_credential not in "\n".join(events)
    assert metadata["complete_work_retained"] is False
    assert metadata["worktree_path"] == str(worktree)
    assert "retention_ref" not in metadata or metadata["retention_ref"] is None
    deferred = [
        json.loads(event)
        for event in events
        if json.loads(event).get("kind") == "worktree_cleanup_deferred"
    ]
    assert deferred
    assert deferred[-1]["payload"]["path"] == str(worktree)
    assert deferred[-1]["payload"]["salvage_ref"] == (
        f"salvage/fp3-sanitize/{generation}/workspace.diff"
    )
    assert (worktree / "tracked.py").read_text() == (
        'staged_work_marker = "keep-staged-content"\n'
        'unstaged_work_marker = "keep-unstaged-content"\n'
        f'credential = "{tracked_credential}"\n'
    )
    assert (worktree / "tracked.bin").read_bytes() == b"\0changed\xfe"
    assert (worktree / "untracked.txt").read_text() == (
        f"untracked_work_marker keep-untracked-content\n{untracked_credential}\n"
    )
    assert (worktree / "untracked.bin").read_bytes() == b"\0untracked\xfd"
    assert (worktree / "zz-large.txt").read_bytes() == large_content


def test_failed_retention_leaves_worktree_and_surfaces_incomplete_ref(tmp_path):
    (
        repo,
        session,
        worktree,
        _base_commit,
        spec,
        tracked_credential,
        untracked_credential,
        large_content,
    ) = _dirty_worktree(tmp_path)
    exclude = repo / ".git" / "info" / "exclude"
    exclude.write_text(exclude.read_text() + "operator-ignored.txt\n")
    ignored = worktree / "operator-ignored.txt"
    ignored_bytes = b"preserve me in the original worktree\n"
    ignored.write_bytes(ignored_bytes)
    events = []

    async def observe(event):
        events.append(json.loads(json.dumps(event)))

    runtime = _Runtime(session, None, on_event=observe, redactor=Redactor())
    restarted = _Runtime(session, None, on_event=observe, redactor=Redactor())
    for recovery_runtime in (runtime, restarted):
        with pytest.raises(WorktreeRecoveryError, match=r"deferred \(dirty\)"):
            asyncio.run(recovery_runtime._recover_worktree(spec, generation=2))
        assert "MM tracked.py" in _git(worktree, "status", "--porcelain")
        assert _git(worktree, "show", ":tracked.py") == (
            'staged_work_marker = "keep-staged-content"'
        )
        assert (worktree / "tracked.py").read_text() == (
            'staged_work_marker = "keep-staged-content"\n'
            'unstaged_work_marker = "keep-unstaged-content"\n'
            f'credential = "{tracked_credential}"\n'
        )
        assert (worktree / "tracked.bin").read_bytes() == b"\0changed\xfe"
        assert (worktree / "untracked.txt").read_text() == (
            f"untracked_work_marker keep-untracked-content\n{untracked_credential}\n"
        )
        assert (worktree / "untracked.bin").read_bytes() == b"\0untracked\xfd"
        assert (worktree / "zz-large.txt").read_bytes() == large_content
        assert ignored.read_bytes() == ignored_bytes

        metadata = json.loads(
            (session / "salvage" / "fp3-sanitize" / "2" / "salvage.json").read_text()
        )
        assert metadata["complete_work_retained"] is False
        assert metadata["worktree_path"] == str(worktree)
        assert "retention_ref" not in metadata or metadata["retention_ref"] is None

    deferred = [
        event for event in events if event.get("kind") == "worktree_cleanup_deferred"
    ]
    assert deferred
    assert all(event["payload"]["path"] == str(worktree) for event in deferred)

    # Removing the ignored file does not authorize recovery to reset dirty work.
    ignored.unlink()
    with pytest.raises(WorktreeRecoveryError, match=r"deferred \(dirty\)"):
        asyncio.run(
            _Runtime(session, None, redactor=Redactor())._recover_worktree(
                spec, generation=2
            )
        )
    assert "MM tracked.py" in _git(worktree, "status", "--porcelain")
    assert (worktree / "tracked.py").read_text().endswith(
        f'credential = "{tracked_credential}"\n'
    )
    assert (worktree / "tracked.bin").read_bytes() == b"\0changed\xfe"
    assert (worktree / "untracked.txt").read_text().endswith(f"{untracked_credential}\n")
    assert (worktree / "untracked.bin").read_bytes() == b"\0untracked\xfd"
    assert (worktree / "zz-large.txt").read_bytes() == large_content
    metadata = json.loads(
        (session / "salvage" / "fp3-sanitize" / "2" / "salvage.json").read_text()
    )
    assert metadata["complete_work_retained"] is False
    assert metadata["worktree_path"] == str(worktree)


def test_recovery_preserves_unignored_generation_fence(tmp_path, monkeypatch):
    repo, session, worktree, _base_commit, spec, *_details = _dirty_worktree(tmp_path)
    (repo / ".git" / "info" / "exclude").write_text("")
    _git(worktree, "reset", "--hard")
    _git(worktree, "clean", "-fd")
    write_generation(worktree, 5)
    injected_bytes = b"\0late-process-write\xff"
    injected_file = worktree / "late-write.bin"
    original_sweep = supervisor_module._kill_worktree_process_groups
    events = []

    def inject_during_process_group_sweep(path, skip_groups=frozenset()):
        assert path == worktree
        injected_file.write_bytes(injected_bytes)
        original_sweep(path, skip_groups)

    async def observe(event):
        events.append(event)

    monkeypatch.setattr(
        supervisor_module, "_kill_worktree_process_groups", inject_during_process_group_sweep
    )
    runtime = _Runtime(session, None, on_event=observe, redactor=Redactor())

    with pytest.raises(WorktreeRecoveryError, match=r"deferred \(dirty\)"):
        asyncio.run(runtime._recover_worktree(spec))

    assert read_generation(worktree) == 6
    assert injected_file.read_bytes() == injected_bytes
    assert "?? late-write.bin" in _git(worktree, "status", "--porcelain")
    metadata = json.loads(
        (session / "salvage" / "fp3-sanitize" / "5" / "salvage.json").read_text()
    )
    assert metadata["complete_work_retained"] is False
    assert metadata["worktree_path"] == str(worktree)
    deferred = [event for event in events if event.get("kind") == "worktree_cleanup_deferred"]
    assert deferred
    assert deferred[-1]["payload"]["path"] == str(worktree)
    assert deferred[-1]["payload"]["reason"] == "dirty"


def test_ensure_preserves_unregistered_binary_directory_inside_repo(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-q")
    _git(repo, "config", "user.name", "Salvage Test")
    _git(repo, "config", "user.email", "salvage@example.invalid")
    (repo / ".git" / "info" / "exclude").write_text(".cambium/\n")
    (repo / "base.txt").write_text("base\n")
    _git(repo, "add", "base.txt")
    _git(repo, "commit", "-m", "base")
    base_commit = _git(repo, "rev-parse", "HEAD")
    session = repo / ".cambium" / "sessions" / "unregistered"
    worktree = session / "wt"
    worktree.mkdir(parents=True)
    only_copy = worktree / "only-copy.bin"
    only_copy.write_bytes(b"\0only-copy\xff")
    spec = {
        "task_id": "fp2-unregistered",
        "repo": str(repo),
        "worktree_path": str(worktree),
        "base_commit": base_commit,
        "branch": "task/fp2-unregistered",
    }
    runtime = _Runtime(session, None, redactor=Redactor())

    with pytest.raises(WorktreeRecoveryError):
        asyncio.run(runtime._ensure_worktree(spec))

    assert only_copy.read_bytes() == b"\0only-copy\xff"


@pytest.mark.parametrize("force", [False, True])
def test_pending_stash_does_not_reuse_older_generation_ref_after_restart(tmp_path, force):
    repo, session, worktree, base_commit, spec, *_details = _dirty_worktree(tmp_path)

    # Replace the dirty working tree with a clean task-branch commit. A clean
    # status must not authorize recovery to discard an unaccepted HEAD.
    _git(worktree, "reset", "--hard", base_commit)
    _git(worktree, "clean", "-fd")
    task_file = worktree / "task-only.txt"
    task_bytes = b"committed task work\n"
    task_file.write_bytes(task_bytes)
    _git(worktree, "add", "task-only.txt")
    _git(worktree, "commit", "-m", "task-only work")

    assert _git(worktree, "status", "--porcelain") == ""
    original_head = _git(worktree, "rev-parse", "HEAD")
    original_ref = _git(repo, "rev-parse", "refs/heads/task/fp3")
    assert original_head == original_ref
    restarted = _Runtime(session, None, redactor=Redactor())
    with pytest.raises(WorktreeRecoveryError, match=r"deferred \(unaccepted_commit\)"):
        asyncio.run(restarted._recover_worktree(spec, generation=1))
    asyncio.run(restarted._prune_worktree(spec, force=force))

    assert _git(worktree, "rev-parse", "HEAD") == original_head
    assert _git(repo, "rev-parse", "refs/heads/task/fp3") == original_ref
    assert task_file.read_bytes() == task_bytes
    assert _git(worktree, "status", "--porcelain") == ""

    sidecar = session / "salvage" / "fp3-sanitize" / "1" / "salvage.json"
    metadata = json.loads(sidecar.read_text())
    assert metadata["complete_work_retained"] is False
    assert metadata["worktree_path"] == str(worktree)
    assert "retention_ref" not in metadata or metadata["retention_ref"] is None
    salvage_path = "salvage/fp3-sanitize/1/workspace.diff"
    assert restarted._salvage_refs[spec["task_id"]] == salvage_path
    assert restarted._task_envelopes[spec["task_id"]]["salvage_ref"] == salvage_path
    assert sidecar.with_name("workspace.diff").is_file()


def test_forced_cleanup_recovers_pending_stash_before_fence_advance(tmp_path):
    repo, session, worktree, _base_commit, spec, *details = _dirty_worktree(tmp_path)
    tracked_credential, untracked_credential, large_content = details[-3:]
    write_generation(worktree, 5)
    events = []

    async def observe(event):
        events.append(json.dumps(event))

    runtime = _Runtime(session, None, on_event=observe, redactor=Redactor())
    asyncio.run(runtime._prune_worktree(spec, force=True))

    assert read_generation(worktree) == 6
    assert worktree.is_dir()
    assert "MM tracked.py" in _git(worktree, "status", "--porcelain")
    assert _git(worktree, "show", ":tracked.py") == (
        'staged_work_marker = "keep-staged-content"'
    )
    assert (worktree / "tracked.py").read_text() == (
        'staged_work_marker = "keep-staged-content"\n'
        'unstaged_work_marker = "keep-unstaged-content"\n'
        f'credential = "{tracked_credential}"\n'
    )
    assert (worktree / "tracked.bin").read_bytes() == b"\0changed\xfe"
    assert (worktree / "untracked.txt").read_text() == (
        f"untracked_work_marker keep-untracked-content\n{untracked_credential}\n"
    )
    assert (worktree / "untracked.bin").read_bytes() == b"\0untracked\xfd"
    assert (worktree / "zz-large.txt").read_bytes() == large_content

    sidecar = session / "salvage" / "fp3-sanitize" / "5" / "salvage.json"
    metadata_bytes = sidecar.read_bytes()
    metadata = json.loads(metadata_bytes)
    diff = sidecar.with_name("workspace.diff").read_bytes()
    assert metadata["complete_work_retained"] is False
    assert metadata["worktree_path"] == str(worktree)
    assert "retention_ref" not in metadata or metadata["retention_ref"] is None
    assert tracked_credential.encode() not in diff + metadata_bytes
    assert untracked_credential.encode() not in diff + metadata_bytes
    deferred = [
        json.loads(event)
        for event in events
        if json.loads(event).get("kind") == "worktree_cleanup_deferred"
    ]
    assert deferred
    assert deferred[-1]["payload"]["path"] == str(worktree)
    assert deferred[-1]["payload"]["salvage_ref"] == (
        "salvage/fp3-sanitize/5/workspace.diff"
    )


def test_dirty_ignored_restart_does_not_overwrite_pending_stash_marker(tmp_path):
    (
        repo,
        session,
        worktree,
        _base_commit,
        spec,
        tracked_credential,
        untracked_credential,
        large_content,
    ) = _dirty_worktree(tmp_path)
    exclude = repo / ".git" / "info" / "exclude"
    exclude.write_text(exclude.read_text() + "operator-ignored.txt\n")
    ignored = worktree / "operator-ignored.txt"
    ignored_bytes = b"ignored work remains in original directory\n"
    ignored.write_bytes(ignored_bytes)
    write_generation(worktree, 5)

    for generation in (5, 6):
        runtime = _Runtime(session, None, redactor=Redactor())
        asyncio.run(runtime._prune_worktree(spec, force=True))
        assert read_generation(worktree) == generation + 1
        assert worktree.is_dir()
        assert "MM tracked.py" in _git(worktree, "status", "--porcelain")
        assert _git(worktree, "show", ":tracked.py") == (
            'staged_work_marker = "keep-staged-content"'
        )
        assert (worktree / "tracked.py").read_text() == (
            'staged_work_marker = "keep-staged-content"\n'
            'unstaged_work_marker = "keep-unstaged-content"\n'
            f'credential = "{tracked_credential}"\n'
        )
        assert (worktree / "tracked.bin").read_bytes() == b"\0changed\xfe"
        assert (worktree / "untracked.txt").read_text() == (
            f"untracked_work_marker keep-untracked-content\n{untracked_credential}\n"
        )
        assert (worktree / "untracked.bin").read_bytes() == b"\0untracked\xfd"
        assert (worktree / "zz-large.txt").read_bytes() == large_content
        assert ignored.read_bytes() == ignored_bytes

        sidecar = (
            session / "salvage" / "fp3-sanitize" / str(generation) / "salvage.json"
        )
        metadata = json.loads(sidecar.read_text())
        assert metadata["complete_work_retained"] is False
        assert metadata["worktree_path"] == str(worktree)
        assert "retention_marker" not in metadata
        assert "pending_retention_ref" not in metadata
        assert "retention_ref" not in metadata or metadata["retention_ref"] is None


def test_ensure_preserves_unregistered_clean_task_worktree(tmp_path, monkeypatch):
    repo, session, worktree, base_commit, spec, *_details = _dirty_worktree(tmp_path)
    _git(worktree, "reset", "--hard", base_commit)
    _git(worktree, "clean", "-fd")
    task_file = worktree / "task-only.txt"
    task_bytes = b"clean task commit\x00\xff"
    task_file.write_bytes(task_bytes)
    _git(worktree, "add", "task-only.txt")
    _git(worktree, "commit", "-m", "task-only work")
    source_head = _git(worktree, "rev-parse", "HEAD")
    branch = spec["branch"]
    source_ref = _git(repo, "rev-parse", f"refs/heads/{branch}")
    worktree_common = Path(_git(worktree, "rev-parse", "--git-common-dir"))
    if not worktree_common.is_absolute():
        worktree_common = worktree / worktree_common
    repo_common = Path(_git(repo, "rev-parse", "--git-common-dir"))
    if not repo_common.is_absolute():
        repo_common = repo / repo_common
    assert worktree_common.resolve() == repo_common.resolve()

    runtime = _Runtime(session, None, redactor=Redactor())
    original_git_stdout = runtime._git_stdout

    async def omit_actual_worktree(path, *args, check=True):
        result = await original_git_stdout(path, *args, check=check)
        if args[:2] == ("worktree", "list") and result:
            hidden = str(worktree.resolve())
            records = result.split("\0")
            result = "\0".join(
                record for record in records
                if record != f"worktree {hidden}" and record != hidden
            )
        return result

    monkeypatch.setattr(runtime, "_git_stdout", omit_actual_worktree)
    with pytest.raises(WorktreeRecoveryError):
        asyncio.run(runtime._ensure_worktree(spec))
    assert worktree.is_dir()
    assert task_file.read_bytes() == task_bytes
    assert _git(worktree, "rev-parse", "HEAD") == source_head
    assert _git(repo, "rev-parse", f"refs/heads/{branch}") == source_ref


def test_recovery_defers_without_aborting_amended_interactive_rebase(tmp_path):
    repo, session, worktree, base_commit, spec, *_details = _dirty_worktree(tmp_path)
    _git(worktree, "reset", "--hard", base_commit)
    _git(worktree, "clean", "-fd")
    task_file = worktree / "rebase-task.txt"
    task_file.write_bytes(b"original task commit\x00")
    _git(worktree, "add", "rebase-task.txt")
    _git(worktree, "commit", "-m", "task commit")
    import os

    env = os.environ.copy()
    env["GIT_SEQUENCE_EDITOR"] = "sed -i '1s/^pick /edit /'"
    subprocess.run(
        ["git", "-C", str(worktree), "rebase", "-i", base_commit],
        check=True,
        capture_output=True,
        text=True,
        env=env,
    )
    task_file.write_bytes(b"amended task commit\x00\xff")
    _git(worktree, "add", "rebase-task.txt")
    _git(worktree, "commit", "--amend", "--no-edit")
    amended_head = _git(worktree, "rev-parse", "HEAD")
    task_ref = _git(repo, "rev-parse", "refs/heads/task/fp3")
    bytes_before = task_file.read_bytes()
    marker = Path(_git(worktree, "rev-parse", "--git-path", "rebase-merge"))
    if not marker.is_absolute():
        marker = worktree / marker
    assert marker.exists()

    runtime = _Runtime(session, None, redactor=Redactor())
    with pytest.raises(WorktreeRecoveryError, match="git_operation"):
        asyncio.run(runtime._recover_worktree(spec, generation=1))

    assert marker.exists()
    assert _git(worktree, "rev-parse", "HEAD") == amended_head
    assert _git(repo, "rev-parse", "refs/heads/task/fp3") == task_ref
    assert task_file.read_bytes() == bytes_before
