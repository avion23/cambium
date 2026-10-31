"""Durable parent admission scopes child usage in resumed provider requests."""

from __future__ import annotations

import asyncio
import json
import subprocess
import threading
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from cambium import worker
from cambium.diffundo import ProviderTier
from cambium.fencing import write_generation
from cambium.store import EventStore
from cambium.supervisor import (
    _Runtime,
    read_events,
    run_plan,
)
from tests.scenarios._helpers_g3 import TEST_RESOURCE_THRESHOLDS

ROOT = Path(__file__).resolve().parents[2]
FAKE_WORKER = str(ROOT / "scripts" / "fake_worker.py")

# ---------------------------------------------------------------------------
# Shared in-process harness
# ---------------------------------------------------------------------------


class _FakeWriter:
    def __init__(self) -> None:
        self.lines: list[bytes] = []

    def write(self, data: bytes) -> None:
        self.lines.append(data)

    async def drain(self) -> None:
        pass

    def messages(self) -> list[dict[str, Any]]:
        return [json.loads(line) for line in self.lines if line.strip()]


class _FakeCallResult:
    def __init__(self, content: str) -> None:
        self.content = content
        self.model = "loopback-model"
        self.usage = {"prompt_tokens": 7, "completion_tokens": 3, "total_tokens": 10}
        self.provider = "loopback-provider"
        self.latency_s = 0.01
        self.estimated_cost_usd = 0.0
        self.retry_after_s: float | None = None
        self.request_rate_status: str | None = None
        self.account_quota_owner: str | None = None
        self.prompt_prefix_bytes: int | None = None
        self.provider_cache_hit: bool | None = None


class _ScriptedRouter:
    def __init__(self, responses: list[str], *, serving_model: str = "loopback-model") -> None:
        self.responses = list(responses)
        self.serving_model = serving_model
        self.prompts: list[dict[str, Any]] = []

    def declared_model(self, name: str) -> str:
        return self.serving_model

    async def call(
        self,
        tier: ProviderTier,
        prompt: dict[str, Any],
        *,
        model: str | None = None,
        budget_usd: float | None = None,
        allow_model_substitution: bool = False,
    ) -> _FakeCallResult:
        self.prompts.append(prompt)
        messages = prompt.get("messages")
        last_content = (
            messages[-1].get("content")
            if isinstance(messages, list) and messages and isinstance(messages[-1], dict)
            else None
        )
        if isinstance(last_content, str) and last_content.startswith("<cambium-summary-control>\n"):
            payload = last_content.removeprefix("<cambium-summary-control>\n").removesuffix(
                "\n</cambium-summary-control>"
            )
            control = json.loads(payload)
            summary = {
                "type": "summary_entry",
                "sequence": control["sequence"],
                "source_sha256": control["source_sha256"],
                "source_message_count": control["source_message_count"],
                "through_turn": control["through_turn"],
                "objective": "preserve the current coding objective",
                "outcome": "captured the completed work segment",
                "decisions_added": [],
                "decisions_superseded": [],
                "facts_added": [],
                "facts_invalidated": [],
                "files_and_symbols_changed": [],
                "verification_results": [],
                "relevant_failed_approaches": [],
                "open_items": [],
            }
            return _FakeCallResult(json.dumps(summary, sort_keys=True, separators=(",", ":")))
        if not self.responses:
            raise AssertionError("router call with no scripted response")
        result = _FakeCallResult(self.responses.pop(0))
        result.model = self.serving_model
        return result


def _make_worktree(repo: Path) -> Path:
    repo.mkdir(parents=True)
    subprocess.run(["git", "init", "-b", "main", str(repo)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "epochs-test"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "epochs@test"], check=True)
    (repo / "alpha.txt").write_text("alpha-content\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "-A"], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo), "commit", "-m", "initial"], check=True, capture_output=True
    )
    worktree = repo.parent / "wt"
    subprocess.run(
        ["git", "-C", str(repo), "worktree", "add", "-b", "epochs", str(worktree), "main"],
        check=True,
        capture_output=True,
    )
    write_generation(worktree, 1)
    return worktree


def _agent_config(worktree: Path, **overrides: Any) -> worker.AgentConfig:
    fields: dict[str, Any] = {
        "task_id": "epoch-agent",
        "generation": 1,
        "task": "read the files and finish",
        "worktree": worktree,
        "base_commit": None,
        "fanout_config": {},
        "max_turns": 10,
        "max_tokens": 200_000,
        "shell_permission": True,
        "network_permission": False,
        "heartbeat_interval_s": 0.05,
        "max_wall_s": 60.0,
    }
    fields.update(overrides)
    return worker.AgentConfig(**fields)


async def _drive_loop(
    config: worker.AgentConfig,
    worktree: Path,
    router: _ScriptedRouter,
    writer: _FakeWriter,
    run_request_id: str | None = None,
) -> dict[str, Any]:
    return await worker._run_agent_loop(
        config=config,
        router=router,  # type: ignore[arg-type]  # duck-typed Diffundo
        tier=ProviderTier.FAST,
        model="loopback-model",
        worktree=worktree,
        writer=writer,  # type: ignore[arg-type]  # duck-typed StreamWriter
        stop=threading.Event(),
        progress=worker.AgentProgress(),
        run_request_id=run_request_id,
    )


def _write_epoch(
    config: worker.AgentConfig,
    *,
    epoch: int = 1,
    messages: list[dict[str, Any]] | None = None,
    provider: str = "loopback-provider",
    model: str = "loopback-model",
) -> worker.ContextCheckpoint:
    checkpoint = worker._write_epoch_checkpoint(
        config,
        turn=1,
        epoch=epoch,
        messages=messages
        or [
            {"role": "system", "content": "You are the agent."},
            {"role": "user", "content": "observe tool output"},
        ],
        provider=provider,
        model=model,
        tools_sha256=worker._sha256_hex(
            json.dumps(worker._exposed_tool_schemas(config), sort_keys=True).encode("utf-8")
        ),
        provider_compat={provider: ("loopback", None)},
    )
    assert checkpoint is not None
    return checkpoint


_DIGEST = "a" * 64
_REF = f"epoch-agent/epoch-001-{'a' * 16}-{'b' * 16}.json"
_REMEDIY_SENTINEL = "declare context_mode=fresh with placement=inherit"


# ---------------------------------------------------------------------------
# Strict validators (worker side)
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# In-process loop: suspend at the delegate boundary
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# In-process loop: resume re-seeds the transcript from the checkpoint
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# In-process loop: fork reuses the checkpointed prefix
# ---------------------------------------------------------------------------


def test_resume_usage_is_scoped_to_durable_parent_admission(tmp_path: Path) -> None:
    store = EventStore(tmp_path / "events.db")
    try:
        runtime = _Runtime(session_dir=tmp_path, store=store)

        async def record() -> None:
            # The first event belongs to a different parent; it cannot seed
            # the identity of the parent whose resume is being constructed.
            for parent, child, tokens in (("other", "other-child", 900), ("root", "c1", 7)):
                await runtime.emit(
                    "child_admitted",
                    task_id=parent,
                    parent_task_id=parent,
                    child_task_id=child,
                )
                await runtime.emit(
                    "usage_event",
                    task_id=child,
                    generation=1,
                    usage={"input_tokens": tokens},
                    estimated_cost_usd=0,
                )
            # Even a usage row for an unadmitted ID cannot invent admission.
            await runtime.emit("usage_event", task_id="unadmitted", usage={"input_tokens": 800})

        asyncio.run(record())
        payload = runtime._child_results_for_resume(
            "root",
            ["c1", "other-child", "unadmitted"],
            checkpoint_ref=_REF,
            epoch=1,
        )
        assert payload["child_usage"][0]["input_tokens"] == 7
        assert payload["child_usage"][1:] == [None, None]
        assert worker._validate_resume(payload) == payload

        many = runtime._child_results_for_resume(
            "root",
            ["c1", *[f"missing-{i}" for i in range(20)]],
            checkpoint_ref=_REF,
            epoch=1,
        )
        assert many["child_results_truncated"] is True
        assert (
            len(many["child_ids"]) == len(many["child_results"]) == len(many["child_usage"]) == 16
        )
        assert many["child_usage"][0]["calls"] == 1
        assert len(json.dumps(many["child_usage"][0]).encode("utf-8")) <= 2048
        assert worker._validate_resume(many) == many
    finally:
        store.close()


# ---------------------------------------------------------------------------
# Slow end-to-end: suspend -> resume orchestration over the wire
# ---------------------------------------------------------------------------


def _make_repo(repo: Path, files: dict[str, str]) -> str:
    subprocess.run(["git", "init", "-b", "main", str(repo)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "ctx-test"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "ctx@test"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "gc.auto", "0"], check=True)
    for name, content in files.items():
        (repo / name).write_text(content)
    subprocess.run(["git", "-C", str(repo), "add", "-A"], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo), "commit", "-m", "initial"], check=True, capture_output=True
    )
    return subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"], check=True, capture_output=True, text=True
    ).stdout.strip()


def _task(
    session_dir: Path,
    repo: Path,
    base: str,
    task_id: str,
    *,
    worktree: str,
    branch: str,
    target_file: str,
    marker: str,
    worker_path: str = FAKE_WORKER,
    **extra,
) -> dict:
    spec = {
        "task_id": task_id,
        "task": f"edit {target_file}",
        "repo": str(repo),
        "worktree_path": str(session_dir / worktree),
        "branch": branch,
        "worker": worker_path,
        "target_file": target_file,
        "marker": marker,
        "write_marker": True,
        "base_commit": base,
        "provider_env_keys": ["FAKE_MODE"],
        "resource_thresholds": TEST_RESOURCE_THRESHOLDS,
    }
    spec.update(extra)
    return spec


def _child_proposal(spec: dict) -> dict:
    return {
        "child_task_id": spec["task_id"],
        "kind": spec.get("kind", "test"),
        "spec": spec,
    }


def _kinds(events: list[dict], kind: str) -> list[dict]:
    return [e for e in events if e["kind"] == kind]


def _write_suspend_worker(path: Path) -> None:
    """Parent worker: drive 1 proposes a child, emits an epoch checkpoint,
    then suspends; the resume drive (init carries ``resume``) dumps the init
    and completes via ``do_work``. Every init is appended to the dump file.
    """
    path.write_text(
        "#!/usr/bin/env python3\n"
        "import json\n"
        "import os\n"
        "import sys\n"
        "from pathlib import Path\n"
        f"ROOT = Path({str(ROOT)!r})\n"
        "sys.path.insert(0, str(ROOT / 'scripts'))\n"
        "from fake_worker import do_work, read_msg, send  # noqa: E402\n"
        "def main() -> int:\n"
        "    init = read_msg()\n"
        "    if init is None or init.get('type') != 'init':\n"
        "        return 1\n"
        "    task_id = init['task_id']\n"
        "    dump_path = Path(os.environ['CONTEXT_DUMP_PATH'])\n"
        "    dump_path.parent.mkdir(parents=True, exist_ok=True)\n"
        "    with open(dump_path, 'a', encoding='utf-8') as f:\n"
        "        f.write(json.dumps(init) + '\\n')\n"
        "    init_rid = init['request_id']\n"
        "    send({'type': 'ready', 'request_id': init_rid, 'task_id': task_id,\n"
        "          'pid': os.getpid(), 'generation': init.get('generation', 1),\n"
        "          'proto': 1})\n"
        "    run = read_msg()\n"
        "    if run is None or run.get('type') != 'run_task':\n"
        "        send({'type': 'exit_message', 'task_id': task_id,\n"
        "              'generation': init.get('generation', 1), 'reason': 'crash'})\n"
        "        return 1\n"
        "    run_rid = run['request_id']\n"
        "    if init.get('resume') is not None:\n"
        "        status, failure_reason, commits, files_changed, diff = do_work(run)\n"
        "        send({'type': 'result_envelope', 'request_id': run_rid,\n"
        "              'task_id': task_id, 'generation': init.get('generation', 1),\n"
        "              'status': status, 'commits': commits,\n"
        "              'files_changed': files_changed, 'diff': diff,\n"
        "              'summary': status, 'failure_reason': failure_reason})\n"
        "        send({'type': 'exit_message', 'task_id': task_id,\n"
        "              'generation': init.get('generation', 1), 'reason': 'done'})\n"
        "        return 0\n"
        "    proposals = run.get('proposed_children') or []\n"
        "    if not proposals:\n"
        "        send({'type': 'exit_message', 'task_id': task_id,\n"
        "              'generation': init.get('generation', 1), 'reason': 'crash'})\n"
        "        return 1\n"
        "    for proposal in proposals:\n"
        "        send({'type': 'propose_child', 'request_id': run_rid,\n"
        "              'parent_task_id': task_id,\n"
        "              'child_task_id': proposal['child_task_id'],\n"
        "              'kind': proposal['kind'], 'spec': proposal['spec']})\n"
        "    checkpoint_ref = os.environ.get(\n"
        "        'FAKE_CHECKPOINT_REF', task_id + '/epoch-001-"
        + ("a" * 16)
        + "-"
        + ("b" * 16)
        + ".json')\n"
        "    boundary = {\n"
        "        'provider': os.environ.get('FAKE_EPOCH_PROVIDER', 'fake-provider'),\n"
        "        'endpoint': 'https://api.example',\n"
        "        'authmode': 'api_key',\n"
        "        'api_key_env': 'FAKE_KEY',\n"
        "        'provider_env_keys': [],\n"
        "        'authorized_providers': None,\n"
        "        'authorized_providers_explicit': False,\n"
        "        'protocol': 'loopback',\n"
        "        'model': os.environ.get('FAKE_EPOCH_MODEL', 'fake-model'),\n"
        "        'tier': 'fast',\n"
        "        'reasoning_effort': None,\n"
        "        'provider_config_path': '/opt/cambium/providers.json',\n"
        "    }\n"
        "    send({'type': 'context_checkpoint', 'task_id': task_id,\n"
        "          'generation': init.get('generation', 1), 'epoch': 1, 'turn': 1,\n"
        "          'checkpoint_ref': checkpoint_ref,\n"
        "          'cache_key': {\n"
        "              'provider': os.environ.get('FAKE_EPOCH_PROVIDER', 'fake-provider'),\n"
        "              'model': os.environ.get('FAKE_EPOCH_MODEL', 'fake-model'),\n"
        "              'cache_identity': '',\n"
        "              'protocol': 'loopback',\n"
        "              'reasoning_effort': None,\n"
        "              'system_sha256': os.environ.get('FAKE_SYSTEM_SHA', 'a' * 64),\n"
        "              'tools_sha256': os.environ.get('FAKE_TOOLS_SHA', 'b' * 64),\n"
        "              'prefix_sha256': 'd' * 64,\n"
        "              'suffix_sha256': 'e' * 64,\n"
        "              'full_sha256': 'f' * 64,\n"
        "              'prefix_bytes': 0,\n"
        "              'message_count': 1,\n"
        "              'redacted': False,\n"
        "              'provider_boundary': boundary,\n"
        "          }})\n"
        "    send({'type': 'result_envelope', 'request_id': run_rid,\n"
        "          'task_id': task_id, 'generation': init.get('generation', 1),\n"
        "          'status': 'suspended', 'epoch': 1, 'checkpoint_ref': checkpoint_ref,\n"
        "          'commits': [], 'files_changed': [], 'diff': '',\n"
        "          'summary': 'suspended for children', 'failure_reason': None})\n"
        "    send({'type': 'exit_message', 'task_id': task_id,\n"
        "          'generation': init.get('generation', 1), 'reason': 'suspended'})\n"
        "    return 0\n"
        "if __name__ == '__main__':\n"
        "    sys.exit(main())\n",
        encoding="utf-8",
    )
    path.chmod(0o755)


def _write_dump_worker(path: Path) -> None:
    """Child worker: dump the full init (fork descriptor, provider, model),
    then complete via ``do_work``."""
    path.write_text(
        "#!/usr/bin/env python3\n"
        "import json\n"
        "import os\n"
        "import sys\n"
        "from pathlib import Path\n"
        f"ROOT = Path({str(ROOT)!r})\n"
        "sys.path.insert(0, str(ROOT / 'scripts'))\n"
        "from fake_worker import do_work, read_msg, send  # noqa: E402\n"
        "def main() -> int:\n"
        "    init = read_msg()\n"
        "    if init is None or init.get('type') != 'init':\n"
        "        return 1\n"
        "    task_id = init['task_id']\n"
        "    dump_path = Path(os.environ['CHILD_DUMP_PATH'])\n"
        "    dump_path.parent.mkdir(parents=True, exist_ok=True)\n"
        "    dump_path.write_text(json.dumps(init))\n"
        "    init_rid = init['request_id']\n"
        "    send({'type': 'ready', 'request_id': init_rid, 'task_id': task_id,\n"
        "          'pid': os.getpid(), 'generation': init.get('generation', 1),\n"
        "          'proto': 1})\n"
        "    run = read_msg()\n"
        "    if run is None or run.get('type') != 'run_task':\n"
        "        send({'type': 'exit_message', 'task_id': task_id,\n"
        "              'generation': init.get('generation', 1), 'reason': 'crash'})\n"
        "        return 1\n"
        "    run_rid = run['request_id']\n"
        "    if 'target_file' in run:\n"
        "        status, failure_reason, commits, files_changed, diff = do_work(run)\n"
        "    else:\n"
        "        status, failure_reason, commits, files_changed, diff = (\n"
        "            'succeeded', None, [], [], '')\n"
        "    send({'type': 'result_envelope', 'request_id': run_rid,\n"
        "          'task_id': task_id, 'generation': init.get('generation', 1),\n"
        "          'status': status, 'commits': commits,\n"
        "          'files_changed': files_changed, 'diff': diff,\n"
        "          'summary': status, 'failure_reason': failure_reason})\n"
        "    send({'type': 'exit_message', 'task_id': task_id,\n"
        "          'generation': init.get('generation', 1), 'reason': 'done'})\n"
        "    return 0\n"
        "if __name__ == '__main__':\n"
        "    sys.exit(main())\n",
        encoding="utf-8",
    )
    path.chmod(0o755)


def _wire_epoch_setup(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    fork_pin: bool,
) -> tuple[Path, Path, Path, dict[str, Any], str | None]:
    session_dir = tmp_path / "session"
    repo = session_dir / "repo"
    base = _make_repo(repo, {"a.txt": "file a\n", "b.txt": "file b\n"})

    suspend_worker = tmp_path / "suspend_worker.py"
    dump_worker = tmp_path / "dump_worker.py"
    _write_suspend_worker(suspend_worker)
    _write_dump_worker(dump_worker)

    context_dump = tmp_path / "parent-inits.jsonl"
    child_dump = tmp_path / "child-init.json"
    monkeypatch.setenv("CONTEXT_DUMP_PATH", str(context_dump))
    monkeypatch.setenv("CHILD_DUMP_PATH", str(child_dump))

    child_options: dict[str, Any] = {}
    tools_sha: str | None = None
    if fork_pin:
        tools_sha = worker._provider_task_tools_hash()
        monkeypatch.setenv("FAKE_TOOLS_SHA", tools_sha)
        monkeypatch.setenv("FAKE_EPOCH_PROVIDER", "fake-provider")
        monkeypatch.setenv("FAKE_EPOCH_MODEL", "fake-model")
        child_options = {
            "authorized_providers": ["fake-provider"],
            "fanout_config": {"model": "fake-model"},
        }

    child = _task(
        session_dir,
        repo,
        base,
        "c1",
        worktree="wt-c1",
        branch="wt-c1",
        target_file="b.txt",
        marker="// child-marker",
        worker_path=str(dump_worker),
        provider_env_keys=["FAKE_MODE", "CHILD_DUMP_PATH"],
        **child_options,
    )
    root = _task(
        session_dir,
        repo,
        base,
        "t-root",
        worktree="wt-root",
        branch="wt-root",
        target_file="a.txt",
        marker="// parent-marker",
        worker_path=str(suspend_worker),
        provider_env_keys=[
            "FAKE_MODE",
            "CONTEXT_DUMP_PATH",
            "CHILD_DUMP_PATH",
            "FAKE_CHECKPOINT_REF",
            "FAKE_EPOCH_PROVIDER",
            "FAKE_EPOCH_MODEL",
            "FAKE_TOOLS_SHA",
            "FAKE_SYSTEM_SHA",
            "FAKE_MESSAGES_SHA",
        ],
        proposed_children=[_child_proposal(child)],
    )
    return session_dir, context_dump, child_dump, root, tools_sha


@pytest.mark.slow
def test_admitted_child_usage_reaches_first_resumed_provider_request(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session, parent_dump, _child_dump, root, _ = _wire_epoch_setup(
        tmp_path,
        monkeypatch,
        fork_pin=False,
    )
    # Proposal order differs from admission order: the first proposal fails.
    root["proposed_children"].insert(
        0,
        {
            "child_task_id": "t-root",
            "kind": "test",
            "spec": {"task": "duplicate"},
        },
    )
    attempts = [
        {
            "call_kind": "agent",
            "usage": {"input_tokens": 100, "output_tokens": 20},
            "estimated_cost_usd": 0.01,
        },
        {
            "call_kind": "summary",
            "usage": {"input_tokens": 30, "output_tokens": 5},
            "estimated_cost_usd": 0.002,
        },
        {
            "call_kind": "agent",
            "usage": {"input_tokens": 7, "output_tokens": 1},
            "failure_reason": "timeout",
        },
    ]
    # Exercise real child subprocess IPC and supervisor usage validation, not
    # a fabricated result-usage field or a formatter-only state fixture.
    child_worker = Path(root["proposed_children"][1]["spec"]["worker"])
    injection = "".join(
        "    send(dict(type='usage_event', task_id=task_id, "
        f"generation=init.get('generation', 1), **{attempt!r}))\n"
        for attempt in attempts
    )
    source = child_worker.read_text()
    marker = "    run_rid = run['request_id']\n"
    assert source.count(marker) == 1
    child_worker.write_text(source.replace(marker, marker + injection))

    result = asyncio.run(run_plan(session, {"tasks": [root]}, context_reuse=True))
    assert result.exit_code == 0, result.results
    events = read_events(session)
    assert len(_kinds(events, "child_rejected")) == 1
    assert [event["payload"]["child_task_id"] for event in _kinds(events, "child_admitted")] == [
        "c1"
    ]
    assert len(_kinds(events, "usage_event")) == 3
    payload = json.loads(parent_dump.read_text().splitlines()[1])["resume"]
    assert payload["child_ids"] == ["c1"]
    assert len(payload["child_results"][0]) == 9
    assert payload["child_usage"][0]["calls"] == 3
    assert payload["child_usage"][0]["cost_estimate_calls"] == 2

    # The subprocess fixture records wire resume; feed that exact child
    # transport into the real worker using a compatible persisted prefix.
    worktree = _make_worktree(tmp_path / "next-request" / "repo")
    config = _agent_config(
        worktree,
        task_id="t-root",
        checkpoint_root=tmp_path / "ckpts",
        context_reuse=True,
        required_context_mode="trunk",
    )
    checkpoint = _write_epoch(config)
    checkpoint_path = tmp_path / "ckpts" / checkpoint.checkpoint_ref
    before = checkpoint_path.read_bytes()
    payload.update(checkpoint_ref=checkpoint.checkpoint_ref, epoch=checkpoint.epoch)
    config = replace(config, resume=worker._validate_resume(payload))
    router = _ScriptedRouter(['{"type":"finish","summary":"done","objective_met":true}'])
    writer = _FakeWriter()
    outcome = asyncio.run(_drive_loop(config, worktree, router, writer))
    assert outcome["status"] == "succeeded", outcome
    assert len(router.prompts) == 1  # no summary/planner/inspection provider call
    messages = router.prompts[0]["messages"]
    assert messages[: len(checkpoint.full_messages)] == checkpoint.full_messages
    child_result = next(
        message for message in messages if message["content"].startswith("Child task result:")
    )
    assert child_result["role"] == "user"
    assert "status: succeeded" in child_result["content"]
    assert "files changed: b.txt" in child_result["content"]
    usage = [message for message in writer.messages() if message["type"] == "usage_event"]
    assert usage[0]["epoch"] == checkpoint.epoch
    assert "fork_of" not in usage[0]
    content = router.prompts[0]["messages"][-1]["content"]
    frame = content[content.index("<cambium-situation ") : content.index("</cambium-situation>")]
    row = next(line for line in frame.splitlines() if "branch_id=c1 " in line)
    for evidence in (
        "calls=3",
        "summary_calls=1",
        "failed_calls=1",
        "input_tokens=137",
        "output_tokens=26",
        "estimated_cost_usd=0.012",
        "cost_estimate_coverage=2/3",
        "cost_estimate_status=partial",
    ):
        assert evidence in row
    assert "\n  calls: 0\n" in frame  # child attempts never become parent calls
    assert outcome["usage"]["total_tokens"] == 10  # only this parent's own call
    assert len(frame.encode("utf-8")) < 12 * 1024
    assert checkpoint_path.read_bytes() == before
