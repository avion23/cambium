"""Real shell spill/history redaction and served-summary usage accounting."""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
import threading
from dataclasses import asdict, replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from cambium import branch_history, worker
from cambium.diffundo import (
    ProviderTier,
)
from cambium.fencing import write_generation
from cambium.redact import Redactor
from cambium.store import EventStore
from cambium.supervisor import _Runtime
from cambium.tools import SHELL_OUTPUT_HEAD_BYTES, SHELL_OUTPUT_TAIL_BYTES


def _cut_e_from_real_read(worktree, config):
    from cambium import tools

    secret = "e-SYNTHETIC-CUT-93827"
    cut = tools.READ_BATCH_MAX_BYTES_PER_FILE - len(tools.READ_TRUNCATION_MARKER.encode())
    (worktree / "source").write_text("x" * (cut - 1) + secret + "z" * 100)
    result = asyncio.run(tools.run_tool(
        "read_batch", {"paths": ["source"]}, tools.ToolContext(worktree, redactor=config.redactor)
    ))
    assert result.ok and result.fragments == {"e"}
    worker._tool_observation("read_batch", result, config.persistence)
    return secret


@pytest.mark.parametrize("expanded", [False, True])
def test_cut_literal_preserves_recursive_action_controls_and_child_references(tmp_path, expanded):
    worktree = _make_worktree(tmp_path / "repo")
    secret = "e-SYNTHETIC-CUT-93827"
    config = _agent_config(worktree, redactor=Redactor(secret_values=[secret]),
                           checkpoint_root=tmp_path / "checkpoints")
    _cut_e_from_real_read(worktree, config)
    spec = {"task": "inspect e and " + secret, "context_mode": "semantic", "placement": "spread",
            "model_candidates": ["feature-model"], "authorized_providers": ["example-provider"],
            "requirements": {"required_capabilities": ["code_editing"],
                             "nested": {"model": "feature-model", "provider": "example-provider"}}}
    if expanded:
        spec["task"] += " e" * 4000
    calls = [
        {"name": "delegate", "arguments": {"child_task_id": "feature-e", "kind": "feature",
                                            "spec": spec}},
        {"name": "git_op", "arguments": {"op": "commit", "args": "e " + secret}},
        {"name": "repo_query", "arguments": {"action": "references", "method": "definition",
                                              "path": "feature-e.py", "query": "e " + secret}},
        {"name": "branch_history", "arguments": {"action": "tool", "task_id": "feature-e",
                                                  "ref": "tool:feature-e:1:1:0"}},
        {"name": "inspect_state", "arguments": {"task_id": "feature-e"}},
        {"name": "read_batch", "arguments": {"paths": ["feature-e.py"]}},
        {"name": "write_file", "arguments": {"path": "feature-e.py", "content": "e " + secret}},
    ]
    action = worker._parse_agent_action(json.dumps({"type": "tool_call", "calls": calls}))
    raw_action = worker._canonical_action_message(action)
    child = worker._child_result_lines({"status": "succeeded", "summary": "e " + secret + (
                                        " e" * 20000 if expanded else ""),
                                        "commits": ["e" * 40], "files_changed": ["feature-e.py"]})
    messages = [{"role": "system", "content": "system"}, raw_action,
                {"role": "user", "content": child}]
    checkpoint = worker._write_epoch_checkpoint(
        config, turn=1, epoch=1, provider_messages=messages, continuation_suffix=messages[1:],
        provider=None, model="feature-model", tools_sha256="e" * 64,
    )
    loaded = worker._load_epoch_checkpoint(config, checkpoint.checkpoint_ref, expect_task_id=True)
    parsed = worker._parse_agent_action(loaded.provider_messages[1]["content"])
    assert len(loaded.provider_messages[1]["content"].encode()) <= worker.MAX_ACTION_CONTENT_BYTES
    if expanded:
        assert parsed["calls"][0]["arguments"]["spec"]["task"].endswith("…[truncated]")
    expected_ids = worker._resume_child_task_ids([*messages, *messages[1:]])
    assert expected_ids == ["feature-e", "feature-e"]
    assert worker._resume_child_task_ids(loaded.full_messages) == expected_ids
    assert loaded.admitted_child_task_ids == expected_ids
    for original, safe in zip(action["calls"], parsed["calls"], strict=True):
        assert safe["name"] == original["name"]
        if safe["name"] == "delegate":
            assert safe["arguments"]["child_task_id"] == "feature-e"
            assert safe["arguments"]["kind"] == "feature"
            assert {k: v for k, v in safe["arguments"]["spec"].items() if k != "task"} == {
                k: v for k, v in spec.items() if k != "task"
            }
        for field in ("op", "action", "method", "path", "paths", "ref", "task_id"):
            assert safe["arguments"].get(field) == original["arguments"].get(field)
    safe_child = loaded.provider_messages[2]["content"]
    assert "status: succeeded" in safe_child and "commits: " + "e" * 40 in safe_child
    assert "files changed: feature-e.py" in safe_child and "summary: *** ***" in safe_child
    assert secret not in json.dumps(loaded.full_messages)
    assert raw_action == worker._canonical_action_message(action)
    assert loaded.cache_key.redacted
    assert loaded.cache_key.full_sha256 == worker._messages_sha256(loaded.full_messages)


def test_expanded_durable_observations_fit_before_all_checkpoint_publication(tmp_path, monkeypatch):
    from cambium import tools

    worktree = _make_worktree(tmp_path / "repo")
    secret = "e-SYNTHETIC-CUT-93827"
    cut = tools.READ_BATCH_MAX_BYTES_PER_FILE - len(tools.READ_TRUNCATION_MARKER.encode())
    (worktree / "source").write_text("x" * (cut - 1) + secret + "z" * 100)
    for name in ("a", "b"):
        (worktree / name).write_text("e " * 16384)
    monkeypatch.setenv("CAMBIUM_SESSION_ID", str(tmp_path))
    config = _agent_config(worktree, redactor=Redactor(secret_values=[secret]),
                           checkpoint_root=tmp_path / "checkpoints")
    actions = [json.dumps({"type": "tool_call", "name": "read_batch",
                           "arguments": {"paths": paths}}) for paths in (["source"], ["a", "b"])]
    router = _ScriptedRouter([*actions, '{"type":"finish","summary":"done","objective_met":true}'])
    result = asyncio.run(_drive_loop(config, worktree, router, _FakeWriter()))
    assert result["status"] == "succeeded", result.get("failure_reason")
    expected = tools._truncate_text(
        "--- a ---\n" + "e " * 16384 + "\n\n--- b ---\n" + "e " * 16384,
        tools.MAX_OUTPUT_BYTES, tools.OUTPUT_TRUNCATION_MARKER,
    )
    raw_observation = worker._tool_observation("read_batch", tools.ToolResult(True, expected))
    assert any(m["content"] == raw_observation for m in router.prompts[-1]["messages"])
    fitted = []
    for path in config.checkpoint_root.rglob("*.json"):
        ref = str(path.relative_to(config.checkpoint_root))
        if path.name.startswith("turn-"):
            messages = worker._load_turn_checkpoint(config, ref)["transcript"]
        else:
            checkpoint = worker._load_epoch_checkpoint(config, ref, expect_task_id=True)
            messages = checkpoint.full_messages
            assert checkpoint.cache_key.redacted
            assert checkpoint.cache_key.full_sha256 == worker._messages_sha256(messages)
            fork = replace(config, context_fork={"checkpoint_ref": ref})
            assert worker._resolve_fork_prefix(fork, [], "loopback-model") == (
                None, "checkpoint redacted"
            )
        for message in messages:
            worker._context_message(message, "readback")
            if "--- a ---" in message["content"]:
                fitted.append(message["content"])
    assert fitted and all(text.endswith("…[truncated]") for text in fitted)
    assert all(len(text.encode()) <= worker.MAX_OBSERVATION_BYTES for text in fitted)
    assert all(text.startswith("tool read_batch ok=True\n") for text in fitted)


@pytest.mark.parametrize("mode", ["normal", "bounded", "deferred", "summary"])
def test_cut_fragments_never_enter_checkpoints_but_remain_live(tmp_path, monkeypatch, mode):
    worktree = _make_worktree(tmp_path / "repo")
    secret = "SYNTHETIC-FRAGMENT-93827-ABCDEFGH"
    split = 17
    prefix, suffix = secret[:split], secret[split:]
    raw = (b"A" * (SHELL_OUTPUT_HEAD_BYTES - split) + secret.encode() + b"B" * 70000
           + secret.encode() + b"C" * (SHELL_OUTPUT_TAIL_BYTES - len(suffix)))
    (worktree / "payload.txt").write_bytes(raw)
    (worktree / "emit.py").write_text(
        "from pathlib import Path; import sys; sys.stdout.write(Path('payload.txt').read_text())"
    )
    monkeypatch.setenv("CAMBIUM_SESSION_ID", str(tmp_path))
    action = json.dumps({"type": "tool_call", "name": "run_shell",
                         "arguments": {"cmd": [sys.executable, "emit.py"]}})
    finish = '{"type":"finish","summary":"done","objective_met":true}'

    class ExcerptRouter(_SummaryFlushRouter):
        async def call(self, tier, prompt, *, model=None, budget_usd=None,
                       allow_model_substitution=False, max_call_budget_s=None):
            result = await super().call(
                tier, prompt, model=model, budget_usd=budget_usd,
                allow_model_substitution=allow_model_substitution,
                max_call_budget_s=max_call_budget_s,
            )
            if _is_summary_prompt(prompt):
                source = next(m["content"] for m in prompt["messages"]
                              if m["content"].startswith("tool run_shell"))
                assert prefix in source and secret not in source
                summary = json.loads(result.content)
                summary["outcome"] = "Observed prefix: " + prefix
                result.content = json.dumps(summary)
            return result

    options = {"context_reuse": True, "checkpoint_root": tmp_path / "checkpoints",
               "redactor": Redactor(secret_values=[secret])}
    if mode == "bounded":
        options.update(rolling_compact=False, max_transcript_chars=5000)
    elif mode in {"deferred", "summary"}:
        options.update(rolling_compact=True, rolling_compact_threshold_high=1)
    config = _agent_config(worktree, **options)
    if mode == "deferred":
        router = _SummaryFlushRouter(invalid_objective_summaries=2, responses=[action, finish])
    elif mode == "summary":
        router = ExcerptRouter(responses=[action, finish])
    else:
        router = _ScriptedRouter([action, finish])
    writer = _FakeWriter()
    outcome = asyncio.run(_drive_loop(config, worktree, router, writer))
    assert outcome["status"] == "succeeded", outcome.get("failure_reason")
    assert any(prefix in json.dumps(prompt) for prompt in router.prompts)
    if mode == "summary":
        live_summaries = [worker.parse_summary_message(message)
                          for message in router.prompts[-1]["messages"]]
        assert any(entry is not None and prefix in entry.outcome for entry in live_summaries)
    if mode == "normal":
        observation = next(m for m in router.prompts[1]["messages"]
                           if m["content"].startswith("tool run_shell"))
        worker._write_epoch_checkpoint(
            config, turn=3, epoch=3,
            provider_messages=[{"role": "system", "content": "system"}, observation],
            continuation_suffix=[observation], provider=None, model="loopback-model",
            tools_sha256="a" * 64,
        )
    paths = list((tmp_path / "checkpoints").rglob("*.json"))
    assert paths
    for path in paths:
        content = path.read_text()
        assert prefix not in content and suffix not in content, path
        if path.name.startswith("epoch-"):
            checkpoint = worker._load_epoch_checkpoint(
                config, str(path.relative_to(config.checkpoint_root)), expect_task_id=True
            )
            assert checkpoint.cache_key.redacted
            assert checkpoint.cache_key.full_sha256 == worker._messages_sha256(
                checkpoint.full_messages
            )
            fork = replace(config, context_fork={"checkpoint_ref": checkpoint.checkpoint_ref})
            assert worker._resolve_fork_prefix(fork, [], "loopback-model") == (
                None, "checkpoint redacted"
            )
    assert prefix not in json.dumps(writer.messages())
    assert suffix not in json.dumps(writer.messages())
    session = tmp_path / "operator"
    asyncio.run(_persist_loop_history(session, writer))
    operator = branch_history.query_branch_history(
        session, {"action": "transcript", "task_id": "loop-agent"}, redactor=config.redactor
    )
    assert prefix not in operator and suffix not in operator


@pytest.mark.parametrize("ambiguous", [False, True])
def test_completed_read_windows_ignore_requested_limit_in_live_loop(tmp_path, ambiguous):
    worktree = _make_worktree(tmp_path / "repo")
    (worktree / "a").write_text("alpha\n\n--- b ---\nquoted source\n" if ambiguous else "alpha\n")
    (worktree / "b").write_text("beta\n")
    actions = [json.dumps({"type": "tool_call", "name": "read_batch",
                           "arguments": {"paths": ["a", "b"], "limit": limit}})
               for limit in (10, 20, 30, 40, 50)]
    actions.append('{"type":"finish","summary":"done","objective_met":true}')
    router, writer = _ScriptedRouter(actions), _FakeWriter()
    result = asyncio.run(_drive_loop(_agent_config(worktree), worktree, router, writer))
    assert result["status"] == "failed" and result["no_progress_actions"] == 2
    assert sum(m.get("type") == "tool_event" for m in writer.messages()) == 3
    assert any(m["content"] == worker.REPEATED_EVIDENCE_DIRECTIVE
               for prompt in router.prompts for m in prompt["messages"])


def test_resumed_large_read_compares_model_visible_observation(tmp_path):
    worktree = _make_worktree(tmp_path / "repo")
    (worktree / "a").write_text("A" * 32768)
    (worktree / "b").write_text("B" * 32768)
    action = json.dumps({"type": "tool_call", "name": "read_batch",
                         "arguments": {"paths": ["a", "b"]}})
    checkpoint_root = tmp_path / "checkpoints"
    config = _agent_config(worktree, max_turns=1, context_reuse=True,
                           rolling_compact_threshold_high=1_000_000,
                           max_transcript_chars=1_000_000, checkpoint_root=checkpoint_root)
    paused = asyncio.run(_drive_loop(config, worktree, _ScriptedRouter([action]), _FakeWriter()))
    assert paused["status"] == "suspended"
    resumed_config = _agent_config(
        worktree, max_turns=5, context_reuse=True, checkpoint_root=checkpoint_root,
        rolling_compact_threshold_high=1_000_000, max_transcript_chars=1_000_000,
        resume={"checkpoint_ref": paused["checkpoint_ref"], "epoch": paused["epoch"],
                "child_ids": [], "child_usage": [], "child_results": [],
                "child_results_truncated": False, "workspace_changed": False,
                "rejection_feedback": None},
    )
    router = _ScriptedRouter([action, '{"type":"finish","summary":"done","objective_met":true}'])
    result = asyncio.run(_drive_loop(resumed_config, worktree, router, _FakeWriter()))
    assert result["status"] == "succeeded", result.get("failure_reason")
    assert any(m["content"] == worker.REPEATED_EVIDENCE_DIRECTIVE
               for prompt in router.prompts for m in prompt["messages"])


@pytest.mark.parametrize("mode", ["derived", "expansion"])
def test_response_projection_keeps_raw_wire_and_supervisor_budgets(tmp_path, monkeypatch, mode):
    worktree = _make_worktree(tmp_path / "repo")
    fragment = "SYNTHETIC-PARTIAL-93827"
    secret = fragment + "-original"
    redactor = Redactor(secret_values=[secret] if mode == "derived" else ["QZ"])
    config = _agent_config(worktree, redactor=redactor)
    if mode == "derived":
        config.persistence.observe_slice(secret, 0, len(fragment))
        response = "x" * (worker.MAX_RESPONSE_CHUNK_BYTES - 7) + fragment + " tail"
    else:
        response = "QZ" * (3 * 1024 * 1024 // 2)

    async def fake_work(*args, **kwargs):
        return {"status": "succeeded", "summary": "done", "response": response,
                "diff": "", "commits": [], "files_changed": [],
                "terminal_action": {"type": "finish", "summary": "done", "objective_met": True}}

    monkeypatch.setattr(worker, "do_work", fake_work)

    async def exercise():
        writer = _FakeWriter()
        outcome = await worker._run_task(
            writer, {"request_id": "projection-response"}, "loop-agent", 1,
            threading.Event(), config,
        )
        assert outcome["response"] == response
        await worker._emit_terminal_outcome(writer, outcome)
        chunks = [msg for msg in writer.messages() if msg["type"] == "response_chunk"]
        assert "".join(msg["text"] for msg in chunks) == response
        assert outcome["response_bytes"] == len(response.encode())
        runtime = object.__new__(_Runtime)
        runtime._redactor = redactor
        runtime._response_session_bytes = runtime._response_session_durable_bytes = 0
        runtime._event_append_lock = asyncio.Lock()
        runtime._store = EventStore(tmp_path / "events.db", redactor=redactor)
        observed = []
        runtime._on_event = observed.append
        state = SimpleNamespace(task_id="loop-agent", generation=1, run_rid="projection-response",
                                protocol_failure=None, envelope=None, sandbox_failure_reason=None,
                                loop=asyncio.get_running_loop(), turn=0)
        try:
            for msg in writer.messages():
                if msg["type"] == "response_chunk":
                    assert not await runtime._handle_response_chunk_message(state, msg)
                elif msg["type"] == "result_envelope":
                    await runtime._handle_result_message(state, msg)
            assert state.envelope["status"] == "succeeded" and state.protocol_failure is None
            durable = "".join(event["payload"]["text"] for event in observed
                              if event["kind"] == "response_chunk")
            assert state.response_bytes == len(response.encode())
            assert state.response_durable_bytes == len(durable.encode())
            assert "redaction_spans" not in json.dumps(observed)
            if mode == "derived":
                assert fragment not in durable
                assert durable == response.replace(fragment, "***")
            else:
                assert "QZ" not in durable and len(durable.encode()) == 4718592
        finally:
            runtime._store.close()
        assert (fragment.encode() if mode == "derived" else b"QZ") not in (
            tmp_path / "events.db"
        ).read_bytes()

    asyncio.run(exercise())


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
    def __init__(
        self,
        content: str,
        *,
        model: str = "loopback-model",
        usage: dict[str, int] | None = None,
        provider: str = "loopback-provider",
        latency_s: float = 0.01,
        fell_back_from: str | None = None,
    ) -> None:
        self.content = content
        self.model = model
        self.usage = usage or {"prompt_tokens": 7, "completion_tokens": 3, "total_tokens": 10}
        self.provider = provider
        self.latency_s = latency_s
        self.estimated_cost_usd = 0.0
        self.retry_after_s: float | None = None
        self.request_rate_status: str | None = None
        self.account_quota_owner: str | None = None
        self.prompt_prefix_bytes: int | None = None
        self.provider_cache_hit: bool | None = None
        self.fell_back_from = fell_back_from


class _ScriptedRouter:
    def declared_model(self, name: str) -> str:
        return ""

    def __init__(self, responses: list[str]) -> None:
        self.responses = list(responses)
        self.prompts: list[dict[str, Any]] = []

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
        if not self.responses:
            raise AssertionError("router call with no scripted response")
        return _FakeCallResult(self.responses.pop(0))


class _SummaryFlushRouter:
    """Router double that requires substitution authorization for summaries."""

    def __init__(
        self,
        *,
        all_providers_dead: bool = False,
        malformed_summaries: int = 0,
        unknown_field_summaries: int = 0,
        invalid_objective_summaries: int = 0,
        unknown_field_marker: str = "UNKNOWN-FIELD-9381",
        responses: list[str] | None = None,
    ) -> None:
        self.all_providers_dead = all_providers_dead
        self.malformed_summaries = malformed_summaries
        self.unknown_field_summaries = unknown_field_summaries
        self.invalid_objective_summaries = invalid_objective_summaries
        self.unknown_field_marker = unknown_field_marker
        self.responses = (
            list(responses)
            if responses is not None
            else ['{"type":"finish","summary":"done","objective_met":true}']
        )
        self.prompts: list[dict[str, Any]] = []
        self.max_call_budget_s: list[float | None] = []

    def declared_model(self, name: str) -> str:
        return ""

    async def call(
        self,
        tier: ProviderTier,
        prompt: dict[str, Any],
        *,
        model: str | None = None,
        budget_usd: float | None = None,
        allow_model_substitution: bool = False,
        max_call_budget_s: float | None = None,
    ) -> _FakeCallResult:
        del tier, model, budget_usd
        self.prompts.append(prompt)
        self.max_call_budget_s.append(max_call_budget_s)
        messages = prompt.get("messages")
        control_content = None
        if isinstance(messages, list):
            for message in reversed(messages):
                if (
                    isinstance(message, dict)
                    and isinstance(message.get("content"), str)
                    and message["content"].startswith("<cambium-summary-control>\n")
                ):
                    control_content = message["content"]
                    break
        if control_content is not None:
            if not allow_model_substitution:
                raise AssertionError("summary calls must authorize model substitution")
            if self.all_providers_dead:
                raise RuntimeError("all summary providers failed")
            if self.malformed_summaries:
                self.malformed_summaries -= 1
                return _FakeCallResult(
                    "{}{}",
                    model="healthy-model",
                    provider="healthy-substitute",
                    fell_back_from="dead-primary",
                )
            control = json.loads(
                control_content.removeprefix("<cambium-summary-control>\n").removesuffix(
                    "\n</cambium-summary-control>"
                )
            )
            if self.unknown_field_summaries:
                # Model-owned extra field outside the allowlisted summary
                # schema: summary_trunk must reject it, never strip or accept.
                self.unknown_field_summaries -= 1
                control.pop("repair", None)
                return _FakeCallResult(
                    json.dumps(
                        {
                            "type": "summary_entry",
                            "sequence": control["sequence"],
                            "source_sha256": control["source_sha256"],
                            "source_message_count": control["source_message_count"],
                            "through_turn": control["through_turn"],
                            "extra_instructions": self.unknown_field_marker,
                        },
                        sort_keys=True,
                        separators=(",", ":"),
                    ),
                    model="healthy-model",
                    provider="healthy-substitute",
                    fell_back_from="dead-primary",
                )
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
            if self.invalid_objective_summaries:
                self.invalid_objective_summaries -= 1
                summary["objective"] = {"invalid": "not a string"}
            return _FakeCallResult(
                json.dumps(summary, sort_keys=True, separators=(",", ":")),
                model="healthy-model",
                provider="healthy-substitute",
                fell_back_from="dead-primary",
            )
        if not self.responses:
            raise AssertionError("router call with no scripted response")
        return _FakeCallResult(
            self.responses.pop(0),
            model="dead-model",
            provider="dead-primary",
        )


class _LineageSummaryRouter(_SummaryFlushRouter):
    def __init__(self, responses: list[str], *, cache_identity: str = "old-lineage") -> None:
        super().__init__(responses=responses)
        self.cache_identity = cache_identity
        self.provider_lease: SimpleNamespace | None = None
        self.bindings: list[tuple[int, str, str, str]] = []
        self.rotations = 0

    def bind_provider(
        self,
        provider: str,
        model: str,
        *,
        root_task_id: str,
        cache_identity: str,
    ) -> None:
        self.bindings.append((len(self.prompts), provider, model, cache_identity))
        self.cache_identity = cache_identity
        self.provider_lease = SimpleNamespace(
            provider=provider,
            model=model,
            cache_identity=cache_identity,
            root_task_id=root_task_id,
        )

    def rotate_cache_identity(self) -> None:
        self.rotations += 1
        self.cache_identity = f"fresh-lineage-{self.rotations}"
        if self.provider_lease is not None:
            self.provider_lease = SimpleNamespace(
                **{**vars(self.provider_lease), "cache_identity": self.cache_identity}
            )


def _make_worktree(repo: Path, branch: str = "agent-loop") -> Path:
    repo.mkdir(parents=True)
    subprocess.run(["git", "init", "-b", "main", str(repo)], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "agent-loop-test"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "agent-loop@test"], check=True)
    (repo / "alpha.txt").write_text("alpha-content\n", encoding="utf-8")
    (repo / "beta.txt").write_text("beta-content\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "-A"], check=True, capture_output=True)
    subprocess.run(
        ["git", "-C", str(repo), "commit", "-m", "initial"], check=True, capture_output=True
    )
    worktree = repo.parent / "wt"
    subprocess.run(
        ["git", "-C", str(repo), "worktree", "add", "-b", branch, str(worktree), "main"],
        check=True,
        capture_output=True,
    )
    write_generation(worktree, 1)
    return worktree


def _agent_config(worktree: Path, **overrides: Any) -> worker.AgentConfig:
    values: dict[str, Any] = dict(
        task_id="loop-agent",
        generation=1,
        task="read the files and finish",
        worktree=worktree,
        base_commit=None,
        fanout_config={},
        max_turns=10,
        max_tokens=worker.DEFAULT_MAX_TOKENS,
        shell_permission=True,
        network_permission=False,
        heartbeat_interval_s=0.05,
        max_wall_s=60.0,
        checkpoint_root=None,
    )
    values.update(overrides)
    return worker.AgentConfig(**values)


async def _drive_loop(
    config: worker.AgentConfig,
    worktree: Path,
    router: _ScriptedRouter,
    writer: _FakeWriter | None = None,
    run_request_id: str | None = None,
) -> dict[str, Any]:
    return await worker._run_agent_loop(
        config=config,
        router=router,  # type: ignore[arg-type]  # duck-typed Diffundo
        tier=ProviderTier.FAST,
        model="loopback-model",
        worktree=worktree,
        writer=writer,  # type: ignore[arg-type]
        stop=threading.Event(),
        progress=worker.AgentProgress(),
        run_request_id=run_request_id,
    )


async def _persist_loop_history(session: Path, writer: _FakeWriter) -> None:
    """Persist actual worker messages through their supervisor event handlers."""
    store = EventStore(session / ".cambium" / "events.db")

    async def emit(kind: str, **payload: Any) -> None:
        store.append(
            {
                "kind": kind,
                "payload": payload,
                "task_id": payload.get("task_id"),
                "generation": payload.get("generation"),
            }
        )

    runtime = cast(Any, SimpleNamespace(emit=emit))
    state = cast(Any, SimpleNamespace(task_id="loop-agent", generation=1, turn=0))
    try:
        for message in writer.messages():
            if message["type"] == "tool_event":
                await _Runtime._handle_tool_or_pong_message(runtime, state, message)
            elif message["type"] == "checkpoint":
                await _Runtime._handle_checkpoint_message(runtime, state, message)
    finally:
        store.close()


def test_context_redactor_reaches_secret_fields_in_nested_containers() -> None:
    cases = (
        ('access_token = "assignment-secret"', 'access_token = "***"'),
        ('{"refresh_token": "quoted-key-secret"}', '{"refresh_token": "***"}'),
        ('PROBE = {"id_token": "container-secret"}', 'PROBE = {"id_token": "***"}'),
        (
            'PROBE = ["safe", {"metadata": {"refresh_token": "list-secret"}}]',
            'PROBE = ["safe", {"metadata": {"refresh_token": "***"}}]',
        ),
    )
    redactor = Redactor()
    for source, expected in cases:
        assert redactor.redact_escaped(source) == expected


def test_session_redactor_reaches_shell_spills_and_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    worktree = _make_worktree(tmp_path / "repo")
    monkeypatch.setenv("CAMBIUM_SESSION_ID", str(tmp_path))
    marker = "SYNTHETIC-REGISTERED-ONLY-93827"
    assert Redactor().redact(marker) == marker
    redactor = Redactor(secret_values=[marker])
    (worktree / "emit_check.py").write_text(
        "import unittest\nclass Check(unittest.TestCase):\n"
        f" def test_output(self):\n  print('head ' + {marker!r})\n"
        f"  print('z'*18000)\n  print('tail ' + {marker!r})\n"
    )
    config = _agent_config(
        worktree, checkpoint_root=tmp_path / ".cambium/checkpoints", redactor=redactor
    )
    call = {
        "name": "run_shell",
        "arguments": {
            "cmd": [sys.executable, "-m", "unittest", "emit_check"],
        },
    }
    writer = _FakeWriter()

    class HistoryRouter(_ScriptedRouter):
        async def call(
            self,
            tier: ProviderTier,
            prompt: dict[str, Any],
            *,
            model: str | None = None,
            budget_usd: float | None = None,
            allow_model_substitution: bool = False,
        ) -> _FakeCallResult:
            if len(self.prompts) == 1:
                await _persist_loop_history(tmp_path, writer)
                # Legacy checkpoints may contain unredacted registered values.
                path = tmp_path / ".cambium/checkpoints/loop-agent/turn-001.json"
                checkpoint_text = path.read_text()
                assert marker not in checkpoint_text
                assert marker.encode() not in (tmp_path / ".cambium/events.db").read_bytes()
                payload = json.loads(checkpoint_text)
                observation = next(
                    message
                    for message in payload["transcript"]
                    if message["content"].startswith("tool run_shell")
                )
                observation["content"] = observation["content"].replace(
                    "\n", f"\nlegacy evidence: {marker}\n", 1
                )
                path.write_text(json.dumps(payload))
            return await super().call(
                tier,
                prompt,
                model=model,
                budget_usd=budget_usd,
                allow_model_substitution=allow_model_substitution,
            )

    router = HistoryRouter(
        [
            json.dumps({"type": "tool_call", "calls": [call]}),
            json.dumps(
                {
                    "name": "branch_history",
                    "arguments": {"action": "tool", "ref": "tool:loop-agent:1:1:0"},
                }
            ),
            '{"type":"finish","summary":"evidence retrieved","objective_met":true}',
        ]
    )
    outcome = asyncio.run(_drive_loop(config, worktree, router, writer))

    assert outcome["status"] == "succeeded", outcome
    artifacts = list((tmp_path / ".cambium/spill").glob("*.txt"))
    assert len(artifacts) == 1
    for artifact in artifacts:
        raw = artifact.read_bytes()
        assert marker.encode() not in raw
        assert b"head ***" in raw and b"tail ***" in raw
    assert all(marker in json.dumps(prompt) for prompt in router.prompts[1:])
    assert f"head {marker}" in json.dumps(router.prompts[1])
    assert f"tail {marker}" in json.dumps(router.prompts[1])
    assert marker not in json.dumps(writer.messages())
    history_observation = next(
        message["content"]
        for message in router.prompts[2]["messages"]
        if message["content"].startswith("tool branch_history")
    )
    assert "tool branch_history ok=True" in history_observation
    assert f"legacy evidence: {marker}" in history_observation
    assert "tool_output_artifact:" in history_observation


def test_split_shell_secret_stays_raw_live_but_safe_in_both_checkpoint_types(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("CAMBIUM_SESSION_ID", str(tmp_path))
    marker = "SYNTHETIC-FRAGMENT-93827-ABCDEFGH"
    split = 17
    marker_prefix, marker_suffix = marker[:split], marker[split:]
    redactor = Redactor(secret_values=[marker])
    worktree = _make_worktree(tmp_path / "repo")
    config = _agent_config(
        worktree,
        checkpoint_root=tmp_path / ".cambium/checkpoints",
        redactor=redactor,
    )
    script = (
        f"import sys;m={marker_prefix!r}+{marker_suffix!r};"
        f"sys.stdout.write('A'*{SHELL_OUTPUT_HEAD_BYTES - split}"
        f"+m+'B'*70000+m+'C'*{SHELL_OUTPUT_TAIL_BYTES - (len(marker) - split)})"
    )
    action = {
        "type": "tool_call",
        "calls": [
            {
                "name": "run_shell",
                "arguments": {"cmd": [sys.executable, "-c", script]},
            }
        ],
    }
    writer = _FakeWriter()
    router = _ScriptedRouter(
        [json.dumps(action), '{"type":"finish","summary":"done","objective_met":true}']
    )
    outcome = asyncio.run(_drive_loop(config, worktree, router, writer))

    assert outcome["status"] == "succeeded", outcome
    provider_observation = next(
        message["content"]
        for message in router.prompts[1]["messages"]
        if message["content"].startswith("tool run_shell")
    )
    assert marker_prefix in provider_observation and marker_suffix in provider_observation
    assert marker not in provider_observation
    turn_checkpoint = tmp_path / ".cambium/checkpoints/loop-agent/turn-001.json"
    transcript = json.loads(turn_checkpoint.read_text())["transcript"]
    observation = next(
        message["content"]
        for message in transcript
        if message["content"].startswith("tool run_shell")
    )
    assert marker[:split] not in observation and marker[split:] not in observation
    spills = list((tmp_path / ".cambium/spill").glob("*.txt"))
    assert len(spills) == 1
    assert marker.encode() not in spills[0].read_bytes()
    context_events = [
        message for message in writer.messages() if message["type"] == "context_checkpoint"
    ]
    assert context_events and context_events[-1]["cache_key"]["redacted"] is True
    checkpoint = worker._load_epoch_checkpoint(
        config, context_events[-1]["checkpoint_ref"], expect_task_id=True
    )
    assert checkpoint.cache_key.redacted is True
    fork_config = _agent_config(
        worktree,
        checkpoint_root=config.checkpoint_root,
        context_fork={"checkpoint_ref": checkpoint.checkpoint_ref},
    )
    assert worker._resolve_fork_prefix(fork_config, [], "loopback-model") == (
        None,
        "checkpoint redacted",
    )


def test_terminal_model_response_is_redacted_at_supervisor_boundary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    marker = "QZ"
    raw_response = marker * (3 * 1024 * 1024 // len(marker))
    worktree = _make_worktree(tmp_path / "repo")
    config = _agent_config(worktree, redactor=Redactor(secret_values=[marker]))
    writer = _FakeWriter()

    async def fake_do_work(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
        return {
            "status": "succeeded",
            "failure_reason": None,
            "summary": "done",
            "response": raw_response,
            "diff": "",
            "commits": [],
            "files_changed": [],
            "diff_truncated": False,
            "terminal_action": {"type": "finish", "summary": "done"},
        }

    monkeypatch.setattr(worker, "do_work", fake_do_work)

    async def exercise() -> None:
        outcome = await worker._run_task(
            writer,
            {"request_id": "synthetic-response"},
            "loop-agent",
            1,
            threading.Event(),
            config,
        )
        assert outcome["response"] == raw_response
        await worker._emit_terminal_outcome(writer, outcome)

    asyncio.run(exercise())
    messages = writer.messages()
    chunks = [message for message in messages if message["type"] == "response_chunk"]
    assert chunks and marker in "".join(message["text"] for message in chunks)

    runtime = object.__new__(_Runtime)
    runtime._redactor = config.redactor
    runtime._response_session_bytes = 0
    runtime._response_session_durable_bytes = 0
    emitted: list[tuple[str, dict[str, Any]]] = []

    async def emit(kind: str, **payload: Any) -> None:
        emitted.append((kind, payload))

    runtime.emit = emit
    state = SimpleNamespace(
        task_id="loop-agent",
        generation=1,
        run_rid="synthetic-response",
        protocol_failure=None,
        envelope=None,
    )
    async def deliver_chunks() -> None:
        for message in chunks:
            assert not await _Runtime._handle_response_chunk_message(runtime, state, message)

    asyncio.run(deliver_chunks())
    assert state.response_redaction_done
    expected_bytes = len(config.redactor.redact_escaped(raw_response).encode("utf-8"))
    assert state.response_durable_bytes == expected_bytes == 4_718_592
    assert state.response_bytes == len(raw_response.encode("utf-8"))


def test_tool_command_metadata_redacts_before_the_display_cap(tmp_path: Path) -> None:
    marker = "SYNTHETIC-COMMAND-93827-" + "x" * 180
    config = _agent_config(
        _make_worktree(tmp_path / "repo"),
        redactor=Redactor(secret_values=[marker]),
    )
    writer = _FakeWriter()

    asyncio.run(
        worker._emit_tool_event(
            writer,
            config,
            "run_shell",
            {"cmd": ["x" * (worker.MAX_CMD_BYTES - 12) + marker]},
            1,
            worker.ToolResult(ok=True),
        )
    )

    command = writer.messages()[0]["cmd"]
    assert len(command.encode()) <= worker.MAX_CMD_BYTES
    assert marker not in command
    assert "***" in command


def _is_summary_prompt(prompt: dict[str, Any]) -> bool:
    messages = prompt.get("messages")
    if not isinstance(messages, list):
        return False
    return any(
        isinstance(message, dict)
        and isinstance(message.get("content"), str)
        and message["content"].startswith("<cambium-summary-control>\n")
        for message in messages
    )


def _summary_control(prompt: dict[str, Any]) -> dict[str, Any]:
    messages = prompt["messages"]
    content = next(
        message["content"]
        for message in reversed(messages)
        if isinstance(message, dict)
        and isinstance(message.get("content"), str)
        and message["content"].startswith("<cambium-summary-control>\n")
    )
    return json.loads(
        content.removeprefix("<cambium-summary-control>\n").removesuffix(
            "\n</cambium-summary-control>"
        )
    )


def test_summary_retry_records_every_served_call(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    worktree = _make_worktree(repo)
    config = _agent_config(
        worktree,
        context_reuse=True,
        rolling_compact=True,
        rolling_compact_threshold_high=1,
        checkpoint_root=tmp_path / "checkpoints",
        max_turns=10,
    )
    writer = _FakeWriter()
    router = _SummaryFlushRouter(
        malformed_summaries=2,
        responses=[
            '{"type":"tool_call","name":"read_batch","arguments":{"paths":["alpha.txt"]}}',
            '{"type":"finish","summary":"done","objective_met":true}',
        ],
    )

    outcome = asyncio.run(
        _drive_loop(config, worktree, router, writer, "summary-usage")  # type: ignore[arg-type]
    )

    assert outcome["status"] == "succeeded"

    summary_calls = sum(1 for prompt in router.prompts if _is_summary_prompt(prompt))
    usage_events = [message for message in writer.messages() if message["type"] == "usage_event"]
    summary_usage_events = [event for event in usage_events if event.get("call_kind") == "summary"]

    # The malformed first summary response is served and then retried; both
    # attempts were paid for, so both must be recorded exactly once.
    assert summary_calls == 2
    assert len(summary_usage_events) == summary_calls
    assert len(usage_events) == len(router.prompts)
    deferred = [
        message for message in writer.messages() if message["type"] == "compaction_deferred"
    ]
    assert deferred == [
        {
            "type": "compaction_deferred",
            "request_id": "summary-usage",
            "task_id": "loop-agent",
            "generation": 1,
            "epoch": 1,
            "reason": "summary response must be exactly one JSON object",
        }
    ]
    assert not any(message["type"] == "compaction_failed" for message in writer.messages())


def test_summary_unknown_field_retry_succeeds_after_one_correction(
    tmp_path: Path,
) -> None:
    """One unknown-field summary is retried with corrective feedback, then folds."""
    repo = tmp_path / "repo"
    worktree = _make_worktree(repo)
    config = _agent_config(
        worktree,
        context_reuse=True,
        rolling_compact=True,
        rolling_compact_threshold_high=1,
        checkpoint_root=tmp_path / "checkpoints",
        max_turns=10,
    )
    writer = _FakeWriter()
    router = _SummaryFlushRouter(
        unknown_field_summaries=1,
        responses=[
            '{"type":"tool_call","name":"read_batch","arguments":{"paths":["alpha.txt"]}}',
            '{"type":"finish","summary":"done","objective_met":true}',
        ],
    )

    outcome = asyncio.run(
        _drive_loop(config, worktree, router, writer, "summary-unknown-field")  # type: ignore[arg-type]
    )

    assert outcome["status"] == "succeeded", outcome
    summary_prompts = [prompt for prompt in router.prompts if _is_summary_prompt(prompt)]
    # Exactly one retry through the existing corrective-feedback machinery.
    assert len(summary_prompts) == 2
    assert "repair" not in _summary_control(summary_prompts[0])
    repair = _summary_control(summary_prompts[1])["repair"]
    assert "summary response contains unknown fields" in repair
    assert 'non-empty string "objective" and "outcome"' in repair
    assert '"open_items":[]' in repair
    # Both served summary calls were paid for and recorded exactly once.
    usage_events = [message for message in writer.messages() if message["type"] == "usage_event"]
    summary_usage_events = [event for event in usage_events if event.get("call_kind") == "summary"]
    assert len(summary_usage_events) == 2
    assert len(usage_events) == len(router.prompts)
    messages = writer.messages()
    assert any(message["type"] == "context_checkpoint" for message in messages)
    assert not any(message["type"] == "compaction_deferred" for message in messages)
    assert not any(message["type"] == "compaction_failed" for message in messages)


def test_content_flagged_summary_retry_preserves_raw_context_but_checkpoints_redact(
    tmp_path: Path,
) -> None:
    marker = "SYNTHETIC-SUMMARY-CONTEXT-93827"
    worktree = _make_worktree(tmp_path / "repo")
    (worktree / "alpha.txt").write_text(f"quote: {marker}\n", encoding="utf-8")
    redactor = Redactor(secret_values=[marker])
    config = _agent_config(
        worktree,
        context_reuse=True,
        rolling_compact=True,
        rolling_compact_threshold_high=1,
        checkpoint_root=tmp_path / "checkpoints",
        redactor=redactor,
        task=f"inspect {marker}",
        max_turns=10,
    )

    class ContentFlagged(Exception):
        outcome = "content_flagged"

    class ContentFlaggedRouter(_SummaryFlushRouter):
        def __init__(self) -> None:
            super().__init__(
                responses=[
                    '{"type":"tool_call","name":"read_batch",'
                    '"arguments":{"paths":["alpha.txt"]}}',
                    '{"type":"finish","summary":"done","objective_met":true}',
                ]
            )
            self.flagged = False

        async def call(
            self,
            tier: ProviderTier,
            prompt: dict[str, Any],
            *,
            model: str | None = None,
            budget_usd: float | None = None,
            allow_model_substitution: bool = False,
            max_call_budget_s: float | None = None,
        ) -> _FakeCallResult:
            if _is_summary_prompt(prompt) and not self.flagged:
                self.flagged = True
                self.prompts.append(prompt)
                self.max_call_budget_s.append(max_call_budget_s)
                raise ContentFlagged("synthetic policy rejection")
            result = await super().call(
                tier,
                prompt,
                model=model,
                budget_usd=budget_usd,
                allow_model_substitution=allow_model_substitution,
                max_call_budget_s=max_call_budget_s,
            )
            if _is_summary_prompt(prompt):
                summary = json.loads(result.content)
                summary["objective"] = marker
                summary["outcome"] = f"quoted {marker}"
                result.content = json.dumps(summary, sort_keys=True, separators=(",", ":"))
            return result

    writer = _FakeWriter()
    router = ContentFlaggedRouter()
    outcome = asyncio.run(_drive_loop(config, worktree, router, writer))

    assert outcome["status"] == "succeeded", outcome
    summary_prompts = [prompt for prompt in router.prompts if _is_summary_prompt(prompt)]
    assert len(summary_prompts) == 2
    assert summary_prompts[0] == summary_prompts[1]
    assert marker in json.dumps(summary_prompts[0])
    agent_prompts = [prompt for prompt in router.prompts if not _is_summary_prompt(prompt)]
    assert f"objective: inspect {marker}" in json.dumps(agent_prompts[0])
    assert marker in json.dumps(agent_prompts[1])
    checkpoints = list((tmp_path / "checkpoints").rglob("*.json"))
    assert checkpoints and all(marker not in path.read_text() for path in checkpoints)
    emitted = writer.messages()
    assert marker not in json.dumps(emitted)
    epoch_events = [message for message in emitted if message["type"] == "context_checkpoint"]
    assert epoch_events and all(message["cache_key"]["redacted"] for message in epoch_events)


@pytest.mark.parametrize(
    "invalid_field", ["unknown_field_summaries", "invalid_objective_summaries"]
)
def test_repeated_invalid_summaries_pause_with_resumable_work(
    tmp_path: Path, invalid_field: str
) -> None:
    """Persistent unknown-field summaries are never accepted or stripped."""
    repo = tmp_path / "repo"
    worktree = _make_worktree(repo)
    checkpoint_root = tmp_path / "checkpoints"
    config = _agent_config(
        worktree,
        context_reuse=True,
        rolling_compact=True,
        rolling_compact_threshold_high=1,
        checkpoint_root=checkpoint_root,
        max_turns=10,
    )
    writer = _FakeWriter()
    (worktree / "alpha.txt").write_text("preserved tracked progress\n", encoding="utf-8")
    (worktree / "unfinished.bin").write_bytes(b"\x00preserved-untracked\xff")
    identity = worker._workspace_hash(worktree)
    def tool_call(path: str) -> str:
        return json.dumps(
            {"type": "tool_call", "name": "read_batch", "arguments": {"paths": [path]}}
        )

    router = _SummaryFlushRouter(
        **{invalid_field: 6},
        responses=[
            tool_call("alpha.txt"),
            tool_call("beta.txt"),
            tool_call("alpha.txt"),
        ],
    )

    outcome = asyncio.run(
        _drive_loop(config, worktree, router, writer, "summary-unknown-field")  # type: ignore[arg-type]
    )

    assert outcome["status"] == "suspended", outcome
    assert outcome["suspension_reason"] == "compaction"
    allowlisted = (
        "summary response contains unknown fields; use only the requested schema fields"
        if invalid_field == "unknown_field_summaries"
        else "summary entry objective must be a string"
    )
    assert outcome["failure_reason"] == allowlisted
    deferred = [
        message for message in writer.messages() if message["type"] == "compaction_deferred"
    ]
    assert [message["reason"] for message in deferred] == [allowlisted, allowlisted]
    assert not any(message["type"] == "compaction_failed" for message in writer.messages())
    summary_prompts = [prompt for prompt in router.prompts if _is_summary_prompt(prompt)]
    assert len(summary_prompts) == 4
    # Every retried fold carries the corrective feedback for the extra field.
    for prompt in summary_prompts[1::2]:
        assert allowlisted in _summary_control(prompt)["repair"]
    summary_usage_events = [
        message
        for message in writer.messages()
        if message["type"] == "usage_event" and message.get("call_kind") == "summary"
    ]
    assert len(summary_usage_events) == 4
    assert outcome["usage"]["total_tokens"] == 10 * len(router.prompts)
    checkpoint = worker._load_turn_checkpoint(config, outcome["checkpoint_ref"])
    assert checkpoint["consecutive_compaction_deferrals"] == 2
    assert checkpoint["usage"] == outcome["usage"]
    assert worker._workspace_hash(worktree) == identity
    assert (worktree / "unfinished.bin").read_bytes() == b"\x00preserved-untracked\xff"
    resumed_config = _agent_config(
        worktree,
        context_reuse=True,
        rolling_compact=True,
        rolling_compact_threshold_high=1,
        checkpoint_root=checkpoint_root,
        resume={
            "checkpoint_ref": outcome["checkpoint_ref"],
            "epoch": outcome["epoch"],
            "child_results": [],
            "child_ids": [],
            "child_usage": [],
            "child_results_truncated": False,
            "workspace_changed": False,
            "rejection_feedback": None,
        },
    )
    checkpoint_path = checkpoint_root / outcome["checkpoint_ref"]
    saved_payload = json.loads(checkpoint_path.read_text())
    prior_commits = [subprocess.check_output(
        ["git", "-C", str(worktree), "rev-parse", "HEAD"], text=True
    ).strip()]
    saved_payload["commits_so_far"] = prior_commits
    checkpoint_path.write_text(json.dumps(saved_payload))
    # A resumed fold can fail before making any agent call. It must update
    # usage on the same completed-turn checkpoint, not invent a completed turn.
    still_invalid = _SummaryFlushRouter(**{invalid_field: 2}, responses=[])
    paused_again = asyncio.run(
        _drive_loop(resumed_config, worktree, still_invalid, _FakeWriter())
    )
    assert paused_again["status"] == "suspended", paused_again
    assert all(_is_summary_prompt(prompt) for prompt in still_invalid.prompts)
    assert len(still_invalid.prompts) == 2
    assert paused_again["turn"] == outcome["turn"]
    assert paused_again["checkpoint_ref"] == outcome["checkpoint_ref"]
    assert paused_again["usage"]["total_tokens"] == outcome["usage"]["total_tokens"] + 20
    repeated_checkpoint = worker._load_turn_checkpoint(config, outcome["checkpoint_ref"])
    assert repeated_checkpoint["turn"] == checkpoint["turn"]
    assert repeated_checkpoint["transcript"] == checkpoint["transcript"]
    assert repeated_checkpoint["usage"] == paused_again["usage"]
    assert repeated_checkpoint["commits_so_far"] == prior_commits
    resumed_router = _SummaryFlushRouter()
    resumed = asyncio.run(
        _drive_loop(resumed_config, worktree, resumed_router, _FakeWriter())
    )
    assert resumed["status"] == "succeeded", resumed
    assert resumed["turn"] == outcome["turn"] + 1
    assert resumed["commits_so_far"] == prior_commits
    assert len(resumed_router.prompts) == 2  # One successful fold, then finish.
    assert resumed["usage"]["total_tokens"] == paused_again["usage"]["total_tokens"] + 20
    assert worker._workspace_hash(worktree) == identity
    # The rejected model-owned field never reaches durable summary state.
    assert not any(message["type"] == "context_checkpoint" for message in writer.messages())
    persisted = (
        path.read_text(encoding="utf-8")
        for path in checkpoint_root.glob("**/*.json")
        if path.is_file()
    )
    assert not any("UNKNOWN-FIELD-9381" in payload for payload in persisted)


def test_workspace_resume_identity_excludes_only_supervisor_fence_files(tmp_path: Path) -> None:
    worktree = _make_worktree(tmp_path / "repo")
    identity = worker._workspace_hash(worktree)
    write_generation(worktree, 2)
    assert worker._workspace_hash(worktree) == identity
    user_file = worktree / ".cambium/user.bin"
    user_file.write_bytes(b"\x00user-state\xff")
    changed = worker._workspace_hash(worktree)
    assert changed != identity
    user_file.write_bytes(b"\x00changed-state\xff")
    assert worker._workspace_hash(worktree) != changed


def test_turn_checkpoint_rejects_another_task_with_same_sanitized_id(tmp_path: Path) -> None:
    worktree = _make_worktree(tmp_path / "repo")
    checkpoint_root = tmp_path / "session/.cambium/checkpoints"
    original = _agent_config(worktree, task_id="a/b", checkpoint_root=checkpoint_root)
    other = _agent_config(worktree, task_id="a_b", checkpoint_root=checkpoint_root)
    path = worker._write_checkpoint_file(
        original, 1, [{"role": "user", "content": "only task a/b owns this"}], {}, [],
        no_progress_actions=0,
    )
    assert path is not None
    ref = path.relative_to(checkpoint_root).as_posix()
    with pytest.raises(worker.ContextForkError, match="task_id mismatch"):
        worker._load_turn_checkpoint(other, ref)
    runtime = _Runtime(tmp_path / "session", None)
    assert asyncio.run(runtime._checkpoint_resume_payload({
        "task_id": "a_b", "worktree_path": str(worktree),
    })) is None


@pytest.mark.parametrize("batch_size", [1, 3])
def test_failed_compaction_at_context_limit_pauses_before_next_agent_call(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, batch_size: int
) -> None:
    worktree = _make_worktree(tmp_path / "repo")
    config = _agent_config(
        worktree,
        context_reuse=True,
        rolling_compact=True,
        rolling_compact_threshold_high=10_000_000,
        checkpoint_root=tmp_path / "checkpoints",
    )
    monkeypatch.setattr(worker, "MAX_CONTEXT_MESSAGES", 4)
    router = _SummaryFlushRouter(
        invalid_objective_summaries=2,
        responses=[json.dumps({
            "type": "tool_call",
            "calls": [
                {"name": "read_batch", "arguments": {"paths": ["alpha.txt"]}}
                for _ in range(batch_size)
            ],
        })],
    )
    writer = _FakeWriter()
    outcome = asyncio.run(_drive_loop(config, worktree, router, writer))
    assert outcome["status"] == "suspended", outcome
    assert len(router.prompts) == 3  # One agent call and two summary attempts.
    checkpoint = worker._load_turn_checkpoint(config, outcome["checkpoint_ref"])
    assert checkpoint["usage"] == outcome["usage"]
    assert not any(message["type"] == "compaction_failed" for message in writer.messages())


def test_redacted_checkpoint_suspends_and_resumes_semantically(tmp_path: Path) -> None:
    worktree = _make_worktree(tmp_path / "repo")
    checkpoint_root = tmp_path / ".cambium/checkpoints"
    redactor = Redactor()
    task = "Keep source_session=source_session in mind while inspecting the files."
    config = _agent_config(
        worktree,
        task=task,
        checkpoint_root=checkpoint_root,
        context_reuse=True,
        redactor=redactor,
    )
    delegate = json.dumps(
        {
            "type": "tool_call",
            "name": "delegate",
            "arguments": {
                "child_task_id": "child-1",
                "spec": {
                    "task": "Inspect the files and report findings.",
                    "context_mode": "semantic",
                    "placement": "spread",
                },
            },
        }
    )
    writer = _FakeWriter()
    router = _LineageSummaryRouter([delegate])

    suspended = asyncio.run(
        _drive_loop(config, worktree, cast(_ScriptedRouter, router), writer)
    )

    assert suspended["status"] == "suspended", suspended
    assert "context_suspend_failed: checkpoint redacted" != suspended["failure_reason"]
    checkpoint = worker._load_epoch_checkpoint(
        config, suspended["checkpoint_ref"], expect_task_id=True
    )
    assert checkpoint.cache_key.redacted is True
    assert "source_session=source_session" in json.dumps(router.prompts[0])
    persisted = json.dumps(checkpoint.full_messages)
    assert "source_session=***" in persisted
    assert "source_session=source_session" not in persisted
    checkpoint_events = [
        message
        for message in writer.messages()
        if message["type"] in {"context_checkpoint", "context_epoch_advanced"}
    ]
    assert checkpoint_events
    assert checkpoint_events[-1]["cache_key"]["redacted"] is True

    fork_config = _agent_config(
        worktree,
        checkpoint_root=checkpoint_root,
        context_fork={"checkpoint_ref": checkpoint.checkpoint_ref},
    )
    assert worker._resolve_fork_prefix(fork_config, [], "loopback-model") == (
        None,
        "checkpoint redacted",
    )
    compatible, reason = worker._fork_cache_compatible(
        {"fanout_config": {}},
        {"cache_key": asdict(checkpoint.cache_key)},
        frozenset(),
    )
    assert not compatible and reason == "checkpoint redacted"

    resume = {
        "checkpoint_ref": checkpoint.checkpoint_ref,
        "epoch": checkpoint.epoch,
        "child_ids": ["child-1"],
        "child_usage": [None],
        "child_results": [{"status": "succeeded", "summary": "child complete"}],
        "child_results_truncated": False,
        "workspace_changed": False,
        "rejection_feedback": "",
    }
    resumed_config = _agent_config(
        worktree,
        task=task,
        checkpoint_root=checkpoint_root,
        redactor=redactor,
        resume=resume,
    )
    resumed_router = _LineageSummaryRouter(
        ['{"type":"finish","summary":"resumed semantically","objective_met":true}'],
        cache_identity=checkpoint.cache_key.cache_identity,
    )
    resumed_writer = _FakeWriter()
    resumed = asyncio.run(
        _drive_loop(
            resumed_config,
            worktree,
            cast(_ScriptedRouter, resumed_router),
            resumed_writer,
        )
    )

    assert resumed["status"] == "succeeded", resumed
    resumed_checkpoint_events = [
        message
        for message in resumed_writer.messages()
        if message["type"] in {"context_checkpoint", "context_epoch_advanced"}
    ]
    assert resumed_checkpoint_events
    assert resumed_checkpoint_events[-1]["cache_key"]["redacted"] is True
    resumed_checkpoint_refs = [
        message["checkpoint_ref"]
        for message in resumed_checkpoint_events
        if message.get("checkpoint_ref")
    ]
    assert resumed_checkpoint_refs
    resumed_checkpoint = worker._load_epoch_checkpoint(
        resumed_config, resumed_checkpoint_refs[-1], expect_task_id=True
    )
    assert resumed_checkpoint.cache_key.redacted is True
    resumed_fork_config = _agent_config(
        worktree,
        checkpoint_root=checkpoint_root,
        context_fork={"checkpoint_ref": resumed_checkpoint.checkpoint_ref},
    )
    assert worker._resolve_fork_prefix(resumed_fork_config, [], "loopback-model") == (
        None,
        "checkpoint redacted",
    )
    compatible, reason = worker._fork_cache_compatible(
        {"fanout_config": {}},
        {"cache_key": asdict(resumed_checkpoint.cache_key)},
        frozenset(),
    )
    assert not compatible and reason == "checkpoint redacted"
    assert resumed_router.rotations == 1
    assert resumed_router.cache_identity != checkpoint.cache_key.cache_identity
    assert len(resumed_router.bindings) == 1
    assert resumed_router.bindings[0][0] == 1  # bound only after the semantic request
    resumed_prompt = json.dumps(resumed_router.prompts[0])
    assert "source_session=***" in resumed_prompt
    assert "source_session=source_session" in resumed_prompt


# ---------------------------------------------------------------------------
# Direct tool action reaches completion without a plan-only turn
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Transcript summarization (pure function)
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Feedback loop: lint diagnostics from write_file reach the transcript
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Heartbeat drain: _run_task does not block on a heartbeat that sleeps long
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Publish scan: incidental cache/build artifacts never block or enter the commit
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Tool progress delivery: a backpressured consumer never blocks or fails
# the tool, and the newest tail is always the last emitted delta


def test_zero_token_budget_is_unlimited_and_positive_budget_still_stops(
    tmp_path: Path,
) -> None:
    worktree = _make_worktree(tmp_path / "repo")
    responses = [
        json.dumps(
            {
                "type": "tool_call",
                "calls": [
                    {"name": "read_batch", "arguments": {"paths": ["alpha.txt"]}}
                ],
            }
        ),
        '{"type":"finish","summary":"done","objective_met":true}',
    ]

    def _loop_state_budget(prompt: dict[str, Any]) -> str:
        """Return the budget field from the prompt's loop-state tail."""
        for message in prompt.get("messages", []):
            content = message.get("content", "")
            if isinstance(content, str) and content.startswith("<cambium-loop-state>"):
                header = content.split("\n", 1)[0]
                fields = dict(
                    field.split("=", 1) for field in header[len("<cambium-loop-state>") :].split()
                )
                return fields["budget"]
        raise AssertionError(f"no loop-state message in prompt: {json.dumps(prompt)[:400]}")

    unlimited_router = _ScriptedRouter(responses)
    unlimited = asyncio.run(
        _drive_loop(_agent_config(worktree, max_tokens=0), worktree, unlimited_router)
    )

    assert unlimited["status"] == "succeeded", unlimited
    assert len(unlimited_router.prompts) == 2
    assert unlimited["usage"]["total_tokens"] > 1
    assert [_loop_state_budget(prompt) for prompt in unlimited_router.prompts] == [
        "unlimited",
        "unlimited",
    ]

    capped_router = _ScriptedRouter(responses)
    capped = asyncio.run(
        _drive_loop(_agent_config(worktree, max_tokens=9), worktree, capped_router)
    )

    assert capped["status"] == "failed", capped
    assert capped["failure_reason"] == "token budget exhausted without a resumable checkpoint"
    assert len(capped_router.prompts) == 1
    assert capped["usage"]["total_tokens"] == 10
    assert capped.get("suspension_reason") is None
    assert capped.get("checkpoint_ref") is None
    capped_budget = _loop_state_budget(capped_router.prompts[0])
    assert capped_budget.endswith("%"), capped_budget
    assert capped_budget != "unlimited", capped_budget


def test_zero_turn_limit_is_unbounded_and_positive_limit_still_stops(
    tmp_path: Path,
) -> None:
    worktree = _make_worktree(tmp_path / "repo")
    read_alpha = json.dumps(
        {
            "type": "tool_call",
            "calls": [{"name": "read_batch", "arguments": {"paths": ["alpha.txt"]}}],
        }
    )
    read_beta = json.dumps(
        {
            "type": "tool_call",
            "calls": [{"name": "read_batch", "arguments": {"paths": ["beta.txt"]}}],
        }
    )
    finish = '{"type":"finish","summary":"done","objective_met":true}'

    unbounded_router = _ScriptedRouter([read_alpha, read_beta, finish])
    unbounded = asyncio.run(
        _drive_loop(_agent_config(worktree, max_turns=0), worktree, unbounded_router)
    )

    assert unbounded["status"] == "succeeded", unbounded
    assert len(unbounded_router.prompts) == 3

    capped_router = _ScriptedRouter([read_alpha, finish])
    capped = asyncio.run(
        _drive_loop(_agent_config(worktree, max_turns=1), worktree, capped_router)
    )

    assert capped["status"] == "failed", capped
    assert "no terminal action before turn limit (1)" in capped["failure_reason"]
    assert len(capped_router.prompts) == 1


def test_final_tool_action_suspends_for_turn_limit_and_resumes(tmp_path: Path) -> None:
    worktree = _make_worktree(tmp_path / "repo")
    checkpoint_root = tmp_path / "session" / ".cambium" / "checkpoints"
    effect_path = worktree / "turn-one.txt"
    write_once = json.dumps(
        {
            "type": "tool_call",
            "name": "write_file",
            "arguments": {"path": "turn-one.txt", "content": "written once\n"},
        }
    )
    finish = '{"type":"finish","summary":"resumed and done","objective_met":true}'
    config = _agent_config(
        worktree, max_turns=1, context_reuse=True, checkpoint_root=checkpoint_root
    )
    writer = _FakeWriter()
    router = _ScriptedRouter([write_once])
    outcome = asyncio.run(_drive_loop(config, worktree, router, writer))

    assert outcome["status"] == "suspended", outcome
    assert outcome["suspension_reason"] == "turn_limit"
    assert outcome["failure_reason"] is None
    assert outcome["turn"] == 1
    assert outcome["epoch"] == 1
    assert outcome["checkpoint_ref"].endswith("turn-001.json")
    assert outcome["usage"]["total_tokens"] == 10
    assert effect_path.read_text(encoding="utf-8") == "written once\n"
    checkpoint = worker._load_turn_checkpoint(config, outcome["checkpoint_ref"])
    assert checkpoint["turn"] == 1
    assert checkpoint["suspension_reason"] == "turn_limit"
    assert checkpoint["usage"] == outcome["usage"]
    assert any(
        message["content"].startswith("tool write_file ok=True")
        for message in checkpoint["transcript"]
    )

    worker_messages = writer.messages()
    write_event = next(
        message
        for message in worker_messages
        if message.get("type") == "tool_event" and message.get("tool") == "write_file"
    )
    checkpoint_message = next(
        message for message in worker_messages if message.get("type") == "checkpoint"
    )
    assert write_event["ok"] is True and write_event["turn"] == 1
    assert checkpoint_message["turn"] == 1
    assert worker_messages.index(write_event) < worker_messages.index(checkpoint_message)
    history_dir = tmp_path / "history"
    asyncio.run(_persist_loop_history(history_dir, writer))
    history_store = EventStore(history_dir / ".cambium" / "events.db")
    try:
        history = history_store.events_after(0)
    finally:
        history_store.close()
    durable_write = next(event for event in history if event["kind"] == "tool_event")
    durable_checkpoint = next(event for event in history if event["kind"] == "checkpoint")
    assert durable_write["payload"]["tool"] == "write_file"
    assert durable_write["payload"]["ok"] is True
    assert durable_write["seq"] < durable_checkpoint["seq"]

    resumed_config = _agent_config(
        worktree,
        max_turns=1,
        context_reuse=True,
        checkpoint_root=checkpoint_root,
        resume={
            "checkpoint_ref": outcome["checkpoint_ref"],
            "epoch": outcome["epoch"],
            "child_ids": [],
            "child_usage": [],
            "child_results": [],
            "child_results_truncated": False,
            "workspace_changed": False,
            "rejection_feedback": None,
        },
    )
    resumed_router = _ScriptedRouter([finish])
    resumed_writer = _FakeWriter()
    resumed = asyncio.run(
        _drive_loop(resumed_config, worktree, resumed_router, resumed_writer)
    )

    assert resumed["status"] == "succeeded", resumed
    assert resumed["turn"] == 2
    assert resumed["usage"]["total_tokens"] == 20
    assert len(resumed_router.prompts) == 1
    assert effect_path.read_text(encoding="utf-8") == "written once\n"
    assert not any(
        message.get("type") == "tool_event" and message.get("tool") == "write_file"
        for message in resumed_writer.messages()
    )


def test_token_budget_pause_after_write_resumes_with_fresh_window(tmp_path: Path) -> None:
    worktree = _make_worktree(tmp_path / "repo")
    checkpoint_root = tmp_path / "session" / ".cambium" / "checkpoints"
    effect_path = worktree / "token-window.txt"
    write_once = json.dumps(
        {
            "type": "tool_call",
            "name": "write_file",
            "arguments": {"path": "token-window.txt", "content": "written once\n"},
        }
    )
    config = _agent_config(
        worktree,
        max_tokens=10,
        context_reuse=True,
        checkpoint_root=checkpoint_root,
    )
    writer = _FakeWriter()
    router = _ScriptedRouter([write_once])
    paused = asyncio.run(_drive_loop(config, worktree, router, writer))

    assert paused["status"] == "suspended", paused
    assert paused["suspension_reason"] == "token_budget"
    assert paused["turn"] == 1
    assert paused["usage"]["total_tokens"] == 10
    assert effect_path.read_text(encoding="utf-8") == "written once\n"
    checkpoint = worker._load_turn_checkpoint(config, paused["checkpoint_ref"])
    assert checkpoint["turn"] == 1
    assert checkpoint["suspension_reason"] == "token_budget"
    assert checkpoint["usage"] == paused["usage"]
    assert any(
        message["content"].startswith("tool write_file ok=True")
        for message in checkpoint["transcript"]
    )

    resumed_config = _agent_config(
        worktree,
        max_tokens=10,
        context_reuse=True,
        checkpoint_root=checkpoint_root,
        resume={
            "checkpoint_ref": paused["checkpoint_ref"],
            "epoch": paused["epoch"],
            "child_ids": [],
            "child_usage": [],
            "child_results": [],
            "child_results_truncated": False,
            "workspace_changed": False,
            "rejection_feedback": None,
        },
    )
    resumed_writer = _FakeWriter()
    resumed_router = _ScriptedRouter(
        ['{"type":"finish","summary":"finished in fresh window","objective_met":true}']
    )
    resumed = asyncio.run(
        _drive_loop(resumed_config, worktree, resumed_router, resumed_writer)
    )

    assert resumed["status"] == "succeeded", resumed
    assert resumed["turn"] == 2
    assert resumed["usage"]["total_tokens"] == 20
    assert len(resumed_router.prompts) == 1
    assert effect_path.read_text(encoding="utf-8") == "written once\n"
    assert not any(
        message.get("type") == "tool_event" and message.get("tool") == "write_file"
        for message in resumed_writer.messages()
    )
# ---------------------------------------------------------------------------
