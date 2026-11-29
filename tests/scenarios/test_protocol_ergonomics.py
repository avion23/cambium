"""Regression scenarios for native tool-call protocol ergonomics and git_op handling."""

from __future__ import annotations

import asyncio
import json
import subprocess
from pathlib import Path
from typing import Any

import pytest

from cambium.checkpoints import exposed_tool_schemas as checkpoint_exposed_tool_schemas
from cambium.diffundo import (
    CallResult,
    Protocol,
    ProviderConfig,
    ProviderTier,
    _ChatCompletionsTransport,
    _codex_request_body,
)
from cambium.fencing import write_generation
from cambium.tools import ToolContext, ToolPermissionPolicy, run_tool
from cambium.worker import (
    AgentConfig,
    _AgentLoopRunner,
    _native_tool_action,
    _normalize_tool_calls,
)
from cambium.worker_actions import (
    build_agent_prompt,
    parse_agent_action,
    permission_denied,
)
from cambium.worker_context import AgentProgress


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        text=True,
        capture_output=True,
        check=True,
    ).stdout.strip()


def _make_repo(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    _git(path, "init", "-q")
    (path / "app.py").write_text("value = 1\n", encoding="utf-8")
    _git(path, "add", "app.py")
    _git(
        path,
        "-c",
        "user.name=test",
        "-c",
        "user.email=test@example.invalid",
        "commit",
        "-qm",
        "init",
    )
    write_generation(path, 1)
    return path


class _ScriptedNativeRouter:
    """Minimal scripted router supporting both text and native tool responses."""

    def __init__(self, responses: list[dict[str, Any]], *, native: bool = True) -> None:
        self._responses = list(responses)
        self._native = native
        self.prompts: list[dict[str, Any]] = []

    def declared_model(self, _name: str) -> str:
        return "test-model"

    def supports_native_tools(self, _name: str) -> bool:
        return self._native

    async def call(
        self,
        _tier: ProviderTier,
        prompt: dict[str, Any],
        **_kwargs: Any,
    ) -> CallResult:
        self.prompts.append(json.loads(json.dumps(prompt)))
        spec = self._responses.pop(0)
        return CallResult(
            provider="test-provider",
            model="test-model",
            tier=ProviderTier.FAST,
            content=spec.get("content", ""),
            tool_calls=spec.get("tool_calls"),
            assistant_phase=spec.get("assistant_phase"),
            latency_s=0.01,
            usage={"prompt_tokens": 50, "completion_tokens": 10, "total_tokens": 60},
        )


def _make_config(
    worktree: Path,
    *,
    task_id: str = "t-ergonomics",
    task: str = "Inspect and update app.py as requested.",
    shell_permission: bool = True,
    requires_commit: bool = False,
    max_turns: int = 8,
) -> AgentConfig:
    return AgentConfig(
        task_id=task_id,
        task=task,
        worktree=worktree,
        fanout_config={"tier": "fast", "model": "test-model"},
        generation=1,
        base_commit=_git(worktree, "rev-parse", "HEAD"),
        max_turns=max_turns,
        max_tokens=0,
        shell_permission=shell_permission,
        network_permission=False,
        heartbeat_interval_s=1.0,
        max_wall_s=60.0,
        checkpoint_root=None,
        requires_commit=requires_commit,
        context_reuse=False,
    )


def _run_loop(
    worktree: Path,
    responses: list[dict[str, Any]],
    *,
    native: bool = True,
    shell_permission: bool = True,
    requires_commit: bool = False,
    max_turns: int = 8,
) -> tuple[dict[str, Any], _ScriptedNativeRouter]:
    import threading

    router = _ScriptedNativeRouter(responses, native=native)
    config = _make_config(
        worktree,
        shell_permission=shell_permission,
        requires_commit=requires_commit,
        max_turns=max_turns,
    )
    runner = _AgentLoopRunner(
        config=config,
        router=router,  # type: ignore[arg-type]
        tier=ProviderTier.FAST,
        model="test-model",
        model_identity="test-provider/test-model",
        worktree=worktree,
        writer=None,
        stop=threading.Event(),
        progress=AgentProgress(),
        provider_compat=None,
        provider_boundaries=None,
        run_request_id=None,
        defer_terminal_checkpoint=False,
        lifecycle_ack_waiters=None,
    )
    outcome = asyncio.run(runner.run())
    return outcome, router


def test_native_chat_and_codex_bodies_omit_json_fallback_and_replay_native_history() -> None:
    tools = checkpoint_exposed_tool_schemas(shell_permission=True)
    transcript = [
        {"role": "user", "content": "<cambium-loop-state>turn=1</cambium-loop-state>"},
        {
            "role": "assistant",
            "content": json.dumps(
                {
                    "type": "tool_call",
                    "calls": [
                        {"name": "read_batch", "arguments": {"paths": ["app.py"]}},
                        {"name": "git_op", "arguments": {"op": "status", "args": "--short"}},
                    ],
                },
                separators=(",", ":"),
            ),
        },
        {"role": "user", "content": "tool read_batch ok=True\n--- app.py ---\nvalue = 1\n"},
        {"role": "user", "content": "tool git_op ok=True\n"},
        {"role": "user", "content": "<cambium-loop-state>turn=2</cambium-loop-state>"},
    ]
    prompt = build_agent_prompt("Inspect app.py", tools, transcript)
    original_snapshot = json.loads(json.dumps(prompt))

    chat_native = ProviderConfig(
        name="zai",
        tier=ProviderTier.FAST,
        base_url="https://example.invalid",
        api_key_env="ZAI_KEY",
        protocol=Protocol.CHAT_COMPLETIONS,
        model="glm-5.3-flash",
        supports_native_tools=True,
    )
    chat_body = _ChatCompletionsTransport._build_body(chat_native, prompt)

    # Original canonical prompt must remain untouched for text-only fallback lanes.
    assert prompt == original_snapshot

    system_text = chat_body["messages"][0]["content"]
    assert "Without native operational tools" not in system_text
    assert '{"calls":[{"name":"TOOL","arguments":{}}]}' not in system_text
    assert '{"type":"finish"' not in system_text
    assert not system_text.endswith("Available tools:")

    # Native Chat Completions exposes operational tools plus the native finish control tool.
    wire_tool_names = [tool["function"]["name"] for tool in chat_body["tools"]]
    assert "finish" in wire_tool_names
    assert "read_batch" in wire_tool_names

    # Prior tool turn is replayed as assistant.tool_calls + paired role="tool" messages.
    asst_msg = chat_body["messages"][3]
    assert asst_msg["role"] == "assistant"
    assert asst_msg["content"] == ""
    assert [tc["function"]["name"] for tc in asst_msg["tool_calls"]] == ["read_batch", "git_op"]
    tool_msg_0, tool_msg_1 = chat_body["messages"][4], chat_body["messages"][5]
    assert tool_msg_0["role"] == "tool"
    assert tool_msg_0["tool_call_id"] == asst_msg["tool_calls"][0]["id"]
    assert "value = 1" in tool_msg_0["content"]
    assert tool_msg_1["role"] == "tool"
    assert tool_msg_1["tool_call_id"] == asst_msg["tool_calls"][1]["id"]

    # Summary call using the same prefix + tool_choice="none" stays byte-identical on prefix/tools.
    summary_prompt = {
        "messages": [
            *prompt["messages"],
            {
                "role": "user",
                "content": "<cambium-summary-control>\n{}\n</cambium-summary-control>",
            },
        ],
        "tools": tools,
        "tool_choice": "none",
    }
    summary_chat_body = _ChatCompletionsTransport._build_body(chat_native, summary_prompt)
    assert summary_chat_body["tools"] == chat_body["tools"]
    assert summary_chat_body["tool_choice"] == "none"
    assert summary_chat_body["messages"][:-1] == chat_body["messages"]

    # Codex Responses replays the same history as function_call + function_call_output.
    codex_native = ProviderConfig(
        name="codex",
        tier=ProviderTier.FAST,
        base_url="https://example.invalid",
        api_key_env="CODEX_KEY",
        protocol=Protocol.CODEX_RESPONSES,
        model="gpt-6-luna",
        supports_native_tools=True,
    )
    codex_body = _codex_request_body(codex_native, prompt)
    codex_system = codex_body["input"][0]["content"][0]["text"]
    assert '{"calls":[{"name":"TOOL","arguments":{}}]}' not in codex_system
    assert '{"type":"finish"' not in codex_system
    fc_items = [item for item in codex_body["input"] if item.get("type") == "function_call"]
    fco_items = [item for item in codex_body["input"] if item.get("type") == "function_call_output"]
    assert [item["name"] for item in fc_items] == ["read_batch", "git_op"]
    assert [item["call_id"] for item in fco_items] == [item["call_id"] for item in fc_items]

    summary_codex_body = _codex_request_body(codex_native, summary_prompt)
    assert summary_codex_body["tools"] == codex_body["tools"]
    assert summary_codex_body["tool_choice"] == "none"
    assert summary_codex_body["input"][:-1] == codex_body["input"]

    # Text-only provider retains textual JSON instructions and raw message history.
    text_only = ProviderConfig(
        name="text-only",
        tier=ProviderTier.FAST,
        base_url="https://example.invalid",
        api_key_env="KEY",
        protocol=Protocol.CHAT_COMPLETIONS,
        model="plain-model",
        supports_native_tools=False,
    )
    text_body = _ChatCompletionsTransport._build_body(text_only, prompt)
    assert "Without native operational tools" in text_body["messages"][0]["content"]
    assert "tools" not in text_body
    assert "tool_calls" not in text_body["messages"][3]


def test_git_op_defaults_args_strips_duplicate_op_and_preserves_security(tmp_path: Path) -> None:
    repo = _make_repo(tmp_path / "repo")
    (repo / "app.py").write_text("value = 2\n", encoding="utf-8")
    ctx = ToolContext(repo, policy=ToolPermissionPolicy(shell=False))

    # Omitted args defaults cleanly to "".
    res_status = asyncio.run(run_tool("git_op", {"op": "status"}, ctx))
    assert res_status.ok, res_status.error
    assert "app.py" in res_status.output

    # Duplicate leading subcommand (and leading "git <op>") is stripped cleanly.
    res_diff_stat = asyncio.run(run_tool("git_op", {"op": "diff", "args": "diff --stat"}, ctx))
    assert res_diff_stat.ok, res_diff_stat.error
    assert "app.py" in res_diff_stat.output

    res_diff_bare = asyncio.run(run_tool("git_op", {"op": "diff", "args": "diff"}, ctx))
    assert res_diff_bare.ok, res_diff_bare.error
    assert "value = 2" in res_diff_bare.output

    res_git_prefix = asyncio.run(
        run_tool("git_op", {"op": "status", "args": "git status --short"}, ctx)
    )
    assert res_git_prefix.ok, res_git_prefix.error
    assert "M app.py" in res_git_prefix.output

    # Forbidden flags remain blocked even after stripping duplicate leading op.
    outside = tmp_path / "escaped.txt"
    res_forbidden = asyncio.run(
        run_tool("git_op", {"op": "diff", "args": f"diff --output={outside}"}, ctx)
    )
    assert not res_forbidden.ok
    assert not outside.exists()


def test_git_op_missing_or_invalid_op_never_aborts_sibling_shell_calls(tmp_path: Path) -> None:
    repo = _make_repo(tmp_path / "repo")

    # Obvious read-only op in args is inferred cleanly.
    inferred = _normalize_tool_calls(
        {
            "type": "tool_call",
            "calls": [{"name": "git_op", "arguments": {"args": "status --short"}}],
        }
    )
    assert inferred == [{"name": "git_op", "arguments": {"op": "status", "args": "--short"}}]

    # Missing/uninferrable op is NOT a permission denial; mutating op ("commit") still IS.
    dummy_config = _make_config(repo, task_id="t1", task="test")
    assert permission_denied("git_op", {"args": "--stat"}, dummy_config) is None
    assert permission_denied("git_op", {"op": "bogus", "args": ""}, dummy_config) is None
    assert permission_denied("git_op", {"op": "commit", "args": "-m x"}, dummy_config) is not None

    # In a native parallel batch, a bad git_op fails ONLY itself; sibling run_shell executes!
    outcome, _router = _run_loop(
        repo,
        [
            {
                "tool_calls": [
                    {
                        "id": "c1",
                        "type": "function",
                        "function": {
                            "name": "run_shell",
                            "arguments": json.dumps(
                                {"cmd": ["python3", "-c", "print('SIBLING_OK')"]}
                            ),
                        },
                    },
                    {
                        "id": "c2",
                        "type": "function",
                        "function": {
                            "name": "git_op",
                            "arguments": json.dumps({"args": "--stat"}),
                        },
                    },
                ]
            },
            {
                "tool_calls": [
                    {
                        "id": "c3",
                        "type": "function",
                        "function": {
                            "name": "finish",
                            "arguments": json.dumps(
                                {"summary": "Sibling ran cleanly.", "objective_met": True}
                            ),
                        },
                    }
                ]
            },
        ],
    )
    assert outcome["status"] == "succeeded", outcome
    observations = [
        m["content"]
        for m in outcome["transcript"]
        if m.get("role") == "user" and str(m.get("content", "")).startswith("tool ")
    ]
    assert any("tool run_shell ok=True" in obs and "SIBLING_OK" in obs for obs in observations)
    assert any("tool git_op ok=False" in obs and "missing 'op'" in obs for obs in observations)
    assert not any("batch contained a denied action" in obs for obs in observations)


def test_prose_finish_accepts_verified_or_read_only_and_rejects_premature_or_failed(
    tmp_path: Path,
) -> None:
    repo = _make_repo(tmp_path / "repo")

    # 1. Read-only investigation: prose after successful read finishes cleanly.
    ro_outcome, _ = _run_loop(
        repo,
        [
            {
                "tool_calls": [
                    {
                        "id": "c1",
                        "type": "function",
                        "function": {
                            "name": "read_batch",
                            "arguments": json.dumps({"paths": ["app.py"]}),
                        },
                    }
                ]
            },
            {
                "content": (
                    "Investigation complete: `app.py` defines `value = 1` with no defects found."
                )
            },
        ],
        requires_commit=False,
    )
    assert ro_outcome["status"] == "succeeded", ro_outcome
    assert "value = 1" in ro_outcome["summary"]

    # 2. Code change + passing shell verification: prose finishes cleanly.
    verified_outcome, _ = _run_loop(
        repo,
        [
            {
                "tool_calls": [
                    {
                        "id": "c1",
                        "type": "function",
                        "function": {
                            "name": "edit_file",
                            "arguments": json.dumps(
                                {
                                    "path": "app.py",
                                    "old_string": "value = 1",
                                    "new_string": "value = 2",
                                }
                            ),
                        },
                    }
                ]
            },
            {
                "tool_calls": [
                    {
                        "id": "c2",
                        "type": "function",
                        "function": {
                            "name": "run_shell",
                            "arguments": json.dumps(
                                {"cmd": ["python3", "-c", "import app; assert app.value == 2"]}
                            ),
                        },
                    }
                ]
            },
            {
                "content": (
                    "Updated `app.py` so `value = 2` and verified with a passing assertion check."
                )
            },
        ],
    )
    assert verified_outcome["status"] == "succeeded", verified_outcome

    # 3. Turn 1 prose with zero tool calls is rejected (not a premature finish), and native
    #    repair feedback omits textual JSON fallback syntax.
    turn1_outcome, _ = _run_loop(
        repo,
        [
            {"content": "Let me inspect app.py before making any changes to the codebase."},
            {
                "tool_calls": [
                    {
                        "id": "c1",
                        "type": "function",
                        "function": {
                            "name": "finish",
                            "arguments": json.dumps(
                                {"summary": "Finished via native tool.", "objective_met": True}
                            ),
                        },
                    }
                ]
            },
        ],
        native=True,
    )
    assert turn1_outcome["status"] == "succeeded"
    repair_msgs = [
        m["content"]
        for m in turn1_outcome["transcript"]
        if m.get("role") == "user" and str(m.get("content", "")).startswith("invalid action:")
    ]
    assert len(repair_msgs) == 1
    assert '{"calls":' not in repair_msgs[0]
    assert '{"type":"finish"' not in repair_msgs[0]

    # 4. Prose after a FAILED shell verification is rejected and does not falsely succeed.
    failed_check_outcome, _ = _run_loop(
        repo,
        [
            {
                "tool_calls": [
                    {
                        "id": "c1",
                        "type": "function",
                        "function": {
                            "name": "run_shell",
                            "arguments": json.dumps(
                                {"cmd": ["python3", "-c", "raise SystemExit(1)"]}
                            ),
                        },
                    }
                ]
            },
            {"content": "The verification command failed with exit status 1 on app.py."},
            {
                "tool_calls": [
                    {
                        "id": "c2",
                        "type": "function",
                        "function": {
                            "name": "finish",
                            "arguments": json.dumps(
                                {"summary": "Blocked by failing test.", "objective_met": False}
                            ),
                        },
                    }
                ]
            },
        ],
    )
    assert failed_check_outcome["status"] == "failed"
    assert failed_check_outcome["failure_reason"] == "finish declared objective_met=false"


def test_finish_tolerates_harmless_metadata_and_salvages_misplaced_schema_kwargs() -> None:
    parsed = parse_agent_action(
        json.dumps(
            {
                "type": "finish",
                "summary": "All checks passed.",
                "objective_met": True,
                "summary_v2": False,
                "comments": None,
            }
        )
    )
    assert parsed == {
        "type": "finish",
        "summary": "All checks passed.",
        "objective_met": True,
    }

    with pytest.raises(ValueError, match="finish must carry"):
        parse_agent_action(
            json.dumps(
                {
                    "type": "finish",
                    "summary": "Mixed action.",
                    "objective_met": True,
                    "calls": [{"name": "read_batch", "arguments": {"paths": ["a.py"]}}],
                }
            )
        )

    native_finish = _native_tool_action(
        CallResult(
            provider="zai",
            model="glm-5.3-flash",
            tier=ProviderTier.FAST,
            content="",
            latency_s=0.01,
            tool_calls=(
                {
                    "id": "c1",
                    "type": "function",
                    "function": {
                        "name": "finish",
                        "arguments": json.dumps(
                            {
                                "summary": "Done.",
                                "objective_met": True,
                                "summary_v2": False,
                            }
                        ),
                    },
                },
            ),
        )
    )
    assert native_finish == {"type": "finish", "summary": "Done.", "objective_met": True}

    salvaged = _normalize_tool_calls(
        {
            "type": "tool_call",
            "calls": [
                {
                    "name": "run_shell",
                    "arguments": {"cmd": ["echo", "hi"]},
                    "timeout_s": 60,
                }
            ],
        }
    )
    assert salvaged == [
        {"name": "run_shell", "arguments": {"cmd": ["echo", "hi"], "timeout_s": 60}}
    ]
