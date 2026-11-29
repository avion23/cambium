"""Regression tests for compact epoch + delta worker situation frames."""

from __future__ import annotations

import asyncio
import re
import subprocess
from dataclasses import replace
from pathlib import Path
from typing import Any

from test_worker_agent_loop import (
    _agent_config,
    _drive_loop,
    _FakeWriter,
    _is_summary_prompt,
    _make_worktree,
    _ScriptedRouter,
    _SummaryFlushRouter,
)

from cambium.branch_state import (
    Artifacts,
    Authority,
    BranchState,
    Child,
    Context,
    Control,
    Identity,
    Knowledge,
    Lifecycle,
    Mission,
    Resources,
    ResultEnvelope,
    inspect_state,
)
from cambium.situation import (
    SECTION_ORDER,
    SituationFrameLimits,
    extract_epoch_snapshot,
    render_delta_situation_frame,
    render_epoch_situation_frame,
    render_situation_frame,
    snapshot_from_state,
)
from cambium.supervisor_wire import invalid_usage_event_fields
from cambium.worker_config import AgentConfig
from cambium.worker_context import (
    situation_frame_provenance,
    situation_message,
)


def _loop_state_messages(prompt: dict[str, Any]) -> list[str]:
    return [
        message["content"]
        for message in prompt.get("messages", [])
        if message.get("role") == "user"
        and isinstance(message.get("content"), str)
        and message["content"].startswith("<cambium-loop-state>")
    ]


def _extract_situation_block(loop_state_content: str) -> str:
    start = loop_state_content.index("<cambium-situation ")
    end = loop_state_content.index("</cambium-situation>") + len("</cambium-situation>")
    return loop_state_content[start:end]


def _make_state(
    *,
    watermark: int = 2,
    branch_id: str = "oneshot",
    epoch: int = 0,
    repo: str = "/tmp/repo/wt",
    worktree: str = "/tmp/repo/wt",
    branch: str = "cambium-oneshot-abc",
    base_head: str = "1111111111111111111111111111111111111111",
    worktree_head: str | None = None,
    dirty: bool = False,
    last_delta: str = "lifecycle event: ready",
    last_event: str = "ready",
    current_tool: str | None = None,
    remaining_turns: int | None = 20,
    remaining_wall_s: float | None = 419.8123456,
    provider_lease: str | None = None,
    cache_affinity: str = "unknown",
    open_obligations: tuple[str, ...] = (),
    blockers: tuple[str, ...] = (),
    verifications: tuple[str, ...] = (),
    constraints: tuple[str, ...] = (),
    children: tuple[Child, ...] = (),
    anchors: tuple[str, ...] | None = None,
) -> BranchState:
    effective_head = base_head if worktree_head is None else worktree_head
    effective_anchors = (f"commit:{effective_head}",) if anchors is None else anchors
    return BranchState(
        source_watermark=watermark,
        identity=Identity(
            branch_id=branch_id,
            generation=1,
            lifecycle=Lifecycle.ACTIVE,
            turn=1,
        ),
        mission=Mission(
            objective="Refactor duplicated logic across parser.py, formatter.py, and report.py.",
            constraints=constraints,
        ),
        authority=Authority(
            repo=repo,
            worktree=worktree,
            branch=branch,
            tools=(
                "write_file",
                "edit_file",
                "git_op",
                "run_shell",
                "read_batch",
                "repo_query",
                "inspect_state",
                "branch_history",
                "delegate",
            ),
            authorized_providers=("codex",),
        ),
        context=Context(epoch=epoch, lineage="unknown"),
        artifacts=Artifacts(
            base_head=base_head,
            worktree_head=effective_head,
            accepted_integration_head=base_head,
            dirty=dirty,
        ),
        control=Control(
            open_obligations=open_obligations,
            blockers=blockers,
            last_meaningful_delta=last_delta,
        ),
        knowledge=Knowledge(verifications=verifications),
        children=children,
        resources=Resources(
            remaining_turns=remaining_turns,
            remaining_wall_s=remaining_wall_s,
            provider_lease=provider_lease,
            cache_affinity=cache_affinity,
        ),
        anchors=effective_anchors,
        current_tool=current_tool,
        last_event_kind=last_event,
    )


def test_epoch_and_delta_frames_omit_static_bloat_and_round_trip() -> None:
    state1 = _make_state()
    full_frame = render_situation_frame(state1)
    epoch_frame = render_epoch_situation_frame(state1)

    # Full standalone renderer keeps MISSION.objective and AUTHORITY tools untouched.
    assert "MISSION\n  objective: Refactor duplicated logic" in full_frame
    assert "tool[0]: write_file" in full_frame
    assert 'frame_sha256="' in full_frame

    # Epoch baseline omits duplicate objective, tools, and redundant repo/worktree_head.
    assert 'mode="epoch"' in epoch_frame
    assert "MISSION" not in epoch_frame
    assert "objective:" not in epoch_frame
    assert "tool[" not in epoch_frame
    assert "[truncated AUTHORITY;" not in epoch_frame
    assert "  worktree: /tmp/repo/wt" in epoch_frame
    assert "  repo:" not in epoch_frame
    assert "  base_head: 1111111111111111111111111111111111111111" in epoch_frame
    assert "  worktree_head:" not in epoch_frame
    assert "  remaining_wall_s: 420" in epoch_frame
    assert "  anchor[0]: commit:1111111111111111111111111111111111111111" in epoch_frame
    assert len(epoch_frame.encode("utf-8")) < len(full_frame.encode("utf-8")) // 2

    # Round-trip snapshot extraction from the epoch frame matches snapshot_from_state exactly.
    messages = [
        {
            "role": "user",
            "content": f"<cambium-loop-state>turn=1\n{epoch_frame}</cambium-loop-state>",
        }
    ]
    snap1 = extract_epoch_snapshot(messages, branch_id="oneshot", context_epoch=0)
    assert snap1 == snapshot_from_state(state1)

    # Turn 2: lease & cache affinity appear once; static AUTHORITY/ACCEPTED/ANCHORS omitted.
    state2 = _make_state(
        watermark=4,
        last_delta="tool read_batch: ok",
        last_event="tool_event",
        current_tool="read_batch",
        remaining_turns=19,
        remaining_wall_s=417.2,
        provider_lease="codex/gpt-6-luna",
        cache_affinity="exact",
    )
    delta2 = render_delta_situation_frame(state2, snap1)
    assert 'mode="delta"' in delta2
    assert "AUTHORITY" not in delta2
    assert "ACCEPTED" not in delta2
    assert "ANCHORS" not in delta2
    assert "  provider_lease: codex/gpt-6-luna" in delta2
    assert "  cache_affinity: exact" in delta2
    assert "  last_meaningful_delta: tool read_batch: ok" in delta2
    assert "  last_event:" not in delta2
    assert "  current_tool:" not in delta2

    messages.append(
        {"role": "user", "content": f"<cambium-loop-state>turn=2\n{delta2}</cambium-loop-state>"}
    )
    snap2 = extract_epoch_snapshot(messages, branch_id="oneshot", context_epoch=0)
    assert snap2 == snapshot_from_state(state2)

    # Turn 3: unchanged lease/affinity are NOT repeated; delta is compact (~200-260B).
    state3 = _make_state(
        watermark=6,
        last_delta="tool edit_file: ok",
        last_event="tool_event",
        current_tool="edit_file",
        remaining_turns=18,
        remaining_wall_s=407.1,
        provider_lease="codex/gpt-6-luna",
        cache_affinity="exact",
    )
    delta3 = render_delta_situation_frame(state3, snap2)
    assert "provider_lease" not in delta3
    assert "cache_affinity" not in delta3
    assert "AUTHORITY" not in delta3
    assert "ACCEPTED" not in delta3
    assert "ANCHORS" not in delta3
    assert len(delta3.encode("utf-8")) < 280


def test_delta_emits_git_open_children_verification_and_anchor_transitions() -> None:
    base_head = "1111111111111111111111111111111111111111"
    new_head = "2222222222222222222222222222222222222222"
    state1 = _make_state(
        repo="/tmp/repo",
        worktree="/tmp/repo/wt",
        base_head=base_head,
        dirty=False,
        constraints=("keep public signatures",),
        open_obligations=("run pytest",),
    )
    epoch_frame = render_epoch_situation_frame(state1)
    assert "  repo: /tmp/repo" in epoch_frame
    assert "  constraint[0]: keep public signatures" in epoch_frame
    assert "  obligation[0]: run pytest" in epoch_frame
    msgs = [
        {
            "role": "user",
            "content": f"<cambium-loop-state>t=1\n{epoch_frame}</cambium-loop-state>",
        }
    ]
    snap1 = extract_epoch_snapshot(msgs, branch_id="oneshot", context_epoch=0)
    assert snap1 is not None

    # Turn 2: dirty flips, head + anchor change, child admitted, verification added, open cleared.
    child_active = Child(
        branch_id="child-1",
        admission_index=0,
        lifecycle=Lifecycle.ACTIVE,
        context_mode="semantic",
        placement="spread",
        artifact_status="pending",
        provider="codex",
        model="gpt-6-luna",
    )
    state2 = _make_state(
        watermark=5,
        repo="/tmp/repo",
        worktree="/tmp/repo/wt",
        base_head=base_head,
        worktree_head=new_head,
        dirty=True,
        constraints=("keep public signatures",),
        open_obligations=(),
        verifications=("pytest -q: ok",),
        children=(child_active,),
        anchors=(f"commit:{base_head}", f"commit:{new_head}"),
        last_delta="tool run_shell: ok",
        last_event="tool_event",
        current_tool="run_shell",
        remaining_turns=19,
        remaining_wall_s=400.0,
    )
    delta2 = render_delta_situation_frame(state2, snap1)
    assert "MISSION" not in delta2
    assert "AUTHORITY" not in delta2
    assert "  dirty: true" in delta2
    assert f"  worktree_head: {new_head}" in delta2
    assert "  verification[0]: pytest -q: ok" in delta2
    assert "OPEN\n  cleared: true" in delta2
    assert "branch_id=child-1 lifecycle=active" in delta2
    assert f"anchor[0]: commit:{new_head}" in delta2
    assert base_head not in delta2

    msgs.append(
        {
            "role": "user",
            "content": f"<cambium-loop-state>t=2\n{delta2}</cambium-loop-state>",
        }
    )
    snap2 = extract_epoch_snapshot(msgs, branch_id="oneshot", context_epoch=0)
    assert snap2 == snapshot_from_state(state2)

    # Turn 3: child finishes; other fields unchanged -> only updated child row emitted.
    child_done = replace(
        child_active,
        lifecycle=Lifecycle.SUCCEEDED,
        result=ResultEnvelope(status="succeeded"),
    )
    state3 = replace(
        state2,
        source_watermark=7,
        children=(child_done,),
        resources=replace(state2.resources, remaining_turns=18, remaining_wall_s=390.0),
    )
    delta3 = render_delta_situation_frame(state3, snap2)
    assert "ACCEPTED" not in delta3
    assert "OPEN" not in delta3
    assert "ANCHORS" not in delta3
    assert "branch_id=child-1 lifecycle=succeeded" in delta3


def test_extract_epoch_snapshot_isolates_branch_and_epoch_and_handles_legacy() -> None:
    parent_state = _make_state(branch_id="parent", epoch=0)
    legacy_full = render_situation_frame(parent_state)
    msgs = [
        {
            "role": "user",
            "content": f"<cambium-loop-state>turn=1\n{legacy_full}</cambium-loop-state>",
        }
    ]
    # Different branch_id (forked child) or next epoch (post-fold) sees None -> fresh epoch frame.
    assert extract_epoch_snapshot(msgs, branch_id="child-1", context_epoch=0) is None
    assert extract_epoch_snapshot(msgs, branch_id="parent", context_epoch=1) is None

    # Same branch_id + epoch treats legacy full frame as baseline without re-emitting statics.
    snap = extract_epoch_snapshot(msgs, branch_id="parent", context_epoch=0)
    assert snap is not None
    delta = render_delta_situation_frame(parent_state, snap)
    assert "MISSION" not in delta
    assert "AUTHORITY" not in delta
    assert "ACCEPTED" not in delta
    assert "ANCHORS" not in delta


def test_compact_frames_satisfy_wire_provenance_and_limits() -> None:
    state = _make_state(anchors=tuple(f"commit:{i:040x}" for i in range(20)))
    limits = SituationFrameLimits(max_frame_bytes=1200, max_section_bytes=300, max_section_items=3)
    frame = render_epoch_situation_frame(state, limits)
    assert len(frame.encode("utf-8")) <= 1200
    provenance = situation_frame_provenance(state, frame)
    assert provenance["situation_frame_bytes"] == len(frame.rstrip("\n").encode("utf-8"))
    assert re.fullmatch(r"[0-9a-f]{64}", provenance["situation_frame_sha256"])
    assert set(provenance["situation_frame_truncated_sections"]).issubset(SECTION_ORDER)
    assert "ANCHORS" in provenance["situation_frame_truncated_sections"]

    # Wire validator accepts provenance produced from both epoch and delta frames.
    usage_msg = {
        "type": "usage_event",
        "task_id": "oneshot",
        "generation": 1,
        "turn": 1,
        "provider": "codex",
        "model": "gpt-6-luna",
        "usage": {"input_tokens": 100, "output_tokens": 10, "total_tokens": 110},
        **provenance,
    }
    assert invalid_usage_event_fields(usage_msg) == []

    # Plain BranchState passed directly to situation_message keeps full-frame compatibility.
    plain = situation_message(state)["content"]
    assert "MISSION\n  objective:" in plain


def test_five_turn_worker_loop_prefix_immutability_and_byte_reduction(tmp_path: Path) -> None:
    worktree = _make_worktree(tmp_path / "repo")
    for name in ("a.txt", "b.txt", "c.txt"):
        (worktree / name).write_text(f"content of {name}\n", encoding="utf-8")
    subprocess.run(["git", "add", "."], cwd=worktree, check=True, capture_output=True)
    subprocess.run(
        ["git", "commit", "-m", "seed files"], cwd=worktree, check=True, capture_output=True
    )

    config: AgentConfig = _agent_config(
        worktree,
        context_reuse=True,
        rolling_compact=False,
        checkpoint_root=tmp_path / "checkpoints",
        task="Inspect a.txt, b.txt, c.txt, update a.txt, and verify.",
        max_turns=10,
    )
    router = _ScriptedRouter(
        [
            '{"type":"tool_call","name":"read_batch","arguments":{"paths":["a.txt"]}}',
            '{"type":"tool_call","name":"read_batch","arguments":{"paths":["b.txt"]}}',
            '{"type":"tool_call","name":"write_file","arguments":{"path":"a.txt","content":"updated\\n"}}',
            '{"type":"tool_call","name":"read_batch","arguments":{"paths":["c.txt"]}}',
            '{"type":"finish","summary":"done","objective_met":true}',
        ]
    )
    outcome = asyncio.run(_drive_loop(config, worktree, router))
    assert outcome["status"] == "succeeded", outcome
    assert len(router.prompts) == 5

    # CRITICAL cache-prefix invariant: each turn strictly appends to the prior prompt.
    for idx in range(1, len(router.prompts)):
        prev_msgs = router.prompts[idx - 1]["messages"]
        curr_msgs = router.prompts[idx]["messages"]
        assert curr_msgs[: len(prev_msgs)] == prev_msgs

    # Turn 1 has mode="epoch"; Turns 2..5 have mode="delta".
    final_loop_states = _loop_state_messages(router.prompts[-1])
    assert len(final_loop_states) == 5
    situation_blocks = [_extract_situation_block(msg) for msg in final_loop_states]
    assert 'mode="epoch"' in situation_blocks[0]
    assert "AUTHORITY" in situation_blocks[0]
    assert "ANCHORS" in situation_blocks[0]
    assert "objective:" not in situation_blocks[0]
    assert "[truncated AUTHORITY;" not in situation_blocks[0]

    for turn_idx in range(1, 5):
        block = situation_blocks[turn_idx]
        assert 'mode="delta"' in block
        assert "AUTHORITY" not in block
        assert "ANCHORS" not in block
        assert "objective:" not in block

    # Turn 4 (after write_file on Turn 3) observes dirty false -> true once; Turn 5 omits it.
    assert "  dirty: true" in situation_blocks[3]
    assert "dirty:" not in situation_blocks[4]

    # Measure total compact <cambium-situation> bytes across 5 turns: well under 1.8 KB total
    # (vs ~9.5 KB baseline) and turns 3/5 delta frames under 280B.
    total_situation_bytes = sum(len(block.encode("utf-8")) for block in situation_blocks)
    assert total_situation_bytes < 1800, f"unexpected bloat: {total_situation_bytes}B"
    assert len(situation_blocks[2].encode("utf-8")) < 280
    assert len(situation_blocks[4].encode("utf-8")) < 280


def test_cast_fold_reemits_epoch_baseline_and_preserves_summary_cache_prefix(
    tmp_path: Path,
) -> None:
    worktree = _make_worktree(tmp_path / "repo")
    (worktree / "big1.txt").write_text("BIG1-" + ("a" * 900) + "\n", encoding="utf-8")
    (worktree / "tiny.txt").write_text("hi\n", encoding="utf-8")
    (worktree / "big2.txt").write_text("BIG2-" + ("b" * 900) + "\n", encoding="utf-8")
    config = _agent_config(
        worktree,
        context_reuse=True,
        rolling_compact=True,
        rolling_compact_threshold_high=400,
        checkpoint_root=tmp_path / "checkpoints",
        max_turns=10,
    )
    router = _SummaryFlushRouter(
        responses=[
            '{"type":"tool_call","name":"read_batch","arguments":{"paths":["big1.txt"]}}',
            '{"type":"tool_call","name":"read_batch","arguments":{"paths":["tiny.txt"]}}',
            '{"type":"tool_call","name":"read_batch","arguments":{"paths":["big2.txt"]}}',
            '{"type":"finish","summary":"done after fold","objective_met":true}',
        ]
    )
    writer = _FakeWriter()
    outcome = asyncio.run(_drive_loop(config, worktree, router, writer, "cast-compact"))
    assert outcome["status"] == "succeeded", outcome

    kinds = ["summary" if _is_summary_prompt(p) else "agent" for p in router.prompts]
    assert kinds == ["agent", "agent", "summary", "agent", "agent"]

    # Summary prompt preserves exact byte-for-byte prefix of turn 2 agent call.
    assert router.prompts[2]["messages"][:-1] == router.prompts[1]["messages"]

    # Turn 1 (epoch 0): epoch baseline; Turn 2 (epoch 0): delta.
    turn1_block = _extract_situation_block(_loop_state_messages(router.prompts[0])[-1])
    turn2_block = _extract_situation_block(_loop_state_messages(router.prompts[1])[-1])
    assert 'mode="epoch"' in turn1_block and 'context_epoch="0"' in turn1_block
    assert 'mode="delta"' in turn2_block and 'context_epoch="0"' in turn2_block

    # Turn 3 (first turn of epoch 1 after CAST fold): fresh epoch baseline; Turn 4: delta again!
    turn3_loop_states = _loop_state_messages(router.prompts[3])
    assert len(turn3_loop_states) == 1
    turn3_block = _extract_situation_block(turn3_loop_states[0])
    assert 'mode="epoch"' in turn3_block and 'context_epoch="1"' in turn3_block
    assert "AUTHORITY" in turn3_block
    assert "ANCHORS" in turn3_block

    turn4_loop_states = _loop_state_messages(router.prompts[4])
    assert len(turn4_loop_states) == 2
    assert turn4_loop_states[0] == turn3_loop_states[0]
    turn4_block = _extract_situation_block(turn4_loop_states[1])
    assert 'mode="delta"' in turn4_block and 'context_epoch="1"' in turn4_block
    assert "AUTHORITY" not in turn4_block

    # Post-fold turn 4 is a strict append-only extension of turn 3.
    assert (
        router.prompts[4]["messages"][: len(router.prompts[3]["messages"])]
        == router.prompts[3]["messages"]
    )


def test_non_trunk_mode_emits_epoch_then_deltas(tmp_path: Path) -> None:
    worktree = _make_worktree(tmp_path / "repo")
    config = _agent_config(
        worktree,
        context_reuse=False,
        checkpoint_root=None,
        max_turns=10,
    )
    router = _ScriptedRouter(
        [
            '{"type":"tool_call","name":"read_batch","arguments":{"paths":["alpha.txt"]}}',
            '{"type":"tool_call","name":"read_batch","arguments":{"paths":["beta.txt"]}}',
            '{"type":"finish","summary":"done","objective_met":true}',
        ]
    )
    outcome = asyncio.run(_drive_loop(config, worktree, router))
    assert outcome["status"] == "succeeded", outcome
    assert len(router.prompts) == 3

    # Append-only prefix preserved in non-trunk mode too.
    for idx in range(1, len(router.prompts)):
        prev_msgs = router.prompts[idx - 1]["messages"]
        assert router.prompts[idx]["messages"][: len(prev_msgs)] == prev_msgs

    blocks = [_extract_situation_block(msg) for msg in _loop_state_messages(router.prompts[-1])]
    assert len(blocks) == 3
    assert 'mode="epoch"' in blocks[0]
    assert 'mode="delta"' in blocks[1]
    assert 'mode="delta"' in blocks[2]
    assert "AUTHORITY" not in blocks[1]
    assert "AUTHORITY" not in blocks[2]
    assert inspect_state([]).source_watermark == 0
