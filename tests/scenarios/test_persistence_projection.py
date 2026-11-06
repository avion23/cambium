"""Cut provenance is local data, not a wider secret-recognition policy."""
from __future__ import annotations

import asyncio
import hashlib
import io
import json
import re
from dataclasses import replace
from pathlib import Path

import pytest

from cambium import summary_trunk, tools, worker
from cambium.branch_state import BranchState
from cambium.redact import PersistenceProjection, Redactor
from cambium.situation import render_situation_frame


def test_cut_intersections_are_recursive_local_and_utf8_aware() -> None:
    secret = "SYNTHETIC-ONLY-93827"
    redactor = Redactor(secret_values=[secret])
    projection = PersistenceProjection(redactor)
    source = "public " + secret + " tail"
    projection.observe_slice(source, 0, 7 + 10)
    assert projection.fragments == {secret[:10]}
    projection.observe_slice(source[:17], 0, 7 + 3)
    assert projection.fragments == {secret[:10], secret[:3]}
    assert projection.redact_text("copied " + secret[:3]) == "copied ***"
    assert redactor.secret_values == {secret}
    projection.remember(["e"])
    assert projection.redact_text(secret) == "***"  # Never split the enclosing known value.
    isolated = projection.fork()
    isolated.observe_slice(source, 0, 8)
    assert "S" in isolated.fragments and "S" not in projection.fragments

    unicode_projection = PersistenceProjection(Redactor(secret_values=["éΩx"]))
    unicode_projection.observe_slice("aéΩx!", 0, 4, byte_offsets=True, errors="replace")
    assert unicode_projection.fragments == {"é�"}
    assert unicode_projection.redact_text("é�") == "***"
    escaped = PersistenceProjection(Redactor(secret_values=["ab"]))
    escaped.observe_slice(r"\u0061\u0062", 0, 6)
    assert escaped.fragments == {r"\u0061"}
    assert escaped.redact_text(r"copied \u0061") == "copied ***"


def test_first_read_cut_and_parallel_reads_return_safe_projections(tmp_path: Path) -> None:
    secret = "SYNTHETIC-READ-ONLY-93827"
    redactor = Redactor(secret_values=[secret])
    cut = tools.READ_BATCH_MAX_BYTES_PER_FILE - len(tools.READ_TRUNCATION_MARKER.encode())
    source = "x" * (cut - 11) + secret + "z" * 100
    (tmp_path / "one").write_text(source)
    (tmp_path / "two").write_text("unchanged benign evidence")
    context = tools.ToolContext(tmp_path, redactor=redactor)
    result = asyncio.run(tools.run_tool("read_batch", {"paths": ["one", "two"]}, context))
    assert result.ok
    assert secret[:11] in result.output and secret not in result.output
    assert result.safe_output is not None and secret[:11] not in result.safe_output
    assert secret[:11] in result.fragments
    assert context.projection.fragments == frozenset()
    projection = PersistenceProjection(redactor, result.fragments)
    # A subsequent worker observation cap is another source cut, not a lookup.
    position = result.output.index(secret[:11])
    projection.observe_slice(result.output, 0, position + 5)
    assert secret[:5] in projection.fragments
    assert secret[:5] not in projection.redact_text(result.output[:position + 5])


def test_shell_head_tail_fragments_preserve_raw_and_safe_spill(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("CAMBIUM_SESSION_ID", str(tmp_path))
    secret = "SYNTHETIC-SHELL-ONLY-93827"
    split = 13
    raw = (b"\xff" + b"x" * (tools.SHELL_OUTPUT_HEAD_BYTES - split - 1)
           + secret.encode() + b"z" * 70000
           + secret.encode() + b"y" * (tools.SHELL_OUTPUT_TAIL_BYTES - len(secret) + split))
    context = tools.ToolContext(tmp_path, redactor=Redactor(secret_values=[secret]))
    output, safe, ref, digest, count = tools._shell_output(io.BytesIO(raw), io.BytesIO(), context)
    assert secret[:split] in output and secret[split:] in output
    assert secret[:split] not in safe and secret[split:] not in safe
    assert context.projection.fragments == {secret[:split], secret[split:]}
    assert ref and digest and count
    assert secret.encode() not in (tmp_path / ref).read_bytes()


def test_summary_cut_hook_and_typed_short_literal_projection() -> None:
    secret = "e-SYNTHETIC-SUMMARY-ONLY-93827"
    projection = PersistenceProjection(Redactor(secret_values=[secret]))
    head = [{"role": "system", "content": "system"}, {"role": "user", "content": "task"}]
    raw = [{"role": "user", "content": "literal e"}]
    _, expected = summary_trunk.build_summary_request(head, raw, through_turn=1)
    cut = summary_trunk.SUMMARY_MAX_TEXT_BYTES - len(
        summary_trunk.SUMMARY_TRUNCATION_MARKER.encode()
    )
    content = json.dumps({
        "objective": "retain evidence",
        "outcome": "x" * (cut - 1) + secret,
        "facts_added": ["F1: e is observed"],
        "facts_invalidated": ["F1"],
        "verbatim_evidence": ["literal e"],
    })
    entry = summary_trunk.parse_summary_response(content, expected, projection=projection)
    assert projection.fragments == {"e"}
    live = summary_trunk.render_summary_message(entry)
    safe = summary_trunk.project_summary_entry(entry, projection)
    assert summary_trunk.parse_summary_message(summary_trunk.render_summary_message(safe)) == safe
    assert safe.source_sha256 == expected.source_sha256 and safe.type == "summary_entry"
    assert safe.facts_added[0].startswith("F1:") and safe.facts_invalidated == ("F1",)
    assert safe.verbatim_evidence == () and "omitted" in safe.outcome
    assert live == summary_trunk.render_summary_message(entry)
    assert entry.verbatim_evidence == ("literal e",)
    with pytest.raises(summary_trunk.SummaryTrunkError, match="not present"):
        summary_trunk.parse_summary_response(
            content.replace("literal e", "invented e"), expected, projection=projection
        )


def test_short_fragments_do_not_rewrite_message_controls_or_frame_identity():
    projection = PersistenceProjection(Redactor(secret_values=["e-SYNTHETIC-93827"]))
    projection.observe_slice("e-SYNTHETIC-93827", 0, 1)
    state = BranchState()
    state = replace(state, identity=replace(state.identity, branch_id="e"),
                    mission=replace(state.mission, objective="observed e"))
    frame = render_situation_frame(state)
    raw = [
        {"role": "system", "content": "system schema and tools"},
        {"role": "assistant", "content": json.dumps(
            {"type": "tool_call", "name": "read_batch", "arguments": {"paths": ["e.txt"]}}
        )},
        {"role": "user", "content": "<cambium-loop-state>turn=1 epoch=1\n" + frame
                                     + "</cambium-loop-state>"},
        {"role": "user", "content": "tool inspect_state ok=True\n" + frame},
    ]
    safe = worker._safe_checkpoint_messages(raw, projection)
    assert safe[0] == raw[0]
    assert [message["role"] for message in safe] == [message["role"] for message in raw]
    action = json.loads(safe[1]["content"])
    assert action == {
        "type": "tool_call", "name": "read_batch", "arguments": {"paths": ["e.txt"]}
    }
    assert safe[2]["content"].startswith("<cambium-loop-state>turn=1 epoch=1\n")
    assert safe[2]["content"].endswith("</cambium-loop-state>")
    assert safe[3]["content"].startswith('tool inspect_state ok=True\n<cambium-situation ')
    for message in safe[2:]:
        assert 'branch_id="e"' in message["content"]
        assert "observed e" not in message["content"]
        content = message["content"]
        start = content.index("<cambium-situation ")
        end = content.index("</cambium-situation>") + len("</cambium-situation>")
        lines = content[start:end].splitlines()
        digest = re.search(r'frame_sha256="([0-9a-f]{64})"', lines[0])[1]
        assert digest == hashlib.sha256("\n".join(lines[1:-1]).encode()).hexdigest()


@pytest.mark.parametrize(
    "directive",
    [worker.REPEATED_EVIDENCE_DIRECTIVE, worker.REPEATED_EVIDENCE_FINALIZATION_DIRECTIVE],
)
@pytest.mark.parametrize("derived_fragment", [False, True])
def test_repeat_warning_roundtrips_as_control_without_exempting_prose(
    tmp_path: Path, directive: str, derived_fragment: bool
) -> None:
    worktree = tmp_path / "repo"
    worktree.mkdir()
    assert worker.git("init", "-b", "main", cwd=worktree)[0] == 0
    assert worker.git(
        "-c", "user.name=agent-local", "-c", "user.email=agent-local@example.invalid",
        "commit", "--allow-empty", "-m", "initial", cwd=worktree,
    )[0] == 0
    secret = "e-SYNTHETIC-CONTROL-93827"
    redactor = Redactor(secret_values=[secret])
    projection = PersistenceProjection(redactor)
    if derived_fragment:
        projection.observe_slice(secret, 0, 1)
        assert projection.fragments == {"e"}

    config = worker.AgentConfig(
        task_id="repeat-warning",
        generation=1,
        task="preserve warning replay",
        worktree=worktree,
        base_commit=None,
        fanout_config=None,
        max_turns=5,
        max_tokens=1000,
        shell_permission=False,
        network_permission=False,
        heartbeat_interval_s=0.1,
        max_wall_s=60.0,
        checkpoint_root=tmp_path,
        redactor=redactor,
        persistence=projection,
    )
    exact_control = {"role": "user", "content": directive}
    near_match = {"role": "user", "content": directive + " e"}
    transcript = [
        exact_control,
        {"role": "user", "content": "task prose e"},
        {"role": "user", "content": "tool read_batch ok=True\nobserved e"},
        near_match,
    ]

    path = worker._write_checkpoint_file(
        config, 1, transcript, {}, [], no_progress_actions=0
    )
    assert path is not None
    saved = worker._load_turn_checkpoint(config, path.relative_to(tmp_path).as_posix())
    persisted = saved["transcript"]
    assert persisted[0] == exact_control
    expected_prose = "task pros*** ***" if derived_fragment else "task prose e"
    expected_tool = (
        "tool read_batch ok=True\nobs***rv***d ***"
        if derived_fragment
        else "tool read_batch ok=True\nobserved e"
    )
    assert persisted[1]["content"] == expected_prose
    assert persisted[2]["content"] == expected_tool
    assert (persisted[3]["content"] != near_match["content"]) is derived_fragment
    assert ("***" in persisted[3]["content"]) is derived_fragment

    detector = worker._ProgressDetector(
        worker.MAX_NO_PROGRESS_ACTIONS, worker.DEFAULT_PROGRESS_WINDOW
    )
    detector.restore(persisted[:1])
    assert detector._repeat_warning_sent
    detector.restore(
        [
            *persisted[:1],
            {
                "role": "assistant",
                "content": json.dumps({
                    "type": "tool_call",
                    "name": "read_batch",
                    "arguments": {"paths": ["alpha.txt"]},
                }),
            },
            {
                "role": "user",
                "content": "tool read_batch ok=True\n--- alpha.txt ---\nnew evidence",
            },
        ]
    )
    assert not detector._repeat_warning_sent
    detector.restore(persisted[:1])
    detector.clear_read_evidence()
    assert not detector._repeat_warning_sent

    epoch = worker._write_epoch_checkpoint(
        config,
        turn=1,
        epoch=1,
        provider_messages=[{"role": "system", "content": "system"}],
        continuation_suffix=transcript,
        provider=None,
        model="loopback-model",
        tools_sha256="0" * 64,
    )
    assert epoch is not None
    saved_epoch = worker._load_epoch_checkpoint(
        config, epoch.checkpoint_ref, expect_task_id=True
    )
    assert saved_epoch.task_id == config.task_id and saved_epoch.epoch == 1
    assert saved_epoch.continuation_suffix[0] == exact_control
    assert saved_epoch.cache_key.redacted is derived_fragment
    assert saved_epoch.cache_key.full_sha256 == worker._messages_sha256(
        saved_epoch.full_messages
    )
    assert all(
        len(message["content"].encode("utf-8")) <= worker.MAX_OBSERVATION_BYTES
        for message in saved_epoch.full_messages
    )


def test_finish_summary_caps_record_fragments_before_persistence():
    secret = "SYNTHETIC-FINAL-ONLY-93827"
    projection = PersistenceProjection(Redactor(secret_values=[secret]))
    response = "x" * (worker.MAX_SUMMARY_CHARS - 12) + secret + " tail"
    action = {"type": "finish", "summary": response, "objective_met": True}
    live = worker._canonical_action_message(action, projection)
    terminal = worker._terminal_action_record(action, projection)
    assert projection.fragments
    safe = worker._safe_checkpoint_messages([live], projection)[0]
    safe_action = json.loads(safe["content"])
    assert safe_action["type"] == "finish" and safe_action["objective_met"] is True
    assert action["summary"] == response
    safe_terminal = worker._project_action(terminal, projection)
    assert all(fragment not in safe_action["summary"] and fragment not in safe_terminal["summary"]
               for fragment in projection.fragments)
