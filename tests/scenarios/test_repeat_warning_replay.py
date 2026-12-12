"""The repeated-evidence warning survives turn and epoch checkpoints unchanged."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from cambium import worker
from cambium.checkpoints import messages_sha256


@pytest.mark.parametrize(
    "directive",
    [worker.REPEATED_EVIDENCE_DIRECTIVE, worker.REPEATED_EVIDENCE_FINALIZATION_DIRECTIVE],
)
def test_repeat_warning_roundtrips_through_checkpoints(tmp_path: Path, directive: str) -> None:
    worktree = tmp_path / "repo"
    worktree.mkdir()
    assert worker.git("init", "-b", "main", cwd=worktree)[0] == 0
    assert (
        worker.git(
            "-c",
            "user.name=agent-local",
            "-c",
            "user.email=agent-local@example.invalid",
            "commit",
            "--allow-empty",
            "-m",
            "initial",
            cwd=worktree,
        )[0]
        == 0
    )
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
    )
    transcript = [
        {"role": "user", "content": directive},
        {"role": "user", "content": "task prose e"},
        {"role": "user", "content": "tool read_batch ok=True\nobserved e"},
        {"role": "user", "content": directive + " e"},
    ]

    path = worker.write_checkpoint_file(config, 1, transcript, {}, [], no_progress_actions=0)
    assert path is not None
    saved = worker.load_turn_checkpoint(config, path.relative_to(tmp_path).as_posix())
    persisted = saved["transcript"]
    assert persisted == transcript

    detector = worker.ProgressDetector(worker.DEFAULT_PROGRESS_WINDOW)
    detector.restore(persisted[:1])
    assert detector._repeat_warning_sent
    detector.restore(
        [
            *persisted[:1],
            {
                "role": "assistant",
                "content": json.dumps(
                    {
                        "type": "tool_call",
                        "name": "read_batch",
                        "arguments": {"paths": ["alpha.txt"]},
                    }
                ),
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

    epoch = worker.write_epoch_checkpoint(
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
    saved_epoch = worker.load_epoch_checkpoint(config, epoch.checkpoint_ref, expect_task_id=True)
    assert saved_epoch.task_id == config.task_id and saved_epoch.epoch == 1
    assert saved_epoch.continuation_suffix == transcript
    assert saved_epoch.cache_key.full_sha256 == messages_sha256(saved_epoch.full_messages)
