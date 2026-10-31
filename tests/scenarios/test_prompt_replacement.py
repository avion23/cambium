"""Deployment replaces policy text; active sessions retain their snapshot."""

from pathlib import Path

from cambium import prompts, worker


def test_atomic_replacement_changes_new_prompts_not_existing_snapshot(
    tmp_path: Path,
    monkeypatch,
) -> None:
    path = tmp_path / "prompts.json"
    monkeypatch.setenv("CAMBIUM_PROMPTS", str(path))
    first = {"coding": "Inspect then make the smallest change.", "summary": "Keep open work."}
    prompts.save_policy(first)
    pinned = prompts.load_policy()
    before = worker._build_agent_prompt("task", [], [], prompt_policy=pinned)
    second = {**first, "coding": "Locate, edit, verify."}
    prompts.save_policy(second)
    after = worker._build_agent_prompt("task", [], [], prompt_policy=prompts.load_policy())
    assert first["coding"] in before["messages"][0]["content"]
    assert second["coding"] in after["messages"][0]["content"]
    assert before == worker._build_agent_prompt("task", [], [], prompt_policy=pinned)
    assert '"type":"finish"' in after["messages"][0]["content"]
    assert (
        "all material findings, requested evidence, and next actions"
        in after["messages"][0]["content"]
    )
    assert "Mention checks by outcome" in after["messages"][0]["content"]
    for guidance in (
        "Keep trivial lookups and one-turn read-only probes local",
        "Batch known independent reads in one action",
        "Delegate substantial independent reasoning, editing, or long verification together",
        "max_turns=8/max_wall_s=300",
        "max_turns=12/max_wall_s=600",
        "explicit values always win",
    ):
        assert guidance in after["messages"][0]["content"]
    assert "summary_entry" not in second["coding"]
