"""Child environments carry the operator's Git identity, not user@hostname."""

from __future__ import annotations

import subprocess
from collections.abc import Iterator
from pathlib import Path

import pytest

from cambium.process_env import build_subprocess_env, operator_git_identity


@pytest.fixture
def operator_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    for name in ("XDG_CONFIG_HOME", "GIT_CONFIG_GLOBAL", "GIT_CONFIG_NOSYSTEM"):
        monkeypatch.delenv(name, raising=False)
    operator_git_identity.cache_clear()
    yield home
    operator_git_identity.cache_clear()


def _commit_identity(repo: Path, env: dict[str, str]) -> str:
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    subprocess.run(
        ["git", "-C", str(repo), "commit", "--allow-empty", "-qm", "x"], check=True, env=env
    )
    return subprocess.run(
        ["git", "-C", str(repo), "log", "-1", "--format=%an <%ae>|%cn <%ce>"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def test_child_commit_uses_operator_global_identity(operator_home: Path, tmp_path: Path) -> None:
    (operator_home / ".gitconfig").write_text(
        "[user]\n\tname = Op Erator\n\temail = op@example.test\n[credential]\n\thelper = store\n",
        encoding="utf-8",
    )
    env = build_subprocess_env({})

    assert "HOME" not in env
    assert _commit_identity(tmp_path / "repo", env) == (
        "Op Erator <op@example.test>|Op Erator <op@example.test>"
    )


def test_unset_operator_identity_forwards_nothing(operator_home: Path) -> None:
    env = build_subprocess_env({})

    assert not any(name.startswith(("GIT_AUTHOR_", "GIT_COMMITTER_")) for name in env)
