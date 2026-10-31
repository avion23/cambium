"""Focused security scenarios for the Cambium auth store and launcher."""

from __future__ import annotations

import os
import stat
from pathlib import Path

import pytest

from cambium import auth

SECRET = "key-value-must-never-appear-in-diagnostics"


def _store_path(root: Path) -> Path:
    return root / ".local" / "share" / "cambium" / "auth.json"


def test_secure_create_update_remove_and_atomic_replacement(tmp_path: Path) -> None:
    path = _store_path(tmp_path)
    store = auth.AuthStore(path)

    store.set_provider("openai", SECRET)
    directory_stat = path.parent.stat()
    file_stat = path.stat()
    assert stat.S_IMODE(directory_stat.st_mode) == 0o700
    assert directory_stat.st_uid == os.geteuid()
    assert stat.S_IMODE(file_stat.st_mode) == 0o600
    assert file_stat.st_uid == os.geteuid()
    assert file_stat.st_nlink == 1
    assert store.read().providers[0].api_key == SECRET
    first_inode = file_stat.st_ino

    store.set_provider("openai", "replacement")
    assert path.stat().st_ino != first_inode
    assert store.read().providers[0].api_key == "replacement"
    assert not list(path.parent.glob("*.bak*"))
    assert not list(path.parent.glob(".auth.json.tmp-*"))

    assert store.remove_provider("openai") is True
    assert store.read().providers == ()
    assert store.remove_provider("openai") is False


def test_directory_swap_after_validation_does_not_write_moved_tree(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    home = tmp_path / "home"
    path = _store_path(home)
    path.parent.mkdir(parents=True, mode=0o700)
    outside = tmp_path / "outside"
    outside.mkdir()
    moved_local = outside / "moved-local"
    final_identity = (path.parent.stat().st_dev, path.parent.stat().st_ino)
    real_stat = auth.os.stat
    swapped = False

    def swap_after_final_directory_stat(
        target: os.PathLike[str] | str | int, *args: object, **kwargs: object
    ) -> os.stat_result:
        nonlocal swapped
        result = real_stat(target, *args, **kwargs)
        if not swapped and (result.st_dev, result.st_ino) == final_identity:
            swapped = True
            (home / ".local").rename(moved_local)
            path.parent.mkdir(parents=True, mode=0o700)
        return result

    monkeypatch.setattr(auth.os, "stat", swap_after_final_directory_stat)

    with pytest.raises(auth.AuthStoreError, match="changed"):
        auth.AuthStore(path).set_provider("openai", SECRET)

    assert swapped
    assert not (moved_local / "share" / "cambium" / "auth.json").exists()
    assert not path.exists()
