"""Persistence contracts use temporary stores only, never production credentials."""

from __future__ import annotations

import errno
import io
import json
import os
import stat
from pathlib import Path
from typing import Any

import pytest

from cambium import atomic_file, auth, oauth, provider_config


def test_quarantine_exact_sorted_json(tmp_path: Path) -> None:
    source = tmp_path / "providers.json"
    records = [
        {"reason": "invalid", "entry": {"z": [1, {}, "é"], "a": False}},
        {"reason": "other", "entry": [None, "日本語", {"y": 2, "b": 1}]},
    ]
    path = provider_config._append_quarantine(source, records)
    assert path is not None
    assert path.read_bytes() == (json.dumps(records, indent=2, sort_keys=True) + "\n").encode()


def test_quarantine_serialization_work_is_linear(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = tmp_path / "providers.json"
    records = [{"entry": index, "reason": "invalid"} for index in range(2000)]
    provider_config._append_quarantine(source, records[:1000])
    original = provider_config._quarantine_json_bytes
    encoded_records = 0

    def counted(value: object, *, indent: int | None = None) -> bytes:
        nonlocal encoded_records
        if indent is not None:
            encoded_records += len(value) if isinstance(value, list) else 1
        return original(value, indent=indent)

    monkeypatch.setattr(provider_config, "_quarantine_json_bytes", counted)
    path = provider_config._append_quarantine(source, records[1000:])
    assert encoded_records == len(records)
    assert path is not None
    assert path.read_bytes() == (json.dumps(records, indent=2, sort_keys=True) + "\n").encode()


def test_secure_bytes_pins_directory_and_retries_short_writes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = tmp_path / "credentials"
    directory.mkdir(mode=0o700)
    fd = auth.open_directory(directory, create=False)
    assert fd is not None
    real_write = os.write
    writes = 0

    def short_write(file_fd: int, data: bytes) -> int:
        nonlocal writes
        writes += 1
        return real_write(file_fd, data[:3])

    monkeypatch.setattr(auth.os, "write", short_write)
    moved = tmp_path / "moved"
    directory.rename(moved)
    directory.mkdir(mode=0o700)
    try:
        auth.write_secure_bytes(fd, "test.json", b"old")
        inode = (moved / "test.json").stat().st_ino
        auth.write_secure_bytes(fd, "test.json", b"replacement", temp_prefix=".test-")
        check_fd = auth.open_secure_file(fd, "test.json")
        os.close(check_fd)
        os.fstat(fd)  # The borrowed directory fd remains open.
    finally:
        os.close(fd)
    assert writes == 5
    assert (moved / "test.json").read_bytes() == b"replacement"
    assert (moved / "test.json").stat().st_ino != inode
    assert list(directory.iterdir()) == []
    assert [path.name for path in moved.iterdir()] == ["test.json"]


@pytest.mark.parametrize("kind", ["auth", "oauth"])
def test_credential_store_replacement_and_partial_write_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    path = tmp_path / kind / f"{kind}.json"
    if kind == "auth":
        store = auth.AuthStore(path)

        def save(value: str) -> None:
            store.set_provider("test", value)

        def read() -> str:
            return store.read().providers[0].api_key

        error = auth.AuthStoreError
    else:
        oauth_store = oauth.OAuthStore(path)

        def save(value: str) -> None:
            oauth_store.save_provider(oauth.OAuthDoc("test", value, "refresh-test", 1234.0, None))

        def read() -> str:
            return oauth_store.validate("test").access_token

        error = oauth.OAuthStoreError

    save("first-test-value")
    old_inode = path.stat().st_ino
    save("second-test-value")
    assert path.stat().st_ino != old_inode
    assert read() == "second-test-value"
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert stat.S_IMODE(path.parent.stat().st_mode) == 0o700
    old = path.read_bytes()
    real_write = os.write
    written_fd = -1
    writes = 0

    def partial_then_fail(fd: int, data: bytes) -> int:
        nonlocal written_fd, writes
        written_fd = fd
        writes += 1
        if writes == 1:
            return real_write(fd, data[:5])
        raise OSError(errno.ENOSPC, "injected write failure")

    with monkeypatch.context() as patch:
        patch.setattr(auth.os, "write", partial_then_fail)
        with pytest.raises(error) as caught:
            save("third-test-value")
        assert type(caught.value) is error
    assert writes == 2
    assert path.read_bytes() == old
    assert read() == "second-test-value"
    assert list(path.parent.iterdir()) == [path]
    with pytest.raises(OSError, match="Bad file descriptor"):
        os.fstat(written_fd)


@pytest.mark.parametrize("kind", ["auth", "oauth"])
@pytest.mark.parametrize("stage", ["fchmod", "fsync", "replace"])
def test_secure_replacement_failure_types(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, kind: str, stage: str
) -> None:
    tmp_path.chmod(0o700)
    fd = auth.open_directory(tmp_path, create=False)
    assert fd is not None
    path = tmp_path / "test.json"
    path.write_bytes(b"old")
    path.chmod(0o600)

    def fail(*args: Any, **kwargs: Any) -> None:
        raise OSError(errno.EIO, "injected failure")

    try:
        monkeypatch.setattr(auth.os, stage, fail)
        writer = auth.write_secure_bytes if kind == "auth" else oauth._atomic_write
        error = auth.AuthStoreError if kind == "auth" else oauth.OAuthStoreError
        with pytest.raises(error) as caught:
            writer(fd, path.name, b"new")
        assert type(caught.value) is error
    finally:
        os.close(fd)
    assert path.read_bytes() == b"old"
    assert list(tmp_path.iterdir()) == [path]


def test_oauth_size_cap_and_schema_error_types(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "credentials" / "oauth.json"
    store = oauth.OAuthStore(path)
    original = oauth.OAuthDoc("test", "access-test", "refresh-test", 1234.0, None)
    store.save_provider(original)
    old = path.read_bytes()
    monkeypatch.setattr(oauth, "MAX_OAUTH_DOC_BYTES", len(old))
    store.save_provider(original)  # Exact cap fits.
    with pytest.raises(oauth.OAuthSchemaError):
        store.save_provider(
            oauth.OAuthDoc("test", "longer-access-test", "refresh-test", 1234.0, None)
        )
    assert path.read_bytes() == old
    assert list(path.parent.iterdir()) == [path]
    with pytest.raises(oauth.OAuthSchemaError):
        oauth._atomic_write(-1, "unused", b"x" * (len(old) + 1))
    with pytest.raises(auth.AuthSchemaError):
        auth.AuthStore(tmp_path / "auth.json").set_provider("test", "")


def test_replace_bytes_modes_and_directory_sync(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "private" / "value"
    with pytest.raises(FileNotFoundError):
        atomic_file.replace_bytes(path, b"new")
    assert not path.parent.exists()
    synced: list[int] = []
    real_sync = os.fsync

    def sync(fd: int) -> None:
        synced.append(stat.S_IFMT(os.fstat(fd).st_mode))
        real_sync(fd)

    monkeypatch.setattr(atomic_file.os, "fsync", sync)
    atomic_file.replace_bytes(path, b"old", create_parent=True, parent_mode=0o700)
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    inode = path.stat().st_ino
    atomic_file.replace_bytes(path, b"\x00new\xff", mode=0o640, fsync_dir=True, prefix=".custom-")
    assert path.read_bytes() == b"\x00new\xff"
    assert path.stat().st_ino != inode
    assert stat.S_IMODE(path.stat().st_mode) == 0o640
    assert stat.S_IMODE(path.parent.stat().st_mode) == 0o700
    assert synced == [stat.S_IFREG, stat.S_IFREG, stat.S_IFDIR]
    assert list(path.parent.iterdir()) == [path]


@pytest.mark.parametrize("stage", ["fchmod", "fdopen", "fsync", "replace"])
def test_replace_bytes_failure_closes_fd_and_preserves_target(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, stage: str
) -> None:
    path = tmp_path / "value"
    path.write_bytes(b"old")
    opened_fd = -1
    real_mkstemp = atomic_file.tempfile.mkstemp

    def mkstemp(*args: Any, **kwargs: Any) -> tuple[int, str]:
        nonlocal opened_fd
        opened_fd, name = real_mkstemp(*args, **kwargs)
        return opened_fd, name

    def fail(*args: Any, **kwargs: Any) -> None:
        raise OSError(errno.EIO, "injected failure")

    with monkeypatch.context() as patch:
        patch.setattr(atomic_file.tempfile, "mkstemp", mkstemp)
        patch.setattr(atomic_file.os, stage, fail)
        with pytest.raises(OSError, match="injected failure"):
            atomic_file.replace_bytes(path, b"new", mode=0o600)
    assert path.read_bytes() == b"old"
    assert list(tmp_path.iterdir()) == [path]
    with pytest.raises(OSError, match="Bad file descriptor"):
        os.fstat(opened_fd)


@pytest.mark.parametrize("newline", [None, "", "\n", "\r", "\r\n"])
@pytest.mark.parametrize("encoding", ["utf-8", "utf-16", "ascii"])
def test_replace_text_matches_text_io(tmp_path: Path, newline: str | None, encoding: str) -> None:
    content = "first\r\nsecond\nthird\rfourth"
    buffer = io.BytesIO()
    with io.TextIOWrapper(buffer, encoding=encoding, newline=newline) as stream:
        stream.write(content)
        stream.flush()
        expected = buffer.getvalue()
    path = tmp_path / "value"
    atomic_file.replace_text(path, content, encoding=encoding, newline=newline)
    assert path.read_bytes() == expected


def test_replace_text_encoding_failure_preserves_target(tmp_path: Path) -> None:
    path = tmp_path / "value"
    path.write_bytes(b"old")
    with pytest.raises(UnicodeEncodeError):
        atomic_file.replace_text(path, "é", encoding="ascii")
    with pytest.raises(ValueError):
        atomic_file.replace_text(path, "new", newline="invalid")
    assert path.read_bytes() == b"old"
    assert list(tmp_path.iterdir()) == [path]


def test_fsync_directory_closes_fd_on_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    atomic_file.fsync_directory(tmp_path)
    synced_fd = -1

    def fail(fd: int) -> None:
        nonlocal synced_fd
        synced_fd = fd
        raise OSError(errno.EIO, "injected sync failure")

    monkeypatch.setattr(atomic_file.os, "fsync", fail)
    with pytest.raises(OSError, match="injected sync failure"):
        atomic_file.fsync_directory(tmp_path)
    with pytest.raises(OSError, match="Bad file descriptor"):
        os.fstat(synced_fd)
    with pytest.raises(FileNotFoundError):
        atomic_file.fsync_directory(tmp_path / "missing")


@pytest.mark.parametrize("margin", [-1, 0, 1])
@pytest.mark.parametrize("existing_count", [0, 1])
def test_quarantine_exact_cap_boundary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, margin: int, existing_count: int
) -> None:
    source = tmp_path / "providers.json"
    records = [{"entry": "é", "reason": "invalid"}, {"entry": {}, "reason": "other"}]
    if existing_count:
        provider_config._append_quarantine(source, records[:existing_count])
    expected = (json.dumps(records, indent=2, sort_keys=True) + "\n").encode()
    monkeypatch.setattr(provider_config, "MAX_QUARANTINE_SIDECAR_BYTES", len(expected) + margin)
    path = provider_config._append_quarantine(source, records[existing_count:])
    assert path is not None
    accepted = records if margin >= 0 else records[:1]
    assert path.read_bytes() == (json.dumps(accepted, indent=2, sort_keys=True) + "\n").encode()
    assert len(path.read_bytes()) <= provider_config.MAX_QUARANTINE_SIDECAR_BYTES
    before = path.read_bytes()
    provider_config._append_quarantine(source, accepted)
    assert path.read_bytes() == before  # Duplicate additions do not rewrite the sidecar.


def test_quarantine_unserializable_suffix_keeps_accepted_prefix(tmp_path: Path) -> None:
    source = tmp_path / "providers.json"
    records = [
        {"entry": 1, "reason": "invalid"},
        {"entry": 2, "reason": "invalid"},
        {"entry": 3, "reason": "invalid", "extra": object()},
        {"entry": 4, "reason": "invalid"},
    ]
    provider_config._append_quarantine(source, records[:1])
    path = provider_config._append_quarantine(source, records[1:])
    assert path is not None
    assert path.read_bytes() == (json.dumps(records[:2], indent=2, sort_keys=True) + "\n").encode()
    previous = path.read_bytes()
    provider_config._append_quarantine(source, records[2:])
    assert path.read_bytes() == previous


def test_quarantine_existing_array_values_keep_exact_format(tmp_path: Path) -> None:
    source = tmp_path / "providers.json"
    path = provider_config.provider_quarantine_path(source)
    existing: list[object] = [None, False, [], {}, "é", {"other": {"z": 1, "a": []}}]
    path.write_text(json.dumps(existing), encoding="utf-8")
    record = {"entry": {}, "reason": "invalid"}
    provider_config._append_quarantine(source, [record])
    expected = (json.dumps([*existing, record], indent=2, sort_keys=True) + "\n").encode()
    assert path.read_bytes() == expected
