from __future__ import annotations

import threading
from pathlib import Path

from cambium.oauth import (
    OAuthDoc,
    OAuthMissingError,
    OAuthStore,
    RefreshedTokens,
    TokenManager,
)


def _path(root: Path) -> Path:
    return root / ".local" / "share" / "cambium" / "oauth.json"


def _doc(expires_at: float) -> OAuthDoc:
    return OAuthDoc("codex", "stored-access", "stored-refresh", expires_at, None)


def test_refresh_does_not_overwrite_a_concurrent_login(tmp_path: Path) -> None:
    store_path = _path(tmp_path)
    store = OAuthStore(store_path)
    store.save_provider(_doc(0.0))
    refresh_started = threading.Event()
    release_refresh = threading.Event()
    result: list[tuple[str, str | None]] = []
    errors: list[BaseException] = []

    def refresh(_refresh_token: str) -> RefreshedTokens:
        refresh_started.set()
        assert release_refresh.wait(5.0)
        return RefreshedTokens("stale-refresh-access", 3600.0, "stale-refresh-token")

    manager = TokenManager(
        "codex",
        store,
        client_id="client",
        issuer="http://127.0.0.1:1",
        refresh=refresh,
        clock=lambda: 1000.0,
    )

    def run() -> None:
        try:
            result.append(manager.ensure_fresh())
        except BaseException as exc:  # pragma: no cover - failure diagnostics
            errors.append(exc)

    thread = threading.Thread(target=run)
    thread.start()
    assert refresh_started.wait(5.0)
    login = OAuthDoc("codex", "login-access", "login-refresh", 5000.0, None)
    store.save_provider(login)
    release_refresh.set()
    thread.join(5.0)

    assert not thread.is_alive()
    assert errors == []
    assert result == [("login-access", None)]
    record = store.read_provider("codex")
    assert record is not None
    assert record.doc == login


def test_refresh_does_not_restore_a_logged_out_provider(tmp_path: Path) -> None:
    store_path = _path(tmp_path)
    store = OAuthStore(store_path)
    store.save_provider(_doc(0.0))
    refresh_started = threading.Event()
    release_refresh = threading.Event()
    errors: list[BaseException] = []

    def refresh(_refresh_token: str) -> RefreshedTokens:
        refresh_started.set()
        assert release_refresh.wait(5.0)
        return RefreshedTokens("stale-refresh-access", 3600.0, "stale-refresh-token")

    manager = TokenManager(
        "codex",
        store,
        client_id="client",
        issuer="http://127.0.0.1:1",
        refresh=refresh,
        clock=lambda: 1000.0,
    )

    def run() -> None:
        try:
            manager.ensure_fresh()
        except BaseException as exc:
            errors.append(exc)

    thread = threading.Thread(target=run)
    thread.start()
    assert refresh_started.wait(5.0)
    assert store.remove_provider("codex") is True
    release_refresh.set()
    thread.join(5.0)

    assert not thread.is_alive()
    assert len(errors) == 1
    assert isinstance(errors[0], OAuthMissingError)
    assert store.read_provider("codex") is None
