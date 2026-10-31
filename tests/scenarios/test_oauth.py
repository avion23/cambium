"""Real multiprocess rotating-token refresh against a loopback issuer."""

from __future__ import annotations

import base64
import json
import multiprocessing
import stat
import threading
import time
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from cambium.oauth import (
    OAuthDoc,
    OAuthStore,
    TokenManager,
)

STALE_ACCESS = "stale-access"
STALE_REFRESH = "stale-refresh"
FAKE_CLIENT_ID = "cli-client"
USER_CODE = "USER-CODE-1"
DEVICE_AUTH_ID = "device-auth-1"
AUTH_CODE = "auth-code-1"
CODE_VERIFIER = "verifier-1"
ACCOUNT_ID = "acct-refreshed"


def _jwt(payload: dict[str, Any]) -> str:
    def _enc(obj: Any) -> str:
        encoded = base64.urlsafe_b64encode(json.dumps(obj).encode("utf-8"))
        return encoded.rstrip(b"=").decode("ascii")

    return f"{_enc({'alg': 'none'})}.{_enc(payload)}.signature"


ID_TOKEN = _jwt({"chatgpt_account_id": ACCOUNT_ID, "exp": 1900000000})


def _store_path(root: Path) -> Path:
    return root / ".local" / "share" / "cambium" / "oauth.json"


def _doc(
    provider: str = "codex",
    access: str = "access-1",
    refresh: str = "refresh-1",
    expires_at: float | None = None,
    account_id: str | None = ACCOUNT_ID,
) -> OAuthDoc:
    return OAuthDoc(
        provider,
        access,
        refresh,
        time.time() + 3600 if expires_at is None else expires_at,
        account_id,
    )


def _stale_doc() -> OAuthDoc:
    return _doc(access=STALE_ACCESS, refresh=STALE_REFRESH, expires_at=time.time() - 3600)


# --------------------------------------------------------------------------- #
# Fake issuer
# --------------------------------------------------------------------------- #


class _FakeState:
    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        self.usercode_interval: str = "1"
        self.poll_mode: str = "approve"  # approve | pending_forever
        self.poll_pending: int = 2
        self.exchange_status: int = 200
        self.refresh_status: int = 200
        self.refresh_sleep_s: float = 0.0
        self.device_token_sleep_s: float = 0.0
        self.refresh_include_refresh: bool = True
        self.usercode_count: int = 0
        self.poll_count: int = 0
        self.exchange_count: int = 0
        self.refresh_count: int = 0
        self.refresh_bodies: list[str] = []


_FAKE = _FakeState()
_FAKE_LOCK = threading.Lock()


class _FakeIssuerHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"

    def do_POST(self) -> None:  # noqa: N802 (http.server API)
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""
        if self.path == "/api/accounts/deviceauth/usercode":
            with _FAKE_LOCK:
                _FAKE.usercode_count += 1
                body: dict[str, Any] = {
                    "device_auth_id": DEVICE_AUTH_ID,
                    "user_code": USER_CODE,
                    "interval": _FAKE.usercode_interval,
                }
            status = 200
        elif self.path == "/api/accounts/deviceauth/token":
            with _FAKE_LOCK:
                _FAKE.poll_count += 1
                pending = (
                    _FAKE.poll_mode == "pending_forever" or _FAKE.poll_count <= _FAKE.poll_pending
                )
                sleep_s = _FAKE.device_token_sleep_s
            if sleep_s > 0:
                time.sleep(sleep_s)
            if pending:
                status = 403
                body = {"error": "authorization_pending"}
            else:
                status = 200
                body = {
                    "authorization_code": AUTH_CODE,
                    "code_verifier": CODE_VERIFIER,
                    "code_challenge": "challenge-1",
                }
        elif self.path == "/oauth/token":
            text = raw.decode("utf-8", "replace")
            if "grant_type=refresh_token" in text:
                with _FAKE_LOCK:
                    _FAKE.refresh_count += 1
                    _FAKE.refresh_bodies.append(text)
                    status = _FAKE.refresh_status
                    sleep_s = _FAKE.refresh_sleep_s
                    include_refresh = _FAKE.refresh_include_refresh
                    n = _FAKE.refresh_count
                if sleep_s > 0:
                    time.sleep(sleep_s)
                if status == 200:
                    body = {
                        "access_token": f"new-access-{n}",
                        "refresh_token": f"new-refresh-{n}" if include_refresh else "omitted",
                        "expires_in": 3600,
                        "id_token": ID_TOKEN,
                    }
                    if not include_refresh:
                        del body["refresh_token"]
                elif status == 400:
                    body = {"error": "invalid_grant"}
                else:
                    body = {"error": "server_error"}
            else:
                with _FAKE_LOCK:
                    _FAKE.exchange_count += 1
                    status = _FAKE.exchange_status
                if status == 200:
                    body = {
                        "access_token": "flow-access",
                        "refresh_token": "flow-refresh",
                        "expires_in": 3600,
                        "id_token": ID_TOKEN,
                    }
                else:
                    body = {"error": "server_error"}
        else:
            self.send_error(404)
            return
        encoded = json.dumps(body).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        self.send_header("Connection", "close")
        self.end_headers()
        try:
            self.wfile.write(encoded)
        except BrokenPipeError:
            # Timeout tests intentionally close the client before the delayed
            # fake issuer replies; that is expected harness behavior.
            pass

    def log_message(self, format: str = "", *args: object) -> None:
        pass


class _FakeIssuer:
    """Loopback-only fake of the codex issuer's device-auth and token endpoints."""

    def __init__(self) -> None:
        _FAKE.reset()
        self.fake = _FAKE
        self._httpd = ThreadingHTTPServer(("127.0.0.1", 0), _FakeIssuerHandler)
        self._thread = threading.Thread(
            target=self._httpd.serve_forever,
            kwargs={"poll_interval": 0.005},
            daemon=True,
        )
        self._thread.start()

    @property
    def issuer(self) -> str:
        return f"http://127.0.0.1:{self._httpd.server_port}"

    def close(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()


@contextmanager
def _fake_issuer():
    server = _FakeIssuer()
    try:
        yield server
    finally:
        server.close()


# --------------------------------------------------------------------------- #
# Store hardening
# --------------------------------------------------------------------------- #


# --------------------------------------------------------------------------- #
# Codex CLI session import
# --------------------------------------------------------------------------- #


# --------------------------------------------------------------------------- #
# TokenManager refresh transaction
# --------------------------------------------------------------------------- #


def _refresh_worker(
    store_path: str,
    issuer: str,
    barrier: Any,
    out_queue: Any,
) -> None:
    store = OAuthStore(Path(store_path))
    manager = TokenManager("codex", store, client_id=FAKE_CLIENT_ID, issuer=issuer)
    barrier.wait()
    try:
        access, account_id = manager.ensure_fresh()
    except Exception as exc:  # pragma: no cover - failure diagnostics
        out_queue.put(("error", repr(exc)))
    else:
        out_queue.put(("ok", access, account_id))


def test_refresh_multiprocess_rotating_race(tmp_path: Path) -> None:
    """Two processes start from the same stale doc: exactly one refresh POST.

    Both processes use the real per-provider flock file and the fake issuer;
    the loser of the lock re-reads the store and returns the rotated document
    without refreshing, and the old refresh token is never reused after the
    rotation.
    """
    with _fake_issuer() as server:
        # Hold the first refresh long enough for the other process to contend
        # for the real flock, without spending half a second in the fake HTTP
        # handler on every run.
        server.fake.refresh_sleep_s = 0.1
        path = _store_path(tmp_path)
        store = OAuthStore(path)
        store.save_provider(_stale_doc())

        context = multiprocessing.get_context("spawn")
        barrier = context.Barrier(2)
        out_queue = context.Queue()
        workers = [
            context.Process(
                target=_refresh_worker,
                args=(str(path), server.issuer, barrier, out_queue),
            )
            for _ in range(2)
        ]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=60)
        assert all(worker.exitcode == 0 for worker in workers)

        results = [out_queue.get(timeout=5) for _ in range(2)]
        assert all(result[0] == "ok" for result in results), results
        assert results[0][1] == results[1][1]  # both end with the SAME access token
        assert results[0][2] == results[1][2]

        assert server.fake.refresh_count == 1  # exactly one refresh POST
        assert len(server.fake.refresh_bodies) == 1
        assert "refresh_token=stale-refresh" in server.fake.refresh_bodies[0]
        # The rotated refresh token is never sent back to the issuer.
        assert "new-refresh" not in server.fake.refresh_bodies[0]

        record = store.read_provider("codex")
        assert record is not None and not record.disabled
        assert record.doc.refresh_token == "new-refresh-1"
        assert record.doc.access_token == "new-access-1"
        assert record.doc.account_id == ACCOUNT_ID
        assert record.doc.expires_at > time.time() + 3500
        # The persistent per-provider lock file survives (never deleted).
        lock_file = path.parent / "oauth.codex.lock"
        assert lock_file.exists()
        assert stat.S_IMODE(lock_file.stat().st_mode) == 0o600


# --------------------------------------------------------------------------- #
# Device flow
# --------------------------------------------------------------------------- #
