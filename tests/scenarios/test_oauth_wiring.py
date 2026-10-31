"""Supervisor hands workers access/account values, never the refresh token."""

from __future__ import annotations

import base64
import json
import time
from pathlib import Path
from typing import Any

from cambium import supervisor
from cambium.oauth import (
    OAuthDoc,
    OAuthStore,
)

ACCESS = "access-token-1"
REFRESH = "refresh-token-1"
ACCOUNT = "account-id-1"
CLIENT_ID = "cli-client"
USER_CODE = "USER-CODE-1"
DEVICE_AUTH_ID = "device-auth-1"
AUTH_CODE = "auth-code-1"
CODE_VERIFIER = "verifier-1"
FLOW_ACCESS = "flow-access"
FLOW_REFRESH = "flow-refresh"


def _jwt(payload: dict[str, Any]) -> str:
    def _enc(obj: Any) -> str:
        encoded = base64.urlsafe_b64encode(json.dumps(obj).encode("utf-8"))
        return encoded.rstrip(b"=").decode("ascii")

    return f"{_enc({'alg': 'none'})}.{_enc(payload)}.signature"


ID_TOKEN = _jwt({"chatgpt_account_id": ACCOUNT, "exp": 1900000000})


def _store_path(root: Path) -> Path:
    return root / ".local" / "share" / "cambium" / "oauth.json"


def _doc(
    *,
    access: str = ACCESS,
    refresh: str = REFRESH,
    expires_at: float | None = None,
    account_id: str | None = ACCOUNT,
) -> OAuthDoc:
    return OAuthDoc(
        "codex",
        access,
        refresh,
        time.time() + 3600 if expires_at is None else expires_at,
        account_id,
    )


def _codex_config(path: Path) -> Path:
    """A providers.json with one codex_chatgpt provider (and one api-key peer)."""
    path.write_text(
        json.dumps(
            {
                "providers": [
                    {
                        "name": "codex",
                        "tier": "strong",
                        "auth": "codex_chatgpt",
                        "protocol": "codex_responses",
                        "model": "gpt-5.6-sol",
                        "required": True,
                    },
                    {
                        "name": "openai",
                        "tier": "strong",
                        "base_url": "https://api.openai.com/v1",
                        "api_key_env": "CAMBIUM_PROVIDER_OPENAI_API_KEY",
                        "api_key": "sk-oauth-wiring-openai",
                        "model": "gpt-5.6",
                    },
                ]
            }
        ),
        encoding="utf-8",
    )
    return path


def _codex_spec(config: Path, tmp_path: Path) -> dict[str, Any]:
    return {
        "task_id": "codex-task",
        "task": "do the thing",
        "repo": str(tmp_path / "repo"),
        "worktree_path": str(tmp_path / "wt"),
        "branch": "cambium-oauth-task",
        "fanout_config": {
            "providers": [{"name": "codex"}],
            "tier": "strong",
            "model": "gpt-5.6-sol",
        },
        "provider_config_path": str(config),
    }


# --------------------------------------------------------------------------- #
# Fake issuer (http.server in a thread — loopback only, no network)
# --------------------------------------------------------------------------- #


# --------------------------------------------------------------------------- #
# Supervisor preflight (fail closed, LOCAL read only)
# --------------------------------------------------------------------------- #


# --------------------------------------------------------------------------- #
# Worker env handoff: access token + account id, NEVER the refresh token
# --------------------------------------------------------------------------- #


def test_worker_environment_injects_access_and_account_never_refresh(
    tmp_path: Path,
) -> None:
    config = _codex_config(tmp_path / "providers.json")
    spec = _codex_spec(config, tmp_path)
    store = OAuthStore(_store_path(tmp_path))
    store.save_provider(_doc())

    env = supervisor._worker_environment(spec, 1, oauth_store=store)

    assert env["CAMBIUM_OAUTH_ACCESS_CODEX"] == ACCESS
    assert env["CAMBIUM_OAUTH_ACCOUNT_CODEX"] == ACCOUNT
    assert env["CAMBIUM_PROVIDERS"] == str(config.resolve())
    # The refresh token never leaves the supervisor process.
    assert REFRESH not in env.values()
    assert not any("REFRESH" in name for name in env)


# --------------------------------------------------------------------------- #
# CLI: status / logout / import / device flow
# --------------------------------------------------------------------------- #


# --------------------------------------------------------------------------- #
# doctor --oauth-live (opt-in; fake issuer, no network)
# --------------------------------------------------------------------------- #


# --------------------------------------------------------------------------- #
# P0 bridge (glm-5.2 review): the worker must consume the injected
# CAMBIUM_OAUTH_ACCESS_/ACCOUNT_<SUFFIX> env vars and fail closed without them.
# --------------------------------------------------------------------------- #
