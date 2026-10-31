"""Scenario tests for the Diffundo provider-config loader and quarantine policy."""

from __future__ import annotations

import json
import logging
import re
from pathlib import Path
from typing import cast

import pytest

diffundo = pytest.importorskip("cambium.diffundo")

from cambium import provider_config  # noqa: E402
from cambium.auth import derived_env_name  # noqa: E402
from cambium.provider_config import (  # noqa: E402
    load_providers,
)


def _provider(name: object = "openai", **overrides: object) -> dict[str, object]:
    value: dict[str, object] = {
        "name": cast(str, name),
        "tier": "strong",
        "base_url": "https://api.example.test/v1",
        "api_key_env": derived_env_name(cast(str, name)),
        "api_key": f"sk-config-{name}",
        "timeout_s": 30.0,
        "max_retries": 2,
        "rpm": 60,
        "enabled": True,
        "model": "example-model",
        "priority": 0,
        "cooldown_s": 60.0,
        "price": 0.0,
    }
    value.update(overrides)
    return value


def _write(path: Path, providers: list[dict[str, object]]) -> Path:
    path.write_text(json.dumps({"providers": providers}), encoding="utf-8")
    return path


def _assert_quarantined(
    path: Path, match: str, caplog: pytest.LogCaptureFixture
) -> list[dict[str, object]]:
    """Assert the invalid entry is dropped, recorded, and warned about."""

    caplog.set_level(logging.WARNING, logger=provider_config.__name__)
    providers = load_providers(path)

    assert providers == []
    sidecar = path.with_name(path.name + ".quarantine")
    records = json.loads(sidecar.read_text(encoding="utf-8"))
    assert isinstance(records, list)
    assert len(records) == 1
    record = records[0]
    assert isinstance(record, dict)
    assert {"entry", "reason", "quarantined_at"} <= set(record)
    assert re.search(match, str(record["reason"]))
    assert any(
        item.name == provider_config.__name__
        and item.levelno == logging.WARNING
        and getattr(item, "event", None) == "provider_config_quarantined"
        for item in caplog.records
    )
    return records


def test_remote_http_base_url_is_quarantined(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    path = _write(tmp_path / "providers.json", [_provider(base_url="http://api.example.test/v1")])

    _assert_quarantined(path, "http transport is allowed only for loopback hosts", caplog)


# --------------------------------------------------------------------------- #
# Tagged auth/protocol modes (codex-oauth plan W1)
# --------------------------------------------------------------------------- #


def test_valid_entries_continue_after_invalid_entry_is_quarantined(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    invalid = _provider("broken", api_key_env="OPENAI_API_KEY")
    path = _write(tmp_path / "providers.json", [_provider("healthy"), invalid])

    caplog.set_level(logging.WARNING, logger=provider_config.__name__)
    providers = load_providers(path)

    assert [provider.name for provider in providers] == ["healthy"]
    records = json.loads(path.with_name(path.name + ".quarantine").read_text(encoding="utf-8"))
    expected_entry = {
        **invalid,
        "api_key": "<redacted:16>",
        "api_key_env": "<redacted:14>",
    }
    assert records[0]["entry"] == expected_entry
    assert records[0]["reason"] == (
        "provider config providers[1].api_key_env: "
        "must be the derived CAMBIUM provider environment name"
    )
    assert records[0]["quarantined_at"].endswith("Z")
    assert any(
        item.name == provider_config.__name__
        and item.levelno == logging.WARNING
        and getattr(item, "event", None) == "provider_config_quarantined"
        for item in caplog.records
    )
