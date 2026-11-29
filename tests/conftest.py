"""Shared test-only environment setup."""

from __future__ import annotations

from pathlib import Path

import pytest


@pytest.fixture(autouse=True)
def _test_provider_credential(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Give loopback provider scenarios a disposable credential and isolated quota DB."""
    monkeypatch.setenv(
        "CAMBIUM_PROVIDER_TEST_PROVIDER_API_KEY",
        "test-dummy-key-0123456789",
    )
    monkeypatch.setenv("CAMBIUM_QUOTA_DB", str(tmp_path / "provider-quota.db"))
