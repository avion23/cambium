"""Public credential rejection does not load the optional SDK."""

import json
from dataclasses import replace

import pytest

import cambium.lm as lm_module
from cambium.diffundo import Diffundo, ProviderConfig, ProviderTier, RouterConfigSnapshot
from cambium.lm import CambiumLM, _CambiumLMMixin
from cambium.provider_config import AuthMode, Protocol


def test_credentials_are_rejected_before_loading_optional_sdk(monkeypatch) -> None:
    def reject_sdk_load():
        pytest.fail("invalid credential arguments must fail before loading DSPy")

    monkeypatch.setattr(lm_module, "_implementation_class", reject_sdk_load)
    with pytest.raises(ValueError, match="provider credentials"):
        CambiumLM(object(), ProviderTier.FAST, client_secret="SENSITIVE_CANARY")  # type: ignore[arg-type]


def _router() -> Diffundo:
    providers = (
        ProviderConfig(
            name="zai",
            tier=ProviderTier.STRONG,
            base_url="https://api.example.test/v1",
            api_key_env="ZAI_KEY",
            timeout_s=45.0,
            max_retries=1,
            rpm=30,
            model="glm-5.3",
            priority=2,
            cooldown_s=15.0,
            price_per_1m_in=0.5,
            price_per_1m_out=1.5,
            reasoning_effort="xhigh",
        ),
        ProviderConfig(
            name="codex",
            tier=ProviderTier.STRONG,
            base_url="",
            api_key_env="",
            auth=AuthMode.CODEX_CHATGPT,
            protocol=Protocol.CODEX_RESPONSES,
            model="gpt-6-luna",
        ),
    )
    return Diffundo(
        providers,
        call_budget_s=42.0,
        pause_timeout_s=0.25,
        breaker_window_size=7,
        breaker_failure_threshold=0.75,
        open_backoff_base=3.0,
        retry_base_delay_s=0.5,
    )


def test_serialized_diffundo_round_trips_through_router_config_snapshot() -> None:
    router = _router()
    payload = _CambiumLMMixin._serialize_diffundo(router)
    assert payload is not None
    rebuilt = _CambiumLMMixin._deserialize_diffundo(payload)
    assert isinstance(rebuilt, Diffundo)
    assert rebuilt is not router
    assert rebuilt.router_config_snapshot() == router.router_config_snapshot()


def test_serialize_diffundo_reads_only_the_public_config_snapshot() -> None:
    class _SnapshotRouter(Diffundo):
        def router_config_snapshot(self) -> RouterConfigSnapshot:
            snapshot = super().router_config_snapshot()
            return replace(snapshot, providers=snapshot.providers[:1], call_budget_s=7.5)

    payload = _CambiumLMMixin._serialize_diffundo(_SnapshotRouter(_router()._providers))
    assert payload is not None
    data = json.loads(payload)
    assert [provider["name"] for provider in data["providers"]] == ["zai"]
    assert data["call_budget_s"] == 7.5
