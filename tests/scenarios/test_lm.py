"""Scenarios for the optional DSPy CambiumLM adapter boundary."""

from __future__ import annotations

import json
from dataclasses import replace
from typing import Any

import pytest

import cambium.lm as lm_module
from cambium.diffundo import (
    CallResult,
    Diffundo,
    ProviderConfig,
    ProviderTier,
    RouterConfigSnapshot,
)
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

    providers = _router().router_config_snapshot().providers
    payload = _CambiumLMMixin._serialize_diffundo(_SnapshotRouter(providers))
    assert payload is not None
    data = json.loads(payload)
    assert [provider["name"] for provider in data["providers"]] == ["zai"]
    assert data["call_budget_s"] == 7.5


def test_cambium_lm_call_copy_and_state_round_trip_without_retaining_history() -> None:
    dspy = pytest.importorskip("dspy")
    from dspy.clients.base_lm import GLOBAL_HISTORY

    calls: list[dict[str, Any]] = []

    class _FakeDiffundo:
        async def call(
            self,
            tier: ProviderTier,
            prompt: dict[str, Any],
            *,
            model: str | None = None,
            budget_usd: float | None = None,
        ) -> CallResult:
            calls.append(
                {
                    "tier": tier,
                    "prompt": prompt,
                    "model": model,
                    "budget_usd": budget_usd,
                }
            )
            return CallResult(
                provider="fake",
                model=model or "fake-model",
                tier=tier,
                content="ok",
                latency_s=0.01,
                usage={"prompt_tokens": 3, "completion_tokens": 1},
            )

    history_before = len(GLOBAL_HISTORY)
    lm = CambiumLM(
        _FakeDiffundo(),
        ProviderTier.FAST,
        model="fake-v1",
        budget_usd=1.25,
        launch_kwargs={"tags": ["opt"]},
    )
    copied = lm.copy(tier=ProviderTier.STRONG, budget_usd=2.5)
    state = copied.dump_state()
    json.dumps(state)
    reloaded = dspy.BaseLM.load_state(state, allow_custom_lm_class=True)

    assert reloaded(messages=[{"role": "user", "content": "ping"}]) == ["ok"]
    assert calls[-1]["tier"] is ProviderTier.STRONG
    assert calls[-1]["model"] == "fake-v1"
    assert calls[-1]["budget_usd"] == 2.5
    assert calls[-1]["prompt"]["messages"] == [{"role": "user", "content": "ping"}]
    assert reloaded.history == []
    assert len(GLOBAL_HISTORY) == history_before
    assert reloaded.callbacks == []
    with pytest.raises(TypeError, match="callbacks are disabled"):
        reloaded.callbacks.append(object())
    with pytest.raises(TypeError, match="callbacks are disabled"):
        reloaded.callbacks = [object()]
