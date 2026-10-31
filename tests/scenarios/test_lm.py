"""Integration scenarios for the optional DSPy-to-Diffundo boundary."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pytest

from cambium.diffundo import CallResult, ProviderTier
from cambium.lm import CambiumLM

if TYPE_CHECKING:
    dspy: Any

# Both cases exercise the real lazy DSPy boundary. Reuse one worker's import
# instead of loading the optional stack concurrently in separate interpreters.
pytestmark = [pytest.mark.slow, pytest.mark.xdist_group("dspy-runtime")]


def _require_dspy() -> None:
    """Import dspy lazily: every dspy-consuming scenario is slow-tier, so the
    default fast run must not pay the ~2s dspy import at collection."""
    global dspy  # noqa: PLW0603
    try:
        import dspy  # type: ignore[import-untyped]  # noqa: PLC0415
    except ImportError:
        dspy = None  # type: ignore[assignment]
        pytest.skip("dspy extra is not installed")


class FakeDiffundo:
    def __init__(self, endpoint: str = "https://fake.invalid") -> None:
        self.endpoint = endpoint
        self.calls: list[dict[str, Any]] = []
        self.session_markers: list[object] = []

    async def call(
        self,
        tier: ProviderTier,
        prompt: dict[str, Any],
        *,
        model: str | None = None,
        budget_usd: float | None = None,
    ) -> CallResult:
        import dspy

        self.calls.append(
            {
                "endpoint": self.endpoint,
                "tier": tier,
                "prompt": prompt,
                "model": model,
                "budget_usd": budget_usd,
            }
        )
        self.session_markers.append(dspy.settings.cambium_session)
        return CallResult(
            provider=self.endpoint,
            model=model or "fake-model",
            tier=tier,
            content="completion text",
            latency_s=0.01,
            usage={"prompt_tokens": 2, "completion_tokens": 2},
        )


def _call(lm: Any, prompt: str = "same prompt") -> list[str]:
    output = lm(messages=[{"role": "user", "content": prompt}])
    assert isinstance(output, list)
    return output


def test_credential_marker_variants_cannot_reach_dump_state(monkeypatch) -> None:
    import cambium.lm as lm_module

    def reject_sdk_load():
        pytest.fail("invalid credential arguments must fail before loading DSPy")

    monkeypatch.setattr(lm_module, "_implementation_class", reject_sdk_load)
    keys = (
        "auth",
        "AUTH",
        "bearer",
        "Bearer",
        "client_id",
        "client-id",
        "oauth",
        "session",
        "refresh",
        "access",
        "private",
        "pem",
        "passphrase",
        "credential",
        "CREDENTIAL",
        "api.key",
        "client_secret",
        "client-secret",
        "CLIENT-SECRET",
        "access_token",
        "ACCESS-TOKEN",
        "refresh_token",
        "refresh-token",
        "private_key",
        "PRIVATE-KEY",
        "session_key",
        "SESSION-KEY",
        "auth_token",
        "AUTH-TOKEN",
    )
    for key in keys:
        with pytest.raises(ValueError, match="provider credentials"):
            CambiumLM(
                FakeDiffundo(),
                ProviderTier.FAST,
                **{key: "SENSITIVE_CANARY"},
            )  # type: ignore[arg-type]


def test_dump_and_load_state_round_trip_routes_through_diffundo() -> None:
    _require_dspy()
    import dspy

    import cambium.lm as lm_module

    diffundo = FakeDiffundo()
    lm = CambiumLM(diffundo, ProviderTier.FAST)  # type: ignore[arg-type]
    state = lm.dump_state()
    assert state["_dspy_lm_class"] == "cambium.lm._CambiumLMImplementation"
    delattr(lm_module, "_CambiumLMImplementation")

    loaded = dspy.BaseLM.load_state(state, allow_custom_lm_class=True)

    assert _call(loaded, "reloaded prompt") == ["completion text"]
    assert diffundo.calls[0]["prompt"]["messages"][0]["content"] == "reloaded prompt"
