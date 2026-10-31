"""Public credential rejection does not load the optional SDK."""

import pytest

import cambium.lm as lm_module
from cambium.diffundo import ProviderTier
from cambium.lm import CambiumLM


def test_credentials_are_rejected_before_loading_optional_sdk(monkeypatch) -> None:
    def reject_sdk_load():
        pytest.fail("invalid credential arguments must fail before loading DSPy")

    monkeypatch.setattr(lm_module, "_implementation_class", reject_sdk_load)
    with pytest.raises(ValueError, match="provider credentials"):
        CambiumLM(object(), ProviderTier.FAST, client_secret="SENSITIVE_CANARY")  # type: ignore[arg-type]
