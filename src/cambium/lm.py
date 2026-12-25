"""Optional DSPy adapter that keeps provider policy inside Diffundo."""

from __future__ import annotations

import asyncio
import json
import math
import os
import sysconfig
import tempfile
import threading
import uuid
import weakref
from collections.abc import Mapping
from types import MappingProxyType
from typing import TYPE_CHECKING, Any
from urllib.parse import urlparse

if sysconfig.get_config_var("Py_GIL_DISABLED") or os.environ.get("Py_GIL_DISABLED") == "1":
    raise RuntimeError(
        "CambiumLM does not support free-threaded CPython; use a GIL-enabled CPython build"
    )

# isort: off
from .diffundo import (
    DEFAULT_PAUSE_TIMEOUT_S,
    CacheCapability,
    CallResult,
    Diffundo,
    ProviderConfig,
    ProviderError,
    ProviderOutcome,
    ProviderTier,
    tool_call_arguments,
)

from .jsonutil import reject_json_constant
from .provider_config import AuthMode, Protocol
from .stats import usage_breakdown

# isort: on

_GENERATION_FIELDS = (
    "temperature",
    "max_tokens",
    "top_p",
    "stop",
    "n",
    "logprobs",
    "response_format",
    "reasoning",
    "tool_choice",
)
_CACHE_FIELDS = frozenset({"cache", "rollout_id", "prompt_cache", "prompt_cache_key"})
_NON_FORWARDABLE_FIELDS = _CACHE_FIELDS | frozenset({"num_retries"})
_FORBIDDEN_FIELDS = frozenset({"callbacks"})
_CONSTRUCTOR_FIELDS = frozenset(
    {
        "diffundo",
        "tier",
        "model",
        "budget_usd",
        "temperature",
        "max_tokens",
        "model_type",
        "provider",
        "finetuning_model",
        "launch_kwargs",
        "train_kwargs",
        "use_developer_role",
        "extensions",
        "cache",
        "callbacks",
        "num_retries",
    }
)
_CALL_FIELDS = frozenset(
    {
        "prompt",
        "messages",
        "request",
        "temperature",
        "max_tokens",
        "top_p",
        "stop",
        "n",
        "logprobs",
        "response_format",
        "reasoning",
        "tool_choice",
        "extensions",
        "cache",
        "rollout_id",
        "prompt_cache",
        "prompt_cache_key",
        "callbacks",
    }
)
_COPY_FIELDS = _CONSTRUCTOR_FIELDS | frozenset(_GENERATION_FIELDS) | _CACHE_FIELDS
_PAYLOAD_FIELDS = frozenset({"prompt", "messages", "tools", "response_format"})
_SECRET_MARKERS = frozenset(
    {
        "apikey",
        "authorization",
        "auth",
        "bearer",
        "password",
        "secret",
        "token",
        "credential",
        "clientid",
        "clientsecret",
        "oauth",
        "session",
        "refresh",
        "access",
        "private",
        "pem",
        "passphrase",
        "accesstoken",
        "refreshtoken",
        "privatekey",
        "sessionkey",
        "authtoken",
    }
)
_DSPY_LOAD_LOCK = threading.Lock()
_IMPLEMENTATION_LOCK = threading.Lock()
_DIFFUNDO_REGISTRY_LOCK = threading.Lock()
_DIFFUNDO_REGISTRY: weakref.WeakValueDictionary[str, Any] = weakref.WeakValueDictionary()
_DSPY: Any | None = None
_DSPY_CACHE_DIR: tempfile.TemporaryDirectory[str] | None = None


if TYPE_CHECKING:

    class _DspyLMType:
        callbacks: list[Any]
        cache: bool
        history: list[Any]
        kwargs: dict[str, Any]
        launch_kwargs: Any
        model: str
        num_retries: int
        train_kwargs: Any

        def __init__(self, /, *args: Any, **kwargs: Any) -> None: ...

        def __call__(self, /, *args: Any, **kwargs: Any) -> Any: ...

        async def acall(self, /, *args: Any, **kwargs: Any) -> Any: ...

        def copy(self, /, *args: Any, **kwargs: Any) -> Any: ...

        def dump_state(self) -> dict[str, Any]: ...
else:
    _DspyLMType = object


def _require_exact_str_keys(kwargs: Mapping[Any, Any], *, context: str = "keyword") -> None:
    if any(type(key) is not str for key in kwargs):
        raise TypeError(f"CambiumLM {context} keys must use exact builtin strings")


def _contains_secret_marker(key: str) -> bool:
    normalized = "".join(ch for ch in str.lower(key) if str.isalnum(ch))
    return any(marker in normalized for marker in _SECRET_MARKERS)


def _reject_unknown_keyword_keys(kwargs: Mapping[str, Any], allowed: frozenset[str]) -> None:
    unknown = sorted(key for key in kwargs if key not in allowed)
    if not unknown:
        return
    if any(_contains_secret_marker(key) for key in unknown):
        raise ValueError(
            "provider credentials belong to Diffundo configuration, not CambiumLM kwargs"
        )
    raise TypeError(f"CambiumLM unknown keyword argument: {unknown[0]}")


def _freeze(
    value: Any,
    memo: dict[int, None] | None = None,
    *,
    json_safe: bool = False,
) -> Any:
    """Take a recursive isolated snapshot of JSON-shaped configuration."""
    if memo is None:
        memo = {}
    if isinstance(value, Mapping):
        if id(value) in memo:
            raise ValueError("CambiumLM kwargs must not contain reference cycles")
        _require_exact_str_keys(value, context="mapping")
        memo[id(value)] = None
        snapshot = {key: _freeze(item, memo, json_safe=json_safe) for key, item in value.items()}
        memo.pop(id(value))
        return snapshot if json_safe else MappingProxyType(snapshot)
    if isinstance(value, list | tuple):
        if id(value) in memo:
            raise ValueError("CambiumLM kwargs must not contain reference cycles")
        memo[id(value)] = None
        items = [_freeze(item, memo, json_safe=json_safe) for item in value]
        memo.pop(id(value))
        return items if json_safe else tuple(items)
    if value is None or type(value) in (str, int, float, bool):
        if type(value) is float and not math.isfinite(value):
            raise ValueError("CambiumLM values must be finite floats")
        return value
    raise TypeError(
        f"CambiumLM configuration values must be JSON-shaped builtin data, not "
        f"{type(value).__name__}"
    )


def _validate_diffundo(diffundo: Any) -> Any:
    if not isinstance(diffundo, Diffundo) and not callable(getattr(diffundo, "call", None)):
        raise TypeError("diffundo must provide async call(tier, prompt, ...)")
    return diffundo


def _register_diffundo(diffundo: Any) -> str:
    reference = uuid.uuid4().hex
    try:
        with _DIFFUNDO_REGISTRY_LOCK:
            _DIFFUNDO_REGISTRY[reference] = diffundo
    except TypeError as exc:
        raise TypeError("diffundo must support weak references for DSPy state persistence") from exc
    return reference


def _lookup_diffundo(reference: str | None) -> Any | None:
    if reference is None:
        return None
    with _DIFFUNDO_REGISTRY_LOCK:
        return _DIFFUNDO_REGISTRY.get(reference)


def _load_dspy() -> Any:
    """Load DSPy on first use without writing ``~/.dspy_cache`` into ``$HOME``."""
    global _DSPY
    if _DSPY is not None:
        return _DSPY

    with _DSPY_LOAD_LOCK:
        if _DSPY is not None:
            return _DSPY

        global _DSPY_CACHE_DIR
        if _DSPY_CACHE_DIR is None:
            _DSPY_CACHE_DIR = tempfile.TemporaryDirectory(prefix="cambium-dspy-cache-")
        cache_dir = _DSPY_CACHE_DIR.name
        previous_cache_dir = os.environ.get("DSPY_CACHEDIR")
        os.environ.setdefault("DSPY_CACHEDIR", cache_dir)
        try:
            try:
                import dspy
            except ImportError as exc:
                raise RuntimeError("CambiumLM requires the optional 'dspy' extra") from exc
        finally:
            if previous_cache_dir is None and os.environ.get("DSPY_CACHEDIR") == cache_dir:
                os.environ.pop("DSPY_CACHEDIR", None)

        _DSPY = dspy
        return _DSPY


class CambiumLM(_DspyLMType):
    """Lazily construct a concrete subclass of ``dspy.LM``."""

    if TYPE_CHECKING:
        _budget_usd: int | float | None
        _diffundo: Any
        _diffundo_reference: str
        _provider_model: str | None
        _tier: ProviderTier

    def __new__(cls, /, *args: Any, **kwargs: Any) -> CambiumLM:
        _require_exact_str_keys(kwargs)
        if cls is not CambiumLM:
            return super().__new__(cls)
        _reject_unknown_keyword_keys(kwargs, _CONSTRUCTOR_FIELDS)
        del args, kwargs
        return object.__new__(_implementation_class())


class _DisabledCallbacks(list[Any]):
    def _reject(self, *_args: Any, **_kwargs: Any) -> Any:
        raise TypeError("CambiumLM callbacks are disabled")

    append = extend = insert = __setitem__ = __iadd__ = _reject


_EMPTY_CALLBACKS = _DisabledCallbacks()


class _CambiumLMMixin(_DspyLMType):
    """DSPy LM implementation whose only provider edge is Diffundo.call."""

    forward_contract = "typed_lm"

    @property
    def callbacks(self) -> list[Any]:
        return _EMPTY_CALLBACKS

    @callbacks.setter
    def callbacks(self, value: Any) -> None:
        if isinstance(value, list | tuple) and len(value) == 0:
            return
        raise TypeError("CambiumLM callbacks are disabled")

    def __init__(self, /, *args: Any, **kwargs: Any) -> None:
        _require_exact_str_keys(kwargs)
        _reject_unknown_keyword_keys(kwargs, _CONSTRUCTOR_FIELDS)
        if len(args) > 2:
            raise TypeError(f"CambiumLM expected at most 2 positional arguments, got {len(args)}")
        constructor_values: dict[str, Any] = {}
        for index, name in enumerate(("diffundo", "tier")):
            if index < len(args):
                if name in kwargs:
                    raise TypeError(f"CambiumLM got multiple values for argument {name!r}")
                constructor_values[name] = args[index]
                continue
            if name not in kwargs:
                raise TypeError(f"CambiumLM missing required argument: {name!r}")
            constructor_values[name] = kwargs.pop(name)

        diffundo = _validate_diffundo(constructor_values["diffundo"])
        self._diffundo = diffundo
        self._tier = ProviderTier(constructor_values["tier"])
        self._provider_model = self._validate_model(kwargs.pop("model", None))
        self._budget_usd = self._validate_budget(kwargs.pop("budget_usd", None))
        temperature = kwargs.pop("temperature", None)
        max_tokens = kwargs.pop("max_tokens", None)
        safe = self._safe_kwargs(kwargs)
        super().__init__(
            model=f"cambium/{self._tier.value}",
            temperature=temperature,
            max_tokens=max_tokens,
            cache=False,
            callbacks=[],
            num_retries=0,
            **safe,
        )
        self.launch_kwargs = _freeze(self.launch_kwargs)
        self.train_kwargs = _freeze(self.train_kwargs)
        self._diffundo_reference = _register_diffundo(diffundo)

    def _prepare_call(self, kwargs: dict[str, Any]) -> tuple[Any, dict[str, Any]]:
        _require_exact_str_keys(kwargs)
        _reject_unknown_keyword_keys(kwargs, _CALL_FIELDS)
        direct = {
            "prompt": kwargs.pop("prompt", None),
            "messages": kwargs.pop("messages", None),
            "request": kwargs.pop("request", None),
            "callbacks": (),
        }
        call_kwargs = self._safe_kwargs(kwargs)
        call_kwargs["cache"] = False
        return _load_dspy(), {**direct, **call_kwargs}

    def __call__(self, /, *args: Any, **kwargs: Any) -> Any:
        """Call synchronously with session-local, non-retaining settings."""
        dspy, bound_kwargs = self._prepare_call(kwargs)
        with self._session_context(dspy):
            return super().__call__(*args, **bound_kwargs)

    async def acall(self, /, *args: Any, **kwargs: Any) -> Any:
        """Call asynchronously with session-local, non-retaining settings."""
        dspy, bound_kwargs = self._prepare_call(kwargs)
        with self._session_context(dspy):
            return await super().acall(*args, **bound_kwargs)

    def _session_context(self, dspy: Any) -> Any:
        return dspy.context(
            lm=self,
            callbacks=[],
            trace=[],
            caller_modules=[],
            disable_history=True,
            max_history_size=0,
            track_usage=False,
            cambium_session=object(),
        )

    def copy(self, /, *args: Any, **kwargs: Any) -> Any:
        """Copy this LM without bypassing the Diffundo credential boundary."""
        _require_exact_str_keys(kwargs)
        _reject_unknown_keyword_keys(kwargs, _COPY_FIELDS)
        if args:
            raise TypeError("CambiumLM.copy accepts keyword arguments only")
        overrides = dict(kwargs)
        has_diffundo = "diffundo" in overrides
        diffundo = _validate_diffundo(overrides.pop("diffundo")) if has_diffundo else self._diffundo
        has_tier = "tier" in overrides
        tier = ProviderTier(overrides.pop("tier")) if has_tier else self._tier
        model = self._validate_model(overrides.pop("model", self._provider_model))
        budget_usd = self._validate_budget(overrides.pop("budget_usd", self._budget_usd))
        safe_kwargs = self._safe_kwargs(overrides)
        safe_kwargs["cache"] = False
        safe_kwargs["num_retries"] = 0
        copied = super().copy(**safe_kwargs)
        copied.kwargs = self._safe_kwargs(copied.kwargs)
        copied.cache = False
        copied.num_retries = 0
        copied.launch_kwargs = _freeze(copied.launch_kwargs)
        copied.train_kwargs = _freeze(copied.train_kwargs)
        copied._diffundo = diffundo
        if has_diffundo:
            copied._diffundo_reference = _register_diffundo(diffundo)
        copied._tier = tier
        if has_tier:
            copied.model = f"cambium/{tier.value}"
        copied._provider_model = model
        copied._budget_usd = budget_usd
        return copied

    def dump_state(self) -> dict[str, Any]:
        """Return enough trusted runtime state to reconstruct this adapter."""
        state = super().dump_state()
        for dropped in ("model_type", "cache", "num_retries"):
            state.pop(dropped, None)
        state.update(
            {
                "diffundo_reference": self._diffundo_reference,
                "tier": self._tier.value,
                "model": self._validate_model(self._provider_model),
                "budget_usd": self._validate_budget(self._budget_usd),
            }
        )
        serialized_diffundo = self._serialize_diffundo(self._diffundo)
        if serialized_diffundo is not None:
            # Stored as a JSON string so provider field names (such as the
            # api_key_env variable name, never a key value) do not trip the
            # credential-key scan.
            state["diffundo"] = serialized_diffundo
        return self._safe_kwargs(state, json_safe_snapshot=True)

    @classmethod
    def load_state(
        cls,
        state: dict[str, Any],
        *,
        allow_custom_lm_class: bool = False,
    ) -> Any:
        """Reconstruct a trusted adapter state through its Diffundo reference."""
        del allow_custom_lm_class
        constructor_state = dict(state)
        constructor_state.pop("_dspy_lm_class", None)
        reference = constructor_state.pop("diffundo_reference", None)
        serialized = constructor_state.pop("diffundo", None)
        diffundo = _lookup_diffundo(reference)
        if diffundo is None and isinstance(serialized, str):
            diffundo = cls._deserialize_diffundo(serialized)
        if diffundo is None:
            raise RuntimeError(
                "diffundo is not available in this process and cannot be reconstructed "
                "from the saved state"
            )
        constructor_state["diffundo"] = diffundo
        return cls(**constructor_state)

    @staticmethod
    def _validate_serialized_base_url(name: Any, base_url: Any) -> str:
        if type(base_url) is not str:
            raise TypeError(f"provider {name!r} base_url must be an exact builtin string")
        parsed_base_url = urlparse(base_url)
        if (
            parsed_base_url.username is not None
            or parsed_base_url.password is not None
            or parsed_base_url.query
            or parsed_base_url.fragment
        ):
            raise ValueError(
                f"provider {name!r} base_url must not contain URL credentials, "
                "query parameters, or a fragment; provider credentials belong in the "
                "environment (api_key_env)"
            )
        return base_url

    @staticmethod
    def _serialize_diffundo(diffundo: Any) -> str | None:
        """Return a JSON reconstruction plan for a real Diffundo, else None."""
        if not isinstance(diffundo, Diffundo):
            return None
        snapshot = diffundo.router_config_snapshot()
        serialized_providers = []
        for provider in snapshot.providers:
            base_url = _CambiumLMMixin._validate_serialized_base_url(
                provider.name, provider.base_url
            )
            serialized_providers.append(
                {
                    "name": provider.name,
                    "tier": provider.tier.value,
                    "base_url": base_url,
                    "api_key_env": provider.api_key_env,
                    "timeout_s": provider.timeout_s,
                    "max_retries": provider.max_retries,
                    "rpm": provider.rpm,
                    "enabled": provider.enabled,
                    "model": provider.model,
                    "priority": provider.priority,
                    "cooldown_s": provider.cooldown_s,
                    "price_per_1m_in": provider.price_per_1m_in,
                    "price_per_1m_cached_in": provider.price_per_1m_cached_in,
                    "price_per_1m_out": provider.price_per_1m_out,
                    "auth": provider.auth.value,
                    "protocol": provider.protocol.value,
                    "reasoning_effort": provider.reasoning_effort,
                    "supports_cache_control": provider.supports_cache_control,
                    "supports_prompt_cache_key": provider.supports_prompt_cache_key,
                    "cache_capability": {
                        "minimum_cacheable_tokens": (
                            provider.cache_capability.minimum_cacheable_tokens
                        ),
                        "cache_ttl_s": provider.cache_capability.cache_ttl_s,
                        "cache_granularity_tokens": (
                            provider.cache_capability.cache_granularity_tokens
                        ),
                        "cache_read_price": provider.cache_capability.cache_read_price,
                        "cache_write_price": provider.cache_capability.cache_write_price,
                    },
                }
            )
        return json.dumps(
            {
                "providers": serialized_providers,
                "call_budget_s": snapshot.call_budget_s,
                "pause_timeout_s": snapshot.pause_timeout_s,
                "breaker_window_size": snapshot.breaker_window_size,
                "breaker_failure_threshold": snapshot.breaker_failure_threshold,
                "open_backoff_base": snapshot.open_backoff_base,
                "retry_base_delay_s": snapshot.retry_base_delay_s,
            },
            sort_keys=True,
            allow_nan=False,
        )

    @classmethod
    def _deserialize_diffundo(cls, payload: str) -> Any | None:
        """Rebuild a Diffundo from a :meth:`_serialize_diffundo` payload."""
        try:
            data = json.loads(
                payload,
                parse_constant=reject_json_constant(
                    lambda _value: ValueError("serialized Diffundo state contains non-finite JSON")
                ),
            )
        except (TypeError, ValueError) as exc:
            raise RuntimeError("invalid serialized Diffundo state") from exc
        if not isinstance(data, dict):
            raise RuntimeError("invalid serialized Diffundo state: root must be an object")
        raw_providers = data.get("providers")
        if not isinstance(raw_providers, list) or not all(
            isinstance(provider, dict) for provider in raw_providers
        ):
            raise RuntimeError("invalid serialized Diffundo state: providers missing")
        try:
            providers = []
            for provider in raw_providers:
                supports_cache_control = provider.get("supports_cache_control", False)
                supports_prompt_cache_key = provider.get("supports_prompt_cache_key", False)
                if type(supports_cache_control) is not bool:
                    raise TypeError("provider supports_cache_control must be a boolean")
                if type(supports_prompt_cache_key) is not bool:
                    raise TypeError("provider supports_prompt_cache_key must be a boolean")
                raw_cache_cap = provider.get("cache_capability")
                if raw_cache_cap is None:
                    cache_capability = CacheCapability()
                elif isinstance(raw_cache_cap, Mapping):
                    cache_capability = CacheCapability.from_mapping(raw_cache_cap)
                else:
                    raise TypeError("provider cache_capability must be an object")
                providers.append(
                    ProviderConfig(
                        name=provider["name"],
                        tier=ProviderTier(provider["tier"]),
                        base_url=cls._validate_serialized_base_url(
                            provider["name"], provider["base_url"]
                        ),
                        api_key_env=provider["api_key_env"],
                        timeout_s=provider["timeout_s"],
                        max_retries=provider["max_retries"],
                        rpm=provider["rpm"],
                        enabled=provider["enabled"],
                        model=provider["model"],
                        priority=provider["priority"],
                        cooldown_s=provider["cooldown_s"],
                        price_per_1m_in=provider["price_per_1m_in"],
                        price_per_1m_cached_in=provider.get("price_per_1m_cached_in"),
                        price_per_1m_out=provider["price_per_1m_out"],
                        auth=AuthMode(provider.get("auth", AuthMode.API_KEY.value)),
                        protocol=Protocol(
                            provider.get("protocol", Protocol.CHAT_COMPLETIONS.value)
                        ),
                        reasoning_effort=provider.get("reasoning_effort"),
                        supports_cache_control=supports_cache_control,
                        supports_prompt_cache_key=supports_prompt_cache_key,
                        cache_capability=cache_capability,
                    )
                )
            return Diffundo(
                providers,
                call_budget_s=data.get("call_budget_s", 60.0),
                pause_timeout_s=data.get("pause_timeout_s", DEFAULT_PAUSE_TIMEOUT_S),
                breaker_window_size=data.get("breaker_window_size", 20),
                breaker_failure_threshold=data.get("breaker_failure_threshold", 0.5),
                open_backoff_base=data.get("open_backoff_base", 2.0),
                retry_base_delay_s=data.get("retry_base_delay_s", 1.0),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise RuntimeError("invalid serialized Diffundo state") from exc

    @staticmethod
    def _safe_kwargs(
        kwargs: Mapping[str, Any], *, json_safe_snapshot: bool = False
    ) -> dict[str, Any]:
        _require_exact_str_keys(kwargs)
        filtered: dict[str, Any] = {}
        for key, value in kwargs.items():
            if key in _FORBIDDEN_FIELDS:
                if key == "callbacks" and isinstance(value, list | tuple) and len(value) == 0:
                    continue
                raise ValueError(f"CambiumLM does not accept {key}")
            filtered[key] = value
        frozen_kwargs = _freeze(filtered, json_safe=json_safe_snapshot)
        safe = {
            key: value for key, value in frozen_kwargs.items() if key not in _NON_FORWARDABLE_FIELDS
        }
        pending: list[Any] = [
            {key: value for key, value in safe.items() if key not in _PAYLOAD_FIELDS}
        ]
        while pending:
            value = pending.pop()
            if isinstance(value, Mapping):
                for key, nested_value in value.items():
                    if _contains_secret_marker(key) and key not in _GENERATION_FIELDS:
                        raise ValueError(
                            "provider credentials belong to Diffundo configuration, "
                            "not CambiumLM kwargs"
                        )
                    pending.append(nested_value)
            elif isinstance(value, list | tuple):
                pending.extend(value)
        return safe

    def forward(self, request: Any) -> Any:
        """Run the synchronous DSPy call shape through Diffundo."""
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return asyncio.run(self.aforward(request))
        raise RuntimeError("use `await lm.acall(...)` while an asyncio event loop is running")

    async def aforward(self, request: Any) -> Any:
        """Run the asynchronous DSPy call shape through Diffundo."""
        prompt, model, budget_usd = self._request_parts(request)
        result = await self._diffundo.call(
            self._tier,
            prompt,
            model=model,
            budget_usd=budget_usd,
        )
        return self._response(result)

    def _request_parts(self, request: Any) -> tuple[dict[str, Any], str | None, float | None]:
        config = request.config.model_dump(exclude_none=True)
        extensions = config.pop("extensions", {})
        config.pop("cache", None)
        config.pop("prompt_cache", None)

        prompt: dict[str, Any] = {
            "messages": [self._message(message) for message in request.messages]
        }
        for field in _GENERATION_FIELDS:
            if field in config:
                prompt[field] = config[field]
        if request.tools:
            prompt["tools"] = [self._tool(tool) for tool in request.tools]

        prompt = _freeze(prompt, json_safe=True)
        model = self._validate_model(self._provider_model)
        budget_usd = self._validate_budget(self._budget_usd)
        if isinstance(extensions, Mapping):
            requested_model = extensions.get("model")
            if requested_model is not None:
                model = self._validate_model(requested_model)
            requested_budget = extensions.get("budget_usd")
            if requested_budget is not None:
                budget_usd = self._validate_budget(requested_budget)
        return prompt, model, budget_usd

    @staticmethod
    def _validate_model(model: Any) -> str | None:
        if model is not None and type(model) is not str:
            raise TypeError("model must be an exact builtin string")
        return model

    @staticmethod
    def _validate_budget(budget_usd: Any) -> int | float | None:
        if budget_usd is not None and type(budget_usd) not in (int, float):
            raise TypeError("budget_usd must be an exact builtin number")
        if type(budget_usd) is float and not math.isfinite(budget_usd):
            raise ValueError("budget_usd must be finite")
        if budget_usd is not None and budget_usd < 0:
            raise ValueError("budget_usd must be >= 0")
        return budget_usd

    @staticmethod
    def _message(message: Any) -> dict[str, Any]:
        tool_calls = [part for part in message.parts if part.type == "tool_call"]
        if message.role == "assistant" and tool_calls:
            content_parts = [part for part in message.parts if part.type != "tool_call"]
            if all(part.type == "text" for part in content_parts):
                content: Any = "".join(part.text for part in content_parts)
            else:
                content = [part.model_dump(exclude_none=True) for part in content_parts]
            rendered = {"role": message.role, "content": content or None}
            rendered["tool_calls"] = [
                {
                    **({"id": part.id} if part.id is not None else {}),
                    "type": "function",
                    "function": {
                        "name": part.name,
                        "arguments": json.dumps(part.args, allow_nan=False),
                    },
                }
                for part in tool_calls
            ]
        elif (
            message.role == "tool"
            and len(message.parts) == 1
            and message.parts[0].type == "tool_result"
        ):
            result = message.parts[0]
            if all(part.type == "text" for part in result.content):
                content = "".join(part.text for part in result.content)
            else:
                content = [part.model_dump(exclude_none=True) for part in result.content]
            rendered = {"role": message.role, "content": content}
            if result.call_id is not None:
                rendered["tool_call_id"] = result.call_id
            if result.name is not None:
                rendered["name"] = result.name
        elif all(part.type == "text" for part in message.parts):
            content = "".join(part.text for part in message.parts)
            rendered = {"role": message.role, "content": content}
        else:
            rendered = {
                "role": message.role,
                "content": [part.model_dump(exclude_none=True) for part in message.parts],
            }
        if message.name is not None:
            rendered["name"] = message.name
        return rendered

    @staticmethod
    def _tool(tool: Any) -> dict[str, Any]:
        rendered: dict[str, Any] = {
            "name": tool.name,
            "parameters": tool.parameters,
        }
        if tool.description is not None:
            rendered["description"] = tool.description
        if tool.strict is not None:
            rendered["strict"] = tool.strict
        return rendered

    @staticmethod
    def _normalized_lm_usage(usage: Mapping[str, Any] | None) -> dict[str, Any] | None:
        if not isinstance(usage, Mapping):
            return None
        breakdown = usage_breakdown(usage)
        if not breakdown.disjoint:
            return dict(usage)
        normalized = dict(usage)
        normalized.pop("cache_read_input_tokens", None)
        normalized.pop("cache_creation_input_tokens", None)
        normalized["input_tokens"] = breakdown.total_input
        normalized["prompt_tokens"] = breakdown.total_input
        normalized["output_tokens"] = breakdown.output
        normalized["completion_tokens"] = breakdown.output
        normalized["total_tokens"] = breakdown.total_tokens
        normalized["cached_tokens"] = breakdown.cache_read
        normalized["cache_read_tokens"] = breakdown.cache_read
        normalized["cache_write_tokens"] = breakdown.cache_write
        return normalized

    @staticmethod
    def _response(result: CallResult) -> Any:
        dspy = _load_dspy()
        parts: list[Any] = []
        if result.content:
            parts.append({"type": "text", "text": result.content})
        for tool_call in result.tool_calls or ():
            parts.append(_CambiumLMMixin._tool_call_part(tool_call, provider=result.provider))
        if not parts:
            parts.append({"type": "text", "text": ""})
        raw_cost = result.estimated_cost_usd
        cost = (
            float(raw_cost)
            if not isinstance(raw_cost, bool)
            and isinstance(raw_cost, int | float)
            and math.isfinite(raw_cost)
            else None
        )
        return dspy.LMResponse(
            model=result.model,
            outputs=[{"parts": parts}],
            usage=_CambiumLMMixin._normalized_lm_usage(result.usage),
            cost=cost,
            cache_hit=(
                bool(result.provider_cache_hit) if result.provider_cache_hit is not None else False
            ),
            metadata={
                "provider": result.provider,
                "tier": result.tier.value,
                "latency_s": result.latency_s,
                "prompt_prefix_bytes": result.prompt_prefix_bytes,
                **(
                    {"prompt_prefix_tokens_estimate": result.prompt_prefix_tokens_estimate}
                    if result.prompt_prefix_tokens_estimate is not None
                    else {}
                ),
                "provider_cache_hit": result.provider_cache_hit,
            },
        )

    @staticmethod
    def _tool_call_part(tool_call: Any, *, provider: str) -> dict[str, Any]:
        """Convert an OpenAI-shaped tool call into an ``LMToolCallPart`` dict.

        Missing or empty arguments raise ``ValueError``; malformed arguments
        raise ``ProviderError``.
        """
        if not isinstance(tool_call, Mapping):
            raise TypeError("Diffundo tool_calls must be OpenAI-shaped mappings")
        function = tool_call.get("function", {})
        function = function if isinstance(function, Mapping) else {}
        try:
            args = tool_call_arguments(tool_call)
        except ValueError as exc:
            raise ProviderError(
                provider,
                ProviderOutcome.ERROR,
                f"malformed tool call arguments: {exc}",
            ) from exc
        if args is None:
            raise ValueError("tool call has no arguments object")
        name = function.get("name") or tool_call.get("name") or ""
        if type(name) is not str or not name.strip():
            raise TypeError("Diffundo tool_calls must carry a non-empty function name")
        return {
            "type": "tool_call",
            "id": tool_call.get("id"),
            "name": name,
            "args": args,
        }


def _implementation_class() -> type[Any]:
    implementation = globals().get("_CambiumLMImplementation")
    if isinstance(implementation, type):
        return implementation

    dspy = _load_dspy()
    with _IMPLEMENTATION_LOCK:
        implementation = globals().get("_CambiumLMImplementation")
        if isinstance(implementation, type):
            return implementation
        implementation = type(
            "_CambiumLMImplementation",
            (_CambiumLMMixin, dspy.LM, CambiumLM),
            {"__module__": __name__},
        )
        globals()["_CambiumLMImplementation"] = implementation
        return implementation


def __getattr__(name: str) -> Any:
    if name == "_CambiumLMImplementation":
        return _implementation_class()
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = ["CambiumLM"]
