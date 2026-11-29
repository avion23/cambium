"""Optional DSPy adapters that keep provider policy inside Diffundo."""

from __future__ import annotations

import asyncio
import base64
import json
import math
import os
import sysconfig
import tempfile
import threading
import uuid
import weakref
from collections.abc import Mapping
from functools import wraps
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import urlparse

if sysconfig.get_config_var("Py_GIL_DISABLED") or os.environ.get("Py_GIL_DISABLED") == "1":
    raise RuntimeError(
        "CambiumLM does not support free-threaded CPython; use a GIL-enabled CPython build"
    )

# isort: off
from .diffundo import (
    CallResult,
    Diffundo,
    ProviderConfig,
    ProviderError,
    ProviderOutcome,
    ProviderTier,
)

from .provider_config import AuthMode, Protocol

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
_ADAPTER_PRIVATE_FIELDS = frozenset(
    {"_diffundo", "_tier", "_provider_model", "_budget_usd", "_diffundo_reference"}
)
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
_JSON_SNAPSHOT_SENTINEL = "__cambium_json_snapshot_v1__"
_JSON_MAPPING_MARKER = 0
_JSON_BYTES_MARKER = 1
_JSON_TUPLE_MARKER = 2


if TYPE_CHECKING:

    class _DspyLMType:
        callbacks: Any
        cache: bool
        history: list[Any]
        kwargs: dict[str, Any]
        launch_kwargs: dict[str, Any]
        model: str
        num_retries: int
        train_kwargs: dict[str, Any]

        def __init__(self, /, *args: Any, **kwargs: Any) -> None: ...

        def __call__(self, /, *args: Any, **kwargs: Any) -> Any: ...

        async def acall(self, /, *args: Any, **kwargs: Any) -> Any: ...

        def copy(self, /, *args: Any, **kwargs: Any) -> Any: ...

        def dump_state(self) -> dict[str, Any]: ...
else:
    _DspyLMType = object


def _reject_string_subclass_key(key: Any) -> Any:
    if isinstance(key, str) and type(key) is not str:
        raise TypeError("CambiumLM string keys must use exact builtin strings")
    return key


def _require_exact_keyword_keys(kwargs: Mapping[Any, Any]) -> None:
    for key in kwargs:
        if type(key) is not str:
            raise TypeError("CambiumLM keyword keys must use exact builtin strings")


def _contains_secret_marker(key: Any) -> bool:
    if type(key) is bytes:
        key = key.decode("latin-1")
    if type(key) is str:
        normalized = "".join(character for character in str.lower(key) if str.isalnum(character))
        return any(marker in normalized for marker in _SECRET_MARKERS)
    if isinstance(key, tuple | frozenset | list):
        return any(_contains_secret_marker(element) for element in key)
    return False


def _reject_unknown_keyword_keys(kwargs: Mapping[str, Any], allowed: frozenset[str]) -> None:
    unknown = sorted(key for key in kwargs if key not in allowed)
    if not unknown:
        return
    for key in unknown:
        if _contains_secret_marker(key):
            raise ValueError(
                "provider credentials belong to Diffundo configuration, not CambiumLM kwargs"
            )
    raise TypeError(f"CambiumLM unknown keyword argument: {unknown[0]}")


class _ImmutableCallbacks(list[Any]):
    """Disposable DSPy-compatible callback view that rejects normal mutation."""

    def _reject_mutation(self, /, *args: Any, **kwargs: Any) -> None:
        del args, kwargs
        raise TypeError("CambiumLM callbacks are immutable")

    __delitem__ = cast(Any, _reject_mutation)
    __iadd__ = cast(Any, _reject_mutation)
    __imul__ = cast(Any, _reject_mutation)
    __setitem__ = cast(Any, _reject_mutation)
    append = cast(Any, _reject_mutation)
    clear = cast(Any, _reject_mutation)
    extend = cast(Any, _reject_mutation)
    insert = cast(Any, _reject_mutation)
    pop = cast(Any, _reject_mutation)
    remove = cast(Any, _reject_mutation)
    reverse = cast(Any, _reject_mutation)
    sort = cast(Any, _reject_mutation)


def _freeze(
    value: Any,
    memo: dict[int, Any] | None = None,
    *,
    json_safe: bool = False,
) -> Any:
    """Take a recursive isolated snapshot of JSON-shaped configuration."""
    if memo is None:
        memo = {}
    snapshot: Any
    if isinstance(value, Mapping):
        if id(value) in memo:
            raise ValueError("CambiumLM kwargs must not contain reference cycles")
        memo[id(value)] = None
        if json_safe and any(type(key) is not str for key in value):
            raise TypeError("CambiumLM request mapping keys must be exact builtin strings")
        snapshot = {
            _freeze(_reject_string_subclass_key(key), memo, json_safe=json_safe): _freeze(
                item, memo, json_safe=json_safe
            )
            for key, item in value.items()
        }
        frozen = snapshot if json_safe else MappingProxyType(snapshot)
        memo.pop(id(value))
        return frozen
    if isinstance(value, list | tuple):
        if id(value) in memo:
            raise ValueError("CambiumLM kwargs must not contain reference cycles")
        memo[id(value)] = None
        snapshot = [_freeze(item, memo, json_safe=json_safe) for item in value]
        frozen = snapshot if json_safe else tuple(snapshot)
        memo.pop(id(value))
        return frozen
    if isinstance(value, bytearray | memoryview):
        if type(value) not in (bytearray, memoryview):
            raise TypeError(
                f"CambiumLM configuration values must use exact builtin primitive types, not "
                f"{type(value).__name__}"
            )
        if json_safe:
            raise TypeError(
                "CambiumLM request values must be JSON-serializable; bytes are not supported"
            )
        return bytes(value)
    if value is None or type(value) in (str, bytes, int, float, bool):
        if json_safe and type(value) is bytes:
            raise TypeError(
                "CambiumLM request values must be JSON-serializable; bytes are not supported"
            )
        if json_safe and type(value) is float and not math.isfinite(value):
            raise ValueError("CambiumLM request values must be finite floats")
        return value
    if isinstance(value, str | bytes | int | float | bool):
        raise TypeError(
            f"CambiumLM configuration values must use exact builtin primitive types, not "
            f"{type(value).__name__}"
        )
    raise TypeError(
        f"CambiumLM configuration values must be immutable JSON-shaped data, not "
        f"{type(value).__name__}"
    )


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


def _install_atomic_dspy_save(dspy: Any) -> None:
    """Make DSPy state-file replacement atomic for adapters loaded by Cambium."""
    original_save = dspy.Module.save
    if getattr(original_save, "_cambium_atomic_save", False):
        return

    @wraps(original_save)
    def atomic_save(
        module: Any,
        path: Any,
        save_program: bool = False,
        modules_to_serialize: Any = None,
    ) -> None:
        target = Path(path)
        if save_program or target.suffix not in {".json", ".pkl"}:
            original_save(module, path, save_program, modules_to_serialize)
            return

        temporary_path: Path | None = None
        try:
            with tempfile.NamedTemporaryFile(
                dir=target.parent,
                prefix=f".{target.stem}-",
                suffix=target.suffix,
                delete=False,
            ) as temporary:
                temporary_path = Path(temporary.name)
            original_save(module, temporary_path, False, modules_to_serialize)
            os.replace(temporary_path, target)
        except BaseException:
            if temporary_path is not None:
                temporary_path.unlink(missing_ok=True)
            raise

    atomic_save._cambium_atomic_save = True  # type: ignore[attr-defined]
    dspy.Module.save = atomic_save


def _load_dspy() -> Any:
    """Load DSPy on first use without touching its process-wide cache config.

    Packaging has no GIL ABI environment marker, so uv can resolve DSPy for
    cp314t. CambiumLM rejects that build when this module is imported instead.

    DSPy constructs its disk cache during import and FanoutCache creates the
    cache directory and its SQLite shards immediately, so a plain import would
    write ``~/.dspy_cache`` into the user's home. The import therefore runs
    with ``DSPY_CACHEDIR`` pointing at a process-lifetime temporary directory
    (kept alive until interpreter shutdown); the global ``dspy.cache`` stays
    enabled exactly as a normal import left it, and only the CambiumLM
    instance disables caching for itself. No process-global cache setting is
    mutated here.
    """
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
                import dspy  # type: ignore[import-untyped]
            except ImportError as exc:
                raise RuntimeError("CambiumLM requires the optional 'dspy' extra") from exc
        finally:
            if previous_cache_dir is None and os.environ.get("DSPY_CACHEDIR") == cache_dir:
                os.environ.pop("DSPY_CACHEDIR", None)

        _install_atomic_dspy_save(dspy)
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
        _require_exact_keyword_keys(kwargs)
        if cls is not CambiumLM:
            return super().__new__(cls)
        _reject_unknown_keyword_keys(kwargs, _CONSTRUCTOR_FIELDS)
        del args, kwargs
        return object.__new__(_implementation_class())


class _CambiumLMMixin(_DspyLMType):
    """DSPy LM implementation whose only provider edge is Diffundo.call."""

    forward_contract = "typed_lm"

    @property
    def callbacks(self) -> _ImmutableCallbacks:
        """Return a disposable empty callback view instead of stored callbacks."""
        return _ImmutableCallbacks()

    @callbacks.setter
    def callbacks(self, value: Any) -> None:
        """Discard DSPy callback assignments at the instance boundary."""
        del value

    def __init__(self, /, *args: Any, **kwargs: Any) -> None:
        _require_exact_keyword_keys(kwargs)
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

        diffundo = constructor_values["diffundo"]
        tier = constructor_values["tier"]
        model = kwargs.pop("model", None)
        budget_usd = kwargs.pop("budget_usd", None)
        temperature = kwargs.pop("temperature", None)
        max_tokens = kwargs.pop("max_tokens", None)
        if not isinstance(diffundo, Diffundo) and not callable(getattr(diffundo, "call", None)):
            raise TypeError("diffundo must provide async call(tier, prompt, ...)")
        self._diffundo = diffundo
        self._tier = ProviderTier(tier)
        self._provider_model = self._validate_model(model)
        self._budget_usd = self._validate_budget(budget_usd)
        kwargs = self._safe_kwargs(kwargs)
        super().__init__(
            model=f"cambium/{self._tier.value}",
            temperature=temperature,
            max_tokens=max_tokens,
            cache=False,
            callbacks=[],
            num_retries=0,
            **kwargs,
        )
        self.launch_kwargs = _freeze(self.launch_kwargs)
        self.train_kwargs = _freeze(self.train_kwargs)
        self._diffundo_reference = _register_diffundo(diffundo)

    def __call__(self, /, *args: Any, **kwargs: Any) -> Any:
        """Call synchronously with session-local, non-retaining settings."""
        _require_exact_keyword_keys(kwargs)
        _reject_unknown_keyword_keys(kwargs, _CALL_FIELDS)
        prompt = kwargs.pop("prompt", None)
        messages = kwargs.pop("messages", None)
        request = kwargs.pop("request", None)
        dspy = _load_dspy()
        with self._session_context(dspy):
            return super().__call__(
                *args,
                prompt=prompt,
                messages=messages,
                request=request,
                callbacks=(),
                **self._call_kwargs(kwargs),
            )

    async def acall(self, /, *args: Any, **kwargs: Any) -> Any:
        """Call asynchronously with session-local, non-retaining settings."""
        _require_exact_keyword_keys(kwargs)
        _reject_unknown_keyword_keys(kwargs, _CALL_FIELDS)
        prompt = kwargs.pop("prompt", None)
        messages = kwargs.pop("messages", None)
        request = kwargs.pop("request", None)
        dspy = _load_dspy()
        with self._session_context(dspy):
            return await super().acall(
                *args,
                prompt=prompt,
                messages=messages,
                request=request,
                callbacks=(),
                **self._call_kwargs(kwargs),
            )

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

    def update_history(self, entry: Any) -> None:
        """Keep prompts and request options out of DSPy's process-global history."""
        del entry

    def copy(self, /, *args: Any, **kwargs: Any) -> Any:
        """Copy this LM without bypassing the Diffundo credential boundary."""
        _require_exact_keyword_keys(kwargs)
        _reject_unknown_keyword_keys(kwargs, _CONSTRUCTOR_FIELDS | _ADAPTER_PRIVATE_FIELDS)
        if args:
            raise TypeError("CambiumLM.copy accepts keyword arguments only")
        self._validate_model(self._provider_model)
        self._validate_budget(self._budget_usd)
        launch_kwargs = self._safe_kwargs({"launch_kwargs": self.launch_kwargs})["launch_kwargs"]
        train_kwargs = self._safe_kwargs({"train_kwargs": self.train_kwargs})["train_kwargs"]
        adapter_overrides = {
            key: kwargs[key] for key in ("diffundo", "tier", "model", "budget_usd") if key in kwargs
        }
        private_overrides = {key: kwargs[key] for key in _ADAPTER_PRIVATE_FIELDS if key in kwargs}
        if private_overrides:
            if "_budget_usd" in private_overrides:
                self._validate_budget(private_overrides["_budget_usd"])
            raise ValueError(
                "CambiumLM does not accept adapter-private copy overrides: "
                f"{', '.join(sorted(private_overrides))}"
            )
        if "model" in adapter_overrides:
            self._validate_model(adapter_overrides["model"])
        if "budget_usd" in adapter_overrides:
            self._validate_budget(adapter_overrides["budget_usd"])
        diffundo: Any = None
        if "diffundo" in adapter_overrides:
            diffundo = adapter_overrides["diffundo"]
            if not isinstance(diffundo, Diffundo) and not callable(getattr(diffundo, "call", None)):
                raise TypeError("diffundo must provide async call(tier, prompt, ...)")
        copied_tier = self._tier
        if "tier" in adapter_overrides:
            copied_tier = ProviderTier(adapter_overrides["tier"])
        safe_kwargs = self._safe_kwargs(
            {key: value for key, value in kwargs.items() if key not in adapter_overrides}
        )
        safe_kwargs["cache"] = False
        safe_kwargs["num_retries"] = 0
        copied = super().copy(**safe_kwargs)
        copied.kwargs = self._safe_kwargs(copied.kwargs)
        copied.cache = False
        copied.num_retries = 0
        copied.launch_kwargs = safe_kwargs.get("launch_kwargs", launch_kwargs)
        copied.train_kwargs = safe_kwargs.get("train_kwargs", train_kwargs)
        if "diffundo" in adapter_overrides:
            copied._diffundo = diffundo
        if "tier" in adapter_overrides:
            copied._tier = copied_tier
            copied.model = f"cambium/{copied_tier.value}"
        if "model" in adapter_overrides:
            copied._provider_model = adapter_overrides["model"]
        if "budget_usd" in adapter_overrides:
            copied._budget_usd = adapter_overrides["budget_usd"]
        if "diffundo" in adapter_overrides:
            copied._diffundo_reference = _register_diffundo(diffundo)
        return copied

    def dump_state(self) -> dict[str, Any]:
        """Return enough trusted runtime state to reconstruct this adapter."""
        state = super().dump_state()
        state.pop("model_type", None)
        state.pop("cache", None)
        state.pop("num_retries", None)
        model = self._validate_model(self._provider_model)
        budget_usd = self._validate_budget(self._budget_usd)
        serialized_diffundo = self._serialize_diffundo(self._diffundo)
        state.update(
            {
                "diffundo_reference": self._diffundo_reference,
                "tier": self._tier.value,
                "model": model,
                "budget_usd": budget_usd,
            }
        )
        if serialized_diffundo is not None:
            # A fresh process cannot resolve the weak-registry reference, so the
            # saved file also carries a JSON reconstruction plan for a real
            # Diffundo. It is stored as a JSON string so provider field names
            # (e.g. the api_key_env env-var NAME, never a key value) do not
            # trip the credential scan.
            state["diffundo"] = serialized_diffundo
        return self._json_snapshot(self._safe_kwargs(state))

    @classmethod
    def load_state(
        cls,
        state: dict[str, Any],
        *,
        allow_custom_lm_class: bool = False,
    ) -> Any:
        """Reconstruct a trusted adapter state through its Diffundo reference.

        The live-process registry wins so an in-process round trip keeps the
        original Diffundo instance (including non-Diffundo test doubles);
        a fresh process falls back to the serialized Diffundo reconstruction
        stored in the state file.
        """
        del allow_custom_lm_class
        constructor_state = cls._restore_json_snapshot(dict(state))
        constructor_state.pop("_dspy_lm_class", None)
        reference = constructor_state.pop("diffundo_reference", None)
        diffundo = _lookup_diffundo(reference)
        if diffundo is None:
            serialized = constructor_state.pop("diffundo", None)
            diffundo = (
                cls._deserialize_diffundo(serialized) if isinstance(serialized, str) else None
            )
        if diffundo is None:
            raise RuntimeError(
                "diffundo is not available in this process and cannot be reconstructed "
                "from the saved state"
            )
        constructor_state["diffundo"] = diffundo
        return cls(**constructor_state)

    @staticmethod
    def _serialize_diffundo(diffundo: Any) -> str | None:
        """Return a JSON reconstruction plan for a real Diffundo, else None."""
        if not isinstance(diffundo, Diffundo):
            return None
        snapshot = diffundo.router_config_snapshot()
        serialized_providers = []
        for provider in snapshot.providers:
            base_url = provider.base_url
            if type(base_url) is not str:
                raise TypeError(
                    f"provider {provider.name!r} base_url must be an exact builtin string"
                )
            parsed_base_url = urlparse(base_url)
            if (
                parsed_base_url.username is not None
                or parsed_base_url.password is not None
                or parsed_base_url.query
                or parsed_base_url.fragment
            ):
                raise ValueError(
                    f"provider {provider.name!r} base_url must not contain URL credentials, "
                    "query parameters, or a fragment; provider credentials belong in the "
                    "environment (api_key_env)"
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
                    "price_per_1m_out": provider.price_per_1m_out,
                    "auth": provider.auth.value,
                    "protocol": provider.protocol.value,
                    "reasoning_effort": provider.reasoning_effort,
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
        )

    @classmethod
    def _deserialize_diffundo(cls, payload: str) -> Any | None:
        """Rebuild a Diffundo from a :meth:`_serialize_diffundo` payload."""
        try:
            data = json.loads(payload)
        except (TypeError, ValueError) as exc:
            raise RuntimeError("invalid serialized Diffundo state") from exc
        raw_providers = data.get("providers")
        if not isinstance(raw_providers, list):
            raise RuntimeError("invalid serialized Diffundo state: providers missing")
        try:
            providers = [
                ProviderConfig(
                    name=provider["name"],
                    tier=ProviderTier(provider["tier"]),
                    base_url=provider["base_url"],
                    api_key_env=provider["api_key_env"],
                    timeout_s=provider["timeout_s"],
                    max_retries=provider["max_retries"],
                    rpm=provider["rpm"],
                    enabled=provider["enabled"],
                    model=provider["model"],
                    priority=provider["priority"],
                    cooldown_s=provider["cooldown_s"],
                    price_per_1m_in=provider["price_per_1m_in"],
                    price_per_1m_out=provider["price_per_1m_out"],
                    auth=AuthMode(provider.get("auth", AuthMode.API_KEY.value)),
                    protocol=Protocol(provider.get("protocol", Protocol.CHAT_COMPLETIONS.value)),
                    reasoning_effort=provider.get("reasoning_effort"),
                )
                for provider in raw_providers
            ]
            diffundo = Diffundo(
                providers,
                call_budget_s=data.get("call_budget_s", 60.0),
                pause_timeout_s=data.get("pause_timeout_s", 0.5),
                breaker_window_size=data.get("breaker_window_size", 20),
                breaker_failure_threshold=data.get("breaker_failure_threshold", 0.5),
                open_backoff_base=data.get("open_backoff_base", 2.0),
                retry_base_delay_s=data.get("retry_base_delay_s", 1.0),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise RuntimeError("invalid serialized Diffundo state") from exc
        return diffundo

    @staticmethod
    def _safe_kwargs(
        kwargs: Mapping[str, Any], *, json_safe_snapshot: bool = False
    ) -> dict[str, Any]:
        _require_exact_keyword_keys(kwargs)
        forbidden: list[str]
        if type(kwargs) is dict and any(key in _FORBIDDEN_FIELDS for key in kwargs):
            forbidden = sorted(key for key in kwargs if key in _FORBIDDEN_FIELDS)
            raise ValueError(f"CambiumLM does not accept {', '.join(forbidden)}")
        frozen_kwargs = _freeze(kwargs, json_safe=json_safe_snapshot)
        safe: dict[Any, Any] = {}
        forbidden = []
        for key, value in frozen_kwargs.items():
            if key in _FORBIDDEN_FIELDS:
                forbidden.append(key)
            elif key not in _NON_FORWARDABLE_FIELDS:
                safe[key] = value
        if forbidden:
            raise ValueError(f"CambiumLM does not accept {', '.join(sorted(forbidden))}")
        pending: list[Any] = [safe]
        visited: set[int] = set()
        while pending:
            value = pending.pop()
            if isinstance(value, Mapping):
                if id(value) in visited:
                    continue
                visited.add(id(value))
                for key, nested_value in value.items():
                    if _contains_secret_marker(key) and not (
                        type(key) is str and key in _GENERATION_FIELDS
                    ):
                        raise ValueError(
                            "provider credentials belong to Diffundo configuration, "
                            "not CambiumLM kwargs"
                        )
                    pending.append(nested_value)
                continue
            if isinstance(value, list | tuple):
                if id(value) in visited:
                    continue
                visited.add(id(value))
                pending.extend(value)
        return safe

    @staticmethod
    def _json_snapshot(value: Any) -> Any:
        def encode(item: Any) -> Any:
            if type(item) is bytes:
                payload = base64.b64encode(item).decode("ascii")
                return {_JSON_SNAPSHOT_SENTINEL: [_JSON_BYTES_MARKER, payload]}
            if isinstance(item, Mapping):
                pairs = [[encode(key), encode(nested)] for key, nested in item.items()]
                return {_JSON_SNAPSHOT_SENTINEL: [_JSON_MAPPING_MARKER, pairs]}
            if isinstance(item, tuple):
                return {
                    _JSON_SNAPSHOT_SENTINEL: [
                        _JSON_TUPLE_MARKER,
                        [encode(nested) for nested in item],
                    ]
                }
            return item

        return {key: encode(item) for key, item in value.items()}

    @staticmethod
    def _restore_json_snapshot(value: Any) -> Any:
        def decode(item: Any) -> Any:
            if type(item) is list:
                return [decode(nested) for nested in item]
            if type(item) is not dict:
                return item
            if set(item) != {_JSON_SNAPSHOT_SENTINEL}:
                raise ValueError("invalid CambiumLM JSON snapshot wrapper")

            wrapper = item[_JSON_SNAPSHOT_SENTINEL]
            if type(wrapper) is not list or len(wrapper) != 2:
                raise ValueError("invalid CambiumLM JSON snapshot wrapper")
            marker, payload = wrapper
            if type(marker) is not int:
                raise ValueError("invalid CambiumLM JSON snapshot marker")
            if marker == _JSON_BYTES_MARKER:
                if type(payload) is not str:
                    raise TypeError("CambiumLM byte snapshot must contain an exact builtin string")
                return base64.b64decode(payload, validate=True)
            if marker == _JSON_TUPLE_MARKER:
                if type(payload) is not list:
                    raise ValueError("invalid CambiumLM tuple snapshot")
                return tuple(decode(nested) for nested in payload)
            if marker != _JSON_MAPPING_MARKER or type(payload) is not list:
                raise ValueError("invalid CambiumLM JSON snapshot marker")

            restored: dict[Any, Any] = {}
            for pair in payload:
                if type(pair) is not list or len(pair) != 2:
                    raise ValueError("invalid CambiumLM JSON snapshot mapping")
                restored[decode(pair[0])] = decode(pair[1])
            return restored

        return {key: decode(item) for key, item in value.items()}

    @classmethod
    def _call_kwargs(cls, kwargs: Mapping[str, Any]) -> dict[str, Any]:
        safe = cls._safe_kwargs(kwargs)
        safe["cache"] = False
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

        # Scan and dispatch this one isolated, JSON-safe snapshot. The source request is
        # never read again, so a post-scan mutation cannot change provider input.
        prompt = self._safe_kwargs(prompt, json_safe_snapshot=True)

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
                        "arguments": json.dumps(part.args),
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
    def _response(result: CallResult) -> Any:
        dspy = _load_dspy()
        parts: list[Any] = []
        if result.content:
            parts.append({"type": "text", "text": result.content})
        for tool_call in result.tool_calls or ():
            parts.append(_CambiumLMMixin._tool_call_part(tool_call, provider=result.provider))
        if not parts:
            parts.append({"type": "text", "text": ""})
        # cache_hit records what the provider reported; the adapter itself
        # never caches (cache=False everywhere, D1) and a provider that does
        # not report cache state yields False (plan step 3).
        return dspy.LMResponse(
            model=result.model,
            outputs=[{"parts": parts}],
            usage=result.usage,
            cost=result.estimated_cost_usd,
            cache_hit=(
                bool(result.provider_cache_hit) if result.provider_cache_hit is not None else False
            ),
            metadata={
                "provider": result.provider,
                "tier": result.tier.value,
                "latency_s": result.latency_s,
                "prompt_prefix_bytes": result.prompt_prefix_bytes,
                **(
                    {"prompt_prefix_tokens_estimate": (result.prompt_prefix_tokens_estimate)}
                    if result.prompt_prefix_tokens_estimate is not None
                    else {}
                ),
                "provider_cache_hit": result.provider_cache_hit,
            },
        )

    @staticmethod
    def _parse_tool_call_arguments(raw: Any) -> dict[str, Any] | None:
        if raw is None or (isinstance(raw, str) and not raw.strip()):
            return None
        if isinstance(raw, str):
            try:
                parsed = json.loads(raw)
            except (json.JSONDecodeError, RecursionError) as exc:
                raise ValueError(f"tool call arguments are not valid JSON: {raw[:80]!r}") from exc
        elif isinstance(raw, Mapping):
            parsed = dict(raw)
        else:
            raise ValueError(f"tool call arguments must be a JSON object, got {type(raw).__name__}")
        if not isinstance(parsed, dict):
            raise ValueError(
                f"tool call arguments must be a JSON object, got {type(parsed).__name__}"
            )
        return parsed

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
        if "arguments" not in function and "arguments" not in tool_call:
            raise ValueError("tool call has no arguments object")
        raw = function.get("arguments", tool_call.get("arguments", ""))
        try:
            args = _CambiumLMMixin._parse_tool_call_arguments(raw)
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


class ArchitectusLM:
    """Adapt CambiumLM to Architectus's asynchronous ``decide`` port."""

    _SYSTEM_PROMPT = (
        "You are Architectus, the task-tree scheduler. Return only a compact JSON array "
        "of action objects for the next scheduling wave; no markdown, no prose. Every "
        'action object must be exactly {"action": "<kind>", "task_id": "<existing '
        'id>"} with kind one of: spawn, steer, aggregate, replan, reset_retry, '
        "abort_subtree. The task_id must be one of the task ids listed in "
        "tree_state.nodes; never invent an id or a kind. Prefer spawning the ready "
        "nodes first."
    )

    def __init__(self, lm: CambiumLM) -> None:
        if not isinstance(lm, CambiumLM):
            raise TypeError("lm must be a CambiumLM")
        self._lm = lm

    async def decide(
        self, tree_state: dict[str, Any], events: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        dynamic_tail = json.dumps(
            {"tree_state": tree_state, "events": events},
            sort_keys=True,
            separators=(",", ":"),
        )
        outputs = await self._lm.acall(
            messages=[
                {"role": "system", "content": self._SYSTEM_PROMPT},
                {"role": "user", "content": dynamic_tail},
            ]
        )
        if not isinstance(outputs, list) or len(outputs) != 1 or not isinstance(outputs[0], str):
            raise TypeError("CambiumLM must return exactly one completion text")
        actions = json.loads(outputs[0])
        if not isinstance(actions, list) or not all(isinstance(action, dict) for action in actions):
            raise TypeError("Architectus completion must be a JSON array of action objects")
        return actions


__all__ = ["ArchitectusLM", "CambiumLM"]
