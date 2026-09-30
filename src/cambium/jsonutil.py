"""Shared strict-JSON parser hooks."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, NoReturn


def reject_duplicate_keys(
    error_factory: Callable[[str], Exception],
) -> Callable[[list[tuple[str, Any]]], dict[str, Any]]:
    """Build an ``object_pairs_hook`` that rejects duplicate keys."""

    def hook(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        values: dict[str, Any] = {}
        for key, value in pairs:
            if key in values:
                raise error_factory(key)
            values[key] = value
        return values

    return hook


def reject_json_constant(error_factory: Callable[[str], Exception]) -> Callable[[str], NoReturn]:
    """Build a ``parse_constant`` hook that rejects NaN and infinities."""

    def hook(value: str) -> NoReturn:
        raise error_factory(value)

    return hook
