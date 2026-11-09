"""Inert stand-in while secret masking is removed from the runtime.

Cambium does not mask content. This module only keeps the call surface that
other modules still reference; every operation returns its input unchanged.
"""

from __future__ import annotations

import copy
from collections.abc import Iterable, Mapping, Sequence
from typing import Any

EVENT_RECORD_STRUCTURAL_FIELDS = frozenset(
    {
        "event_id",
        "generation",
        "kind",
        "monotonic_ms",
        "payload",
        "request_id",
        "schema_version",
        "seq",
        "task_id",
        "ts",
        "worker_id",
    }
)
WORKER_RESULT_STRUCTURAL_FIELDS = frozenset(
    {
        "checkpoint_ref",
        "child_task_id",
        "diff_truncated",
        "epoch",
        "exit_code",
        "generation",
        "parent_task_id",
        "proto",
        "request_id",
        "schema_version",
        "status",
        "task_id",
        "type",
    }
)


class Redactor:
    def __init__(
        self,
        patterns: Iterable[object] | None = None,
        *,
        replacement: str = "***",
        secret_values: Iterable[str] | None = None,
        whole_values: Iterable[str] | None = None,
    ) -> None:
        self.replacement = replacement

    @property
    def secret_values(self) -> frozenset[str]:
        return frozenset()

    def register_secret(self, value: str) -> None:
        return None

    def sensitive_spans(self, text: str) -> list[tuple[int, int]]:
        return []

    def redact_with_spans(self, text: str, spans: Sequence[tuple[int, int]]) -> str:
        return text

    def redact(self, text: str) -> str:
        return text

    def redact_escaped(self, text: str) -> str:
        return text

    def redact_mapping(self, mapping: object) -> object:
        return copy.deepcopy(mapping)

    def redact_protocol_record(
        self, record: Mapping[str, Any], *, structural_fields: Iterable[str]
    ) -> dict[object, object]:
        return copy.deepcopy(dict(record))


class PersistenceProjection:
    def __init__(self, redactor: Redactor, fragments: Iterable[str] = ()) -> None:
        self.redactor = redactor

    @property
    def fragments(self) -> frozenset[str]:
        return frozenset()

    def fork(self) -> PersistenceProjection:
        return PersistenceProjection(self.redactor)

    def remember(self, fragments: Iterable[str]) -> None:
        return None

    def redact_text(self, text: str) -> str:
        return text

    def observe_slice(
        self, text: str, start: int, stop: int, *, byte_offsets: bool = False,
        errors: str = "ignore", source_errors: str = "strict",
    ) -> None:
        return None


def build_session_redactor(
    secret_values: Iterable[str] | None = None,
    *,
    whole_values: Iterable[str] | None = None,
) -> Redactor:
    return Redactor()
