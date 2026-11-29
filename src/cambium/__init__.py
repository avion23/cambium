"""Cambium — a multi-agent coding-agent harness."""

from __future__ import annotations

from importlib import import_module
from typing import TYPE_CHECKING, Any

__version__ = "0.1.0"

__all__ = [
    "__version__",
    "OneShotConfig",
    "run_oneshot",
    "run_plan",
    "PlanResult",
    "TaskResult",
    "InteractiveSession",
    "inspect_state",
    "inspect_session",
    "compare_runs",
]

_PUBLIC_EXPORTS: dict[str, tuple[str, str]] = {
    "OneShotConfig": ("cambium.oneshot", "OneShotConfig"),
    "run_oneshot": ("cambium.oneshot", "run_oneshot"),
    "run_plan": ("cambium.supervisor", "run_plan"),
    "PlanResult": ("cambium.supervisor_plan", "PlanResult"),
    "TaskResult": ("cambium.supervisor_plan", "TaskResult"),
    "InteractiveSession": ("cambium.interactive", "InteractiveSession"),
    "inspect_state": ("cambium.branch_state", "inspect_state"),
    "inspect_session": ("cambium.eval_harness", "inspect_session"),
    "compare_runs": ("cambium.eval_harness", "compare_runs"),
}

if TYPE_CHECKING:
    from .branch_state import inspect_state
    from .eval_harness import compare_runs, inspect_session
    from .interactive import InteractiveSession
    from .oneshot import OneShotConfig, run_oneshot
    from .supervisor import run_plan
    from .supervisor_plan import PlanResult, TaskResult


def __getattr__(name: str) -> Any:
    target = _PUBLIC_EXPORTS.get(name)
    if target is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module_name, attr_name = target
    value = getattr(import_module(module_name), attr_name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted({*globals(), *__all__})
