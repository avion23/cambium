"""Scenarios for Cambium's lazy top-level public API."""

from __future__ import annotations

import subprocess
import sys

import pytest

import cambium
from cambium import supervisor_plan


def test_every_declared_public_symbol_resolves() -> None:
    for name in cambium.__all__:
        assert getattr(cambium, name) is not None


def test_plan_result_types_are_exported_from_supervisor_plan() -> None:
    assert cambium.PlanResult is supervisor_plan.PlanResult
    assert cambium.TaskResult is supervisor_plan.TaskResult


def test_unknown_public_attribute_raises_attribute_error() -> None:
    unknown_name = "not_a_public_symbol"
    with pytest.raises(AttributeError):
        getattr(cambium, unknown_name)


def test_import_cambium_does_not_load_ui_or_dspy_in_fresh_process() -> None:
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, cambium; "
                "assert 'cambium.ui' not in sys.modules; "
                "assert 'dspy' not in sys.modules"
            ),
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
