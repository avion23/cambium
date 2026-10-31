"""Shared terminal presentation and capability scenarios."""

from __future__ import annotations

from cambium.terminal import (
    sanitize_terminal_text,
)


def test_sanitizer_exposes_bidi_controls_and_normalizes_line_boundaries() -> None:
    text = "left\u202eright\u202c\u2028next\u0085last"

    assert sanitize_terminal_text(text) == "left\\u202Eright\\u202C\nnext\nlast"
    assert sanitize_terminal_text(text, single_line=True) == ("left\\u202Eright\\u202C next last")
