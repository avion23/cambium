"""Exercise navigation through the same schema/dispatch path as a worker."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest

from cambium.tools import ToolContext, run_tool


def query(root: Path, **arguments):
    return asyncio.run(run_tool("repo_query", arguments, ToolContext(root)))


def test_locate_then_read_without_dumping_the_repository(tmp_path: Path) -> None:
    source = tmp_path / "calc.py"
    source.write_text("def add(a, b):\n    return a + b\n\nvalue = add(2, 3)\n")
    found = query(tmp_path, action="symbols", query="add", exact=True)
    assert found.ok
    location = json.loads(found.output)[0]
    assert (location["path"], location["line"]) == ("calc.py", 1)
    window = query(tmp_path, action="window", path=location["path"], line=location["line"], limit=2)
    assert window.ok
    assert "return a + b" in json.loads(window.output)["content"]
    assert "value =" not in window.output
    references = query(tmp_path, action="references", query="add")
    assert references.ok
    assert [row["line"] for row in json.loads(references.output)] == [1, 4]


@pytest.mark.parametrize("action", ["tree", "search", "window", "symbols", "references"])
def test_queries_cannot_leave_the_worktree(tmp_path: Path, action: str) -> None:
    result = query(tmp_path, action=action, path="../outside.py", query="text", line=1)
    assert not result.ok and "escapes the worktree" in result.error
