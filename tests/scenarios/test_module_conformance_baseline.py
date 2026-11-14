"""Regenerated baselines must not retain the previous run's aggregates (BASE-1)."""

import json
import subprocess
import sys
from pathlib import Path

import pytest

from cambium import module_conformance
from cambium.module_conformance import ModuleSpec, _regenerate_baseline


def _git(repo, *args):
    subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True)


@pytest.fixture
def spec(tmp_path, monkeypatch):
    repo = tmp_path / "repo"
    (repo / "m").mkdir(parents=True)
    _git(repo, "init", "-q")
    _git(repo, "config", "user.email", "t@example.invalid")
    _git(repo, "config", "user.name", "T")
    (repo / "m" / "f.txt").write_text("x")
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "init")
    stale = {
        "schema_version": 1,
        "module": "m",
        "python": "3.0.0",
        "pytest": "0.0.0",
        "tests": {
            "count": 2,
            "wall_seconds": {"p50": 9.9, "p90": 9.9, "max": 9.9},
            "by_nodeid": {"tests/old.py::old": 9.9, "tests/older.py::older": 9.9},
        },
    }
    (repo / "baseline.json").write_text(json.dumps(stale))
    monkeypatch.setattr(module_conformance, "REPO_ROOT", repo)
    return ModuleSpec(
        name="m",
        path=repo / "m",
        tracked_files=(),
        python_files=(),
        test_files=(),
        baseline_files=(Path("baseline.json"),),
        dataset_files=(),
    )


def test_regenerate_refreshes_aggregates_and_runtime_versions(spec):
    timings = {"tests/a.py::a": 0.1, "tests/b.py::b": 0.3}

    out = _regenerate_baseline(spec, timings)

    refreshed = json.loads(out.read_text())
    assert refreshed["tests"]["count"] == 2
    assert refreshed["tests"]["by_nodeid"] == {"tests/a.py::a": 0.1, "tests/b.py::b": 0.3}
    # Interpolated p50/p90 and max must come from the same measured run,
    # not stay at the stale 9.9 aggregates.
    assert refreshed["tests"]["wall_seconds"] == {"p50": 0.2, "p90": 0.28, "max": 0.3}
    assert refreshed["python"] == ".".join(map(str, sys.version_info[:3]))
    assert refreshed["pytest"] == pytest.__version__
    assert refreshed["git_sha"] != "unknown"


def test_regenerate_refuses_an_empty_timing_session(spec):
    with pytest.raises(module_conformance.ModuleConformanceError, match="at least one"):
        _regenerate_baseline(spec, {})
