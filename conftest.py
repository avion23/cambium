"""Make scenario-test subprocesses import cambium from this repository.

pyproject.toml's ``pythonpath = ["src"]`` already adds the source tree to
the pytest parent's sys.path. Scenario tests spawn subprocesses (``-m
cambium.worker``, ``-m cambium.cli``) that inherit
os.environ, so export the source tree via PYTHONPATH here, before
collection.
"""

import os
from pathlib import Path

import pytest

_SRC = str(Path(__file__).resolve().parent / "src")

if _SRC not in os.environ.get("PYTHONPATH", "").split(os.pathsep):
    os.environ["PYTHONPATH"] = os.pathsep.join(
        [_SRC] + [p for p in os.environ.get("PYTHONPATH", "").split(os.pathsep) if p]
    )


_PROVIDER_TIMING_FILES = frozenset(
    {
        "tests/scenarios/test_diffundo.py",
    }
)

# Longest-processing-time (LPT) scheduling priority for xdist workers.
# Heavy wall-clock/subprocess modules sit alphabetically late (e.g.
# test_worker_provider.py accounts for >50% of cumulative suite time); starting
# them at t=0 eliminates idle-worker tail latency without adding contention.
_LPT_FILE_PRIORITY: dict[str, int] = {
    "tests/scenarios/test_worker_provider.py": 0,
    "tests/scenarios/test_diffundo.py": 1,
    "tests/scenarios/test_architecture_invariants.py": 2,
    "tests/scenarios/test_supervisor_salvage.py": 3,
    "tests/scenarios/test_worker_agent_loop.py": 4,
    "tests/scenarios/test_lm.py": 5,
    "tests/scenarios/test_retry_control_laws.py": 6,
    "tests/scenarios/test_eval_harness.py": 7,
}
_LPT_TEST_PRIORITY: dict[str, int] = {
    "test_wall_cancellation_wins_before_hard_deadline": 0,
    "test_wall_grace_accepts_late_finish_or_checkpoints_accepted_write": 1,
    "test_explicit_budget_resume_keeps_window_across_restart_and_reallocates": 2,
    "test_wall_hard_deadline_times_out_without_resumable_checkpoint": 3,
    "test_turn_limit_pause_resumes_without_repeating_final_write": 4,
    "test_compaction_pause_preserves_workspace_and_explicit_resume": 5,
}
_DEFAULT_PRIORITY = 100


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Keep provider deadline scenarios together and schedule slow tests first.

    Provider-timing modules use deliberately short call budgets and assert the
    typed Retry-After outcome.  Running their functions in one worker avoids
    making the assertion depend on another worker's CPU scheduling while
    retaining parallel execution for the rest of the suite.

    Sorting items deterministically by LPT priority before xdist distributes
    them starts the longest wall-clock tests immediately so fast tests pack
    into the tail gaps.
    """

    repository_root = Path(__file__).resolve().parent
    priorities: dict[str, tuple[int, int]] = {}
    for item in items:
        try:
            relative_path = Path(item.path).resolve().relative_to(repository_root).as_posix()
        except ValueError:
            relative_path = ""
        if relative_path in _PROVIDER_TIMING_FILES:
            item.add_marker(pytest.mark.xdist_group("provider-timing"))
        file_rank = _LPT_FILE_PRIORITY.get(relative_path, _DEFAULT_PRIORITY)
        base_name = item.name.split("[", 1)[0]
        test_rank = _LPT_TEST_PRIORITY.get(base_name, _DEFAULT_PRIORITY)
        priorities[item.nodeid] = (file_rank, test_rank)
    items.sort(key=lambda item: priorities[item.nodeid])


@pytest.fixture(autouse=True)
def _isolate_routing_state(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
):
    """Keep every test away from the developer's real routing-state ledger.

    The DebtStore defaults to ``~/.config/cambium/routing-state.json``;
    without this fixture, supervisor tests recorded hundreds of loopback
    requests into the real ledger. Tests that exercise ledger persistence
    pass their own explicit path and are unaffected.
    """

    # The isolated module gate installs a provider-import blocker before test
    # setup. Module tests do not use routing, so importing it here would make
    # this unrelated scenario fixture violate that gate.
    if request.config.getoption("cambium_isolated_module", default=None) is not None:
        yield
        return

    import cambium.routing

    isolated = tmp_path / "routing-state.json"
    monkeypatch.setattr(cambium.routing, "DEFAULT_ROUTING_STATE_PATH", isolated)
    # Subprocess supervisors inherit this, so scenario tests that spawn
    # ``-m cambium.supervisor`` also stay off the real ledger.
    monkeypatch.setenv("CAMBIUM_ROUTING_STATE", str(isolated))
    yield


@pytest.fixture(autouse=True)
def _isolate_auth_stores(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
):
    """Keep offline tests away from the developer's real auth/oauth stores.

    ``auth.effective_home()`` resolves ``pwd.getpwuid(os.geteuid())`` rather
    than ``$HOME``, so overriding ``HOME`` in a test does not stop default
    ``AuthStore()`` or ``OAuthStore()`` instances from reading or mutating
    ``~/.local/share/cambium/{auth,oauth}.json``. Live acceptance tests opt out
    via the ``acceptance`` marker.
    """

    if request.config.getoption("cambium_isolated_module", default=None) is not None:
        yield
        return
    if request.node.get_closest_marker("acceptance") is not None:
        yield
        return

    import cambium.auth
    import cambium.oauth

    isolated_home = tmp_path / "_isolated_home"
    isolated_data = isolated_home / ".local" / "share" / "cambium"
    monkeypatch.setattr(cambium.auth, "effective_home", lambda: isolated_home)
    monkeypatch.setattr(
        cambium.auth, "auth_store_path", lambda: isolated_data / cambium.auth.AUTH_FILE_NAME
    )
    monkeypatch.setattr(cambium.oauth, "effective_home", lambda: isolated_home)
    monkeypatch.setattr(
        cambium.oauth, "oauth_store_path", lambda: isolated_data / cambium.oauth.OAUTH_FILE_NAME
    )
    monkeypatch.setattr(
        cambium.oauth, "codex_cli_auth_path", lambda: isolated_home / ".codex" / "auth.json"
    )
    yield
