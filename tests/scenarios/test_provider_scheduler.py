from __future__ import annotations

from concurrent.futures import ProcessPoolExecutor
from multiprocessing import get_context
from pathlib import Path

import pytest

from cambium.provider_scheduler import (
    QuotaLedger,
    QuotaWindowSpec,
)


def _reserve_from_process(path: str, index: int) -> bool:
    ledger = QuotaLedger(path)
    window = QuotaWindowSpec("process-window", 3600, request_allowance=12)
    return ledger.reserve("zai", (window,), index, now=100.0) is not None


@pytest.mark.slow
def test_quota_ledger_reservations_are_atomic_across_processes(tmp_path: Path) -> None:
    path = tmp_path / "quota.db"
    context = get_context("spawn")
    with ProcessPoolExecutor(max_workers=8, mp_context=context) as pool:
        reservations = list(pool.map(_reserve_from_process, [str(path)] * 24, range(24)))

    assert sum(reservations) == 12
    ledger = QuotaLedger(path)
    assert ledger.snapshots("zai")[0].used_requests == 12


def test_late_reconciliation_does_not_touch_new_window(tmp_path: Path) -> None:
    ledger = QuotaLedger(tmp_path / "quota.db")
    window = QuotaWindowSpec("short", 10, token_allowance=100)
    old = ledger.reserve("p", (window,), 20, requests=0, now=1.0)
    assert old is not None
    assert ledger.reserve("p", (window,), 0, requests=0, now=11.0) is not None

    ledger.reconcile(old, (window,), 40, now=11.0)

    snapshot = ledger.snapshots("p")[0]
    assert snapshot.reset_at == 20.0
    assert snapshot.used_tokens == 0
