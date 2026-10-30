#!/usr/bin/env python3
"""Read-only cache/context evidence; no prompt, task or account text is emitted.

Exit 1 when no usage rows could be measured; per-store read errors remain explicit.
"""

from __future__ import annotations

import argparse
import json
import math
import re
import sqlite3
from collections import Counter, defaultdict
from contextlib import closing
from pathlib import Path
from statistics import median

BYTE_FIELDS = (
    "active_context_bytes",
    "summary_trunk_bytes",
    "raw_tail_bytes",
    "prompt_prefix_bytes",
)
EPOCH_KINDS = (
    "context_checkpoint",
    "context_epoch_advanced",
    "context_resume",
    "context_fork",
    "context_resume_failed",
    "context_fork_skipped",
    "compaction_failed",
    "compaction_deferred",
)
NOTES = [
    "Calls are recorded usage_event rows (including failed attempts), not logical turns. "
    "Retries remain separate; results, checkpoints and child summaries are never added.",
    "Only documented root and turn store layouts are scanned; no worktree recursion. "
    "Each physical store is counted once. Independent copied stores cannot be deduplicated.",
    "Tokens use one alias per quantity, never alias sums. Missing evidence is null. "
    "Cached share is sum(cached)/sum(input) only on rows with both counts and cached<=input. "
    "Input-only split-cache schemas lack a supported total-input denominator.",
    "Hit rate uses explicit provider_cache_hit booleans only; not token-derived inference.",
    "Context is canonical message bytes, not tokens or complete wire request size. "
    "Final means last recorded usage per task/generation, not terminal/checkpoint state. "
    "Peak is observed peak, not an unobserved lifetime maximum.",
    "Prefix values and growth describe byte LENGTH only: equal lengths prove neither "
    "byte identity nor provider cache reuse. Epoch changes alone prove neither either.",
    "Costs are recorded estimates, not invoices. Zero estimates do not establish free "
    "service; historical tariff coverage and actual billed cost are unknown.",
    "Older workers can omit summary/retry usage; no inference of unrecorded calls. "
    "Stores have individual read snapshots, not one atomic cross-store snapshot.",
    "SQLite uses mode=ro&immutable=1 to avoid WAL/SHM writes. Nonempty WAL stores "
    "are excluded explicitly: immutable reads would otherwise omit pending rows. "
    "Use quiescent, checkpointed stores; concurrent writers are not supported.",
]


def number(value):
    return value if type(value) in (int, float) and math.isfinite(value) and value >= 0 else None


def count(value):
    return value if type(value) is int and value >= 0 else None


def first_count(mapping, *keys):
    return next((n for key in keys if (n := count(mapping.get(key))) is not None), None)


def token_counts(payload):
    usage = payload.get("usage")
    if not isinstance(usage, dict):
        return None, None, None
    cached = None
    for key in ("prompt_tokens_details", "input_tokens_details"):
        details = usage.get(key)
        if isinstance(details, dict):
            cached = count(details.get("cached_tokens"))
            if cached is not None:
                break
    if cached is None:
        cached = first_count(usage, "cache_read_input_tokens", "cached_tokens")
    incoming = first_count(usage, "prompt_tokens", "input_tokens")
    # Anthropic-style input excludes cache reads/writes. Do not silently treat it
    # as the inclusive OpenAI denominator without evidence of every component.
    if "prompt_tokens" not in usage and any(
        key in usage for key in ("cache_read_input_tokens", "cache_creation_input_tokens")
    ):
        components = [
            count(usage.get(key))
            for key in ("input_tokens", "cache_read_input_tokens", "cache_creation_input_tokens")
        ]
        incoming = sum(components) if all(n is not None for n in components) else None
    return incoming, first_count(usage, "completion_tokens", "output_tokens"), cached


def coverage(known, eligible):
    return {
        "known": known,
        "eligible": eligible,
        "fraction": known / eligible if eligible else None,
    }


def total(values, eligible):
    known = [v for v in values if v is not None]
    return {"observed_sum": sum(known) if known else None, **coverage(len(known), eligible)}


def distribution(values, eligible):
    known = [v for v in values if v is not None]
    return {
        "min": min(known) if known else None,
        "median": median(known) if known else None,
        "max": max(known) if known else None,
        **coverage(len(known), eligible),
    }


def call_stats(rows):
    n = len(rows)
    tokens = [token_counts(row) for row in rows]
    paired = [(i, c) for i, _, c in tokens if i is not None and c is not None and c <= i]
    denominator = sum(i for i, _ in paired)
    hits = [
        row["provider_cache_hit"] for row in rows if type(row.get("provider_cache_hit")) is bool
    ]
    costs = [number(row.get("estimated_cost_usd")) for row in rows]
    return {
        "calls": n,
        "call_kind": dict(
            Counter(
                row.get("call_kind") if row.get("call_kind") in ("agent", "summary") else "unknown"
                for row in rows
            )
        ),
        "failure_rows": sum(bool(row.get("failure_reason")) for row in rows),
        "rows_without_failure_reason": sum(not row.get("failure_reason") for row in rows),
        "tokens": {
            key: total([t[index] for t in tokens], n)
            for index, key in enumerate(("input", "output", "cached"))
        },
        "cached_share": {
            "ratio": sum(c for _, c in paired) / denominator if denominator else None,
            "cached_tokens": sum(c for _, c in paired) if paired else None,
            "input_tokens": denominator if paired else None,
            "inconsistent_rows": sum(
                i is not None and c is not None and c > i for i, _, c in tokens
            ),
            **coverage(len(paired), n),
        },
        "cache_hit": {
            "hits": sum(hits) if hits else None,
            "rate": sum(hits) / len(hits) if hits else None,
            **coverage(len(hits), n),
        },
        "cost_estimate_usd": {
            **total(costs, n),
            "zero_estimate_rows": costs.count(0),
            "tariff_coverage": None,
            "billed_cost": None,
        },
        "byte_observations": {
            key: distribution([count(row.get(key)) for row in rows], n) for key in BYTE_FIELDS
        },
    }


def identity(value):
    # Emit only bounded provider/model identifiers, never arbitrary payload text.
    if isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9_./:+-]{1,120}", value):
        return value
    return "unknown"


def provider_stats(rows):
    groups = defaultdict(list)
    for row in rows:
        groups[identity(row.get("provider")), identity(row.get("model"))].append(row)
    return [
        {"provider": p, "model": m, **call_stats(group)} for (p, m), group in sorted(groups.items())
    ]


def worker_context(rows):
    result = {}
    for key in BYTE_FIELDS:
        values = [count(row.get(key)) for row in rows]
        known = [value for value in values if value is not None]
        result[key] = {
            "peak_observed": max(known) if known else None,
            "final_recorded": values[-1],
            **coverage(len(known), len(rows)),
        }
        if key == "prompt_prefix_bytes":
            result[key]["first_to_last_length_delta"] = (
                values[-1] - values[0] if values[-1] is not None and values[0] is not None else None
            )
    return result


def discover(root):
    # Match failure_attribution.py's four documented layouts; do not descend into wt/.
    candidates = []
    sessions = [root, *sorted(p for p in root.iterdir() if p.is_dir() and not p.is_symlink())]
    for session in sessions:
        owners = [session, *sorted(session.glob("turn-*"))]
        for owner in owners:
            if owner != session and not re.fullmatch(r"turn-\d+", owner.name):
                continue
            if owner.is_symlink() or (owner / ".cambium").is_symlink():
                continue
            candidates.extend((owner / "events.db", owner / ".cambium/events.db"))
    seen = set()
    for path in candidates:
        if not path.is_file() or path.is_symlink():
            continue
        stat = path.stat()
        physical = stat.st_dev, stat.st_ino
        if physical not in seen:
            seen.add(physical)
            yield path


def read_store(path):
    rows, workers, epochs = [], defaultdict(list), Counter()
    malformed = 0
    with closing(
        sqlite3.connect(path.resolve().as_uri() + "?mode=ro&immutable=1", uri=True)
    ) as conn:
        conn.execute("PRAGMA query_only=ON")
        conn.execute("BEGIN")
        for kind, raw, task, generation in conn.execute(
            "SELECT kind,payload,task_id,generation FROM events ORDER BY seq"
        ):
            if kind in EPOCH_KINDS:
                epochs[kind] += 1
            if kind != "usage_event":
                continue
            try:
                payload = json.loads(raw)
            except (json.JSONDecodeError, TypeError):
                payload = None
            if not isinstance(payload, dict):
                malformed += 1
                payload = {}
            rows.append(payload)
            # Store columns, not payload task_id, own root/child and generation identity.
            workers[task, generation].append(payload)
    context = [worker_context(group) for group in workers.values()]
    return rows, {
        **call_stats(rows),
        "providers_models": provider_stats(rows),
        "malformed_usage_rows": malformed,
        "task_generation_groups": len(workers),
        "missing_task_identity_rows": sum(len(v) for (task, _), v in workers.items() if not task),
        "context_by_task_generation": context,
        "epoch_events": {key: epochs[key] for key in EPOCH_KINDS},
    }


def report(root):
    stores, all_rows = [], []
    for index, path in enumerate(discover(root), 1):
        store = {"store": f"store-{index:04d}"}
        wal = Path(str(path) + "-wal")
        if wal.exists() and wal.stat().st_size:
            store["read_error"] = "nonempty WAL: checkpointed, quiescent store required"
            stores.append(store)
            continue
        try:
            rows, data = read_store(path)
        except sqlite3.Error:
            # No raw error string: it may contain private paths or payload fragments.
            store["read_error"] = "unreadable database or missing/incompatible events schema"
        else:
            store.update(data)
            all_rows.extend(rows)
        stores.append(store)
    readable = [s for s in stores if "read_error" not in s]
    contexts = [c for s in readable for c in s["context_by_task_generation"]]
    peaks = [s["byte_observations"]["active_context_bytes"]["max"] for s in readable]
    return {
        "notes": NOTES,
        "aggregate": {
            "stores": coverage(len(readable), len(stores)),
            "stores_with_usage": sum(s["calls"] > 0 for s in readable),
            **call_stats(all_rows),
            "providers_models": provider_stats(all_rows),
            "median_store_peak_context_bytes": distribution(peaks, len(readable)),
            "median_store_cached_share": distribution(
                [s["cached_share"]["ratio"] for s in readable], len(readable)
            ),
            "task_generation_context": {
                key: {
                    metric: distribution([c[key][metric] for c in contexts], len(contexts))
                    for metric in ("peak_observed", "final_recorded")
                }
                for key in BYTE_FIELDS
            },
            "epoch_events": {
                key: sum(s["epoch_events"][key] for s in readable) for key in EPOCH_KINDS
            },
            "malformed_usage_rows": sum(s["malformed_usage_rows"] for s in readable),
            "missing_task_identity_rows": sum(s["missing_task_identity_rows"] for s in readable),
        },
        "stores": stores,
    }


def print_text(data):
    aggregate = data["aggregate"]
    stores = aggregate["stores"]
    kinds = aggregate["call_kind"]
    print(
        f"Stores {stores['known']}/{stores['eligible']} readable | "
        f"Calls {aggregate['calls']} "
        f"(agent {kinds.get('agent', 0)}, summary {kinds.get('summary', 0)}, "
        f"unknown {kinds.get('unknown', 0)})"
    )
    print("Byte columns: observed peaks in KiB. Coverage: known/calls.")
    print(
        f"{'STORE':<12} {'CALLS':>6} {'CACHE%':>7} {'COV':>11} "
        f"{'HIT%':>7} {'COV':>11} {'PEAK':>8} {'TRUNK':>8} {'TAIL':>8}"
    )
    for store in [*data["stores"], {"store": "TOTAL", **aggregate}]:
        if "read_error" in store:
            print(f"{store['store']:<12} SKIPPED: {store['read_error']}")
            continue
        cache, hit = store["cached_share"], store["cache_hit"]
        rates = [
            "?" if rate is None else f"{rate * 100:.1f}" for rate in (cache["ratio"], hit["rate"])
        ]
        sizes = [
            "?"
            if (size := store["byte_observations"][key]["max"]) is None
            else f"{size / 1024:.1f}"
            for key in BYTE_FIELDS[:3]
        ]
        print(
            f"{store['store']:<12} {store['calls']:>6} {rates[0]:>7} "
            f"{cache['known']:>5}/{cache['eligible']:<5} {rates[1]:>7} "
            f"{hit['known']:>5}/{hit['eligible']:<5} "
            f"{sizes[0]:>8} {sizes[1]:>8} {sizes[2]:>8}"
        )
    print("? = unknown; missing evidence is not zero. See --json for byte-field coverage.")
    print("Equal prefix lengths do not prove byte identity or cache reuse.")
    print("Zero cost estimates do not establish billing or free service.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sessions", nargs="?", type=Path, default=Path(".cambium/sessions"))
    parser.add_argument("--json", action="store_true", help="emit one JSON document")
    args = parser.parse_args()
    if not args.sessions.is_dir():
        parser.error("sessions directory does not exist")
    data = report(args.sessions)
    if args.json:
        print(json.dumps(data, indent=2, allow_nan=False))
    else:
        print_text(data)
    return 0 if data["aggregate"]["calls"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
