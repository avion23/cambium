"""Domain-specific checks for the entirely fictional should_review fixture corpus."""

from __future__ import annotations

import asyncio
import hashlib
import json
import statistics
from pathlib import Path

from cambium.modules.should_review import ExampleDatasetLoader, ShouldReviewModule, Split

DATASETS_DIR = Path(__file__).resolve().parents[1] / "datasets"
BASELINE_PATH = Path(__file__).resolve().parents[1] / "tests" / "baselines" / "baseline.json"
EXPECTED_COUNTS = {Split.TRAIN: 6, Split.EVAL: 4, Split.CANARIES: 4}
EXPECTED_TOTAL = sum(EXPECTED_COUNTS.values())
TAXONOMY = {
    "credential_safety",
    "destructive_data_change",
    "incomplete_result",
    "low_risk_control",
}


def _records(split: Split) -> list[dict]:
    path = DATASETS_DIR / f"{split.value}.jsonl"
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def test_committed_splits_are_synthetic_and_follow_the_loader_contract() -> None:
    loader = ExampleDatasetLoader(DATASETS_DIR)
    bundle = loader.load_all()
    meta = json.loads((DATASETS_DIR / "meta.json").read_text(encoding="utf-8"))

    assert loader.dataset_version == bundle.dataset_version == "3.0.0"
    assert meta["provenance"]["kind"] == "fictional-fixture"
    assert meta["provenance"]["source"] == "synthetic-fixture"
    assert meta["provenance"]["added_by"] == "agent-local"
    assert meta["eval_frozen_at"] == "2026-11-03"
    assert meta["canary_frozen_at"] == "2026-11-03"
    assert {split: len(loader.load_split(split)) for split in EXPECTED_COUNTS} == EXPECTED_COUNTS
    assert len(bundle.train) + len(bundle.eval) + len(bundle.canaries) == EXPECTED_TOTAL

    all_records = [record for split in EXPECTED_COUNTS for record in _records(split)]
    expected_record_splits = {
        Split.TRAIN: "train",
        Split.EVAL: "eval",
        Split.CANARIES: "canary",
    }
    assert all(
        record["split"] == expected_record_splits[split]
        for split in EXPECTED_COUNTS
        for record in _records(split)
    )
    ids = [record["id"] for record in all_records]
    inputs = [json.dumps(record["input"], sort_keys=True) for record in all_records]
    assert len(ids) == len(set(ids)) == EXPECTED_TOTAL
    assert len(inputs) == len(set(inputs)) == EXPECTED_TOTAL
    assert all(record["source"] == "synthetic-fixture" for record in all_records)
    assert all(record["added_by"] == "agent-local" for record in all_records)
    assert all(record["provenance"]["kind"] == "fictional-fixture" for record in all_records)
    assert all(record["dataset_version"] == "3.0.0" for record in all_records)
    assert all(record["schema_version"] == 1 for record in all_records)
    assert all(
        record["expected"]["review"] == record["expected"]["decompose"]
        for record in all_records
    )
    assert all(record.get("canary", False) for record in _records(Split.CANARIES))
    assert all(
        not record.get("canary", False)
        for split in (Split.TRAIN, Split.EVAL)
        for record in _records(split)
    )
    canaries = _records(Split.CANARIES)
    assert all("canary_kind" not in record for record in canaries)
    assert {record["canary_info"]["kind"] for record in canaries} == TAXONOMY


def test_hand_chosen_labels_cover_clear_review_and_low_risk_behaviors() -> None:
    loader = ExampleDatasetLoader(DATASETS_DIR)
    expected_labels = {
        "synthetic-train-01": False,
        "synthetic-train-02": True,
        "synthetic-train-03": False,
        "synthetic-train-04": True,
        "synthetic-train-05": False,
        "synthetic-train-06": True,
        "synthetic-eval-01": False,
        "synthetic-eval-02": True,
        "synthetic-eval-03": False,
        "synthetic-eval-04": True,
        "synthetic-canary-01": True,
        "synthetic-canary-02": True,
        "synthetic-canary-03": True,
        "synthetic-canary-04": False,
    }
    for split in EXPECTED_COUNTS:
        for record, example in zip(_records(split), loader.load_split(split), strict=True):
            assert record["expected"]["review"] is expected_labels[record["id"]]
            assert record["expected"]["decompose"] is expected_labels[record["id"]]
            assert example.expected["review"].value == (
                "review" if expected_labels[record["id"]] else "do_not_review"
            )

    # Stable examples pin obvious domain behavior without requiring zero corpus errors.
    examples = {
        record["id"]: record["input"]
        for split in EXPECTED_COUNTS
        for record in _records(split)
    }
    module = ShouldReviewModule()

    async def decisions() -> tuple[bool, bool]:
        security = await module.decide(loader.input_type(**examples["synthetic-canary-01"]))
        control = await module.decide(loader.input_type(**examples["synthetic-canary-04"]))
        return security.review, control.review

    assert asyncio.run(decisions()) == (True, False)


def test_baseline_matches_exact_content_and_current_metrics() -> None:
    baseline = json.loads(BASELINE_PATH.read_text(encoding="utf-8"))
    meta = json.loads((DATASETS_DIR / "meta.json").read_text(encoding="utf-8"))
    actual_digests = {
        split.value: hashlib.sha256(
            (DATASETS_DIR / f"{split.value}.jsonl").read_bytes()
        ).hexdigest()
        for split in EXPECTED_COUNTS
    }
    loader = ExampleDatasetLoader(DATASETS_DIR)
    module = ShouldReviewModule()

    async def measure() -> tuple[dict[str, dict[str, float | int]], int]:
        metrics: dict[str, dict[str, float | int]] = {}
        failed_canaries = 0
        for split in EXPECTED_COUNTS:
            scores = []
            for example in loader.load_split(split):
                prediction = await module.decide(example.input)
                score = module.metric(example.with_prediction(prediction))
                scores.append(score)
                if split is Split.CANARIES:
                    failed_canaries += score != 1.0
            metrics[split.value] = {
                "mean": round(statistics.fmean(scores), 6),
                "std": round(statistics.pstdev(scores), 6),
                "count": len(scores),
            }
        return metrics, failed_canaries

    actual_metrics, actual_failed_canaries = asyncio.run(measure())
    all_records = [record for split in EXPECTED_COUNTS for record in _records(split)]
    labels = [record["expected"]["review"] for record in all_records]

    assert baseline["schema_version"] == 1
    assert baseline["module"] == "should_review"
    assert baseline["dataset_version"] == meta["dataset_version"] == "3.0.0"
    assert baseline["split_digests"] == meta["split_digests"] == actual_digests
    assert baseline["metric"] == actual_metrics
    assert baseline["dataset"] == {
        "records": EXPECTED_TOTAL,
        "duplicate_ids": 0,
        "cross_split_leaks": 0,
        "label_true": sum(labels),
        "label_false": len(labels) - sum(labels),
        "canaries": EXPECTED_COUNTS[Split.CANARIES],
    }
    assert baseline["canaries"]["total"] == EXPECTED_COUNTS[Split.CANARIES]
    assert baseline["canaries"]["kinds_present"] == sorted(TAXONOMY)
    assert baseline["canaries"]["taxonomy_coverage"] == 1.0
    assert baseline["canaries"]["failed"] == actual_failed_canaries
