from __future__ import annotations

import threading

from cambium.conversations import (
    ConversationStore,
)


def test_two_writers_preserve_complete_records_and_one_fold(tmp_path) -> None:
    store = ConversationStore(tmp_path / "conversations.db", fsync_interval_s=60.0)
    barrier = threading.Barrier(2)
    contents = [f"writer-{index}-" + "x" * 10000 for index in range(2)]
    append_ids: list[int] = []
    fold_ids: list[int] = []
    errors: list[BaseException] = []

    def append_one(content: str) -> None:
        try:
            barrier.wait()
            append_ids.append(store.append("node", "assistant", content))
        except BaseException as exc:
            errors.append(exc)

    try:
        threads = [threading.Thread(target=append_one, args=(content,)) for content in contents]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        assert errors == []
        assert len(append_ids) == 2
        records = store.history("node")
        assert [record["content"] for record in records] == [
            "writer-0-" + "x" * 10000,
            "writer-1-" + "x" * 10000,
        ] or [record["content"] for record in records] == [
            "writer-1-" + "x" * 10000,
            "writer-0-" + "x" * 10000,
        ]
        assert all(len(record["content"]) == 10009 for record in records)

        covers_to = max(append_ids)
        fold_barrier = threading.Barrier(2)

        def fold_one() -> None:
            try:
                fold_barrier.wait()
                fold_ids.append(
                    store.add_summary(
                        "node",
                        "folded",
                        covers_from=min(append_ids),
                        covers_to=covers_to,
                        tokens_before=2,
                        tokens_after=1,
                    )
                )
            except BaseException as exc:
                errors.append(exc)

        fold_threads = [threading.Thread(target=fold_one) for _ in range(2)]
        for thread in fold_threads:
            thread.start()
        for thread in fold_threads:
            thread.join()

        assert errors == []
        assert len(fold_ids) == 2
        assert fold_ids[0] == fold_ids[1]
        assert sum(record["kind"] == "summary" for record in store.history("node")) == 1
    finally:
        store.close()
