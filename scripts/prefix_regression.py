"""Replay one frozen Cambium checkpoint prefix and check its next action."""

from __future__ import annotations

import argparse
import asyncio
import inspect
import json
import sqlite3
import sys
from collections import Counter, defaultdict
from collections.abc import Callable, Coroutine, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "src"))

from cambium import worker  # noqa: E402
from cambium.diffundo import Diffundo  # noqa: E402
from cambium.jsonutil import reject_duplicate_keys, reject_json_constant  # noqa: E402
from cambium.provider_config import load_providers  # noqa: E402
from cambium.store import read_events_file  # noqa: E402
from cambium.summary_trunk import (  # noqa: E402
    is_k0_entry,
    partition_summary_trunk,
    summary_entries,
)
from scripts.cache_share_report import discover, identity, token_counts  # noqa: E402

ACTION_TYPES = ("plan", "tool_call", "finish")
Transport = Callable[[dict[str, Any]], Any]


class PrefixRegressionError(ValueError):
    """The session does not contain a usable replay checkpoint."""


@dataclass(frozen=True, slots=True)
class _Candidate:
    turn: int
    kind: str
    reference: str
    task_id: str | None
    sequence: int


def _json(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(
            path.read_text(encoding="utf-8"),
            object_pairs_hook=reject_duplicate_keys(
                lambda _key: PrefixRegressionError("checkpoint contains duplicate JSON fields")
            ),
            parse_constant=reject_json_constant(
                lambda value: PrefixRegressionError(f"non-standard JSON constant {value!r}")
            ),
        )
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PrefixRegressionError(f"cannot read checkpoint {path}: {exc}") from exc
    if not isinstance(data, dict):
        raise PrefixRegressionError(f"checkpoint {path} is not a JSON object")
    return data


def _root_paths(session: Path) -> tuple[Path, Path]:
    db = next(
        (
            path
            for path in (session / ".cambium" / "events.db", session / "events.db")
            if path.is_file()
        ),
        None,
    )
    root = next(
        (
            path.resolve()
            for path in (session / ".cambium" / "checkpoints", session / "checkpoints")
            if path.is_dir() and not path.is_symlink()
        ),
        None,
    )
    if db is None:
        raise PrefixRegressionError(f"event database not found under {session}")
    if root is None:
        raise PrefixRegressionError(f"checkpoint directory not found under {session}")
    return db, root


def _safe_path(root: Path, reference: str) -> Path:
    raw = Path(reference)
    try:
        relative = raw.relative_to(root) if raw.is_absolute() else raw
    except ValueError as exc:
        raise PrefixRegressionError("checkpoint reference escapes the session") from exc
    if any(part in {"", ".", ".."} for part in relative.parts):
        raise PrefixRegressionError("checkpoint reference has unsafe path components")
    path = root / relative
    try:
        resolved = path.resolve()
        resolved.relative_to(root)
    except ValueError as exc:
        raise PrefixRegressionError("checkpoint reference escapes the session") from exc
    current = root
    for part in relative.parts:
        current /= part
        if current.is_symlink():
            raise PrefixRegressionError("checkpoint path is a symlink")
    if not resolved.is_file():
        raise PrefixRegressionError(f"checkpoint is missing: {reference}")
    return resolved


def _task_id(event: Mapping[str, Any], payload: Mapping[str, Any]) -> str | None:
    for value in (event.get("task_id"), payload.get("task_id")):
        if isinstance(value, str) and value:
            return value
    return None


def _turn(value: object) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) and value > 0 else None


def _locate(
    session: Path, requested_turn: int, task_id: str | None
) -> tuple[_Candidate, Path, Sequence[Mapping[str, Any]], Mapping[str, str]]:
    db, root = _root_paths(session)
    try:
        events = read_events_file(db)
    except Exception as exc:
        raise PrefixRegressionError(
            f"cannot read event database: {exc.__class__.__name__}"
        ) from exc
    tasks = {
        event["task_id"]: payload["task"]
        for event in events
        if event.get("kind") == "task_assigned"
        and isinstance(event.get("task_id"), str)
        and isinstance(payload := event.get("payload"), Mapping)
        and isinstance(payload.get("task"), str)
    }
    candidates: list[_Candidate] = []
    for index, event in enumerate(events, 1):
        kind = event.get("kind")
        payload = event.get("payload")
        if kind not in {"checkpoint", "context_checkpoint", "context_epoch_advanced"}:
            continue
        if not isinstance(payload, Mapping):
            continue
        value = payload.get("turn")
        reference = payload.get("state_ref" if kind == "checkpoint" else "checkpoint_ref")
        if (checkpoint_turn := _turn(value)) is None or not isinstance(reference, str):
            continue
        seq = event.get("seq")
        candidates.append(
            _Candidate(
                checkpoint_turn,
                "turn" if kind == "checkpoint" else "context",
                reference,
                _task_id(event, payload),
                seq if isinstance(seq, int) else index,
            )
        )
    if not candidates:
        for path in sorted(root.rglob("*.json")):
            try:
                data = _json(path)
            except PrefixRegressionError:
                continue
            raw_body = data.get("content")
            body = raw_body if isinstance(raw_body, Mapping) else data
            raw_meta = data.get("meta")
            meta = raw_meta if isinstance(raw_meta, Mapping) else {}
            checkpoint_turn = _turn(body.get("turn")) or _turn(meta.get("turn"))
            if checkpoint_turn is None:
                continue
            kind = "context" if isinstance(body.get("provider_messages"), list) else "turn"
            checkpoint_task = body.get("task_id")
            if not isinstance(checkpoint_task, str):
                fallback_meta = data.get("meta")
                meta = fallback_meta if isinstance(fallback_meta, Mapping) else {}
                checkpoint_task = meta.get("task_id")
            candidates.append(
                _Candidate(
                    checkpoint_turn,
                    kind,
                    path.relative_to(root).as_posix(),
                    checkpoint_task,
                    0,
                )
            )
    if task_id is not None:
        candidates = [candidate for candidate in candidates if candidate.task_id == task_id]
    elif len({candidate.task_id for candidate in candidates if candidate.task_id}) > 1:
        raise PrefixRegressionError("multiple task prefixes found; pass --task")
    eligible = [candidate for candidate in candidates if candidate.turn <= requested_turn]
    if not eligible:
        raise PrefixRegressionError(f"no checkpoint at or before turn {requested_turn}")
    chosen_turn = max(candidate.turn for candidate in eligible)
    chosen = max(
        (candidate for candidate in eligible if candidate.turn == chosen_turn),
        key=lambda candidate: (candidate.kind == "context", candidate.sequence),
    )
    return chosen, _safe_path(root, chosen.reference), events, tasks


def _messages(values: object, label: str, *, allow_empty: bool = False) -> list[dict[str, str]]:
    if not isinstance(values, list) or (not values and not allow_empty):
        raise PrefixRegressionError(f"checkpoint {label} is invalid")
    try:
        return [
            worker._context_message(value, f"{label}[{index}]")
            for index, value in enumerate(values)
        ]
    except Exception as exc:
        raise PrefixRegressionError(f"checkpoint {label} is invalid: {exc}") from exc


def _provider_hint(events: Sequence[Mapping[str, Any]], candidate: _Candidate) -> dict[str, str]:
    """Recover provider identity for legacy turn checkpoints."""
    for event in reversed(events):
        if event.get("kind") != "usage_event":
            continue
        if candidate.task_id is not None and event.get("task_id") != candidate.task_id:
            continue
        payload = event.get("payload")
        if not isinstance(payload, Mapping) or _turn(payload.get("turn")) is None:
            continue
        if payload["turn"] > candidate.turn:
            continue
        provider = payload.get("provider")
        model = payload.get("model")
        if isinstance(provider, str) and provider:
            hint = {"provider": provider}
            if isinstance(model, str) and model:
                hint["model"] = model
            return hint
    return {}


def _body_and_meta(data: Mapping[str, Any]) -> tuple[Mapping[str, Any], Mapping[str, Any]]:
    raw_body = data.get("content")
    body = raw_body if isinstance(raw_body, Mapping) else data
    raw_meta = data.get("meta")
    meta = raw_meta if isinstance(raw_meta, Mapping) else {}
    return body, meta


def _metadata(data: Mapping[str, Any]) -> dict[str, Any]:
    body, meta = _body_and_meta(data)
    cache = body.get("cache_key")
    if not isinstance(cache, Mapping):
        meta_cache = meta.get("cache_key")
        cache = meta_cache if isinstance(meta_cache, Mapping) else {}
    task_id = body.get("task_id")
    if not isinstance(task_id, str):
        task_id = meta.get("task_id")
    return {"cache_key": dict(cache), "task_id": task_id}


def _prompt(
    data: Mapping[str, Any], task: str | None, cache_key: Mapping[str, Any]
) -> tuple[dict[str, Any], str]:
    body, _meta = _body_and_meta(data)
    provider_messages = body.get("provider_messages")
    tools = worker._exposed_tool_schemas(worker._PROVIDER_TOOLS_CONFIG)
    if isinstance(provider_messages, list):
        messages = _messages(provider_messages, "provider_messages")
        suffix = _messages(
            body.get("continuation_suffix", []), "continuation_suffix", allow_empty=True
        )
        messages.extend(suffix)
        if messages[0]["role"] != "system":
            raise PrefixRegressionError("checkpoint provider prefix must start with system")
        if messages[-1]["role"] != "user":
            messages.append({"role": "user", "content": "Continue."})
        return {"messages": messages, "tools": tools}, "context"
    transcript = _messages(body.get("transcript"), "transcript", allow_empty=True)
    task = task or (body.get("task") if isinstance(body.get("task"), str) else None)
    if not task:
        raise PrefixRegressionError("ordinary checkpoint does not include its task")
    provider = cache_key.get("provider")
    model = cache_key.get("model")
    identity = f"{provider}/{model}" if isinstance(provider, str) and provider else str(model or "")
    return worker._build_agent_prompt(task, tools, transcript, identity), "turn"


def _strict_action(value: Mapping[str, Any]) -> str:
    try:
        return worker._parse_agent_action(json.dumps(value, separators=(",", ":")))["type"]
    except (TypeError, ValueError, KeyError) as exc:
        raise PrefixRegressionError(f"provider response is not a strict action: {exc}") from exc


def _action(response: Any) -> str:
    if isinstance(response, Mapping) and "choices" in response:
        choices = response.get("choices")
        if not isinstance(choices, Sequence) or isinstance(choices, str | bytes) or not choices:
            raise PrefixRegressionError("provider response has no choices")
        response = choices[0].get("message") if isinstance(choices[0], Mapping) else None
    calls = (
        response.get("tool_calls")
        if isinstance(response, Mapping)
        else getattr(response, "tool_calls", None)
    )
    if calls:
        if not isinstance(calls, Sequence) or isinstance(calls, str | bytes) or not calls:
            raise PrefixRegressionError("provider returned invalid native tool calls")
        normalized: list[dict[str, Any]] = []
        for call in calls:
            function = call.get("function") if isinstance(call, Mapping) else None
            if not isinstance(function, Mapping) or not isinstance(function.get("name"), str):
                raise PrefixRegressionError("provider returned an invalid native tool call")
            arguments = function.get("arguments", {})
            if isinstance(arguments, str):
                try:
                    arguments = json.loads(arguments)
                except json.JSONDecodeError as exc:
                    raise PrefixRegressionError(
                        "provider returned invalid native tool arguments"
                    ) from exc
            if not isinstance(arguments, Mapping):
                raise PrefixRegressionError("provider returned invalid native tool arguments")
            normalized.append({"name": function["name"], "arguments": dict(arguments)})
        return _strict_action({"type": "tool_call", "calls": normalized})
    content = response
    if isinstance(response, Mapping):
        content = (
            json.dumps(response, separators=(",", ":"))
            if "type" in response
            else response.get("content", "")
        )
    else:
        content = getattr(response, "content", response)
    if not isinstance(content, str):
        raise PrefixRegressionError("provider response has no action content")
    try:
        return worker._parse_agent_action(content)["type"]
    except (TypeError, ValueError, KeyError) as exc:
        raise PrefixRegressionError(f"provider response is not a strict action: {exc}") from exc


def _await(value: Any) -> Any:
    if not inspect.isawaitable(value):
        return value
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        # isawaitable() cannot express the Coroutine subtype asyncio.run needs.
        return asyncio.run(cast("Coroutine[Any, Any, Any]", value))
    raise PrefixRegressionError("async replay transport cannot run inside an event loop")


def _provider_response(
    prompt: dict[str, Any], metadata: Mapping[str, Any], task_id: str | None
) -> Any:
    cache_key = metadata.get("cache_key")
    cache_key = cache_key if isinstance(cache_key, Mapping) else {}
    boundary = cache_key.get("provider_boundary")
    boundary = boundary if isinstance(boundary, Mapping) else {}
    configured_path = boundary.get("provider_config_path")
    source = (
        configured_path
        if isinstance(configured_path, str) and Path(configured_path).is_file()
        else None
    )
    providers = load_providers(source)
    provider_name = cache_key.get("provider") or boundary.get("provider")
    selected = [provider for provider in providers if provider.name == provider_name]
    if not selected:
        raise PrefixRegressionError(f"checkpoint provider is not configured: {provider_name!r}")
    provider = selected[0]
    model = cache_key.get("model")
    if isinstance(model, str) and model and provider.model != model:
        raise PrefixRegressionError("checkpoint model differs from configured provider")
    router = Diffundo(
        [provider],
        call_budget_s=max(1.0, provider.timeout_s),
        primary_provider=provider.name,
        task_id=task_id or "prefix-regression",
    )
    return _await(router.call(provider.tier, prompt, model=provider.model))


def _expected(value: str | Sequence[str]) -> tuple[str, ...]:
    values = [value] if isinstance(value, str) else list(value)
    result = tuple(
        item.strip()
        for value in values
        for item in value.replace("|", ",").split(",")
        if item.strip()
    )
    if not result or any(item not in ACTION_TYPES for item in result):
        raise PrefixRegressionError(f"expect must contain only {', '.join(ACTION_TYPES)}")
    return tuple(dict.fromkeys(result))


def run_prefix_regression(
    session_dir: str | Path,
    turn: int,
    expect: str | Sequence[str],
    *,
    task_id: str | None = None,
    transport: Transport | None = None,
) -> dict[str, Any]:
    """Replay one turn from the latest checkpoint at or before ``turn``."""
    if isinstance(turn, bool) or not isinstance(turn, int) or turn <= 0:
        raise PrefixRegressionError("turn must be a positive integer")
    expected = _expected(expect)
    session = Path(session_dir).expanduser().resolve()
    if not session.is_dir():
        raise PrefixRegressionError(f"session directory not found: {session}")
    candidate, path, events, tasks = _locate(session, turn, task_id)
    data = _json(path)
    metadata = _metadata(data)
    cache_key = dict(metadata["cache_key"])
    for key, value in _provider_hint(events, candidate).items():
        cache_key.setdefault(key, value)
    metadata["cache_key"] = cache_key
    resolved_task = task_id or candidate.task_id or metadata.get("task_id")
    prompt, kind = _prompt(
        data,
        tasks.get(resolved_task) if isinstance(resolved_task, str) else None,
        metadata["cache_key"],
    )
    result: dict[str, Any] = {
        "session": str(session),
        "task_id": resolved_task,
        "requested_turn": turn,
        "checkpoint_turn": candidate.turn,
        "replay_turn": candidate.turn + 1,
        "checkpoint": candidate.reference,
        "checkpoint_kind": kind,
        "prefix_messages": len(prompt["messages"]),
        "expected": list(expected),
    }
    try:
        response = (
            transport(prompt)
            if transport is not None
            else _provider_response(prompt, metadata, resolved_task)
        )
        result["action_class"] = _action(_await(response))
    except Exception as exc:  # provider errors are failed measurements, not crashes
        detail = str(exc).strip()
        result.update(
            {
                "passed": False,
                "action_class": None,
                "error": (
                    f"{exc.__class__.__name__}: {detail}" if detail else exc.__class__.__name__
                )[:500],
            }
        )
        return result
    result["passed"] = result["action_class"] in expected
    return result


def assert_prefix_regression(*args: Any, **kwargs: Any) -> dict[str, Any]:
    """Run a prefix regression and raise when its action is outside the set."""
    result = run_prefix_regression(*args, **kwargs)
    if not result["passed"]:
        raise AssertionError(
            f"prefix regression failed: expected {result['expected']}, "
            f"got {result.get('action_class') or result.get('error')}"
        )
    return result


def _usage_position(task: Any, generation: Any, pm: tuple[str, str], prior: Any) -> str:
    if (
        not task
        or type(generation) is not int
        or "unknown" in pm
        or (prior is not None and "unknown" in prior)
    ):
        return "unknown_identity"
    if prior is None:
        return "first_observed"
    return "same_provider_model" if prior == pm else "provider_model_changed"


def _tail_tool(content: str) -> str:
    name = content.split(" ", 2)[1] if content.startswith("tool ") else "other"
    return (
        name
        if name
        in {
            "read_batch",
            "run_shell",
            "git_op",
            "repo_query",
            "inspect_state",
            "branch_history",
            "write_file",
            "edit_file",
            "delegate",
        }
        else "other"
    )


def _record_cache_usage(stats: Counter[str], payload: Mapping[str, Any]) -> None:
    stats["rows"] += 1
    incoming, _, cached = token_counts(payload)
    if incoming is None or cached is None or cached > incoming:
        return
    stats["paired"] += 1
    stats["input"] += incoming
    stats["cached"] += cached
    stats["uncached"] += incoming - cached


def cache_evidence(root: Path) -> dict[str, Any]:
    """Inspect existing snapshots, not replay requests or infer cache-miss causes.

    The position/boundary strata are observations only. In particular, first
    observed is not cold, an epoch advance is not K0, and a checkpoint is not
    an exact record of every request between checkpoints.
    """
    counts: Counter[str] = Counter()
    strata: dict[tuple[str, ...], Counter[str]] = defaultdict(Counter)
    fields: Counter[str] = Counter()
    tools: Counter[str] = Counter()
    tool_bytes: Counter[str] = Counter()
    for db in discover(root.resolve()):
        wal = Path(str(db) + "-wal")
        if wal.exists() and wal.stat().st_size:
            counts["wal_excluded"] += 1
            continue
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro&immutable=1", uri=True)) as conn:
            try:
                rows = conn.execute(
                    "SELECT kind,payload,task_id,generation FROM events ORDER BY seq"
                ).fetchall()
            except sqlite3.Error:
                counts["read_errors"] += 1
                continue
        counts["stores"] += 1
        previous = {}
        boundaries: dict[tuple[Any, Any], set[str]] = defaultdict(set)
        checkpoints = {}
        seen = set()
        for kind, raw, task, generation in rows:
            try:
                payload = json.loads(raw)
            except (TypeError, json.JSONDecodeError):
                counts["malformed_events"] += 1
                continue
            if not isinstance(payload, dict):
                counts["malformed_events"] += 1
                continue
            owner = task, generation
            if kind in {"context_epoch_advanced", "context_resume", "context_fork"}:
                boundaries[owner].add(kind)
            if kind == "usage_event":
                fields.update(payload.keys())
                pm = identity(payload.get("provider")), identity(payload.get("model"))
                prior = previous.get(owner)
                position = _usage_position(task, generation, pm, prior)
                flags = "+".join(sorted(boundaries.pop(owner, set()))) or "no_observed_boundary"
                _record_cache_usage(strata[(*pm, position, flags)], payload)
                previous[owner] = pm
            if kind not in {"context_checkpoint", "context_epoch_advanced"}:
                continue
            reference = payload.get("checkpoint_ref")
            if not isinstance(reference, str) or reference in seen:
                continue
            seen.add(reference)
            counts["checkpoint_refs"] += 1
            try:
                data = _json(_safe_path((db.parent / "checkpoints").resolve(), reference))
                body, _ = _body_and_meta(data)
                trunk, tail = partition_summary_trunk(body["provider_messages"])
                tail += _messages(body.get("continuation_suffix", []), "suffix", allow_empty=True)
                entries = summary_entries(trunk)
                cache = _metadata(data)["cache_key"]
            except (ValueError, KeyError, TypeError):
                counts["checkpoint_unusable"] += 1
                continue
            counts["checkpoint_readable"] += 1
            counts["checkpoint_k0"] += any(is_k0_entry(entry) for entry in entries)
            counts["checkpoint_redacted"] += cache.get("redacted") is True
            # Compare only the same store/task/generation and available declared
            # compatibility identity; changing content digests are not identity.
            key = (
                owner,
                json.dumps(
                    {
                        k: v
                        for k, v in cache.items()
                        if k
                        not in {
                            "prefix_sha256",
                            "suffix_sha256",
                            "full_sha256",
                            "prefix_bytes",
                            "message_count",
                        }
                    },
                    sort_keys=True,
                ),
            )
            if (
                task
                and type(generation) is int
                and cache.get("redacted") is False
                and {
                    "provider",
                    "model",
                    "protocol",
                    "reasoning_effort",
                    "system_sha256",
                    "tools_sha256",
                    "provider_boundary",
                }
                <= cache.keys()
            ):
                prior_trunk = checkpoints.get(key)
                if prior_trunk is not None:
                    counts["same_identity_checkpoint_pairs"] += 1
                    counts["append_only_trunk_pairs"] += trunk[: len(prior_trunk)] == prior_trunk
                checkpoints[key] = trunk
            for message in tail:
                content = message["content"]
                label = _tail_tool(content)
                tools[label] += 1
                tool_bytes[label] += len(content.encode("utf-8"))
    return {
        "counts": dict(counts),
        "usage_field_counts": {
            name: fields[name]
            for name in (
                "epoch",
                "fork_of",
                "situation_frame_sha256",
                "provider_cache_hit",
                "usage",
            )
        },
        "strata": [
            {"provider": key[0], "model": key[1], "position": key[2], "boundaries": key[3], **stats}
            for key, stats in sorted(strata.items())
        ],
        "checkpoint_tail_message_occurrences": dict(tools),
        "checkpoint_tail_content_bytes": dict(tool_bytes),
        "uncached_cause": "unknown",
        "notes": [
            "Strata are observed usage boundaries, not causal attribution "
            "or controlled comparisons.",
            "First observed is not cold; usage includes summary calls and failed attempts.",
            "Epoch changes are not K0. Checkpoints do not record every request.",
            "Tail counts repeat overlapping snapshot occurrences; they are not traffic totals.",
            "Only canonical message content is compared; cache outcomes use provider usage only.",
            "Stores must be quiescent and checkpointed; nonempty WAL stores are excluded.",
        ],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("session_dir", type=Path)
    parser.add_argument("--turn", type=int)
    parser.add_argument("--expect", action="append", metavar="ACTION")
    parser.add_argument(
        "--cache-evidence",
        action="store_true",
        help="offline content-free cache/context evidence over session stores",
    )
    parser.add_argument("--task", default=None, help="task id when a session has multiple tasks")
    parser.add_argument("--json", action="store_true", help="emit one JSON result")
    args = parser.parse_args(argv)
    if args.cache_evidence:
        if args.turn is not None or args.expect or args.task:
            parser.error("--cache-evidence cannot be combined with replay selection")
        if not args.session_dir.is_dir():
            parser.error("sessions directory does not exist")
        result = cache_evidence(args.session_dir)
        print(json.dumps(result, sort_keys=True, indent=2))
        return 0 if result["strata"] else 1
    if args.turn is None or not args.expect:
        parser.error("replay requires --turn and --expect; it makes a provider call")
    try:
        result = run_prefix_regression(args.session_dir, args.turn, args.expect, task_id=args.task)
    except PrefixRegressionError as exc:
        result = {"passed": False, "error": str(exc)}
        exit_code = 2
    else:
        exit_code = 0 if result["passed"] else 1
    if args.json:
        print(json.dumps(result, sort_keys=True))
    elif result.get("passed"):
        print(f"PASS action={result['action_class']} checkpoint_turn={result['checkpoint_turn']}")
    else:
        print(f"FAIL {result.get('error', 'action outside expected set')}", file=sys.stderr)
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
