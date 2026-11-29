"""Session usage and status text projection for interactive frontends."""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from ..interactive import InteractiveSession
from ..observability import SessionSnapshot
from ..textutil import sanitize_terminal_text


@dataclass(slots=True)
class Cumulative:
    calls: int = 0
    summary_calls: int = 0
    input_tokens: int = 0
    output_tokens: int = 0
    cached_tokens: int = 0
    total_tokens: int = 0
    estimated_cost_usd: float = 0.0
    latest_output_tokens_per_s: float = 0.0
    billing_labels: dict[str, str] = field(default_factory=dict)
    providers_seen: set[str] = field(default_factory=set)

    @staticmethod
    def _providers(snapshot: Any) -> set[str]:
        return {
            provider
            for agent in getattr(snapshot, "agents", ())
            if (provider := getattr(agent, "provider", None)) and isinstance(provider, str)
        }

    def add(self, snapshot: SessionSnapshot) -> None:
        self.providers_seen.update(self._providers(snapshot))
        self.calls += snapshot.calls
        self.summary_calls += snapshot.summary_calls
        self.input_tokens += snapshot.input_tokens
        self.output_tokens += snapshot.output_tokens
        self.cached_tokens += snapshot.cached_tokens
        self.total_tokens += snapshot.total_tokens
        self.estimated_cost_usd += snapshot.estimated_cost_usd
        rates = [
            agent.output_tokens_per_s
            for agent in snapshot.agents
            if agent.output_tokens_per_s is not None
        ]
        self.latest_output_tokens_per_s = sum(rates)

    def line(self, *, snapshot: SessionSnapshot | None = None, active: bool = False) -> str:
        totals = {
            key: getattr(self, key) + (getattr(snapshot, key, 0) if active else 0)
            for key in (
                "calls",
                "summary_calls",
                "input_tokens",
                "output_tokens",
                "cached_tokens",
                "total_tokens",
                "estimated_cost_usd",
            )
        }
        cache_rate = (
            min(1.0, totals["cached_tokens"] / totals["input_tokens"])
            if totals["cached_tokens"] > 0 and totals["input_tokens"] > 0
            else None
        )
        cache_label = f"{cache_rate:.0%}" if cache_rate is not None else "n/a"
        rate = (
            snapshot.output_tokens_per_s if active and snapshot else self.latest_output_tokens_per_s
        )
        providers = set(self.providers_seen)
        if snapshot is not None:
            providers.update(self._providers(snapshot))
        subscription = any(
            self.billing_labels.get(provider) == "subscription" for provider in providers
        )
        if subscription and totals["estimated_cost_usd"] <= 0:
            cost = "subscription"
        elif (
            totals["estimated_cost_usd"] <= 0
            and providers
            and all(self.billing_labels.get(provider) == "free" for provider in providers)
        ):
            cost = "free"
        else:
            cost = f"${totals['estimated_cost_usd']:.6f}"
        return (
            "usage: "
            f"calls={totals['calls']} summaries={totals['summary_calls']} "
            f"tokens={totals['total_tokens']} "
            f"(in={totals['input_tokens']} out={totals['output_tokens']} "
            f"cached={totals['cached_tokens']} ({cache_label})) "
            f"out/s={rate:.1f} "
            f"cost={cost}"
        )


def provider_billing_labels(config: Any, repo: Path) -> dict[str, str]:
    """Load non-secret billing labels for providers used by the live TUI.

    Codex OAuth entries from older provider files may omit ``billing_mode``.
    When their auth mode is ``codex_chatgpt`` and every token tariff is zero,
    the UI treats that combination as subscription-backed.  This is a
    presentation-only heuristic. API-key providers are labelled free only
    when configured that way; missing tariffs are not evidence of free usage.
    """
    try:
        from .. import oneshot
        from ..provider_config import AuthMode, BillingMode, load_providers

        provider_path = oneshot.provider_config_path(config, repo)
        providers = load_providers(provider_path)
    except (ImportError, OSError, ValueError):
        return {}

    labels: dict[str, str] = {}
    for provider in providers:
        name = getattr(provider, "name", None)
        if not isinstance(name, str) or not name:
            continue
        mode = getattr(getattr(provider, "billing_mode", None), "value", None)
        if mode == BillingMode.SUBSCRIPTION.value:
            labels[name] = "subscription"
            continue
        if mode == BillingMode.FREE.value:
            labels[name] = "free"
            continue

        prices = (
            getattr(provider, "price_per_1m_in", 0.0),
            getattr(provider, "price_per_1m_cached_in", 0.0),
            getattr(provider, "price_per_1m_out", 0.0),
        )
        zero_tariffs = all(
            not isinstance(price, bool)
            and isinstance(price, int | float)
            and math.isfinite(price)
            and price == 0.0
            for price in prices
        )
        auth = getattr(getattr(provider, "auth", None), "value", None)
        if zero_tariffs and auth == AuthMode.CODEX_CHATGPT.value:
            labels[name] = "subscription"
        else:
            labels[name] = "metered"
    return labels


def branch_line(session: InteractiveSession) -> str:
    seed = session.seed
    provider = session.provider or "auto"
    model = session.model or "auto"
    epoch = seed.epoch if seed is not None else 0
    return (
        f"branch: generation={session.branch_generation} turn={session.turn} "
        f"provider={provider} model={model} epoch={epoch}"
    )


def context_line(snapshot: SessionSnapshot) -> str:
    context = snapshot.context
    prompt = "?" if context.exact_prompt_tokens is None else str(context.exact_prompt_tokens)
    approximate = "≈" if context.approximate else ""
    root = next((agent for agent in snapshot.agents if agent.role == "main"), None)
    provider = root.provider if root is not None and root.provider is not None else "?"
    model = root.model if root is not None and root.model is not None else "?"
    return (
        "context: "
        f"task={context.task_id or '?'} provider={provider} model={model} "
        f"epoch={context.epoch} checkpoint={context.checkpoint_ref or 'none'} "
        f"prompt={prompt}tok trunk={approximate}{context.estimated_trunk_tokens}tok "
        f"segments={context.summary_segments} "
        f"raw={approximate}{context.estimated_raw_tail_tokens}tok "
        f"messages={context.active_context_messages}"
    )


def _timing_seconds(value: Any) -> str | None:
    """Format one known non-negative duration compactly."""
    if isinstance(value, bool):
        return None
    try:
        seconds = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(seconds) or seconds < 0:
        return None
    if seconds >= 60:
        minutes, remainder = divmod(seconds, 60)
        if minutes >= 60:
            hours, minutes = divmod(int(minutes), 60)
            return f"{hours}h{minutes:02d}m"
        return f"{int(minutes)}m{int(remainder):02d}s"
    return f"{seconds:.2f}".rstrip("0").rstrip(".") + "s"


def timing_line(snapshot: Any) -> str | None:
    """Render known wall-time evidence without adding unknown placeholders."""
    timings = getattr(snapshot, "phase_timings", None)
    if timings is None:
        return None
    parts: list[str] = []
    if getattr(timings, "provider_time_samples", 0):
        if rendered := _timing_seconds(getattr(timings, "provider_time_s", None)):
            parts.append(f"model-work={rendered}")
    if getattr(timings, "summary_time_samples", 0):
        if rendered := _timing_seconds(getattr(timings, "summary_time_s", None)):
            parts.append(f"summary={rendered}")
    for name, label in (
        ("child_admission_to_ready_s", "startup-work"),
        ("child_runtime_s", "child-work"),
        ("child_integration_s", "integration-work"),
        ("join_resume_s", "join"),
    ):
        if rendered := _timing_seconds(getattr(timings, name, None)):
            parts.append(f"{label}={rendered}")
    signal = getattr(snapshot, "missed_parallelism", None)
    signal_value = getattr(signal, "value", signal)
    if isinstance(signal_value, str) and signal_value != "unknown":
        parts.append(f"missed-parallel={signal_value}")
    return "timing: " + " ".join(parts) if parts else None


def response_markdown(render: Any, response: Any) -> str:
    summaries = [
        entry.summary
        for entry in getattr(response, "results", ())
        if getattr(entry, "summary", None)
    ]
    if summaries:
        return "\n\n".join(summaries)
    return sanitize_terminal_text(render.render_text_result(response), single_line=True)
