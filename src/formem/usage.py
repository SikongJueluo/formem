"""Observer accounting: one ledger line per model call attempt, aggregated on read.

Every attempt is recorded, including failures and retries, so the known part of
the bill can always be recomputed. A summary is only complete when each attempt
carries observed usage and the model was configured without hidden retries; a
missing price never turns into a zero cost.
"""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

USAGE_FILE = "formem/usage.jsonl"
_SUMS = ("input_tokens", "output_tokens", "cache_input_tokens", "cache_creation_input_tokens")


class InvalidUsageRecord(ValueError):
    """A stored ledger line cannot be read back as one attempt record."""


@dataclass(frozen=True)
class Price:
    """Published per-million-token prices for one model, in one currency."""

    currency: str
    input_per_million: float
    output_per_million: float
    cache_read_per_million: float | None = None
    cache_write_per_million: float | None = None


@dataclass(frozen=True)
class CostEstimate:
    """Money estimate for the calls that have both usage and a published price."""

    currency: str
    input: float
    output: float
    cache_read: float
    cache_write: float
    total: float


@dataclass(frozen=True)
class UsageRecord:
    """One model call attempt, exactly as accounted."""

    call_id: str
    task: str
    task_id: str | None
    batch: str
    project: str | None
    session_id: str
    model: str
    provider: str
    started_at: datetime
    finished_at: datetime
    latency_ms: int
    outcome: str
    error: str | None
    attempt: int
    retry_of: str | None
    input_tokens: int | None
    output_tokens: int | None
    cache_input_tokens: int | None
    cache_creation_input_tokens: int | None
    usage_complete: bool

    def to_record(self) -> dict[str, Any]:
        """The persisted ledger line; timestamps stay ISO 8601 with a timezone."""
        record: dict[str, Any] = {
            "call_id": self.call_id,
            "task": self.task,
            "task_id": self.task_id,
            "batch": self.batch,
            "project": self.project,
            "session_id": self.session_id,
            "model": self.model,
            "provider": self.provider,
            "started_at": self.started_at.isoformat(),
            "finished_at": self.finished_at.isoformat(),
            "latency_ms": self.latency_ms,
            "outcome": self.outcome,
            "error": self.error,
            "attempt": self.attempt,
            "retry_of": self.retry_of,
            "input_tokens": self.input_tokens,
            "output_tokens": self.output_tokens,
            "cache_input_tokens": self.cache_input_tokens,
            "cache_creation_input_tokens": self.cache_creation_input_tokens,
            "usage_complete": self.usage_complete,
        }
        return record

    @classmethod
    def from_record(cls, record: Mapping[str, Any]) -> UsageRecord:
        """Rebuild one attempt, rejecting a line this module cannot account."""
        try:
            return cls(
                call_id=_text(record, "call_id"),
                task=_text(record, "task"),
                task_id=_optional_text(record, "task_id"),
                batch=_text(record, "batch"),
                project=_optional_text(record, "project"),
                session_id=_text(record, "session_id"),
                model=_text(record, "model"),
                provider=_text(record, "provider"),
                started_at=_time(record, "started_at"),
                finished_at=_time(record, "finished_at"),
                latency_ms=_count(record, "latency_ms"),
                outcome=_text(record, "outcome"),
                error=_optional_text(record, "error"),
                attempt=_count(record, "attempt"),
                retry_of=_optional_text(record, "retry_of"),
                input_tokens=_optional_count(record, "input_tokens"),
                output_tokens=_optional_count(record, "output_tokens"),
                cache_input_tokens=_optional_count(record, "cache_input_tokens"),
                cache_creation_input_tokens=_optional_count(record, "cache_creation_input_tokens"),
                usage_complete=_flag(record, "usage_complete"),
            )
        except (KeyError, TypeError, ValueError) as error:
            raise InvalidUsageRecord(str(error)) from error


@dataclass(frozen=True)
class UsageSummary:
    """Aggregated consumption over the selected attempts."""

    calls: int
    successes: int
    failures: int
    retries: int
    input_tokens: int
    output_tokens: int
    cache_input_tokens: int
    cache_creation_input_tokens: int
    calls_with_usage: int
    calls_without_usage: int
    usage_complete: bool
    cost: tuple[CostEstimate, ...] | None
    unpriced_models: tuple[str, ...]

    def response(self) -> dict[str, Any]:
        """The query answer for one accounting request."""
        return {
            "calls": self.calls,
            "successes": self.successes,
            "failures": self.failures,
            "retries": self.retries,
            "tokens": {
                "input": self.input_tokens,
                "output": self.output_tokens,
                "cache_input": self.cache_input_tokens,
                "cache_creation_input": self.cache_creation_input_tokens,
                "calls_with_usage": self.calls_with_usage,
                "calls_without_usage": self.calls_without_usage,
            },
            "usage_complete": self.usage_complete,
            "cost": None
            if self.cost is None
            else [
                {
                    "currency": estimate.currency,
                    "input": estimate.input,
                    "output": estimate.output,
                    "cache_read": estimate.cache_read,
                    "cache_write": estimate.cache_write,
                    "total": estimate.total,
                }
                for estimate in self.cost
            ],
            "unpriced_models": list(self.unpriced_models),
        }


class UsageLedger:
    """Append-only JSONL ledger under ``<workspace>/<metadata_dir>``."""

    def __init__(self, path: Path) -> None:
        self.path = Path(path)

    @classmethod
    def from_workspace(cls, workspace: str | Path, metadata_dir: str) -> UsageLedger:
        """Point at one workspace's ledger file."""
        return cls(Path(workspace) / metadata_dir / USAGE_FILE)

    def append(self, record: UsageRecord) -> None:
        """Append one attempt. A failed append is a real error, not a dropped call."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        line = json.dumps(record.to_record(), ensure_ascii=False) + "\n"
        descriptor = os.open(self.path, os.O_APPEND | os.O_CREAT | os.O_WRONLY, 0o644)
        try:
            os.write(descriptor, line.encode("utf-8"))
            os.fsync(descriptor)
        finally:
            os.close(descriptor)

    def read(self) -> tuple[UsageRecord, ...]:
        """Read every readable attempt; one unreadable line does not hide the rest."""
        if not self.path.is_file():
            return ()
        records: list[UsageRecord] = []
        for line in self.path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            try:
                parsed = json.loads(line)
            except json.JSONDecodeError:
                continue
            if not isinstance(parsed, Mapping):
                continue
            try:
                records.append(UsageRecord.from_record(parsed))
            except InvalidUsageRecord:
                continue
        return tuple(records)


def summarize(
    records: tuple[UsageRecord, ...],
    *,
    project: str | None = None,
    task: str | None = None,
    model: str | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
    prices: Mapping[str, Price] | None = None,
) -> UsageSummary:
    """Aggregate the selected attempts, keeping unknown usage and unknown cost unknown."""
    selected = [
        record
        for record in records
        if (project is None or record.project == project)
        and (task is None or record.task == task)
        and (model is None or record.model == model)
        and (since is None or record.started_at >= since)
        and (until is None or record.started_at <= until)
    ]
    usage_known = [record for record in selected if record.input_tokens is not None and record.output_tokens is not None]
    priced = prices or {}
    unpriced = tuple(sorted({record.model for record in usage_known if not _priceable(record, priced)}))
    totals = {name: sum(_token(record, name) for record in usage_known) for name in _SUMS}
    return UsageSummary(
        calls=len(selected),
        successes=sum(1 for record in selected if record.outcome == "success"),
        failures=sum(1 for record in selected if record.outcome != "success"),
        retries=sum(1 for record in selected if record.retry_of is not None),
        input_tokens=totals["input_tokens"],
        output_tokens=totals["output_tokens"],
        cache_input_tokens=totals["cache_input_tokens"],
        cache_creation_input_tokens=totals["cache_creation_input_tokens"],
        calls_with_usage=len(usage_known),
        calls_without_usage=len(selected) - len(usage_known),
        usage_complete=bool(selected) and all(record.usage_complete for record in selected),
        cost=_estimate(usage_known, priced) if usage_known and not unpriced else None,
        unpriced_models=unpriced,
    )


def parse_prices(raw: Any) -> dict[str, Price]:
    """Read the optional ``pricing`` configuration; an absent table prices nothing."""
    if not isinstance(raw, Mapping):
        return {}
    prices: dict[str, Price] = {}
    for model, entry in raw.items():
        if not isinstance(model, str) or not isinstance(entry, Mapping):
            continue
        currency = entry.get("currency")
        input_price = entry.get("input_per_million")
        output_price = entry.get("output_per_million")
        if not isinstance(currency, str) or not currency:
            continue
        if isinstance(input_price, bool) or not isinstance(input_price, (int, float)):
            continue
        if isinstance(output_price, bool) or not isinstance(output_price, (int, float)):
            continue
        cache_read = entry.get("cache_read_per_million")
        cache_write = entry.get("cache_write_per_million")
        prices[model] = Price(
            currency=currency,
            input_per_million=float(input_price),
            output_per_million=float(output_price),
            cache_read_per_million=float(cache_read) if isinstance(cache_read, (int, float)) else None,
            cache_write_per_million=float(cache_write) if isinstance(cache_write, (int, float)) else None,
        )
    return prices


def _estimate(records: list[UsageRecord], prices: Mapping[str, Price]) -> tuple[CostEstimate, ...]:
    """Compute one estimate per currency, refusing to invent a price for any call."""
    totals: dict[str, dict[str, float]] = {}
    for record in records:
        price = prices.get(record.model)
        if price is None:
            continue
        bucket = totals.setdefault(
            price.currency,
            {"input": 0.0, "output": 0.0, "cache_read": 0.0, "cache_write": 0.0},
        )
        # A provider's prompt tokens already include the cached part, so the
        # cached share is billed once, at its own (usually lower) price.
        billed_input = max(_token(record, "input_tokens") - _token(record, "cache_input_tokens"), 0)
        bucket["input"] += billed_input * price.input_per_million / 1_000_000
        bucket["output"] += _token(record, "output_tokens") * price.output_per_million / 1_000_000
        if price.cache_read_per_million is not None:
            bucket["cache_read"] += _token(record, "cache_input_tokens") * price.cache_read_per_million / 1_000_000
        if price.cache_write_per_million is not None:
            bucket["cache_write"] += _token(record, "cache_creation_input_tokens") * price.cache_write_per_million / 1_000_000
    return tuple(
        CostEstimate(
            currency=currency,
            input=round(bucket["input"], 6),
            output=round(bucket["output"], 6),
            cache_read=round(bucket["cache_read"], 6),
            cache_write=round(bucket["cache_write"], 6),
            total=round(sum(bucket.values()), 6),
        )
        for currency, bucket in sorted(totals.items())
    )


def _priceable(record: UsageRecord, prices: Mapping[str, Price]) -> bool:
    """A call is priceable only when every counted token kind has a published price."""
    price = prices.get(record.model)
    if price is None:
        return False
    if _token(record, "cache_input_tokens") > 0 and price.cache_read_per_million is None:
        return False
    return not (_token(record, "cache_creation_input_tokens") > 0 and price.cache_write_per_million is None)


def _token(record: UsageRecord, name: str) -> int:
    value = getattr(record, name)
    return 0 if value is None else int(value)


def _text(record: Mapping[str, Any], key: str) -> str:
    value = record.get(key)
    if not isinstance(value, str) or not value:
        raise TypeError(f"'{key}' must be a non-empty string")
    return value


def _optional_text(record: Mapping[str, Any], key: str) -> str | None:
    value = record.get(key)
    if value is None:
        return None
    if not isinstance(value, str):
        raise TypeError(f"'{key}' must be a string or null")
    return value


def _time(record: Mapping[str, Any], key: str) -> datetime:
    value = record.get(key)
    if not isinstance(value, str):
        raise TypeError(f"'{key}' must be an ISO timestamp")
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        raise ValueError(f"'{key}' must include a timezone")
    return parsed


def _count(record: Mapping[str, Any], key: str) -> int:
    value = record.get(key)
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"'{key}' must be a non-negative integer")
    return value


def _optional_count(record: Mapping[str, Any], key: str) -> int | None:
    value = record.get(key)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"'{key}' must be a non-negative integer or null")
    return value


def _flag(record: Mapping[str, Any], key: str) -> bool:
    value = record.get(key)
    if not isinstance(value, bool):
        raise TypeError(f"'{key}' must be a boolean")
    return value


def now() -> datetime:
    """One UTC clock reading used by every attempt record."""
    return datetime.now(UTC)
