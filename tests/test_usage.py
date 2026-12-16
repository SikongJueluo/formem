"""Tests for the Observer usage ledger and its aggregation."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from formem.usage import (
    InvalidUsageRecord,
    Price,
    UsageLedger,
    UsageRecord,
    parse_prices,
    summarize,
)

START = datetime(2026, 12, 16, 3, 0, tzinfo=UTC)


def record(**overrides: object) -> UsageRecord:
    """Build one successful attempt with known usage."""
    fields: dict[str, object] = {
        "call_id": "call-1",
        "task": "incremental",
        "task_id": None,
        "batch": "repo:/work|session-1|3-4",
        "project": "repo:/work",
        "session_id": "session-1",
        "model": "deepseek-v4-pro",
        "provider": "deepseek",
        "started_at": START,
        "finished_at": START + timedelta(seconds=2),
        "latency_ms": 2000,
        "outcome": "success",
        "error": None,
        "attempt": 0,
        "retry_of": None,
        "input_tokens": 1000,
        "output_tokens": 200,
        "cache_input_tokens": 0,
        "cache_creation_input_tokens": 0,
        "usage_complete": True,
    }
    fields.update(overrides)
    return UsageRecord(**fields)  # type: ignore[arg-type]


def test_record_round_trips_through_the_ledger(tmp_path) -> None:
    ledger = UsageLedger.from_workspace(tmp_path, "metadata")
    original = record()

    ledger.append(original)

    assert ledger.read() == (original,)
    assert (tmp_path / "metadata" / "formem" / "usage.jsonl").is_file()


def test_a_broken_line_does_not_hide_the_other_attempts(tmp_path) -> None:
    ledger = UsageLedger.from_workspace(tmp_path, "metadata")
    ledger.append(record(call_id="call-1"))
    path = tmp_path / "metadata" / "formem" / "usage.jsonl"
    with path.open("a", encoding="utf-8") as stream:
        stream.write("{not json\n")
        stream.write('{"call_id": "call-2"}\n')
    ledger.append(record(call_id="call-3", attempt=1, retry_of="call-1"))

    assert [item.call_id for item in ledger.read()] == ["call-1", "call-3"]


def test_record_rejects_an_unknown_timestamp_shape() -> None:
    line = record().to_record()
    line["started_at"] = "yesterday"

    with pytest.raises(InvalidUsageRecord):
        UsageRecord.from_record(line)


def test_summary_counts_successes_retries_and_filters() -> None:
    records = (
        record(),
        record(call_id="call-2", outcome="error", input_tokens=None, output_tokens=None, usage_complete=False),
        record(call_id="call-3", attempt=1, retry_of="call-1"),
        record(call_id="call-4", project="repo:/other"),
    )

    summary = summarize(records, project="repo:/work")

    assert summary.calls == 3
    assert summary.successes == 2
    assert summary.failures == 1
    assert summary.retries == 1
    assert summary.input_tokens == 2000
    assert summary.output_tokens == 400
    assert summary.calls_with_usage == 2
    assert summary.calls_without_usage == 1
    assert summary.usage_complete is False


def test_summary_is_complete_only_when_every_attempt_reports_usage() -> None:
    summary = summarize((record(), record(call_id="call-2")))

    assert summary.usage_complete is True
    assert summarize(()).usage_complete is False


def test_missing_price_reports_tokens_without_a_zero_cost() -> None:
    summary = summarize((record(),), prices={})

    assert summary.cost is None
    assert summary.unpriced_models == ("deepseek-v4-pro",)
    assert summary.response()["cost"] is None
    assert summary.response()["tokens"]["input"] == 1000


def test_published_price_produces_a_verifiable_estimate() -> None:
    prices = {"deepseek-v4-pro": Price(currency="USD", input_per_million=2.0, output_per_million=8.0)}

    summary = summarize((record(),), prices=prices)

    assert summary.cost is not None
    estimate = summary.cost[0]
    assert estimate.currency == "USD"
    assert estimate.input == pytest.approx(0.002)
    assert estimate.output == pytest.approx(0.0016)
    assert estimate.total == pytest.approx(0.0036)


def test_cached_input_is_billed_once_at_the_cache_price() -> None:
    prices = {
        "deepseek-v4-pro": Price(
            currency="USD",
            input_per_million=2.0,
            output_per_million=8.0,
            cache_read_per_million=0.5,
        ),
    }
    records = (record(input_tokens=1000, cache_input_tokens=400),)

    summary = summarize(records, prices=prices)

    assert summary.cost is not None
    assert summary.cost[0].input == pytest.approx((600 * 2.0) / 1_000_000)
    assert summary.cost[0].cache_read == pytest.approx((400 * 0.5) / 1_000_000)
    assert summary.cost[0].total == pytest.approx((600 * 2.0 + 400 * 0.5 + 200 * 8.0) / 1_000_000)


def test_cache_tokens_without_a_cache_price_keep_the_cost_unknown() -> None:
    prices = {"deepseek-v4-pro": Price(currency="USD", input_per_million=2.0, output_per_million=8.0)}

    summary = summarize((record(cache_input_tokens=400),), prices=prices)

    assert summary.cost is None
    assert summary.unpriced_models == ("deepseek-v4-pro",)


def test_one_unpriced_model_keeps_the_whole_cost_unknown() -> None:
    prices = {"deepseek-v4-pro": Price(currency="USD", input_per_million=2.0, output_per_million=8.0)}
    records = (record(), record(call_id="call-2", model="unpriced-model"))

    summary = summarize(records, prices=prices)

    assert summary.cost is None
    assert summary.unpriced_models == ("unpriced-model",)


def test_prices_are_read_from_configuration_and_bad_entries_are_skipped() -> None:
    prices = parse_prices(
        {
            "deepseek-v4-pro": {
                "currency": "USD",
                "input_per_million": 2.0,
                "output_per_million": 8.0,
                "cache_read_per_million": 0.5,
            },
            "broken": {"currency": "USD", "input_per_million": "cheap"},
        },
    )

    assert set(prices) == {"deepseek-v4-pro"}
    assert prices["deepseek-v4-pro"].cache_read_per_million == 0.5
    assert parse_prices(None) == {}
