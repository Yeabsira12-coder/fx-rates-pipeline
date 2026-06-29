from datetime import date, datetime, timezone

import pytest

from leadtech.transform import SOURCE_NAME, transform_response


FIXED_NOW = datetime(2025, 6, 1, 12, 0, tzinfo=timezone.utc)


def _payload(rates, ts=None, base="USD"):
    return {
        "base": base,
        "timestamp": ts if ts is not None else int(FIXED_NOW.timestamp()),
        "rates": rates,
    }


def test_basic_pivot():
    rows = transform_response(
        _payload({"EUR": 0.92, "JPY": 156.0}),
        requested_date=date(2025, 6, 1),
        ingested_at=FIXED_NOW,
    )
    assert {r["quote_currency"] for r in rows} == {"EUR", "JPY"}
    assert all(r["base_currency"] == "USD" for r in rows)
    assert all(r["source"] == SOURCE_NAME for r in rows)
    assert all(r["ingested_at"] == FIXED_NOW for r in rows)
    assert all(r["rate_date"] == date(2025, 6, 1) for r in rows)


def test_api_returns_different_date_uses_api_value():
    # Saturday requested; API returns Friday's timestamp.
    friday_ts = int(datetime(2025, 5, 30, 12, 0, tzinfo=timezone.utc).timestamp())
    rows = transform_response(
        _payload({"EUR": 0.92}, ts=friday_ts),
        requested_date=date(2025, 5, 31),
        ingested_at=FIXED_NOW,
    )
    assert rows[0]["rate_date"] == date(2025, 5, 30)


def test_skips_non_numeric_rates():
    rows = transform_response(
        _payload({"EUR": 0.92, "BAD": "not-a-number"}),
        requested_date=date(2025, 6, 1),
        ingested_at=FIXED_NOW,
    )
    assert {r["quote_currency"] for r in rows} == {"EUR"}


@pytest.mark.parametrize(
    "payload",
    [
        {"base": "USD", "rates": {}, "timestamp": 1},
        {"rates": {"EUR": 1}, "timestamp": 1},
        {"base": "USD", "timestamp": 1},
    ],
)
def test_rejects_malformed_payloads(payload):
    with pytest.raises(ValueError):
        transform_response(payload, requested_date=date(2025, 6, 1))
