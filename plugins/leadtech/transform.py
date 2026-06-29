"""Transform Open Exchange Rates API responses into tabular rows.

Kept pure (no I/O) so it can be unit-tested without Airflow or the network.
"""
from __future__ import annotations

import logging
from datetime import date, datetime, timezone
from typing import Any, TypedDict

log = logging.getLogger(__name__)

SOURCE_NAME = "openexchangerates"


class RateRow(TypedDict):
    rate_date: date
    base_currency: str
    quote_currency: str
    rate: float
    source: str
    ingested_at: datetime


def transform_response(
    payload: dict[str, Any],
    *,
    requested_date: date,
    ingested_at: datetime | None = None,
) -> list[RateRow]:
    """Flatten an OXR `/historical/{date}` payload into long-format rows.

    OXR returns one timestamp + a dict of {currency_code: rate} keyed off the
    `base` currency (always USD on the free tier). We pivot that into one row
    per quote currency.

    The API can return a timestamp whose UTC date differs from `requested_date`
    (e.g. weekend rollovers). We trust the API's `timestamp` and log a warning
    on mismatch — the caller's idempotency is keyed off the actual `rate_date`.
    """
    if not isinstance(payload, dict):
        raise ValueError(f"OXR payload must be a dict, got {type(payload).__name__}")

    base = payload.get("base")
    rates = payload.get("rates")
    ts = payload.get("timestamp")
    if not isinstance(base, str) or not base:
        raise ValueError("OXR payload missing 'base'")
    if not isinstance(rates, dict) or not rates:
        raise ValueError("OXR payload missing/empty 'rates'")
    if not isinstance(ts, (int, float)):
        # Fall back to the requested date if the API ever omits the timestamp.
        log.warning("OXR payload missing 'timestamp'; falling back to requested_date")
        actual_date = requested_date
    else:
        actual_date = datetime.fromtimestamp(int(ts), tz=timezone.utc).date()
        if actual_date != requested_date:
            log.warning(
                "OXR returned rate_date=%s for requested=%s (weekend/holiday rollover)",
                actual_date,
                requested_date,
            )

    now = ingested_at or datetime.now(tz=timezone.utc)
    rows: list[RateRow] = []
    for quote, rate in rates.items():
        if not isinstance(quote, str) or not quote:
            continue
        try:
            rate_f = float(rate)
        except (TypeError, ValueError):
            log.warning("Skipping non-numeric rate for %s: %r", quote, rate)
            continue
        rows.append(
            RateRow(
                rate_date=actual_date,
                base_currency=base.upper(),
                quote_currency=quote.upper(),
                rate=rate_f,
                source=SOURCE_NAME,
                ingested_at=now,
            )
        )
    return rows
