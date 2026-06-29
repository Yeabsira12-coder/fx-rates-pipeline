"""Sink idempotency: writing the same date twice must not produce duplicates."""
from datetime import date, datetime, timezone

import pytest

deltalake = pytest.importorskip("deltalake")

from leadtech.sinks.local_delta import LocalDeltaSink
from leadtech.transform import RateRow


def _row(d, quote, rate):
    return RateRow(
        rate_date=d,
        base_currency="USD",
        quote_currency=quote,
        rate=rate,
        source="openexchangerates",
        ingested_at=datetime(2025, 6, 1, 12, 0, tzinfo=timezone.utc),
    )


def _read_all(path):
    # Read through the Delta log so partition columns are reconstructed.
    return deltalake.DeltaTable(str(path)).to_pyarrow_table().to_pylist()


def test_rewriting_same_date_does_not_duplicate(tmp_path):
    path = tmp_path / "fx_rates"
    sink = LocalDeltaSink(path)

    d = date(2025, 6, 1)
    rows_v1 = [_row(d, "EUR", 0.92), _row(d, "JPY", 156.0)]
    assert sink.write(rows_v1) == 2

    # Rewrite with a corrected rate; should overwrite, not append.
    rows_v2 = [_row(d, "EUR", 0.93), _row(d, "JPY", 157.0)]
    assert sink.write(rows_v2) == 2

    all_rows = _read_all(path)
    assert len(all_rows) == 2, f"Expected 2 rows after overwrite, got {len(all_rows)}"
    rates_by_quote = {r["quote_currency"]: r["rate"] for r in all_rows}
    assert rates_by_quote == {"EUR": 0.93, "JPY": 157.0}


def test_writing_new_date_preserves_old(tmp_path):
    path = tmp_path / "fx_rates"
    sink = LocalDeltaSink(path)

    sink.write([_row(date(2025, 6, 1), "EUR", 0.92)])
    sink.write([_row(date(2025, 6, 2), "EUR", 0.93)])

    all_rows = _read_all(path)
    assert len(all_rows) == 2
    by_date = {r["rate_date"]: r["rate"] for r in all_rows}
    assert by_date == {date(2025, 6, 1): 0.92, date(2025, 6, 2): 0.93}
