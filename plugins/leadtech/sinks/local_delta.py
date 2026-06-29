"""Local Delta sink (mocks the Databricks Delta table).

Writes a partitioned Delta table on the local filesystem using delta-rs. We
overwrite by partition (``rate_date``) so re-runs are idempotent without
needing Spark's MERGE.
"""
from __future__ import annotations

import logging
from collections import defaultdict
from pathlib import Path
from typing import Iterable

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

# delta-rs moved `TableNotFoundError` between 0.x and 1.x. Try both, fall back
# to broad Exception only as a last resort.
try:
    from deltalake.exceptions import TableNotFoundError  # type: ignore[attr-defined]
except ImportError:  # delta-rs 1.x
    try:
        from deltalake import TableNotFoundError  # type: ignore[attr-defined]
    except ImportError:
        TableNotFoundError = Exception  # type: ignore[misc,assignment]

from leadtech.transform import RateRow

log = logging.getLogger(__name__)

# pyarrow schema enforced on every write — fail fast on drift.
ARROW_SCHEMA = pa.schema(
    [
        pa.field("rate_date", pa.date32(), nullable=False),
        pa.field("base_currency", pa.string(), nullable=False),
        pa.field("quote_currency", pa.string(), nullable=False),
        pa.field("rate", pa.float64(), nullable=False),
        pa.field("source", pa.string(), nullable=False),
        pa.field("ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)


class LocalDeltaSink:
    """Writes FX rates to a local Delta table at ``table_path``."""

    def __init__(self, table_path: str | Path) -> None:
        self.table_path = str(Path(table_path).expanduser())

    def _to_arrow(self, rows: list[RateRow]) -> pa.Table:
        cols = {name: [] for name in ARROW_SCHEMA.names}
        for r in rows:
            cols["rate_date"].append(r["rate_date"])
            cols["base_currency"].append(r["base_currency"])
            cols["quote_currency"].append(r["quote_currency"])
            cols["rate"].append(float(r["rate"]))
            cols["source"].append(r["source"])
            cols["ingested_at"].append(r["ingested_at"])
        return pa.table(cols, schema=ARROW_SCHEMA)

    def _table_exists(self) -> bool:
        # `DeltaTable.is_deltatable` is the version-agnostic way to check.
        is_deltatable = getattr(DeltaTable, "is_deltatable", None)
        if callable(is_deltatable):
            return bool(is_deltatable(self.table_path))
        try:
            DeltaTable(self.table_path)
            return True
        except TableNotFoundError:
            return False

    def write(self, rows: Iterable[RateRow]) -> int:
        # Group rows by partition so we can overwrite each partition atomically.
        by_date: dict[str, list[RateRow]] = defaultdict(list)
        for r in rows:
            by_date[r["rate_date"].isoformat()].append(r)
        if not by_date:
            log.info("LocalDeltaSink: no rows to write")
            return 0

        total = 0
        exists = self._table_exists()
        for d, day_rows in sorted(by_date.items()):
            arrow_tbl = self._to_arrow(day_rows)
            if not exists:
                # First write — create the table partitioned by rate_date.
                write_deltalake(
                    self.table_path,
                    arrow_tbl,
                    mode="overwrite",
                    partition_by=["rate_date"],
                    schema_mode="overwrite",
                )
                exists = True
            else:
                # Per-partition overwrite: replace just this rate_date.
                write_deltalake(
                    self.table_path,
                    arrow_tbl,
                    mode="overwrite",
                    partition_by=["rate_date"],
                    predicate=f"rate_date = '{d}'",
                    schema_mode="merge",
                )
            log.info(
                "LocalDeltaSink wrote %d rows for rate_date=%s",
                len(day_rows),
                d,
            )
            total += len(day_rows)
        return total
