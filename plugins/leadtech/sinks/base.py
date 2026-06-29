"""Sink interface for FX rate rows.

Decouples the operator from the storage backend so we can swap the local
delta-rs sink for a Databricks SQL sink without touching the operator.
"""
from __future__ import annotations

from typing import Iterable, Protocol

from leadtech.transform import RateRow


class FXRatesSink(Protocol):
    """A write-only sink for FX rate rows, partitioned by ``rate_date``."""

    def write(self, rows: Iterable[RateRow]) -> int:
        """Write rows idempotently.

        Implementations MUST overwrite all existing rows for any
        ``rate_date`` present in ``rows`` (per-partition overwrite semantics)
        so that re-runs do not produce duplicates.

        Returns the number of rows written.
        """
        ...
