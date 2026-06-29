"""Airflow operator: load OXR historical rates into a Databricks Delta table.

The Databricks sink is mocked with a local Delta table (delta-rs). See README.
"""
from __future__ import annotations

import logging
import time
from datetime import date, datetime, timedelta, timezone
from typing import Any, Sequence

from airflow.exceptions import AirflowSkipException
from airflow.hooks.base import BaseHook
from airflow.models import BaseOperator

from leadtech.hooks.open_exchange_rates import (
    OpenExchangeRatesHook,
    QuotaExceededError,
)
from leadtech.sinks.base import FXRatesSink
from leadtech.sinks.local_delta import LocalDeltaSink
from leadtech.transform import transform_response

log = logging.getLogger(__name__)

# Free tier ceiling is 1,000 requests/month; cap a single run well below that.
DEFAULT_MAX_REQUESTS_PER_RUN = 100


def _parse_date(value: Any) -> date:
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        # Accept "YYYY-MM-DD" or full ISO timestamps (Airflow templating output).
        return datetime.fromisoformat(value.replace("Z", "+00:00")).date()
    raise TypeError(f"Cannot parse date from {type(value).__name__}: {value!r}")


class OpenExchangeRatesToDatabricks(BaseOperator):
    """Fetch historical OXR rates for ``[rate_start_date, rate_end_date]`` and write
    them to a Delta sink.

    Args:
        rate_start_date: Inclusive start (``YYYY-MM-DD`` string, ``date``, or
            Airflow template like ``{{ ds }}``).
        rate_end_date: Inclusive end. If equal to ``rate_start_date`` we make a single
            request — that's the common daily path.
        target_table: Fully-qualified destination, e.g.
            ``catalog.schema.fx_rates``. Used in logging and (when wired to
            Databricks) as the SQL identifier.
        open_exchange_rates_conn_id: Airflow HTTP connection holding the
            OXR ``app_id`` in extras.
        databricks_conn_id: Airflow connection for the sink. With the mocked
            sink we read ``extra.local_path`` for the on-disk Delta location.
        throttle_seconds: Sleep between requests to be respectful of the API.
        max_requests_per_run: Hard cap; if the date range would exceed it the
            task fails fast (preferable to silently truncating).
    """

    template_fields: Sequence[str] = ("rate_start_date", "rate_end_date", "target_table")
    ui_color = "#2A6FDB"

    def __init__(
        self,
        *,
        rate_start_date: str,
        rate_end_date: str,
        target_table: str,
        open_exchange_rates_conn_id: str = "open_exchange_rates",
        databricks_conn_id: str = "databricks_default",
        throttle_seconds: float = 0.5,
        max_requests_per_run: int = DEFAULT_MAX_REQUESTS_PER_RUN,
        sink: FXRatesSink | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.rate_start_date = rate_start_date
        self.rate_end_date = rate_end_date
        self.target_table = target_table
        self.open_exchange_rates_conn_id = open_exchange_rates_conn_id
        self.databricks_conn_id = databricks_conn_id
        self.throttle_seconds = throttle_seconds
        self.max_requests_per_run = max_requests_per_run
        self._sink_override = sink

    # ------------------------------------------------------------------ sink
    def _build_sink(self) -> FXRatesSink:
        if self._sink_override is not None:
            return self._sink_override
        conn = BaseHook.get_connection(self.databricks_conn_id)
        extras = conn.extra_dejson or {}
        local_path = extras.get("local_path")
        if not local_path:
            raise ValueError(
                f"Connection {self.databricks_conn_id!r} must define "
                "extras.local_path for the mocked Databricks sink "
                "(or pass sink= explicitly)."
            )
        log.info("Sink: LocalDeltaSink(path=%s) target_table=%s",
                 local_path, self.target_table)
        return LocalDeltaSink(local_path)

    # ----------------------------------------------------------------- execute
    def execute(self, context: dict[str, Any]) -> dict[str, Any]:
        start = _parse_date(self.rate_start_date)
        end = _parse_date(self.rate_end_date)
        if end < start:
            raise ValueError(f"rate_end_date {end} is before rate_start_date {start}")

        # Reject dates the API cannot serve.
        today_utc = datetime.now(tz=timezone.utc).date()
        if end > today_utc:
            log.warning("Clamping rate_end_date %s to today UTC %s", end, today_utc)
            end = today_utc
        oxr_earliest = date(1999, 1, 1)
        if start < oxr_earliest:
            log.warning("Clamping rate_start_date %s to OXR earliest %s", start, oxr_earliest)
            start = oxr_earliest
        if start > end:
            raise AirflowSkipException(
                f"No valid dates in range after clamping; start={start} end={end}"
            )

        # Build the date list and quota-check up front.
        dates = [start + timedelta(days=i) for i in range((end - start).days + 1)]
        if len(dates) > self.max_requests_per_run:
            raise ValueError(
                f"Range of {len(dates)} days exceeds max_requests_per_run="
                f"{self.max_requests_per_run}. Split the backfill into smaller "
                "DAG runs, or raise the cap deliberately."
            )

        hook = OpenExchangeRatesHook(http_conn_id=self.open_exchange_rates_conn_id)
        sink = self._build_sink()

        all_rows = []
        succeeded: list[date] = []
        failed: list[tuple[date, str]] = []
        requests_made = 0

        for i, d in enumerate(dates):
            try:
                payload = hook.get_historical(d)
                requests_made += 1
            except QuotaExceededError as exc:
                log.error("OXR quota exhausted after %d requests: %s", requests_made, exc)
                # Persist what we have so partial progress is durable.
                break
            except Exception as exc:  # noqa: BLE001 - we log & continue per-day
                log.exception("Failed to fetch %s: %s", d, exc)
                failed.append((d, repr(exc)))
                continue

            rows = transform_response(payload, requested_date=d)
            all_rows.extend(rows)
            succeeded.append(d)

            if self.throttle_seconds and i < len(dates) - 1:
                time.sleep(self.throttle_seconds)

        written = sink.write(all_rows) if all_rows else 0
        summary = {
            "target_table": self.target_table,
            "requests_made": requests_made,
            "dates_requested": [d.isoformat() for d in dates],
            "dates_succeeded": [d.isoformat() for d in succeeded],
            "dates_failed": [(d.isoformat(), e) for d, e in failed],
            "rows_written": written,
        }
        log.info("OXR load summary: %s", summary)

        if failed and not succeeded:
            # Total failure — let the task fail so Airflow retries it.
            raise RuntimeError(f"All {len(failed)} dates failed: {failed[:3]}")
        if failed:
            # Partial failure: rows succeeded, but some dates need a re-run.
            # Raise so the task is marked failed; idempotent sink means a
            # retry safely re-writes the successful days too.
            raise RuntimeError(
                f"{len(failed)} of {len(dates)} dates failed; retry will redo "
                f"the successful ones idempotently. First failure: {failed[0]}"
            )
        return summary
