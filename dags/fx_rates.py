"""Daily FX rates ingest from Open Exchange Rates -> Delta (mocked Databricks).

One parameterized DAG covers both modes:

* **Daily incremental** — scheduled run; the operator loads exactly one date
  (``data_interval_start``).
* **Backfill** — ``airflow dags backfill -s <start> -e <end> fx_rates_daily``
  uses Airflow's native catchup machinery; each historical date becomes its
  own DAG run, isolating failures to that specific date.

We chose the catchup approach over dynamic task mapping inside a single run
because:
  1. Per-day DAG runs surface in the UI individually (easier debugging).
  2. Airflow's scheduler already implements concurrency, retries, and
     pool-based throttling between runs.
  3. The operator stays simple — one date per task — which keeps idempotency
     trivial to reason about (one partition overwritten per execute()).
"""
from __future__ import annotations

import pendulum
from airflow.models.dag import DAG

from leadtech.operators.open_exchange_rates_to_databricks import (
    OpenExchangeRatesToDatabricks,
)

with DAG(
    dag_id="fx_rates_daily",
    description="Daily ingest of FX rates from Open Exchange Rates into Delta.",
    schedule="0 6 * * *",  # 06:00 UTC — well after OXR's daily refresh
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,  # flip to True (or use `airflow dags backfill`) for backfills
    max_active_runs=1,
    default_args={
        "owner": "data-eng",
        "retries": 3,
        "retry_exponential_backoff": True,
        "retry_delay": pendulum.duration(minutes=2),
        "max_retry_delay": pendulum.duration(minutes=30),
    },
    tags=["fx", "openexchangerates"],
) as dag:
    OpenExchangeRatesToDatabricks(
        task_id="load_fx_rates",
        # data_interval_start is the start of the period being loaded; for a
        # daily schedule it equals "yesterday" at run time, which is exactly
        # what we want (OXR rates for that UTC date are final by 06:00).
        rate_start_date="{{ data_interval_start | ds }}",
        rate_end_date="{{ data_interval_start | ds }}",
        target_table="hive_metastore.fx.fx_rates",
        open_exchange_rates_conn_id="open_exchange_rates",
        databricks_conn_id="databricks_default",
        throttle_seconds=0.5,
    )
