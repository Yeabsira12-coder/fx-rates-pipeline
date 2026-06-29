# FX Rates Pipeline — Open Exchange Rates → Delta

A small Airflow 3 pipeline that loads daily foreign-exchange rates from
[Open Exchange Rates](https://openexchangerates.org/) into a Delta table.
The Databricks sink is **mocked with a local Delta table** (delta-rs) — see
[Trade-offs](#trade-offs).

> Submitted for the Leadtech Junior Data Engineer take-home.
>
> See [`DEVLOG.md`](./DEVLOG.md) for the honest debugging log — the
> eleven things that broke along the way and how I fixed each one.

## Architecture

```
                    ┌────────────────────────┐
                    │  Airflow 3 (Local Exec) │
                    │  ─ scheduler           │
                    │  ─ api-server (UI)     │
                    │  ─ dag-processor       │
                    │  ─ triggerer           │
                    └───────────┬────────────┘
                                │
                                ▼
              ┌───────────────────────────────────┐
              │  OpenExchangeRatesToDatabricks    │
              │           operator                │
              │                                   │
              │  ┌──────────┐  ┌────────────┐    │
              │  │   Hook   │─▶│ transform()│─┐  │
              │  │ (HTTP +  │  └────────────┘ │  │
              │  │ retries) │                 ▼  │
              │  └──────────┘            ┌───────┴──┐
              │       │                  │   Sink   │
              │       ▼                  │ (Delta)  │
              │   OXR API                └─────┬────┘
              └─────────────────────────────┬──┘
                                            ▼
                              ./data/delta/fx_rates/
                              (partitioned by rate_date)
```

Separation of concerns is enforced by three modules — `hook` does HTTP only,
`transform` is pure, `sink` is write-only — so swapping the sink for the
real Databricks SQL connector is a small, contained change.

## Layout

```
fx-rates-pipeline/
├── dags/fx_rates.py
├── plugins/leadtech/
│   ├── hooks/open_exchange_rates.py
│   ├── operators/open_exchange_rates_to_databricks.py
│   ├── sinks/{base.py, local_delta.py}
│   └── transform.py
├── tests/                      # unit tests (hook, transform, sink idempotency)
├── Dockerfile
├── docker-compose.yaml
├── pyproject.toml
└── .env.example
```

## Setup

Target stack: **Airflow 3.0.2 on Python 3.12**, Postgres metastore,
LocalExecutor — all via Docker.

```bash
git clone <this-repo> && cd fx-rates-pipeline
cp .env.example .env
# Edit .env and set OXR_APP_ID to the app_id from openexchangerates.org

docker compose up --build
```

Open <http://localhost:8080>. The container runs Airflow's simple auth
manager in `all_admins` mode — type any username and any password and
you're in as admin. (Local dev only; in production you'd configure a real
auth manager.)

### Airflow Connections

Connections are auto-loaded from `.env` via Airflow's
`AIRFLOW_CONN_<UPPER_NAME>` convention — see the `airflow-common`
environment block in `docker-compose.yaml`. To change the OXR `app_id` or
the local Delta path, edit `.env` and `docker compose down && up -d`.

If you'd rather manage them by hand:

```bash
docker compose exec airflow-scheduler \
  airflow connections add open_exchange_rates \
    --conn-type http \
    --conn-host https://openexchangerates.org \
    --conn-extra "{\"app_id\": \"$OXR_APP_ID\"}"
```

> Real Databricks usage: drop `local_path`, set `host`/`token`/`http_path`
> on the connection, and replace `LocalDeltaSink` with a Databricks SQL sink
> that runs the equivalent `MERGE INTO ... USING ... ON rate_date = ?`.

### Running the DAG

* **Daily incremental** — the DAG runs at 06:00 UTC and loads exactly the
  previous UTC date. Unpause `fx_rates_daily` in the UI.
* **Backfill** — let Airflow's scheduler do it:

    ```bash
    docker compose exec airflow-scheduler \
      airflow dags backfill fx_rates_daily \
        --start-date 2025-05-01 --end-date 2025-05-07
    ```

    Each historical date becomes its own DAG run. Failures stay scoped to
    the date they affect.

### Running the tests

```bash
uv venv --python 3.12 .venv
source .venv/bin/activate
```
then run the command:
```bash
uv pip install -e '.[dev]' --constraint 'https://raw.githubusercontent.com/apache/airflow/constraints-3.0.2/constraints-3.12.txt'
pytest -q
```

## Data model

| Column           | Type                          | Notes                                |
| ---------------- | ----------------------------- | ------------------------------------ |
| `rate_date`      | `DATE`                        | Partition key. UTC date from API.    |
| `base_currency`  | `STRING`                      | Always `USD` on the free tier.       |
| `quote_currency` | `STRING`                      | `EUR`, `JPY`, `UAH`, …               |
| `rate`           | `DOUBLE`                      | See below.                           |
| `source`         | `STRING`                      | Constant `openexchangerates`.        |
| `ingested_at`    | `TIMESTAMP` (`us`, tz=`UTC`)  | When the row was written.            |

**Why `DOUBLE` over `DECIMAL(18,8)`** — OXR returns rates as JSON floats, so
the canonical representation is already double-precision. We keep the wire
type rather than introduce a precision conversion that suggests a fidelity
we don't actually have. The contract with downstream consumers stays
explicit: "this is what the API returned." If a finance team later needs
DECIMAL for reconciliation, that's a downstream cast we'd do explicitly.

**Partitioning** — by `rate_date`. The unit of work (one API call) maps
1-to-1 to one partition, which makes per-day idempotent overwrites both
natural and cheap (no compaction needed, no per-row MERGE).

**Schema enforcement** — the pyarrow schema in `local_delta.py:ARROW_SCHEMA`
is the single source of truth. Writes that don't conform fail fast. New
columns would be additive (we'd flip `schema_mode="merge"` and document the
migration).

## Idempotency

Each `execute()` writes whole partitions, never appends. With delta-rs:

```python
write_deltalake(
    path, table,
    mode="overwrite",
    partition_by=["rate_date"],
    predicate=f"rate_date = '{d}'",
)
```

Re-running the operator for the same date range overwrites those
partitions atomically — no duplicates, no manual de-dup. A partial-failure
retry re-writes the successful days too, which is safe by construction.

In real Databricks the equivalent would be `MERGE INTO ... USING ... ON
rate_date = source.rate_date WHEN MATCHED THEN UPDATE * WHEN NOT MATCHED
THEN INSERT *`, or `INSERT OVERWRITE` on the partition. The choice of
delta-rs here is purely about not requiring a workspace.

## Resilience & API etiquette

* **Retries**: `tenacity` with exponential backoff (1s → 30s, 5 attempts)
  for **5xx and 429 only**. 4xx (other than 429) raises immediately —
  these are bugs, not transient.
* **Quota guard**: free-tier limit is 1,000 req/month; the operator
  enforces a hard `max_requests_per_run` (default 100) so one runaway DAG
  run can't burn the month's budget. A 429 with "not_allowed" body is
  surfaced as `QuotaExceededError`, the operator stops, and whatever it
  already fetched is persisted.
* **Throttle**: 0.5s between requests by default.
* **Observability**: each run logs request count, succeeded/failed dates,
  rows written; the same summary is returned to XCom for downstream tasks
  to consume.

## Edge cases — how the operator handles them

| Case                                            | Behavior                                                                       |
| ----------------------------------------------- | ------------------------------------------------------------------------------ |
| Date in the future                              | Clamp `end_date` to today UTC and log a warning.                               |
| Date before 1999-01-01 (OXR's earliest)         | Clamp `start_date` to 1999-01-01 and log a warning.                            |
| Network timeout / connection reset              | tenacity retries with exp. backoff; surfaces as task failure after 5 attempts. |
| Quota exhausted mid-run                         | `QuotaExceededError` caught → operator persists what it has, then fails task.  |
| DST / timezone boundaries                       | Everything is UTC. `rate_date` derived from API's `timestamp` (a UTC epoch).   |
| API returns rates for a different date          | Trust the API's `timestamp`; log the mismatch; idempotency is keyed off it.    |
| Partial failure (some days ok, some 5xx)        | Sink persists the successes; task fails → retry re-runs all days, safely.      |

## Trade-offs

| Choice                          | Why                                                                  | Alternative                                       |
| ------------------------------- | -------------------------------------------------------------------- | ------------------------------------------------- |
| Mocked Delta via `delta-rs`     | No workspace needed; produces a real Delta log we can inspect.       | Databricks SQL via `databricks-sql-connector`.    |
| Per-day DAG runs (`catchup`)    | Failures scoped per-date; native Airflow UI + concurrency control.   | Dynamic task mapping inside a single run.        |
| One date per `execute()`        | Idempotency is trivial — one partition overwritten, atomically.      | Range per task with internal loop (we'd lose per-date isolation). |
| `DOUBLE` for `rate`             | Matches the API wire type; no implied precision.                     | `DECIMAL(18,8)` if a downstream finance pipeline demands it. |
| Tests for transform/hook/sink   | Highest-value 3: pure logic, retry policy, idempotency contract.     | DAG integration test (would need a real Airflow runtime). |

## Known limitations & next steps

* The mocked sink is **process-local**. In real multi-worker Airflow the
  Delta table would live in cloud storage (S3/ADLS/GCS) or Unity Catalog.
* No schema *evolution* yet — only enforcement. Adding a column means a
  one-time migration write with `schema_mode="merge"`.
* No data-quality assertions on the load (e.g. "USD→USD rate is 1.0",
  "expected ~170 currencies"). Great Expectations or a small dbt test
  layer would be the obvious next step.
* No metrics export. Airflow stdout logs only; a real deployment would
  push counts via StatsD/OpenTelemetry.
* No retry-after honoring on 429 — tenacity uses its own backoff. Fine for
  a free-tier quota, but a real client should read `Retry-After`.

## Submission note (for reviewer)

I built the full operator/DAG/sink stack with idempotent per-partition
writes, retry+backoff that distinguishes transient vs. permanent errors, a
quota guard, and tests for the three modules where the logic actually
lives. I **skipped** a real Databricks workspace (mocked with local Delta,
explicitly allowed by the brief) and **skipped** schema evolution and a
DAG-level integration test — both called out above. With more time I'd
swap the local sink for a Databricks SQL `MERGE`, add a Great Expectations
checkpoint on the table, and push row counts as Airflow metrics.
