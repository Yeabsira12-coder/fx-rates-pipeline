# Dev Log — what broke and how I fixed it

A running, honest record of the bumps I hit while building this. Kept here
so a reviewer can see how I think when things go wrong, not just the
happy-path code in `main`.

---

## 1. Picking a Python version

**What I hit.** Homebrew on macOS shipped me Python 3.14 by default.
Airflow 3.0.x supports **3.9–3.12**; neither Airflow nor `deltalake` have
wheels for 3.13/3.14 yet, so `pip install` would either fail or fall back
to a slow source build that may not even compile.

**Fix.** Used `uv venv --python 3.12 .venv`. uv downloaded a managed 3.12
without touching the system Python.

**Lesson.** Always check the framework's supported matrix before picking
the newest interpreter. "Latest" ≠ "compatible."

---

## 2. pyarrow version conflict with Airflow's constraints

**What I hit.**
```
fx-rates-pipeline depends on pyarrow>=17.0.0 and pyarrow==16.1.0
```
Airflow 3.0.2's official constraints file pins `pyarrow==16.1.0`. My
`pyproject.toml` had `pyarrow>=17.0.0` — incompatible.

**Fix.** Relaxed our floor to `pyarrow>=16.1.0`. Verified `deltalake`
still works with 16.x.

**Lesson.** When using `--constraint` against a known-good set, your own
pins should be **looser** than the constraints, not tighter. The
constraints file is authoritative; your `pyproject.toml` should express
"I work with anything from X up," not "exactly Y."

---

## 3. deltalake 0.x → 1.x API differences

**What I hit.** Same conflict pattern as pyarrow — constraints pinned
`deltalake==1.0.2`, my code targeted 0.21. Pinned 0.21 → unsatisfiable.
Bumped to allow 1.x → the `TableNotFoundError` import path moved.

**Fix.** Two small adapters in `sinks/local_delta.py`:
1. Try-import `TableNotFoundError` from both `deltalake.exceptions` (0.x)
   and `deltalake` top-level (1.x), fall back to `Exception`.
2. Prefer `DeltaTable.is_deltatable(path)` for existence checks — it's
   stable across both versions, no exception-driven control flow.

**Lesson.** When you don't control the version (constraints file does),
write the integration to be version-tolerant where it's cheap to do so.

---

## 4. setuptools "multiple top-level packages"

**What I hit.**
```
error: Multiple top-level packages discovered in a flat-layout:
       ['dags', 'data', 'plugins'].
```
With no explicit package config, setuptools tries to auto-discover and
found three sibling dirs at the repo root — none of which are the
package I actually want (`leadtech`, which lives under `plugins/`).

**Fix.** Added to `pyproject.toml`:
```toml
[tool.setuptools.packages.find]
where = ["plugins"]
include = ["leadtech*"]
```

**Lesson.** Implicit discovery is great in a `src/` layout. In an Airflow
project where the root has `dags/`, `plugins/`, `data/`, etc. — you
*must* tell setuptools which one is your installable package.

---

## 5. Hook test: `"not_allowed"` vs `"not allowed"`

**What I hit.** My quota-exhausted check was:
```python
if str(body.get("message", "")).lower().startswith("not allowed"):
```
OXR's actual response uses the underscored form `"not_allowed"` (per their
docs). My test seeded the underscored form, so the check never matched →
the hook raised the generic HTTP 429 instead of `QuotaExceededError`.

**Fix.** Normalize both forms:
```python
msg = str(body.get("message", "")).lower().replace("_", " ")
if msg.startswith("not allowed"):
    raise QuotaExceededError(...)
```

**Lesson.** Read the API response format from the source, not from
memory. Better still — the test caught it, which is the whole point of
having tests.

---

## 6. Sink test: partition columns missing on raw parquet read

**What I hit.** Test failed with `KeyError: 'rate_date'`. Reading the
table via `pyarrow.dataset(file_uris, format="parquet")` returned rows
with every column **except** `rate_date`.

**Root cause.** delta-rs writes partitioned tables in Hive layout —
`rate_date=2026-06-29/<uuid>.parquet` — and **omits** the partition
column from the parquet files themselves (the value is recoverable from
the path). Plain pyarrow.dataset reading from raw file URIs doesn't know
that and produces a "headless" table.

**Fix.** Read through the Delta log, which knows about partitioning:
```python
DeltaTable(path).to_pyarrow_table()
```

**Lesson.** When testing a table format, use the format's reader. Bypass
it only if you understand exactly what you're bypassing.

---

## 7. Airflow 3 dropped `airflow users`

**What I hit.** Docker compose `airflow-init` step crashed with:
```
invalid choice: 'users' (choose from api-server, assets, backfill, ...)
```
The classic FAB-based user table is gone in 3.0; the new "auth manager"
abstraction handles users elsewhere.

**Fix.** Switched to the "simple" auth manager in `all_admins` mode:
```yaml
AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS: "True"
```
Any login is auto-granted admin — fine for local dev, **not** prod.

**Lesson.** A major version bump means the operational surface changed
too, not just the Python API. Skim the migration guide before
copy-pasting compose snippets.

---

## 8. Can't template `start_date`/`end_date` on a BaseOperator subclass

**What I hit.** DAG failed to serialize:
```
AirflowException: Cannot template BaseOperator field: 'start_date'
op.template_fields=('start_date', 'end_date', 'target_table')
```
`BaseOperator` already owns `start_date` and `end_date` as its own
runtime attributes — you can't repurpose them as template fields on your
subclass.

**Fix.** Renamed our params to `rate_start_date` / `rate_end_date` (also
clearer: these are the *data* dates, not the *scheduling* dates). Updated
the DAG to match.

**Lesson.** Custom operator fields should never shadow `BaseOperator`'s
own attributes. When in doubt, prefix.

---

## 9. Airflow 3: scheduler ⇄ api-server is now HTTP

**What I hit.** Tasks queued forever, then died with:
```
httpx.ConnectError: [Errno 111] Connection refused
PATCH http://.../execution/task-instances/.../run
```
In Airflow 3, the executor's worker subprocess no longer talks to the DB
directly during task lifecycle — it calls back into the **api-server's**
`/execution/` REST endpoint over HTTP. Default URL is
`http://localhost:8080/execution/`, which inside the scheduler container
points nowhere.

**Fix.** Set the env var to the compose service name:
```yaml
AIRFLOW__CORE__EXECUTION_API_SERVER_URL: "http://airflow-apiserver:8080/execution/"
```

**Lesson.** Airflow 3's architecture is meaningfully different from
2.x. If you've used Airflow 2 muscle-memory for compose, expect to be
caught off-guard by anything involving inter-service comms.

---

## 10. Airflow 3: 403 between scheduler and api-server

**What I hit.** Connection was no longer refused, but every PATCH to
`/execution/task-instances/.../run` returned `403 Forbidden`. The
scheduler's task worker and the api-server each generated their own JWT
secret on boot — neither would accept the other's tokens.

**Fix.** Set a single shared secret across all Airflow services:
```yaml
AIRFLOW__API_AUTH__JWT_SECRET: "local-dev-only-not-a-real-secret"
```

**Lesson.** In multi-process / multi-container Airflow, every secret
that signs inter-service traffic must be pinned. Defaults that
"auto-generate" are fine for a single-node deploy and a footgun for any
other shape.

---

## 11. Connections weren't loaded from `.env`

**What I hit.** Even after fixing everything else, the task crashed
with:
```
The conn_id `open_exchange_rates` isn't defined
```
I'd set `OXR_APP_ID` in `.env`, but `.env` only becomes container env
vars — Airflow doesn't scan env for connection candidates automatically.

**Fix.** Airflow *does* recognize a specific env-var convention:
`AIRFLOW_CONN_<UPPER_NAME>` becomes a Connection at runtime. So in
`docker-compose.yaml`:
```yaml
AIRFLOW_CONN_OPEN_EXCHANGE_RATES: >-
  {"conn_type": "http",
   "host": "https://openexchangerates.org",
   "extra": {"app_id": "${OXR_APP_ID}"}}
```
Now edit `.env`, restart, done — no `airflow connections add` step ever.

**Lesson.** Airflow has *several* ways to define connections (UI,
metastore CLI, env vars, secrets backends). Pick the one that matches
your developer experience: for local dev, env-var connections are by
far the lowest-friction.

---

## Summary

Eleven issues. Roughly: 3 dependency-resolution, 2 test correctness,
4 Airflow-3-architecture, 2 packaging. None of them deep — the painful
ones were #9 and #10 (Airflow 3 internals), which together cost the most
debugging time. With more time I'd:

* Add a `make` or `task`-runner target that bundles `down + up + add
  connections + trigger` so re-testing the full loop is one command.
* Pre-bake the connections into a small Python init script run from
  `airflow-init`, removing the env-var indirection entirely.
* Wire a `pytest -q` step into `docker compose run` so `make test`
  reproduces CI 1:1.
