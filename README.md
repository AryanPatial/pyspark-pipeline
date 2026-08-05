# PySpark Event ETL Pipeline

A **PySpark** data-engineering pipeline that ingests raw semi-structured event logs,
cleans and deduplicates them, and produces business-ready aggregates — built on a
**medallion architecture (bronze → silver → gold)** and orchestrated with **Airflow**.

Runs locally on Spark (`local[*]`); the same code runs on a cluster or Databricks unchanged.

## What it does

```
 raw JSON (partitioned by date)
        │  BRONZE  read with an enforced schema (never infer in prod)
        ▼
 clean + dedup + quarantine
        │  SILVER  drop null keys, dedup on event_id (window function),
        │          normalize country/device, quarantine bad revenue
        ▼
 business aggregates
        │  GOLD    daily metrics + per-user rollups, written as parquet
        ▼
 daily_metrics / user_sessions / quarantine
```

## Results (reproducible — `make all`)

On a generated 3-day dataset (~62K raw rows including injected duplicates and bad data):

| Stage | Rows | |
|---|---|---|
| Bronze (raw) | 61,800 | |
| Duplicates removed | 1,949 | dedup on `event_id` |
| Quarantined | 260 | null keys / negative revenue / invalid type |
| **Silver (clean)** | **59,591** | analysis-ready |

Daily gold metrics (active users, events, purchases, revenue, sessions) are written to
`output/daily_metrics`, per-user rollups with a revenue rank to `output/user_sessions`, and
rejected rows — with a reason — to `output/quarantine`.

## The engineering decisions worth defending

**Enforced schema, never inferred.** `read_bronze` applies an explicit `StructType`. Schema
inference is convenient in a notebook and dangerous in production — a new field or a type
drift silently changes your pipeline's behavior. An enforced schema fails loudly instead.

**Deduplication with a window function.** Event streams deliver at-least-once, so duplicates
are expected. `row_number()` over `event_id` ordered by timestamp keeps the earliest copy —
distributed, not a Python loop, which is the entire reason to use Spark.

**Quarantine, don't drop silently.** Bad rows (null keys, negative revenue, invalid event
type) are written to a `quarantine` output with a reason, not discarded. You can't fix data
quality you can't see, and silently dropping rows hides upstream problems.

**A data-quality gate in orchestration.** The Airflow DAG validates that silver retains ≥80%
of bronze before declaring success — so a day where cleaning suddenly drops half the data
fails the run instead of publishing a bad number.

## Run it

```bash
pip install -r requirements.txt
make data     # generate raw partitioned JSON
make run      # run the Spark ETL -> output/
make test     # 5 tests on the transformations
```

## Airflow

`dags/events_etl_dag.py` orchestrates: a file sensor waits for the day's raw data →
`SparkSubmitOperator`-style ETL task → a validation task with the quality gate →
notify. Retries use exponential backoff; the sensor uses `reschedule` mode to free the
worker slot while waiting.

## Skills demonstrated

| Skill | Where |
|---|---|
| PySpark DataFrame API | `src/pipeline.py` — transforms, joins, aggregations |
| Spark SQL window functions | dedup and revenue ranking |
| Medallion architecture | bronze/silver/gold layering |
| Data quality / validation | quarantine logic + Airflow quality gate |
| Airflow orchestration | `dags/events_etl_dag.py` |
| Testing Spark code | `tests/` — local SparkSession, small-DataFrame assertions |
| Parquet / partitioned I/O | partitioned reads, parquet writes |

## Structure

```
src/generate_data.py   raw event generator (messy on purpose)
src/pipeline.py        bronze -> silver -> gold ETL
dags/events_etl_dag.py Airflow orchestration
tests/test_pipeline.py 5 transformation tests
```

## Note on the data

The input is generated (`src/generate_data.py`) with deliberate quality issues —
duplicates, null keys, mixed casing, out-of-range values — so the pipeline has real
cleaning work to demonstrate. Point `read_bronze` at real partitioned JSON with the same
schema and the pipeline is unchanged.
