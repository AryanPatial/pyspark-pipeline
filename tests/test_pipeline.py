"""
Tests for the Spark pipeline.

Uses a session-scoped local SparkSession. These validate the transformations on small
hand-built DataFrames — the right way to test Spark logic without a cluster.
"""
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

import pytest
from pyspark.sql import SparkSession
from pipeline import to_silver, daily_metrics, user_sessions, RAW_SCHEMA


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.appName("tests").master("local[1]")
         .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    yield s
    s.stop()


def _raw(spark, rows):
    from pyspark.sql import functions as F
    return (spark.createDataFrame(rows, schema=RAW_SCHEMA)
            .withColumn("event_ts", F.to_timestamp("event_ts")))


def test_dedup_removes_duplicate_event_ids(spark):
    rows = [
        ("evt_1", 1, "login", "2024-06-01T10:00:00", "US", "mobile", 0.0, "s1"),
        ("evt_1", 1, "login", "2024-06-01T10:00:05", "US", "mobile", 0.0, "s1"),  # dup
        ("evt_2", 2, "purchase", "2024-06-01T11:00:00", "US", "desktop", 50.0, "s2"),
    ]
    clean, _ = to_silver(_raw(spark, rows))
    assert clean.count() == 2                       # dup collapsed to one
    assert clean.filter(clean.event_id == "evt_1").count() == 1


def test_quarantine_catches_bad_rows(spark):
    rows = [
        ("evt_1", None, "login", "2024-06-01T10:00:00", "US", "mobile", 0.0, "s1"),   # null user
        ("evt_2", 2, "purchase", "2024-06-01T11:00:00", "US", "desktop", -9.0, "s2"), # neg revenue
        ("evt_3", 3, "banana", "2024-06-01T12:00:00", "US", "mobile", 0.0, "s3"),     # bad type
        ("evt_4", 4, "login", "2024-06-01T13:00:00", "US", "mobile", 0.0, "s4"),      # good
    ]
    clean, quarantine = to_silver(_raw(spark, rows))
    assert clean.count() == 1
    reasons = {r["quarantine_reason"] for r in quarantine.collect()}
    assert reasons == {"null_user_id", "negative_revenue", "invalid_event_type"}


def test_country_and_device_are_normalized(spark):
    rows = [
        ("evt_1", 1, "login", "2024-06-01T10:00:00", " us ", "Mobile", 0.0, "s1"),
        ("evt_2", 2, "login", "2024-06-01T11:00:00", "CA", "", 0.0, "s2"),
    ]
    clean, _ = to_silver(_raw(spark, rows))
    got = {r["event_id"]: (r["country"], r["device"]) for r in clean.collect()}
    assert got["evt_1"] == ("US", "mobile")          # trimmed + cased
    assert got["evt_2"] == ("CA", "unknown")         # empty -> unknown


def test_daily_metrics_aggregate_correctly(spark):
    rows = [
        ("evt_1", 1, "purchase", "2024-06-01T10:00:00", "US", "mobile", 100.0, "s1"),
        ("evt_2", 2, "purchase", "2024-06-01T11:00:00", "US", "desktop", 50.0, "s2"),
        ("evt_3", 1, "login", "2024-06-01T12:00:00", "US", "mobile", 0.0, "s1"),
    ]
    clean, _ = to_silver(_raw(spark, rows))
    m = daily_metrics(clean).collect()[0]
    assert m["active_users"] == 2
    assert m["purchases"] == 2
    assert m["revenue"] == 150.0


def test_user_sessions_rank_by_revenue(spark):
    rows = [
        ("evt_1", 1, "purchase", "2024-06-01T10:00:00", "US", "mobile", 100.0, "s1"),
        ("evt_2", 2, "purchase", "2024-06-01T11:00:00", "US", "desktop", 300.0, "s2"),
    ]
    clean, _ = to_silver(_raw(spark, rows))
    ranks = {r["user_id"]: r["revenue_rank"] for r in user_sessions(clean).collect()}
    assert ranks[2] == 1                              # higher revenue ranks first
    assert ranks[1] == 2
