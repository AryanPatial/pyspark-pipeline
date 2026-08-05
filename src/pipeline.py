"""
PySpark ETL pipeline (medallion architecture: bronze -> silver -> gold).

  BRONZE : raw events read from partitioned JSON, schema enforced.
  SILVER : cleaned & deduplicated — the transformations a real pipeline owns:
             * drop rows with null user_id / event_id (can't attribute them)
             * deduplicate on event_id (at-least-once delivery produces dupes)
             * normalize country/device (trim, upper/lower, canonical values)
             * quarantine invalid revenue (negative) instead of trusting it
  GOLD   : business aggregates — daily metrics + per-user session rollups.

Uses the DataFrame API and Spark SQL window functions (not Python loops), which is
the whole point of Spark: the transformations run distributed, not row-by-row.
"""
from __future__ import annotations
from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType,
                               DoubleType, LongType)

RAW_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("user_id", LongType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_ts", StringType(), True),
    StructField("country", StringType(), True),
    StructField("device", StringType(), True),
    StructField("revenue", DoubleType(), True),
    StructField("session_id", StringType(), True),
])

VALID_EVENT_TYPES = ["page_view", "add_to_cart", "purchase",
                     "search", "login", "logout"]


def get_spark(app_name: str = "events-etl") -> SparkSession:
    return (SparkSession.builder
            .appName(app_name)
            .master("local[*]")
            .config("spark.sql.shuffle.partitions", "8")   # tuned for local
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())


# ---------------------------------------------------------------- bronze
def read_bronze(spark: SparkSession, path: str) -> DataFrame:
    """Read raw JSON with an ENFORCED schema (never infer in production)."""
    return (spark.read
            .schema(RAW_SCHEMA)
            .json(path)
            .withColumn("event_ts", F.to_timestamp("event_ts")))


# ---------------------------------------------------------------- silver
def to_silver(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Clean + dedup. Returns (clean_df, quarantine_df)."""
    # 1. quarantine rows we can't trust or attribute
    quarantine = bronze.filter(
        F.col("event_id").isNull()
        | F.col("user_id").isNull()
        | (F.col("revenue") < 0)
        | (~F.col("event_type").isin(VALID_EVENT_TYPES))
    ).withColumn("quarantine_reason",
                 F.when(F.col("event_id").isNull(), "null_event_id")
                  .when(F.col("user_id").isNull(), "null_user_id")
                  .when(F.col("revenue") < 0, "negative_revenue")
                  .otherwise("invalid_event_type"))

    clean = bronze.filter(
        F.col("event_id").isNotNull()
        & F.col("user_id").isNotNull()
        & (F.col("revenue") >= 0)
        & (F.col("event_type").isin(VALID_EVENT_TYPES))
    )

    # 2. normalize categoricals
    clean = (clean
             .withColumn("country", F.upper(F.trim(F.col("country"))))
             .withColumn("device", F.lower(F.trim(F.col("device"))))
             .withColumn("device", F.when(F.col("device") == "", "unknown")
                         .otherwise(F.col("device"))))

    # 3. deduplicate on event_id, keeping the earliest by event_ts
    w = Window.partitionBy("event_id").orderBy(F.col("event_ts").asc())
    clean = (clean
             .withColumn("_rn", F.row_number().over(w))
             .filter(F.col("_rn") == 1)
             .drop("_rn"))

    return clean, quarantine


# ---------------------------------------------------------------- gold
def daily_metrics(silver: DataFrame) -> DataFrame:
    """Daily business metrics — the numbers a dashboard reads."""
    return (silver
            .withColumn("dt", F.to_date("event_ts"))
            .groupBy("dt")
            .agg(
                F.countDistinct("user_id").alias("active_users"),
                F.count("*").alias("events"),
                F.sum(F.when(F.col("event_type") == "purchase", 1)
                      .otherwise(0)).alias("purchases"),
                F.round(F.sum("revenue"), 2).alias("revenue"),
                F.countDistinct("session_id").alias("sessions"),
            )
            .orderBy("dt"))


def user_sessions(silver: DataFrame) -> DataFrame:
    """Per-user rollup with a window function: activity + a simple funnel flag."""
    per_user = (silver.groupBy("user_id").agg(
        F.count("*").alias("total_events"),
        F.countDistinct("session_id").alias("sessions"),
        F.round(F.sum("revenue"), 2).alias("lifetime_revenue"),
        F.max(F.when(F.col("event_type") == "purchase", 1).otherwise(0))
         .alias("ever_purchased"),
    ))
    # rank users by revenue (window function over the whole set)
    w = Window.orderBy(F.col("lifetime_revenue").desc())
    return per_user.withColumn("revenue_rank", F.rank().over(w))


# ---------------------------------------------------------------- driver
def run(raw_path: str = "data/raw", out_path: str = "output") -> dict:
    spark = get_spark()
    try:
        bronze = read_bronze(spark, raw_path)
        n_bronze = bronze.count()

        silver, quarantine = to_silver(bronze)
        n_silver = silver.count()
        n_quarantine = quarantine.count()

        metrics = daily_metrics(silver)
        users = user_sessions(silver)

        # write gold as parquet, partitioned — the real output format
        metrics.write.mode("overwrite").parquet(f"{out_path}/daily_metrics")
        users.write.mode("overwrite").parquet(f"{out_path}/user_sessions")
        (quarantine.write.mode("overwrite")
         .parquet(f"{out_path}/quarantine"))

        stats = {
            "bronze_rows": n_bronze,
            "silver_rows": n_silver,
            "quarantined_rows": n_quarantine,
            "dedup_removed": n_bronze - n_quarantine - n_silver,
            "daily_metrics": [r.asDict() for r in metrics.collect()],
        }
        return stats
    finally:
        spark.stop()


if __name__ == "__main__":
    import json
    result = run()
    print(json.dumps(result, indent=2, default=str))
