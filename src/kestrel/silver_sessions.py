"""Silver sessions: reads only new Bronze rows; flagged CDC event history + current state in lsn order."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from kestrel.config import Config
from kestrel.log import get_logger, setup_logging

log = get_logger(__name__)

LAYER = "silver"
EVENTS = "session_events"
CURRENT = "sessions"
FAR_FUTURE_DAYS = 365

BUSINESS = ["op", "session_id", "learner_id", "tutor_id", "programme", "scheduled_start", "status", "event_ts", "lsn"]
ATTRS = ["learner_id", "tutor_id", "programme", "scheduled_start", "status"]
STATUSES = {"booked": "Booked", "attended": "Attended", "no-show": "No-show", "cancelled": "Cancelled"}


def normalise_status(col: Column) -> Column:
    key = F.regexp_replace(F.lower(F.trim(col)), r"[\s_-]+", "-")
    mapping = F.create_map(*[F.lit(x) for pair in STATUSES.items() for x in pair])
    return F.coalesce(mapping[key], col)


def build_events(bronze: DataFrame) -> DataFrame:
    """Dedup exact duplicates in the batch, type the columns, flag the 7 DQ rules."""
    first = Window.partitionBy(*BUSINESS).orderBy("_ingested_at", "_source_file")
    unique = (
        bronze.withColumn("_n", F.row_number().over(first)).filter("_n = 1").drop("_n")
        .withColumn("event_key", F.sha2(F.to_json(F.struct(*BUSINESS)), 256))
    )

    is_change = F.col("op").isin("c", "u")
    lsn_ok = F.col("lsn").rlike("^[0-9]+$")
    typed = unique.select(
        "op", "session_id", "learner_id", "tutor_id", "programme",
        F.to_timestamp("scheduled_start").alias("scheduled_start"),
        normalise_status(F.col("status")).alias("status"),
        F.to_timestamp("event_ts").alias("event_ts"),
        F.when(lsn_ok, F.col("lsn").cast("bigint")).alias("lsn"),
        "event_key", "_raw", "_source_file", "_ingested_at",
    )

    contents_per_lsn = F.size(F.collect_set("event_key").over(Window.partitionBy("lsn")))
    rules = {
        "op_valid": ~F.coalesce(F.col("op").isin("c", "u", "d"), F.lit(False)),
        "session_id_not_null": F.col("session_id").isNull(),
        "lsn_valid": F.col("lsn").isNull(),
        "lsn_unique": F.col("lsn").isNotNull() & (contents_per_lsn > 1),
        "status_valid": is_change & ~F.coalesce(F.col("status").isin(*STATUSES.values()), F.lit(False)),
        "scheduled_start_not_far_future": is_change
        & (F.col("scheduled_start") > F.col("event_ts") + F.expr(f"INTERVAL {FAR_FUTURE_DAYS} DAYS")),
    }
    warnings = {"event_ts_date_only": F.date_format("event_ts", "HH:mm:ss") == "00:00:00"}

    def flags(checks: dict[str, Column]) -> Column:
        return F.array_compact(F.array(*[F.when(c, F.lit(name)) for name, c in checks.items()]))

    return (
        typed.withColumn("dq_failed_rules", flags(rules))
        .withColumn("dq_warnings", flags(warnings))
        .withColumn("is_quarantined", F.size("dq_failed_rules") > 0)
    )


def flag_lsn_conflicts(spark: SparkSession, events: DataFrame, path: str) -> DataFrame:
    """lsn_unique across runs: a new event whose lsn already holds different content is quarantined."""
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, path):
        return events
    existing = spark.read.format("delta").load(path).select("lsn", F.col("event_key").alias("_old_key"))
    clash = (
        events.alias("n").join(existing.alias("o"), "lsn")
        .filter("n.event_key != o._old_key").select("n.event_key").distinct()
        .withColumn("_clash", F.lit(True))
    )
    return (
        events.join(clash, "event_key", "left")
        .withColumn("dq_failed_rules", F.when(
            F.col("_clash") & ~F.array_contains("dq_failed_rules", "lsn_unique"),
            F.array_append("dq_failed_rules", F.lit("lsn_unique")),
        ).otherwise(F.col("dq_failed_rules")))
        .withColumn("is_quarantined", F.size("dq_failed_rules") > 0)
        .drop("_clash")
    )


def insert_new_events(spark: SparkSession, events: DataFrame, path: str) -> DataFrame:
    """Append events not already stored (by event_key); returns only the newly stored ones."""
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, path):
        events.write.format("delta").save(path)
        return events
    fresh = events.join(spark.read.format("delta").load(path).select("event_key"), "event_key", "left_anti")
    fresh = fresh.localCheckpoint()  # freeze before the MERGE changes the table it was compared with
    (
        DeltaTable.forPath(spark, path).alias("t")
        .merge(fresh.alias("s"), "t.event_key = s.event_key")
        .whenNotMatchedInsertAll()
        .execute()
    )
    return fresh


def latest_changes(events: DataFrame) -> DataFrame:
    """Latest valid event per session; deletes carry the last known values forward."""
    valid = events.filter(~F.col("is_quarantined"))
    history = Window.partitionBy("session_id").orderBy("lsn").rowsBetween(Window.unboundedPreceding, 0)
    carried = valid.select(
        "session_id", "op", "lsn", "event_ts",
        *[F.last(F.when(F.col("op") != "d", F.col(a)), ignorenulls=True).over(history).alias(a) for a in ATTRS],
    )
    newest = Window.partitionBy("session_id").orderBy(F.col("lsn").desc())
    return (
        carried.withColumn("_n", F.row_number().over(newest)).filter("_n = 1")
        .select(
            "session_id", *ATTRS,
            (F.col("op") == "d").alias("is_deleted"),
            "lsn", "event_ts", F.col("op").alias("last_op"),
        )
    )


def merge_sessions(spark: SparkSession, changes: DataFrame, path: str) -> None:
    """Apply changes only when newer (source.lsn > target.lsn); deletes keep known values."""
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, path):
        changes.write.format("delta").save(path)
        return
    keep_on_delete = {a: f"CASE WHEN s.is_deleted THEN coalesce(s.{a}, t.{a}) ELSE s.{a} END" for a in ATTRS}
    (
        DeltaTable.forPath(spark, path).alias("t")
        .merge(changes.alias("s"), "t.session_id = s.session_id")
        .whenMatchedUpdate(
            condition="s.lsn > t.lsn",
            set={**keep_on_delete, **{c: f"s.{c}" for c in ["is_deleted", "lsn", "event_ts", "last_op"]}},
        )
        .whenNotMatchedInsertAll()
        .execute()
    )


def run_silver_sessions(spark: SparkSession, cfg: Config) -> dict[str, int]:
    """Process Bronze rows added since the last run (Change Data Feed + checkpoint). Returns this run's counts."""
    log.info("Silver sessions started")
    events_path, current_path = cfg.table_path(LAYER, EVENTS), cfg.table_path(LAYER, CURRENT)
    stats = dict.fromkeys(["bronze_rows", "duplicates", "events", "quarantined", "applied_events"], 0)

    def process(batch: DataFrame, _batch_id: int) -> None:
        new = batch.filter(F.col("_change_type") == "insert").drop(
            "_change_type", "_commit_version", "_commit_timestamp"
        ).localCheckpoint()
        events = flag_lsn_conflicts(spark, build_events(new), events_path)
        fresh = insert_new_events(spark, events, events_path)
        merge_sessions(spark, latest_changes(fresh), current_path)

        bronze_rows, event_rows = new.count(), fresh.count()
        quarantined = fresh.filter("is_quarantined").count()
        stats["bronze_rows"] += bronze_rows
        stats["duplicates"] += bronze_rows - event_rows
        stats["events"] += event_rows
        stats["quarantined"] += quarantined
        stats["applied_events"] += event_rows - quarantined

    (
        spark.readStream.format("delta").option("readChangeFeed", "true")
        .load(cfg.table_path("bronze", "sessions_cdc"))
        .writeStream.foreachBatch(process)
        .option("checkpointLocation", cfg.checkpoint_path(LAYER, CURRENT))
        .trigger(availableNow=True)
        .start()
        .awaitTermination()
    )

    from delta.tables import DeltaTable

    stats["sessions"] = (
        spark.read.format("delta").load(current_path).count()
        if DeltaTable.isDeltaTable(spark, current_path) else 0
    )
    log.info("Silver sessions finished")
    return stats


def main() -> None:  # pragma: no cover - thin CLI wrapper
    import argparse

    from kestrel.catalog import register_tables
    from kestrel.spark import build_spark

    parser = argparse.ArgumentParser(description="Build Silver sessions from Bronze")
    parser.add_argument("--lakehouse", default="lakehouse")
    parser.add_argument("--env", default="dev", choices=["dev", "prod"])
    args = parser.parse_args()

    setup_logging()
    cfg = Config(landing_dir=Path("data"), lakehouse_dir=Path(args.lakehouse), env=args.env)
    log.info("Spark session init")
    spark = build_spark("kestrel-silver-sessions")
    log.info("Spark started")
    try:
        run_silver_sessions(spark, cfg)
        register_tables(spark, cfg, LAYER, [EVENTS, CURRENT])
        log.info("Silver sessions tables registered")
    finally:
        spark.stop()
        log.info("Spark finished")


if __name__ == "__main__":  # pragma: no cover
    main()
