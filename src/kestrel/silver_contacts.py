"""Silver contacts: reads only new Bronze rows; typed, pseudonymised, flagged; one row per contact."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from kestrel.config import Config
from kestrel.log import get_logger, setup_logging
from kestrel.silver_learners import hmac_key, tokeniser, uk_phone

log = get_logger(__name__)

LAYER = "silver"
CONTACTS = "contacts"
SL_THRESHOLD_S = 30
DURATIONS = ["wait_time_s", "talk_time_s", "hold_time_s", "acw_time_s"]


def as_bool(col: str) -> Column:
    v = F.lower(F.trim(col))
    return F.when(v == "true", True).when(v == "false", False)


def build_contacts(bronze: DataFrame, key: bytes) -> DataFrame:
    """Type, pseudonymise and flag; keep the latest page's copy of each contact in the batch."""
    token = tokeniser(key)
    typed = bronze.select(
        F.coalesce("contact_id", F.concat(F.lit("raw:"), F.sha2("_raw", 256))).alias("contact_key"),
        "contact_id", "interaction_id", "contact_type", "queue",
        token(uk_phone(F.col("phone_number"))).alias("phone_token"),
        F.to_timestamp("started_at").alias("started_at"),
        *[F.col(c).cast("int").alias(c) for c in DURATIONS],
        as_bool("answered").alias("answered"),
        as_bool("abandoned").alias("abandoned"),
        as_bool("within_sl_threshold").alias("within_sl_threshold"),
        "disposition_code",
        F.col("_page").cast("int").alias("_page"),
        "_source_file", "_ingested_at",
    )
    latest = Window.partitionBy("contact_key").orderBy(F.col("_page").desc(), F.col("_ingested_at").desc())
    unique = typed.withColumn("_n", F.row_number().over(latest)).filter("_n = 1").drop("_n")

    rules = {"contact_id_not_null": F.col("contact_id").isNull()}
    warnings = {
        "durations_non_negative": F.greatest(*[F.coalesce(F.col(c) < 0, F.lit(False)) for c in DURATIONS]),
        "sl_flag_consistent": F.coalesce(
            (F.col("contact_type") == "inbound")
            & ((F.col("wait_time_s") <= SL_THRESHOLD_S) != F.col("within_sl_threshold")),
            F.lit(False),
        ),
    }

    def flags(checks: dict[str, Column]) -> Column:
        return F.array_compact(F.array(*[F.when(c, F.lit(name)) for name, c in checks.items()]))

    return (
        unique.withColumn("dq_failed_rules", flags(rules))
        .withColumn("dq_warnings", flags(warnings))
        .withColumn("is_quarantined", F.size("dq_failed_rules") > 0)
    )


def upsert_contacts(spark: SparkSession, contacts: DataFrame, path: str) -> int:
    """MERGE by contact_key; a later page (or later load) replaces the stored copy. Returns new contacts."""
    from delta.tables import DeltaTable

    contacts = contacts.localCheckpoint()
    if not DeltaTable.isDeltaTable(spark, path):
        contacts.write.format("delta").save(path)
        return contacts.count()
    new = contacts.join(spark.read.format("delta").load(path).select("contact_key"), "contact_key", "left_anti").count()
    (
        DeltaTable.forPath(spark, path).alias("t")
        .merge(contacts.alias("s"), "t.contact_key = s.contact_key")
        .whenMatchedUpdateAll(condition="s._page > t._page OR (s._page = t._page AND s._ingested_at > t._ingested_at)")
        .whenNotMatchedInsertAll()
        .execute()
    )
    return new


def run_silver_contacts(spark: SparkSession, cfg: Config) -> dict[str, int]:
    """Process Bronze rows added since the last run (Change Data Feed + checkpoint). Returns this run's counts."""
    key = hmac_key()
    log.info("Silver contacts started")
    path = cfg.table_path(LAYER, CONTACTS)
    stats = dict.fromkeys(["bronze_rows", "duplicates", "contacts", "quarantined"], 0)

    def process(batch: DataFrame, _batch_id: int) -> None:
        new = batch.filter(F.col("_change_type") == "insert").drop(
            "_change_type", "_commit_version", "_commit_timestamp"
        ).localCheckpoint()
        bronze_rows = new.count()
        if bronze_rows == 0:
            return
        contacts = build_contacts(new, key)
        added = upsert_contacts(spark, contacts, path)
        stats["bronze_rows"] += bronze_rows
        stats["contacts"] += added
        stats["duplicates"] += bronze_rows - added
        stats["quarantined"] += contacts.filter("is_quarantined").count()

    (
        spark.readStream.format("delta").option("readChangeFeed", "true")
        .load(cfg.table_path("bronze", "contacts"))
        .writeStream.foreachBatch(process)
        .option("checkpointLocation", cfg.checkpoint_path(LAYER, CONTACTS))
        .trigger(availableNow=True)
        .start()
        .awaitTermination()
    )
    log.info("Silver contacts finished")
    return stats


def main() -> None:  # pragma: no cover - thin CLI wrapper
    import argparse

    from kestrel.catalog import register_tables
    from kestrel.spark import build_spark

    parser = argparse.ArgumentParser(description="Build Silver contacts from Bronze")
    parser.add_argument("--lakehouse", default="lakehouse")
    parser.add_argument("--env", default="dev", choices=["dev", "prod"])
    args = parser.parse_args()

    setup_logging()
    cfg = Config(landing_dir=Path("data"), lakehouse_dir=Path(args.lakehouse), env=args.env)
    log.info("Spark session init")
    spark = build_spark("kestrel-silver-contacts")
    log.info("Spark started")
    try:
        run_silver_contacts(spark, cfg)
        register_tables(spark, cfg, LAYER, [CONTACTS])
        log.info("Silver contacts tables registered")
    finally:
        spark.stop()
        log.info("Spark finished")


if __name__ == "__main__":  # pragma: no cover
    main()
