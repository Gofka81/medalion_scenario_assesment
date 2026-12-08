"""Silver learners: reads only new Bronze rows; pseudonymised, flagged records + SCD2 history."""

from __future__ import annotations

import hashlib
import hmac
import os
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from kestrel.config import Config
from kestrel.log import get_logger, setup_logging

log = get_logger(__name__)

LAYER = "silver"
RECORDS = "learner_records"
HISTORY = "learners"
KEY_ENV = "KESTREL_HMAC_KEY"

TRACKED = ["learner_ref_token", "date_of_birth", "postcode_district", "school_code"]
CONTENT = ["learner_id", "updated_at", *TRACKED, "guardian_phone_token"]


def hmac_key() -> bytes:
    key = os.environ.get(KEY_ENV)
    if not key:
        raise RuntimeError(f"{KEY_ENV} is not set")
    return key.encode()


def tokeniser(key: bytes):
    @F.udf("string")
    def token(value):
        return hmac.new(key, value.encode(), hashlib.sha256).hexdigest() if value else None

    return token


def ref_is_valid(ref: Column) -> Column:
    """10 digits with an NHS-style Modulus 11 check digit."""
    total = sum(F.substring(ref, i, 1).cast("int") * (11 - i) for i in range(1, 10))
    check = F.lit(11) - total % 11
    check = F.when(check == 11, 0).otherwise(check)
    return F.coalesce(ref.rlike(r"^[0-9]{10}$") & (check != 10) & (check == F.substring(ref, 10, 1).cast("int")),
                      F.lit(False))


def uk_phone(phone: Column) -> Column:
    """E.164 form of a UK number (all phones assumed UK); null when unrecognised."""
    s = F.regexp_replace(phone, r"[\s\-()]", "")
    e164 = (
        F.when(s.startswith("+"), s)
        .when(s.startswith("0044"), F.concat(F.lit("+44"), s.substr(F.lit(5), F.length(s))))
        .when(s.startswith("44"), F.concat(F.lit("+"), s))
        .when(s.startswith("0"), F.concat(F.lit("+44"), s.substr(F.lit(2), F.length(s))))
        .otherwise(s)
    )
    return F.when(e164.rlike(r"^\+44[0-9]{10}$"), e164)


def postcode_district(postcode: Column) -> Column:
    s = F.upper(F.regexp_replace(postcode, r"\s", ""))
    return F.when(F.length(s) >= 5, s.substr(F.lit(1), F.length(s) - 3))


def build_records(bronze: DataFrame, key: bytes) -> DataFrame:
    """Clean, pseudonymise and flag; one row per distinct cleaned record."""
    token = tokeniser(key)
    raw_ts = F.trim("updated_at")
    ref = F.regexp_replace("learner_ref", r"\s", "")
    phone = uk_phone(F.col("guardian_phone"))
    typed = bronze.select(
        F.nullif(F.trim("learner_id"), F.lit("")).alias("learner_id"),
        F.coalesce(F.to_timestamp(raw_ts, "yyyy-MM-dd HH:mm:ss"),
                   F.to_timestamp(raw_ts, "yyyy-MM-dd'T'HH:mm:ss'Z'")).alias("updated_at"),
        F.when(ref_is_valid(ref), token(ref)).alias("learner_ref_token"),
        F.to_date("date_of_birth", "yyyy-MM-dd").alias("date_of_birth"),
        postcode_district(F.col("postcode")).alias("postcode_district"),
        F.nullif(F.trim("school_code"), F.lit("")).alias("school_code"),
        token(phone).alias("guardian_phone_token"),
        ref_is_valid(ref).alias("_ref_ok"),
        phone.isNotNull().alias("_phone_ok"),
        "_source_file", "_ingested_at",
    ).withColumn("record_key", F.sha2(F.to_json(F.struct(*CONTENT)), 256))

    first = Window.partitionBy("record_key").orderBy("_ingested_at", "_source_file")
    unique = typed.withColumn("_n", F.row_number().over(first)).filter("_n = 1").drop("_n")

    rules = {
        "learner_id_not_null": F.col("learner_id").isNull(),
        "updated_at_valid": F.col("updated_at").isNull(),
    }
    warnings = {
        "learner_ref_valid": ~F.col("_ref_ok"),
        "guardian_phone_valid": ~F.col("_phone_ok"),
        "updated_at_date_only": F.date_format("updated_at", "HH:mm:ss") == "00:00:00",
    }

    def flags(checks: dict[str, Column]) -> Column:
        return F.array_compact(F.array(*[F.when(c, F.lit(name)) for name, c in checks.items()]))

    return unique.select(
        "record_key", *CONTENT,
        flags(rules).alias("dq_failed_rules"),
        flags(warnings).alias("dq_warnings"),
        "_source_file", "_ingested_at",
    ).withColumn("is_quarantined", F.size("dq_failed_rules") > 0)


def insert_new_records(spark: SparkSession, records: DataFrame, path: str) -> DataFrame:
    """Append records not already stored (by record_key); returns only the newly stored ones."""
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, path):
        records.write.format("delta").save(path)
        return records
    fresh = records.join(spark.read.format("delta").load(path).select("record_key"), "record_key", "left_anti")
    fresh = fresh.localCheckpoint()  # freeze before the MERGE changes the table it was compared with
    (
        DeltaTable.forPath(spark, path).alias("t")
        .merge(fresh.alias("s"), "t.record_key = s.record_key")
        .whenNotMatchedInsertAll()
        .execute()
    )
    return fresh


def flag_ties(spark: SparkSession, learners: DataFrame, path: str) -> None:
    """updated_at_tie: same learner and updated_at, different content (also across runs)."""
    from delta.tables import DeltaTable

    stored = spark.read.format("delta").load(path).join(learners, "learner_id")
    same_instant = Window.partitionBy("learner_id", "updated_at")
    tied = (
        stored.filter(F.col("updated_at").isNotNull())
        .withColumn("_n", F.size(F.collect_set("record_key").over(same_instant)))
        .filter("_n > 1 AND NOT array_contains(dq_warnings, 'updated_at_tie')")
        .select("record_key")
        .localCheckpoint()
    )
    (
        DeltaTable.forPath(spark, path).alias("t")
        .merge(tied.alias("s"), "t.record_key = s.record_key")
        .whenMatchedUpdate(set={"dq_warnings": "array_append(t.dq_warnings, 'updated_at_tie')"})
        .execute()
    )


def build_versions(records: DataFrame) -> DataFrame:
    """SCD2 versions from all valid records of the given learners."""
    valid = records.filter(~F.col("is_quarantined"))
    instant = Window.partitionBy("learner_id", "updated_at").orderBy(F.col("_ingested_at").desc(),
                                                                     F.col("_source_file").desc())
    latest = valid.withColumn("_n", F.row_number().over(instant)).filter("_n = 1")  # last loaded wins a tie

    in_time = Window.partitionBy("learner_id").orderBy("updated_at")
    so_far = in_time.rowsBetween(Window.unboundedPreceding, 0)
    keyed = (
        latest.withColumn("learner_ref_token", F.last("learner_ref_token", ignorenulls=True).over(so_far))
        .withColumn("row_hash", F.sha2(F.to_json(F.struct(*TRACKED)), 256))
        .withColumn("_new", ~F.coalesce(F.lag("row_hash").over(in_time) == F.col("row_hash"), F.lit(False)))
        .withColumn("_version", F.sum(F.col("_new").cast("int")).over(so_far))
    )
    versions = keyed.groupBy("learner_id", "_version").agg(
        *[F.first(c).alias(c) for c in TRACKED],
        F.max_by("guardian_phone_token", "updated_at").alias("guardian_phone_token"),
        F.first("row_hash").alias("row_hash"),
        F.min("updated_at").alias("valid_from"),
    )
    by_learner = Window.partitionBy("learner_id").orderBy("valid_from")
    return versions.select(
        "learner_id", *TRACKED, "guardian_phone_token", "row_hash", "valid_from",
        F.lead("valid_from").over(by_learner).alias("valid_to"),
    ).withColumn("is_current", F.col("valid_to").isNull())


def replace_histories(spark: SparkSession, versions: DataFrame, learner_ids: list[str], path: str) -> None:
    """Swap the given learners' rows for their rebuilt versions in one MERGE."""
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, path):
        versions.write.format("delta").save(path)
        return
    if not learner_ids:
        return
    ids =", ".join("'" + i.replace("'", "''") + "'" for i in learner_ids)
    (
        DeltaTable.forPath(spark, path).alias("t")
        .merge(versions.alias("s"), "t.learner_id = s.learner_id AND t.valid_from = s.valid_from")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .whenNotMatchedBySourceDelete(condition=f"t.learner_id IN ({ids})")
        .execute()
    )


def run_silver_learners(spark: SparkSession, cfg: Config) -> dict[str, int]:
    """Process Bronze rows added since the last run (Change Data Feed + checkpoint). Returns this run's counts."""
    key = hmac_key()
    log.info("Silver learners started")
    records_path, history_path = cfg.table_path(LAYER, RECORDS), cfg.table_path(LAYER, HISTORY)
    stats = dict.fromkeys(["bronze_rows", "duplicates", "records", "quarantined", "learners_rebuilt"], 0)

    def process(batch: DataFrame, _batch_id: int) -> None:
        new = batch.filter(F.col("_change_type") == "insert").drop(
            "_change_type", "_commit_version", "_commit_timestamp"
        ).localCheckpoint()
        bronze_rows = new.count()
        if bronze_rows == 0:
            return
        fresh = insert_new_records(spark, build_records(new, key), records_path).localCheckpoint()
        touched = fresh.filter(F.col("learner_id").isNotNull()).select("learner_id").distinct().localCheckpoint()
        learner_ids = [r["learner_id"] for r in touched.collect()]
        history = spark.read.format("delta").load(records_path).join(touched, "learner_id")
        if learner_ids:
            flag_ties(spark, touched, records_path)
        replace_histories(spark, build_versions(history).localCheckpoint(), learner_ids, history_path)

        record_rows = fresh.count()
        stats["bronze_rows"] += bronze_rows
        stats["duplicates"] += bronze_rows - record_rows
        stats["records"] += record_rows
        stats["quarantined"] += fresh.filter("is_quarantined").count()
        stats["learners_rebuilt"] += len(learner_ids)

    (
        spark.readStream.format("delta").option("readChangeFeed", "true")
        .load(cfg.table_path("bronze", "learners"))
        .writeStream.foreachBatch(process)
        .option("checkpointLocation", cfg.checkpoint_path(LAYER, HISTORY))
        .trigger(availableNow=True)
        .start()
        .awaitTermination()
    )

    from delta.tables import DeltaTable

    if DeltaTable.isDeltaTable(spark, history_path):
        history = spark.read.format("delta").load(history_path)
        stats["versions"], stats["current"] = history.count(), history.filter("is_current").count()
    else:
        stats["versions"] = stats["current"] = 0
    log.info("Silver learners finished")
    return stats


def main() -> None:  # pragma: no cover - thin CLI wrapper
    import argparse

    from kestrel.catalog import register_tables
    from kestrel.spark import build_spark

    parser = argparse.ArgumentParser(description="Build Silver learners (SCD2) from Bronze")
    parser.add_argument("--lakehouse", default="lakehouse")
    parser.add_argument("--env", default="dev", choices=["dev", "prod"])
    args = parser.parse_args()

    setup_logging()
    cfg = Config(landing_dir=Path("data"), lakehouse_dir=Path(args.lakehouse), env=args.env)
    log.info("Spark session init")
    spark = build_spark("kestrel-silver-learners")
    log.info("Spark started")
    try:
        run_silver_learners(spark, cfg)
        register_tables(spark, cfg, LAYER, [RECORDS, HISTORY])
        log.info("Silver learners tables registered")
    finally:
        spark.stop()
        log.info("Spark finished")


if __name__ == "__main__":  # pragma: no cover
    main()
