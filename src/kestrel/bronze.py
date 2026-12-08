"""Bronze ingestion: raw all-string tables, ledger-based incremental and idempotent loads."""

from __future__ import annotations

import hashlib
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType
from pyspark.sql.window import Window

from kestrel import schemas
from kestrel.catalog import register_tables
from kestrel.config import Config
from kestrel.log import get_logger, setup_logging

log = get_logger(__name__)

LAYER = "bronze"
LEDGER = "ingest_ledger"

LEDGER_SCHEMA = StructType([
    StructField("source", StringType(), False),
    StructField("file_name", StringType(), False),
    StructField("file_sha256", StringType(), False),
    StructField("row_count", LongType(), False),
    StructField("run_id", StringType(), False),
    StructField("status", StringType(), False),
    StructField("file_landed_at", TimestampType(), False),  # file arrived in landing (mtime)
    StructField("loaded_at", TimestampType(), False),       # this file written to Bronze
])

# Statuses that mean "this file's rows are in the table".
LANDED = ("loaded", "replaced")


# --- Readers: business columns (strings) + envelope columns + _raw --------
def read_learners(spark: SparkSession, path: Path) -> DataFrame:
    """CSV read as text lines (keeps _raw), parsed with the explicit schema; header must match."""
    header = ",".join(schemas.LEARNER_COLUMNS)
    first_line = path.read_text(encoding="utf-8").split("\n", 1)[0].strip()
    if first_line and first_line != header:
        raise ValueError(f"{path.name}: header {first_line!r} does not match the learners contract")
    lines = spark.read.text(str(path)).filter((F.trim("value") != "") & (F.col("value") != header))
    ddl = ", ".join(f"`{c}` STRING" for c in schemas.LEARNER_COLUMNS)
    parsed = F.from_csv("value", ddl)
    return (
        lines.select(parsed.alias("r"), F.col("value").alias("_raw"))
        .select(*[F.col(f"r.{c}").alias(c) for c in schemas.LEARNER_COLUMNS], "_raw")
    )


def read_sessions(spark: SparkSession, path: Path) -> DataFrame:
    """JSON Lines read as text; a malformed line is kept with nulls and its _raw."""
    lines = spark.read.text(str(path)).filter(F.trim("value") != "")
    parsed = F.from_json("value", schemas.SESSION_SCHEMA)
    return (
        lines.select(parsed.alias("r"), F.col("value").alias("_raw"))
        .select(*[F.col(f"r.{c}").alias(c) for c in schemas.SESSION_COLUMNS], "_raw")
    )


def read_contacts(spark: SparkSession, path: Path) -> DataFrame:
    """One API page: explode ``data`` to one row per record, keep the envelope."""
    page = spark.read.text(str(path), wholetext=True)
    envelope = page.select(F.from_json("value", schemas.CONTACT_ENVELOPE_SCHEMA).alias("e"))
    records = envelope.select(
        F.explode_outer("e.data").alias("_raw"),
        F.col("e.page").alias("_page"),
        F.col("e.page_size").alias("_page_size"),
        F.col("e.next_page_token").alias("_next_page_token"),
    ).filter(F.col("_raw").isNotNull())
    parsed = F.from_json("_raw", schemas.CONTACT_SCHEMA)
    return records.select(
        parsed.alias("r"), "_page", "_page_size", "_next_page_token", "_raw"
    ).select(
        *[F.col(f"r.{c}").alias(c) for c in schemas.CONTACT_COLUMNS],
        *schemas.CONTACT_ENVELOPE_COLUMNS,
        "_raw",
    )


@dataclass(frozen=True)
class Source:
    table: str
    pattern: str
    reader: Callable[[SparkSession, Path], DataFrame]


SOURCES = [
    Source("learners", "learners*.csv", read_learners),
    Source("sessions_cdc", "sessions_cdc*.jsonl", read_sessions),
    Source("contacts", "contacts_page_*.json", read_contacts),
]


# --- Ledger ---------------------------------------------------------------
def _table_exists(spark: SparkSession, path: str) -> bool:
    from delta.tables import DeltaTable

    return DeltaTable.isDeltaTable(spark, path)


def _landed_hashes(spark: SparkSession, cfg: Config) -> dict[str, str]:
    """Latest landed hash per file name."""
    path = cfg.table_path(LAYER, LEDGER)
    if not _table_exists(spark, path):
        return {}
    latest = Window.partitionBy("file_name").orderBy(F.col("loaded_at").desc())
    rows = (
        spark.read.format("delta").load(path)
        .filter(F.col("status").isin(*LANDED))
        .withColumn("rn", F.row_number().over(latest))
        .filter("rn = 1")
        .select("file_name", "file_sha256")
        .collect()
    )
    return {r["file_name"]: r["file_sha256"] for r in rows}


def _record(spark: SparkSession, cfg: Config, entries: list[tuple]) -> None:
    if entries:
        # coalesce(1): a 1-row append would otherwise write one file per
        # local core partition; Delta appends never rewrite old files.
        spark.createDataFrame(entries, LEDGER_SCHEMA).coalesce(1).write.format("delta").mode("append").save(
            cfg.table_path(LAYER, LEDGER)
        )


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


# --- Run ------------------------------------------------------------------
def _write_file_rows(spark: SparkSession, df: DataFrame, path: str, file_name: str) -> None:
    from delta.tables import DeltaTable

    # Change Data Feed lets Silver read only new rows, including rows re-written by replaceWhere.
    DeltaTable.createIfNotExists(spark).location(path).addColumns(df.schema).property(
        "delta.enableChangeDataFeed", "true"
    ).execute()
    escaped = file_name.replace("'", "''")
    df.write.format("delta").mode("overwrite").option("replaceWhere", f"_source_file = '{escaped}'").save(path)


def run_bronze(spark: SparkSession, cfg: Config) -> dict[str, str]:
    """Load every new or changed landing file. Returns ``{file_name: status}``."""
    run_id = str(uuid.uuid4())
    log.info("Bronze started")
    statuses = _run_files(spark, cfg, run_id)
    log.info("Bronze finished")
    return statuses


def _run_files(spark: SparkSession, cfg: Config, run_id: str) -> dict[str, str]:
    landed = _landed_hashes(spark, cfg)
    statuses: dict[str, str] = {}

    for source in SOURCES:
        table_path = cfg.table_path(LAYER, source.table)
        for file in sorted(cfg.landing_dir.glob(source.pattern)):
            sha = _sha256(file)
            landed_at = datetime.fromtimestamp(file.stat().st_mtime, tz=timezone.utc)
            ingested_at = datetime.now(timezone.utc)
            if landed.get(file.name) == sha:
                log.info("%s skipped", file.name)
                statuses[file.name] = "skipped"
                continue

            df = source.reader(spark, file).select(
                "*",
                F.lit(file.name).alias("_source_file"),
                F.lit(sha).alias("_file_sha256"),
                F.lit(ingested_at).cast("timestamp").alias("_ingested_at"),
                F.lit(run_id).alias("_run_id"),
            ).cache()
            row_count = df.count()

            if row_count == 0:
                status = "rejected_empty"
            else:
                _write_file_rows(spark, df, table_path, file.name)
                status = "replaced" if file.name in landed else "loaded"
            df.unpersist()

            # Ledger is committed only after the data write succeeded.
            _record(spark, cfg, [(
                source.table, file.name, sha, row_count, run_id, status, landed_at, datetime.now(timezone.utc),
            )])
            statuses[file.name] = status
            log.info("%s %s", file.name, status)

    return statuses


def main() -> None:  # pragma: no cover - thin CLI wrapper
    import argparse

    from kestrel.spark import build_spark

    parser = argparse.ArgumentParser(description="Load landing files into Bronze")
    parser.add_argument("--landing", default="data")
    parser.add_argument("--lakehouse", default="lakehouse")
    parser.add_argument("--env", default="dev", choices=["dev", "prod"])
    args = parser.parse_args()

    setup_logging()
    cfg = Config(landing_dir=Path(args.landing), lakehouse_dir=Path(args.lakehouse), env=args.env)
    log.info("Spark session init")
    spark = build_spark("kestrel-bronze")
    log.info("Spark started")
    try:
        run_bronze(spark, cfg)
        register_tables(spark, cfg, LAYER, [s.table for s in SOURCES] + [LEDGER])
        log.info("Bronze tables registered")
    finally:
        spark.stop()
        log.info("Spark finished")


if __name__ == "__main__":  # pragma: no cover
    main()
