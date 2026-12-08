"""Run all layers in order in one Spark session: Bronze → Silver → Gold."""

from __future__ import annotations

import argparse
from pathlib import Path

from kestrel.bronze import run_bronze
from kestrel.catalog import register_tables
from kestrel.config import Config
from kestrel.gold import TABLES as GOLD_TABLES
from kestrel.gold import run_gold
from kestrel.log import get_logger, setup_logging
from kestrel.silver_contacts import run_silver_contacts
from kestrel.silver_learners import hmac_key, run_silver_learners
from kestrel.silver_sessions import run_silver_sessions
from kestrel.spark import build_spark

log = get_logger(__name__)

BRONZE_TABLES = ["learners", "sessions_cdc", "contacts", "ingest_ledger"]
SILVER_TABLES = ["session_events", "sessions", "learner_records", "learners", "contacts"]


def run_all(spark, cfg: Config) -> None:
    run_bronze(spark, cfg)
    register_tables(spark, cfg, "bronze", BRONZE_TABLES)
    run_silver_sessions(spark, cfg)
    run_silver_learners(spark, cfg)
    run_silver_contacts(spark, cfg)
    register_tables(spark, cfg, "silver", SILVER_TABLES)
    run_gold(spark, cfg)
    register_tables(spark, cfg, "gold", GOLD_TABLES)


def main() -> None:  # pragma: no cover - thin CLI wrapper
    parser = argparse.ArgumentParser(description="Run Bronze, Silver and Gold")
    parser.add_argument("--landing", default="data")
    parser.add_argument("--lakehouse", default="lakehouse")
    parser.add_argument("--env", default="dev", choices=["dev", "prod"])
    args = parser.parse_args()

    setup_logging()
    hmac_key()  # fail before starting Spark if the pseudonymisation key is missing
    cfg = Config(landing_dir=Path(args.landing), lakehouse_dir=Path(args.lakehouse), env=args.env)
    log.info("Spark session init")
    spark = build_spark("kestrel-pipeline")
    log.info("Spark started")
    try:
        run_all(spark, cfg)
        log.info("Pipeline finished")
    finally:
        spark.stop()
        log.info("Spark finished")


if __name__ == "__main__":  # pragma: no cover
    main()
