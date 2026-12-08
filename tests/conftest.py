"""Shared fixtures: local Spark + Delta session, expected Bronze data."""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

import pytest

# Spark workers must run the same interpreter as the driver (the venv),
# not whatever `python3` is first on PATH.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
# PySpark turns timestamps into local-time datetimes: pin the test process to UTC.
os.environ["TZ"] = "UTC"
time.tzset()

EXPECTED = Path(__file__).resolve().parent / "expected"


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    warehouse = tmp_path_factory.mktemp("warehouse")
    builder = (
        SparkSession.builder.master("local[1]")
        .appName("kestrel-tests")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.warehouse.dir", str(warehouse))
        .config("spark.ui.enabled", "false")
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def bronze_expected_summary() -> dict:
    return json.loads((EXPECTED / "bronze" / "summary.json").read_text(encoding="utf-8"))


@pytest.fixture(scope="session")
def bronze_expected_rows():
    """Loader: ``bronze_expected_rows("contacts")`` -> list of expected row dicts."""

    def load(table: str) -> list[dict]:
        path = EXPECTED / "bronze" / f"{table}.jsonl"
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]

    return load
