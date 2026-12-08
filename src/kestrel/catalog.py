"""Register path-based Delta tables by name (local stand-in for Unity Catalog)."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession

from kestrel.config import Config


def database_name(cfg: Config, layer: str) -> str:
    return f"{cfg.catalog}_{layer}"  # kl_dev_bronze


def register_tables(spark: SparkSession, cfg: Config, layer: str, tables: list[str]) -> list[str]:
    """Create or re-point <catalog>_<layer>.<table> for each existing Delta folder."""
    from delta.tables import DeltaTable

    db = database_name(cfg, layer)
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {db}")
    registered = []
    for table in tables:
        location = Path(cfg.table_path(layer, table)).resolve()
        if not DeltaTable.isDeltaTable(spark, str(location)):
            continue  # nothing written yet for this table
        name = f"{db}.{table}"
        if spark.catalog.tableExists(name):
            current = spark.sql(f"DESCRIBE DETAIL {name}").first()["location"]
            if Path(current.removeprefix("file:")).resolve() == location:
                registered.append(name)
                continue
            spark.sql(f"DROP TABLE {name}")  # external table: metadata only, data untouched
        spark.sql(f"CREATE TABLE {name} USING DELTA LOCATION '{location}'")
        registered.append(name)
    return registered
