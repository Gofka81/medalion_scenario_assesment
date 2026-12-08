"""Bronze tests B-01 .. B-12 (see the test catalogue in the design doc)."""

from __future__ import annotations

import json
from collections import Counter

import pytest
from pyspark.sql.types import StringType

import generators as gen
from kestrel.bronze import run_bronze
from kestrel.config import Config

TABLES = ["learners", "sessions_cdc", "contacts"]


def read(spark, cfg, name):
    return spark.read.format("delta").load(cfg.table_path("bronze", name))


def rows(df):
    return [r.asDict() for r in df.collect()]


@pytest.fixture
def landing_cfg(tmp_path):
    """A fresh landing zone (copy of the real files) and an empty lakehouse."""
    landing = gen.copy_real_landing(tmp_path / "landing")
    return landing, Config(landing_dir=landing, lakehouse_dir=tmp_path / "lakehouse", env="dev")


@pytest.fixture(scope="module")
def loaded(spark, tmp_path_factory):
    """The real files loaded once; shared by the read-only tests."""
    base = tmp_path_factory.mktemp("bronze_real")
    landing = gen.copy_real_landing(base / "landing")
    cfg = Config(landing_dir=landing, lakehouse_dir=base / "lakehouse", env="dev")
    statuses = run_bronze(spark, cfg)
    return cfg, statuses


# B-01 ---------------------------------------------------------------------
@pytest.mark.parametrize("table", TABLES)
def test_b01_row_counts_match_source(spark, loaded, bronze_expected_summary, table):
    cfg, statuses = loaded
    expected = bronze_expected_summary[table]
    df = read(spark, cfg, table)
    assert df.count() == expected["row_count"]
    per_file = Counter(r["_source_file"] for r in df.select("_source_file").collect())
    assert per_file == {f["file"]: f["rows"] for f in expected["files"]}
    assert all(statuses[f["file"]] == "loaded" for f in expected["files"])


# B-02 ---------------------------------------------------------------------
@pytest.mark.parametrize("table", TABLES)
def test_b02_metadata_present_and_correct(spark, loaded, bronze_expected_summary, table):
    cfg, _ = loaded
    df = read(spark, cfg, table)
    meta = bronze_expected_summary[table]["metadata_columns"]
    assert set(meta) <= set(df.columns)
    for col in meta:
        assert df.filter(df[col].isNull()).count() == 0, f"{col} has nulls"
    hashes = {f["file"]: f["sha256"] for f in bronze_expected_summary[table]["files"]}
    got = {r["_source_file"]: r["_file_sha256"] for r in df.select("_source_file", "_file_sha256").distinct().collect()}
    assert got == hashes
    assert df.select("_run_id").distinct().count() == 1


@pytest.mark.parametrize("table", TABLES)
def test_b02_business_values_exactly_as_source(spark, loaded, bronze_expected_summary, bronze_expected_rows, table):
    """Multiset equality: duplicates in the source must stay duplicates in Bronze."""
    cfg, _ = loaded
    cols = bronze_expected_summary[table]["business_columns"] + ["_source_file"]
    got = Counter(tuple(r[c] for c in cols) for r in rows(read(spark, cfg, table).select(*cols)))
    want = Counter(tuple(r[c] for c in cols) for r in bronze_expected_rows(table))
    assert got == want


@pytest.mark.parametrize("table", TABLES)
def test_b02_raw_record_preserved(spark, loaded, bronze_expected_rows, table):
    cfg, _ = loaded
    got = [r["_raw"] for r in rows(read(spark, cfg, table).select("_raw"))]
    want = [r["_raw"] for r in bronze_expected_rows(table)]
    if table == "contacts":  # JSON element text: compare by meaning, not whitespace
        canon = lambda s: json.dumps(json.loads(s), sort_keys=True)  # noqa: E731
        got, want = [canon(s) for s in got], [canon(s) for s in want]
    assert Counter(got) == Counter(want)


# B-03 ---------------------------------------------------------------------
def test_b03_rerun_is_a_no_op(spark, landing_cfg, bronze_expected_summary):
    _, cfg = landing_cfg
    run_bronze(spark, cfg)
    before = {t: read(spark, cfg, t).count() for t in TABLES}
    second = run_bronze(spark, cfg)
    after = {t: read(spark, cfg, t).count() for t in TABLES}

    assert set(second.values()) == {"skipped"}
    assert before == after == {t: bronze_expected_summary[t]["row_count"] for t in TABLES}
    ledger = read(spark, cfg, "ingest_ledger")
    assert ledger.filter("status = 'loaded'").count() == 6


# B-11 ---------------------------------------------------------------------
def test_b11_ledger_times_and_files(spark, landing_cfg):
    from datetime import datetime, timezone

    landing, cfg = landing_cfg
    run_bronze(spark, cfg)
    ledger = rows(read(spark, cfg, "ingest_ledger"))
    for r in ledger:
        mtime = datetime.fromtimestamp((landing / r["file_name"]).stat().st_mtime, tz=timezone.utc)
        landed = r["file_landed_at"].replace(tzinfo=timezone.utc)  # session TZ is UTC
        assert abs((landed - mtime).total_seconds()) < 1
        assert r["loaded_at"] >= r["file_landed_at"]
    assert len({r["loaded_at"] for r in ledger}) == len(ledger)  # per file, not per run
    detail = spark.sql(f"DESCRIBE DETAIL delta.`{cfg.table_path('bronze', 'ingest_ledger')}`").first()
    assert detail["numFiles"] == len(ledger)  # one file per ledger append


# B-04 ---------------------------------------------------------------------
def test_b04_schema_change_kept(spark, loaded):
    cfg, _ = loaded
    df = read(spark, cfg, "contacts")
    assert "disposition_code" in df.columns
    early = df.filter("_page in ('1', '2')")
    late = df.filter("_page in ('3', '4')")
    assert early.filter("disposition_code is not null").count() == 0
    assert late.filter("disposition_code is not null").count() > 0


# B-05 ---------------------------------------------------------------------
def test_b05_empty_file_rejected(spark, landing_cfg, bronze_expected_summary):
    landing, cfg = landing_cfg
    run_bronze(spark, cfg)
    planted = gen.write_empty_file(landing)
    statuses = run_bronze(spark, cfg)

    assert statuses[planted["file"]] == "rejected_empty"
    for t in TABLES:
        assert read(spark, cfg, t).count() == bronze_expected_summary[t]["row_count"]
    ledger = read(spark, cfg, "ingest_ledger").filter(f"file_name = '{planted['file']}'")
    assert [r["status"] for r in ledger.collect()] == ["rejected_empty"]


# B-06 ---------------------------------------------------------------------
@pytest.mark.parametrize("table", TABLES)
def test_b06_no_type_inference(spark, loaded, bronze_expected_summary, table):
    cfg, _ = loaded
    df = read(spark, cfg, table)
    for col in bronze_expected_summary[table]["business_columns"]:
        assert isinstance(df.schema[col].dataType, StringType), f"{table}.{col} is {df.schema[col].dataType}"


def test_b06_dirty_values_untouched(spark, loaded):
    cfg, _ = loaded
    df = read(spark, cfg, "contacts")
    by_id = {r["contact_id"]: r for r in rows(df.filter("contact_id in ('CT000051', 'CT000044')"))}
    assert by_id["CT000051"]["wait_time_s"] == "11"     # was a JSON string
    assert by_id["CT000044"]["hold_time_s"] == "-45"    # negative kept for DQ
    assert by_id["CT000044"]["answered"] == "true"      # JSON boolean as text


# B-07 ---------------------------------------------------------------------
def test_b07_new_file_loaded_incrementally(spark, landing_cfg, bronze_expected_summary):
    landing, cfg = landing_cfg
    run_bronze(spark, cfg)
    planted = gen.write_new_cdc_file(landing)
    statuses = run_bronze(spark, cfg)

    assert statuses.pop(planted["file"]) == "loaded"
    assert set(statuses.values()) == {"skipped"}
    expected = bronze_expected_summary["sessions_cdc"]["row_count"] + planted["rows"]
    assert read(spark, cfg, "sessions_cdc").count() == expected


# B-08 ---------------------------------------------------------------------
def test_b08_redelivered_file_replaces_its_rows(spark, landing_cfg):
    landing, cfg = landing_cfg
    run_bronze(spark, cfg)
    planted = gen.redeliver_learners(landing)
    statuses = run_bronze(spark, cfg)

    assert statuses["learners.csv"] == "replaced"
    df = read(spark, cfg, "learners")
    assert df.count() == planted["rows"]  # 70, not 69 + 70
    assert df.filter(f"learner_id = '{planted['extra_learner_id']}'").count() == 1
    assert df.select("_file_sha256").distinct().count() == 1


# B-09 ---------------------------------------------------------------------
def test_b09_malformed_line_kept_with_raw(spark, landing_cfg):
    landing, cfg = landing_cfg
    planted = gen.write_malformed_cdc_file(landing)
    run_bronze(spark, cfg)

    df = read(spark, cfg, "sessions_cdc").filter(f"_source_file = '{planted['file']}'")
    assert df.count() == planted["rows"]
    bad = rows(df.filter(df["_raw"] == planted["bad_raw"]))
    assert len(bad) == 1
    assert bad[0]["op"] is None and bad[0]["session_id"] is None


# B-10 ---------------------------------------------------------------------
def test_b10_unknown_field_preserved_in_raw(spark, landing_cfg):
    landing, cfg = landing_cfg
    planted = gen.write_contacts_page_with_new_field(landing)
    run_bronze(spark, cfg)

    df = read(spark, cfg, "contacts").filter(f"contact_id = '{planted['contact_id']}'")
    [row] = rows(df)
    assert json.loads(row["_raw"])[planted["new_field"]] == planted["value"]
    assert row["_page"] == "5"


# B-12 ---------------------------------------------------------------------
def test_b12_tables_registered_by_name(spark, landing_cfg, bronze_expected_summary):
    from kestrel.catalog import register_tables

    _, cfg = landing_cfg
    run_bronze(spark, cfg)
    names = register_tables(spark, cfg, "bronze", TABLES)
    assert names == [f"kl_dev_bronze.{t}" for t in TABLES]
    for t in TABLES:
        assert spark.table(f"kl_dev_bronze.{t}").count() == bronze_expected_summary[t]["row_count"]
    # idempotent: registering again changes nothing
    assert register_tables(spark, cfg, "bronze", TABLES) == names


# B-13 ---------------------------------------------------------------------
@pytest.mark.parametrize("table", TABLES)
def test_b13_change_data_feed_enabled(spark, loaded, table):
    cfg, _ = loaded
    detail = spark.sql(f"DESCRIBE DETAIL delta.`{cfg.table_path('bronze', table)}`").first()
    assert detail["properties"].get("delta.enableChangeDataFeed") == "true"


# B-14 ---------------------------------------------------------------------
def test_b14_relative_paths_work(spark, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    gen.copy_real_landing(tmp_path / "landing")
    cfg = Config(landing_dir="landing", lakehouse_dir="lakehouse", env="dev")
    statuses = run_bronze(spark, cfg)
    assert set(statuses.values()) == {"loaded"}
    assert cfg.table_path("bronze", "learners").startswith(str(tmp_path.resolve()))
