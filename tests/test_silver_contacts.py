"""Silver contacts tests C-01 .. C-09 (see the test catalogue in the design doc)."""

from __future__ import annotations

import hashlib
import hmac
import json
from datetime import datetime
from pathlib import Path

import pytest
from pyspark.sql import functions as F

import generators as gen
from generators import TEST_HMAC_KEY, contact
from kestrel.bronze import run_bronze
from kestrel.config import Config
from kestrel.silver_contacts import run_silver_contacts

EXPECTED = Path(__file__).resolve().parent / "expected" / "gold"


def tok(value):
    return hmac.new(TEST_HMAC_KEY.encode(), value.encode(), hashlib.sha256).hexdigest()


@pytest.fixture(autouse=True)
def hmac_key(monkeypatch):
    monkeypatch.setenv("KESTREL_HMAC_KEY", TEST_HMAC_KEY)


@pytest.fixture
def cfg(tmp_path):
    return Config(landing_dir=tmp_path / "landing", lakehouse_dir=tmp_path / "lakehouse", env="dev")


def write_bronze(spark, cfg, rows, source_file="contacts_page_test.json"):
    from delta.tables import DeltaTable

    bronze = gen.bronze_contact_rows(rows, source_file)
    df = spark.createDataFrame(bronze, schema=",".join(f"{c} string" for c in bronze[0])).withColumn(
        "_ingested_at", F.current_timestamp()
    )
    path = cfg.table_path("bronze", "contacts")
    DeltaTable.createIfNotExists(spark).location(path).addColumns(df.schema).property(
        "delta.enableChangeDataFeed", "true"
    ).execute()
    df.write.format("delta").mode("append").save(path)


def run(spark, cfg, rows, **kw):
    write_bronze(spark, cfg, rows, **kw)
    return run_silver_contacts(spark, cfg)


def contacts(spark, cfg):
    df = spark.read.format("delta").load(cfg.table_path("silver", "contacts"))
    return {r["contact_id"]: r.asDict() for r in df.collect()}


# C-01 ---------------------------------------------------------------------
def test_c01_negative_duration_warned_not_quarantined(spark, cfg):
    run(spark, cfg, [contact(hold_time_s="-45")])
    row = contacts(spark, cfg)["CT1"]
    assert row["dq_warnings"] == ["durations_non_negative"] and row["is_quarantined"] is False
    assert row["hold_time_s"] == -45  # kept as sent; Gold leaves it out of handle time


# C-02 ---------------------------------------------------------------------
def test_c02_types(spark, cfg):
    run(spark, cfg, [contact(wait_time_s="11", answered="true", abandoned="false")])
    row = contacts(spark, cfg)["CT1"]
    assert row["wait_time_s"] == 11 and row["talk_time_s"] == 100
    assert row["answered"] is True and row["abandoned"] is False
    assert row["started_at"] == datetime(2026, 11, 3, 10, 0)
    assert row["dq_warnings"] == []


# C-03 ---------------------------------------------------------------------
def test_c03_repeat_across_pages_later_page_wins(spark, cfg):
    stats = run(spark, cfg, [contact(page="2"), contact(page="3", disposition_code="Billing query")])
    assert stats["bronze_rows"] == 2 and stats["duplicates"] == 1
    [row] = contacts(spark, cfg).values()
    assert row["disposition_code"] == "Billing query"


# C-04 ---------------------------------------------------------------------
def test_c04_null_contact_id_quarantined(spark, cfg):
    stats = run(spark, cfg, [contact(contact_id=None)])
    [row] = contacts(spark, cfg).values()
    assert row["dq_failed_rules"] == ["contact_id_not_null"] and row["is_quarantined"] is True
    assert stats["quarantined"] == 1


# C-05 ---------------------------------------------------------------------
def test_c05_started_at_offset_formats(spark, cfg):
    run(spark, cfg, [contact("CT1", started_at="2026-11-05T12:20:18+00:00"),
                     contact("CT2", started_at="2026-10-05T12:20:18+01:00"),
                     contact("CT3", started_at="2026-11-05T12:20:18Z")])
    rows = contacts(spark, cfg)
    assert rows["CT1"]["started_at"] == rows["CT3"]["started_at"] == datetime(2026, 11, 5, 12, 20, 18)
    assert rows["CT2"]["started_at"] == datetime(2026, 10, 5, 11, 20, 18)


# C-06 ---------------------------------------------------------------------
@pytest.mark.parametrize("phone", ["+447123456789", "07123 456789"])
def test_c06_phone_token_matches_learners(spark, cfg, phone):
    run(spark, cfg, [contact(phone_number=phone)])
    row = contacts(spark, cfg)["CT1"]
    assert row["phone_token"] == tok("+447123456789")
    assert "phone_number" not in row


# C-07 ---------------------------------------------------------------------
def test_c07_incremental_and_rerun(spark, cfg):
    first = run(spark, cfg, [contact("CT1")])
    second = run(spark, cfg, [contact("CT2")], source_file="contacts_page_next.json")
    third = run_silver_contacts(spark, cfg)
    assert (first["bronze_rows"], second["bronze_rows"], third["bronze_rows"]) == (1, 1, 0)
    assert set(contacts(spark, cfg)) == {"CT1", "CT2"}


# C-08 ---------------------------------------------------------------------
def test_c08_sl_flag_disagreeing_with_wait_warned(spark, cfg):
    run(spark, cfg, [contact(wait_time_s="45", within_sl_threshold="true")])
    assert contacts(spark, cfg)["CT1"]["dq_warnings"] == ["sl_flag_consistent"]


# C-09 ---------------------------------------------------------------------
def test_c09_real_data_matches_expected(spark, tmp_path):
    cfg = Config(landing_dir=gen.copy_real_landing(tmp_path / "landing"), lakehouse_dir=tmp_path / "lakehouse")
    run_bronze(spark, cfg)
    stats = run_silver_contacts(spark, cfg)
    expected = json.loads((EXPECTED / "summary.json").read_text())["contacts"]
    assert {k: stats[k] for k in ("bronze_rows", "duplicates", "contacts", "quarantined")} == {
        k: expected[k] for k in ("bronze_rows", "duplicates", "contacts", "quarantined")}
    flagged = sorted(({"contact_id": r["contact_id"], "dq_failed_rules": r["dq_failed_rules"],
                       "dq_warnings": r["dq_warnings"]}
                      for r in contacts(spark, cfg).values() if r["dq_failed_rules"] or r["dq_warnings"]),
                     key=lambda r: r["contact_id"])
    assert flagged == expected["flagged"]
