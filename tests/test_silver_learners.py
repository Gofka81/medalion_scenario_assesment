"""Silver learners tests L-01 .. L-16 and DQ D-07 .. D-10 (see the test catalogue in the design doc)."""

from __future__ import annotations

import hashlib
import hmac
import json
from collections import Counter
from datetime import date, datetime
from pathlib import Path

import pytest
from pyspark.sql import functions as F

import generators as gen
from generators import TEST_HMAC_KEY, VALID_REF, learner
from kestrel.bronze import run_bronze
from kestrel.config import Config
from kestrel.silver_learners import run_silver_learners

EXPECTED = Path(__file__).resolve().parent / "expected" / "silver"
RAW_COLUMNS = {"learner_ref", "guardian_phone", "first_name", "last_name", "postcode", "_raw"}


def tok(value):
    return hmac.new(TEST_HMAC_KEY.encode(), value.encode(), hashlib.sha256).hexdigest()


@pytest.fixture(autouse=True)
def hmac_key(monkeypatch):
    monkeypatch.setenv("KESTREL_HMAC_KEY", TEST_HMAC_KEY)


@pytest.fixture
def cfg(tmp_path):
    return Config(landing_dir=tmp_path / "landing", lakehouse_dir=tmp_path / "lakehouse", env="dev")


def write_bronze(spark, cfg, rows, source_file="learners_test.csv"):
    from delta.tables import DeltaTable

    bronze = gen.bronze_learner_rows(rows, source_file)
    df = spark.createDataFrame(bronze, schema=",".join(f"{c} string" for c in bronze[0])).withColumn(
        "_ingested_at", F.current_timestamp()
    )
    path = cfg.table_path("bronze", "learners")
    DeltaTable.createIfNotExists(spark).location(path).addColumns(df.schema).property(
        "delta.enableChangeDataFeed", "true"
    ).execute()
    df.write.format("delta").mode("append").save(path)


def run(spark, cfg, rows, **kw):
    write_bronze(spark, cfg, rows, **kw)
    return run_silver_learners(spark, cfg)


def versions(spark, cfg, learner_id="L0001"):
    df = spark.read.format("delta").load(cfg.table_path("silver", "learners"))
    rows = [r.asDict() for r in df.collect() if learner_id is None or r["learner_id"] == learner_id]
    return sorted(rows, key=lambda r: (r["learner_id"], r["valid_from"]))


def records(spark, cfg):
    return [r.asDict() for r in spark.read.format("delta").load(cfg.table_path("silver", "learner_records")).collect()]


def ts(value):
    return datetime.fromisoformat(value)


# L-02 ---------------------------------------------------------------------
def test_l02_format_only_phone_change_opens_no_version(spark, cfg):
    run(spark, cfg, [learner(updated_at="2026-01-10 10:00:00", guardian_phone="07397615846"),
                     learner(updated_at="2026-02-10 10:00:00", guardian_phone="07397 615846"),
                     learner(updated_at="2026-03-10 10:00:00", guardian_phone="+447397615846")])
    [v] = versions(spark, cfg)
    assert v["guardian_phone_token"] == tok("+447397615846")
    assert v["valid_from"] == ts("2026-01-10 10:00:00") and v["is_current"] is True


# L-03 ---------------------------------------------------------------------
@pytest.mark.parametrize("change", [{"postcode": "M1 1AE"}, {"school_code": "200002"},
                                    {"date_of_birth": "2015-05-02"}, {"learner_ref": "4010232137"}])
def test_l03_tracked_change_opens_a_version(spark, cfg, change):
    run(spark, cfg, [learner(updated_at="2026-01-10 10:00:00"),
                     learner(updated_at="2026-02-10 10:00:00", **change)])
    old, new = versions(spark, cfg)
    assert old["valid_to"] == new["valid_from"] == ts("2026-02-10 10:00:00")
    assert (old["is_current"], new["is_current"], new["valid_to"]) == (False, True, None)


# L-04 ---------------------------------------------------------------------
def test_l04_two_updated_at_formats_are_one_record(spark, cfg):
    stats = run(spark, cfg, [learner(updated_at="2026-04-13 15:16:00"),
                             learner(updated_at="2026-04-13T15:16:00Z")])
    assert stats["duplicates"] == 1 and len(records(spark, cfg)) == 1
    [v] = versions(spark, cfg)
    assert v["valid_from"] == ts("2026-04-13 15:16:00")  # no-zone value read as UTC


# L-05 ---------------------------------------------------------------------
def test_l05_no_raw_identifiers_or_names(spark, cfg):
    run(spark, cfg, [learner()])
    for table in ("learner_records", "learners"):
        cols = set(spark.read.format("delta").load(cfg.table_path("silver", table)).columns)
        assert not cols & RAW_COLUMNS, (table, cols & RAW_COLUMNS)


# L-06 ---------------------------------------------------------------------
def test_l06_ref_normalised_before_hashing(spark, cfg):
    run(spark, cfg, [learner("L0001", learner_ref="491 827 6113"), learner("L0002", learner_ref=VALID_REF)])
    a, b = versions(spark, cfg, None)
    assert a["learner_ref_token"] == b["learner_ref_token"] == tok(VALID_REF)


# L-07 ---------------------------------------------------------------------
@pytest.mark.parametrize("ref", [None, "7561141085", "12345"])
def test_l07_invalid_or_missing_ref_warned(spark, cfg, ref):
    stats = run(spark, cfg, [learner(learner_ref=ref)])
    [r] = records(spark, cfg)
    assert r["dq_warnings"] == ["learner_ref_valid"] and r["is_quarantined"] is False
    assert stats["quarantined"] == 0
    [v] = versions(spark, cfg)
    assert v["learner_ref_token"] is None


# L-16 ---------------------------------------------------------------------
def test_l16_invalid_ref_keeps_last_valid_token(spark, cfg):
    run(spark, cfg, [learner(updated_at="2026-01-10 10:00:00", learner_ref=VALID_REF),
                     learner(updated_at="2026-03-10 10:00:00", learner_ref="4918276114")])
    [v] = versions(spark, cfg)
    assert v["learner_ref_token"] == tok(VALID_REF)
    assert sum("learner_ref_valid" in r["dq_warnings"] for r in records(spark, cfg)) == 1


# L-08 ---------------------------------------------------------------------
def test_l08_case_and_spacing_change_opens_no_version(spark, cfg):
    run(spark, cfg, [learner(updated_at="2026-01-10 10:00:00", postcode="SW1A 1AA"),
                     learner(updated_at="2026-02-10 10:00:00", postcode=" sw1a1aa "),
                     learner(updated_at="2026-03-10 10:00:00", postcode="SW1A 2BB")])  # same district
    [v] = versions(spark, cfg)
    assert v["postcode_district"] == "SW1A"


# L-09 ---------------------------------------------------------------------
def test_l09_late_record_inserted_in_the_middle_of_history(spark, cfg):
    run(spark, cfg, [learner(updated_at="2026-01-10 10:00:00", school_code="A"),
                     learner(updated_at="2026-03-10 10:00:00", school_code="A")])
    assert len(versions(spark, cfg)) == 1
    run(spark, cfg, [learner(updated_at="2026-02-10 10:00:00", school_code="B")], source_file="late.csv")
    got = [(v["school_code"], v["valid_from"], v["valid_to"], v["is_current"]) for v in versions(spark, cfg)]
    assert got == [
        ("A", ts("2026-01-10 10:00:00"), ts("2026-02-10 10:00:00"), False),
        ("B", ts("2026-02-10 10:00:00"), ts("2026-03-10 10:00:00"), False),
        ("A", ts("2026-03-10 10:00:00"), None, True),
    ]


# L-10 ---------------------------------------------------------------------
def test_l10_rerun_reads_nothing(spark, cfg):
    first = run(spark, cfg, [learner(), learner(updated_at="2026-02-10 10:00:00", school_code="200002")])
    state = versions(spark, cfg)
    second = run_silver_learners(spark, cfg)
    assert first["bronze_rows"] == 2 and second["bronze_rows"] == 0
    assert versions(spark, cfg) == state


# L-11 ---------------------------------------------------------------------
def test_l11_duplicate_in_a_later_file_stored_once(spark, cfg):
    run(spark, cfg, [learner()])
    second = run(spark, cfg, [learner()], source_file="resent.csv")
    assert second["bronze_rows"] == 1 and second["duplicates"] == 1
    assert len(records(spark, cfg)) == 1 and len(versions(spark, cfg)) == 1


# L-12 ---------------------------------------------------------------------
def test_l12_same_updated_at_different_values_last_loaded_wins(spark, cfg):
    run(spark, cfg, [learner(school_code="100001")])
    run(spark, cfg, [learner(school_code="300003")], source_file="later.csv")
    assert all("updated_at_tie" in r["dq_warnings"] for r in records(spark, cfg))
    [v] = versions(spark, cfg)
    assert v["school_code"] == "300003"


# L-13 ---------------------------------------------------------------------
@pytest.mark.parametrize("phone", ["07123456789", "07123 456789", "+447123456789", "+44 7123 456789", "00447123456789"])
def test_l13_phone_token_matches_contacts_form(spark, cfg, phone):
    run(spark, cfg, [learner(guardian_phone=phone)])
    [v] = versions(spark, cfg)
    assert v["guardian_phone_token"] == tok("+447123456789")


# L-14 ---------------------------------------------------------------------
def test_l14_missing_hmac_key_fails_before_writing(spark, cfg, monkeypatch):
    write_bronze(spark, cfg, [learner()])
    monkeypatch.delenv("KESTREL_HMAC_KEY")
    with pytest.raises(Exception, match="KESTREL_HMAC_KEY"):
        run_silver_learners(spark, cfg)
    assert not Path(cfg.table_path("silver", "learner_records")).exists()


# L-15 ---------------------------------------------------------------------
def test_l15_types(spark, cfg):
    run(spark, cfg, [learner()])
    [v] = versions(spark, cfg)
    assert isinstance(v["date_of_birth"], date) and v["date_of_birth"] == date(2015, 5, 1)
    assert isinstance(v["valid_from"], datetime) and isinstance(v["is_current"], bool)
    [r] = records(spark, cfg)
    assert isinstance(r["dq_failed_rules"], list) and isinstance(r["dq_warnings"], list)


# DQ D-07 .. D-10 ----------------------------------------------------------
@pytest.mark.parametrize("row, rule", [
    (learner(learner_id=None), "learner_id_not_null"),
    (learner(updated_at="not a date"), "updated_at_valid"),
], ids=["D-07", "D-08"])
def test_quarantine_rules(spark, cfg, row, rule):
    stats = run(spark, cfg, [row])
    [r] = records(spark, cfg)
    assert r["dq_failed_rules"] == [rule] and r["is_quarantined"] is True
    assert stats["quarantined"] == 1
    assert versions(spark, cfg, None) == []


@pytest.mark.parametrize("row, rule, column", [
    (learner(updated_at="2026-10-04 00:00:00"), "updated_at_date_only", None),
    (learner(guardian_phone="12345"), "guardian_phone_valid", "guardian_phone_token"),
], ids=["D-09", "D-10"])
def test_warning_rules(spark, cfg, row, rule, column):
    run(spark, cfg, [row])
    [r] = records(spark, cfg)
    assert r["dq_warnings"] == [rule] and r["is_quarantined"] is False
    [v] = versions(spark, cfg)
    if column:
        assert v[column] is None


# Real data: L-01 and reconciliation ---------------------------------------
@pytest.fixture(scope="module")
def real(spark, tmp_path_factory):
    import os

    os.environ["KESTREL_HMAC_KEY"] = TEST_HMAC_KEY
    root = tmp_path_factory.mktemp("real_learners")
    cfg = Config(landing_dir=gen.copy_real_landing(root / "landing"), lakehouse_dir=root / "lakehouse", env="dev")
    run_bronze(spark, cfg)
    stats = run_silver_learners(spark, cfg)
    return cfg, stats


def test_l01_one_current_row_per_learner_no_overlap(spark, real):
    cfg, _ = real
    rows = versions(spark, cfg, None)
    assert Counter(r["learner_id"] for r in rows if r["is_current"]) == Counter({lid: 1 for lid in {r["learner_id"] for r in rows}})
    for a, b in zip(rows, rows[1:]):
        if a["learner_id"] == b["learner_id"]:
            assert a["valid_to"] == b["valid_from"] and a["valid_from"] < b["valid_from"]


def test_real_data_matches_expected(spark, real):
    cfg, stats = real
    summary = json.loads((EXPECTED / "learners_summary.json").read_text())
    assert {k: stats[k] for k in ("bronze_rows", "duplicates", "records", "quarantined")} == {
        k: summary[k] for k in ("bronze_rows", "duplicates", "records", "quarantined")}

    def fmt(v):
        return v.strftime("%Y-%m-%d %H:%M:%S") if isinstance(v, datetime) else v.isoformat() if isinstance(v, date) else v

    got = [{k: fmt(v) for k, v in r.items()} for r in versions(spark, cfg, None)]
    expected = [json.loads(line) for line in (EXPECTED / "learners.jsonl").read_text().splitlines()]
    assert [{k: r[k] for k in expected[0]} for r in got] == expected


def test_real_data_flags_match_expected(spark, real):
    cfg, _ = real
    expected = [json.loads(line) for line in (EXPECTED / "learner_records_flagged.jsonl").read_text().splitlines()]
    got = sorted(({"learner_id": r["learner_id"], "updated_at": r["updated_at"].strftime("%Y-%m-%d %H:%M:%S"),
                   "dq_failed_rules": r["dq_failed_rules"], "dq_warnings": sorted(r["dq_warnings"])}
                  for r in records(spark, cfg) if r["dq_failed_rules"] or r["dq_warnings"]),
                 key=lambda r: r["learner_id"])
    assert got == [{**e, "dq_warnings": sorted(e["dq_warnings"])} for e in expected]
