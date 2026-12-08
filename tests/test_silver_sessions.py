"""Silver sessions tests S-01 .. S-13 and DQ D-01 .. D-06 (see the test catalogue in the design doc)."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pytest
from pyspark.sql import functions as F

import generators as gen
from generators import cdc
from kestrel.bronze import run_bronze
from kestrel.config import Config
from kestrel.silver_sessions import run_silver_sessions

EXPECTED = Path(__file__).resolve().parent / "expected" / "silver"


def write_bronze(spark, cfg, events, source_file="sessions_cdc_test.jsonl"):
    from delta.tables import DeltaTable

    rows = gen.bronze_session_rows(events, source_file)
    df = spark.createDataFrame(rows, schema=",".join(f"{c} string" for c in rows[0])).withColumn(
        "_ingested_at", F.current_timestamp()
    )
    path = cfg.table_path("bronze", "sessions_cdc")
    DeltaTable.createIfNotExists(spark).location(path).addColumns(df.schema).property(
        "delta.enableChangeDataFeed", "true"
    ).execute()
    df.write.format("delta").mode("append").save(path)


def sessions(spark, cfg):
    df = spark.read.format("delta").load(cfg.table_path("silver", "sessions"))
    return {r["session_id"]: r.asDict() for r in df.collect()}


def events(spark, cfg):
    df = spark.read.format("delta").load(cfg.table_path("silver", "session_events"))
    return [r.asDict() for r in df.collect()]


def quarantine(spark, cfg):
    return [e for e in events(spark, cfg) if e["is_quarantined"]]


@pytest.fixture
def cfg(tmp_path):
    return Config(landing_dir=tmp_path / "landing", lakehouse_dir=tmp_path / "lakehouse", env="dev")


def run(spark, cfg, events, **kw):
    write_bronze(spark, cfg, events, **kw)
    return run_silver_sessions(spark, cfg)


# S-01 ---------------------------------------------------------------------
def test_s01_duplicate_event_applied_once(spark, cfg):
    stats = run(spark, cfg, [cdc("c", "S1", 10), cdc("c", "S1", 10)])
    assert stats["duplicates"] == 1
    assert len(sessions(spark, cfg)) == 1


# S-02 ---------------------------------------------------------------------
def test_s02_update_before_create(spark, cfg):
    run(spark, cfg, [cdc("u", "S1", 20, status="Attended"), cdc("c", "S1", 10)])
    row = sessions(spark, cfg)["S1"]
    assert (row["status"], row["lsn"], row["last_op"]) == ("Attended", 20, "u")


# S-03 ---------------------------------------------------------------------
def test_s03_late_older_update_after_delete(spark, cfg):
    run(spark, cfg, [cdc("c", "S1", 10), cdc("d", "S1", 30)])
    run(spark, cfg, [cdc("u", "S1", 20, status="Attended")], source_file="late.jsonl")
    row = sessions(spark, cfg)["S1"]
    assert row["is_deleted"] is True and row["lsn"] == 30


# S-04 ---------------------------------------------------------------------
def test_s04_delete_keeps_last_known_values(spark, cfg):
    run(spark, cfg, [cdc("c", "S1", 10, tutor_id="T007"), cdc("d", "S1", 20)])
    row = sessions(spark, cfg)["S1"]
    assert row["is_deleted"] is True
    assert (row["tutor_id"], row["status"]) == ("T007", "Booked")


def test_s04_delete_across_runs_keeps_last_known_values(spark, cfg):
    run(spark, cfg, [cdc("c", "S1", 10, tutor_id="T007")])
    run(spark, cfg, [cdc("d", "S1", 20)], source_file="second.jsonl")
    row = sessions(spark, cfg)["S1"]
    assert row["is_deleted"] is True and row["tutor_id"] == "T007"


def test_s04_delete_for_unseen_key_blocks_older_create(spark, cfg):
    run(spark, cfg, [cdc("d", "S1", 20)])
    assert sessions(spark, cfg)["S1"]["is_deleted"] is True
    run(spark, cfg, [cdc("c", "S1", 10)], source_file="late.jsonl")
    assert sessions(spark, cfg)["S1"]["is_deleted"] is True


# S-05 ---------------------------------------------------------------------
def test_s05_same_lsn_different_content_quarantined(spark, cfg):
    stats = run(spark, cfg, [cdc("c", "S1", 10), cdc("u", "S1", 50, status="Attended"),
                             cdc("u", "S1", 50, status="Cancelled")])
    assert stats["quarantined"] == 2
    assert {r["lsn"] for r in quarantine(spark, cfg)} == {50}
    assert all("lsn_unique" in r["dq_failed_rules"] for r in quarantine(spark, cfg))
    assert sessions(spark, cfg)["S1"]["lsn"] == 10


# S-07 ---------------------------------------------------------------------
def test_s07_newer_create_after_delete_reactivates(spark, cfg):
    run(spark, cfg, [cdc("c", "S1", 10), cdc("d", "S1", 20), cdc("c", "S1", 30, status="Booked")])
    row = sessions(spark, cfg)["S1"]
    assert row["is_deleted"] is False and row["lsn"] == 30


# S-08 ---------------------------------------------------------------------
def test_s08_rerun_is_idempotent(spark, cfg):
    write_bronze(spark, cfg, [cdc("c", "S1", 10), cdc("u", "S1", 20, status="Attended"), cdc("u", None, 30)])
    first = run_silver_sessions(spark, cfg)
    state, q = sessions(spark, cfg), quarantine(spark, cfg)
    second = run_silver_sessions(spark, cfg)
    assert sessions(spark, cfg) == state
    assert len(quarantine(spark, cfg)) == len(q) == 1
    assert first["bronze_rows"] == 3 and second["bronze_rows"] == 0  # nothing re-read
    assert second["sessions"] == first["sessions"]


# S-09 ---------------------------------------------------------------------
def test_s09_types(spark, cfg):
    run(spark, cfg, [cdc("c", "S1", 10, scheduled_start="2026-10-03T23:30:00Z")])
    df = spark.read.format("delta").load(cfg.table_path("silver", "sessions"))
    types = dict(df.dtypes)
    assert types["scheduled_start"] == "timestamp" and types["event_ts"] == "timestamp"
    assert types["lsn"] == "bigint" and types["is_deleted"] == "boolean"
    assert sessions(spark, cfg)["S1"]["scheduled_start"] == datetime(2026, 10, 3, 23, 30)  # UTC, naive


# D-01 .. D-05 ---------------------------------------------------------------
@pytest.mark.parametrize("event, rule", [
    (cdc("u", None, 30), "session_id_not_null"),                                      # D-01
    (cdc("u", "S1", 30, status="Unknown"), "status_valid"),                            # D-02
    (cdc("c", "S1", 30, scheduled_start="2062-10-21T16:00:00Z"), "scheduled_start_not_far_future"),  # D-03
    (cdc("x", "S1", 30), "op_valid"),                                                  # D-04
    (cdc("u", "S1", "abc"), "lsn_valid"),                                              # D-05
])
def test_dq_rule_quarantines(spark, cfg, event, rule):
    stats = run(spark, cfg, [event])
    [row] = quarantine(spark, cfg)
    assert rule in row["dq_failed_rules"]
    assert row["_raw"] and row["_source_file"] == "sessions_cdc_test.jsonl"
    assert stats["quarantined"] == 1 and stats["sessions"] == 0


@pytest.mark.parametrize("raw_status", ["no show", "No Show", " no-show ", "NO_SHOW"])
def test_d02_status_normalised_before_validation(spark, cfg, raw_status):
    run(spark, cfg, [cdc("c", "S1", 10, status=raw_status)])
    assert sessions(spark, cfg)["S1"]["status"] == "No-show"
    assert quarantine(spark, cfg) == []


# S-06: real data ------------------------------------------------------------
@pytest.fixture(scope="module")
def real(spark, tmp_path_factory):
    base = tmp_path_factory.mktemp("silver_real")
    cfg = Config(landing_dir=gen.copy_real_landing(base / "landing"), lakehouse_dir=base / "lakehouse")
    run_bronze(spark, cfg)
    return cfg, run_silver_sessions(spark, cfg)


def test_s06_reconciliation_on_real_data(real):
    _, stats = real
    want = json.loads((EXPECTED / "sessions_summary.json").read_text())
    for key in ["bronze_rows", "duplicates", "events", "quarantined", "applied_events", "sessions"]:
        assert stats[key] == want[key], key
    assert stats["bronze_rows"] == stats["duplicates"] + stats["events"]
    assert stats["events"] == stats["quarantined"] + stats["applied_events"]


def test_s06_final_state_matches_expected(spark, real):
    cfg, _ = real
    got = sessions(spark, cfg)
    want = {r["session_id"]: r for r in map(json.loads, (EXPECTED / "sessions.jsonl").read_text().splitlines())}
    assert got.keys() == want.keys()
    iso = lambda d: d.replace(tzinfo=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ") if d else None  # noqa: E731
    for sid, w in want.items():
        g = got[sid]
        g = {**g, "scheduled_start": iso(g["scheduled_start"]), "event_ts": iso(g["event_ts"])}
        assert {k: g[k] for k in w} == w, sid


def test_s06_quarantine_matches_expected(spark, real):
    cfg, _ = real
    want = [json.loads(line) for line in (EXPECTED / "sessions_quarantine.jsonl").read_text().splitlines()]
    got = quarantine(spark, cfg)
    assert sorted((r["session_id"] or "", r["lsn"], r["dq_failed_rules"]) for r in got) == sorted(
        (w["session_id"] or "", w["lsn"], w["dq_failed_rules"]) for w in want
    )


def test_s06_events_table_on_real_data(spark, real):
    cfg, _ = real
    want = json.loads((EXPECTED / "sessions_summary.json").read_text())
    rows = events(spark, cfg)
    assert len(rows) == want["events"]  # one row per unique event, nothing lost
    assert sum(r["is_quarantined"] for r in rows) == want["quarantined"]
    assert sum(bool(r["dq_warnings"]) for r in rows) == want["warned_events"]


# S-10 ---------------------------------------------------------------------
def test_s10_events_table_shape(spark, cfg):
    run(spark, cfg, [cdc("c", "S1", 10), cdc("c", "S1", 10), cdc("u", None, 20)])
    rows = events(spark, cfg)
    assert len(rows) == 2  # duplicate removed, quarantined row kept
    good = next(r for r in rows if r["lsn"] == 10)
    assert good["is_quarantined"] is False and good["dq_failed_rules"] == []
    df = spark.read.format("delta").load(cfg.table_path("silver", "session_events"))
    types = dict(df.dtypes)
    assert types["dq_failed_rules"] == types["dq_warnings"] == "array<string>"
    assert types["is_quarantined"] == "boolean" and types["lsn"] == "bigint"


# D-06 ---------------------------------------------------------------------
def test_d06_date_only_event_ts_is_a_warning(spark, cfg):
    run(spark, cfg, [cdc("c", "S1", 10, event_ts="2026-10-11T00:00:00Z")])
    [row] = events(spark, cfg)
    assert row["dq_warnings"] == ["event_ts_date_only"]
    assert row["is_quarantined"] is False
    assert "S1" in sessions(spark, cfg)  # warning keeps the row valid


# S-11 ---------------------------------------------------------------------
def test_s11_second_run_reads_only_new_bronze_rows(spark, cfg):
    first = run(spark, cfg, [cdc("c", "S1", 10), cdc("c", "S2", 11)])
    second = run(spark, cfg, [cdc("u", "S1", 20, status="Attended")], source_file="second.jsonl")
    assert first["bronze_rows"] == 2 and second["bronze_rows"] == 1
    assert len(events(spark, cfg)) == 3
    assert sessions(spark, cfg)["S1"]["status"] == "Attended"


# S-12 ---------------------------------------------------------------------
def test_s12_duplicate_in_a_later_file_applied_once(spark, cfg):
    run(spark, cfg, [cdc("c", "S1", 10)])
    second = run(spark, cfg, [cdc("c", "S1", 10)], source_file="resent.jsonl")
    assert second["bronze_rows"] == 1 and second["duplicates"] == 1 and second["events"] == 0
    assert len(events(spark, cfg)) == 1


# S-13 ---------------------------------------------------------------------
def test_s13_lsn_conflict_across_runs(spark, cfg):
    run(spark, cfg, [cdc("c", "S1", 10), cdc("u", "S1", 50, status="Attended")])
    second = run(spark, cfg, [cdc("u", "S1", 50, status="Cancelled")], source_file="conflict.jsonl")
    assert second["quarantined"] == 1
    [bad] = quarantine(spark, cfg)
    assert bad["status"] == "Cancelled" and bad["dq_failed_rules"] == ["lsn_unique"]
    assert sessions(spark, cfg)["S1"]["status"] == "Attended"  # first applied event stands
