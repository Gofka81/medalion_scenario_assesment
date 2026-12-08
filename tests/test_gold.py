"""Gold tests G-01 .. G-17 and end-to-end E-01 (see the test catalogue in the design doc).

Unit tests feed small Silver-shaped DataFrames straight into the Gold functions (no Delta, fast).
"""

from __future__ import annotations

import json
from datetime import date, datetime
from pathlib import Path

import pytest

import generators as gen
from generators import TEST_HMAC_KEY
from kestrel import gold
from kestrel.bronze import run_bronze
from kestrel.config import Config

EXPECTED = Path(__file__).resolve().parent / "expected" / "gold"

SESSION_DDL = ("session_id string, learner_id string, tutor_id string, programme string, "
               "scheduled_start timestamp, status string, is_deleted boolean, event_ts timestamp")
LEARNER_DDL = ("learner_id string, learner_ref_token string, date_of_birth date, postcode_district string, "
               "school_code string, guardian_phone_token string, valid_from timestamp, valid_to timestamp, "
               "is_current boolean")
CONTACT_DDL = ("contact_id string, interaction_id string, contact_type string, queue string, phone_token string, "
               "started_at timestamp, wait_time_s int, answered boolean, abandoned boolean, talk_time_s int, "
               "hold_time_s int, acw_time_s int, dq_warnings array<string>, is_quarantined boolean")
PII = {"date_of_birth", "phone_number", "guardian_phone", "learner_ref", "postcode", "first_name", "last_name",
       "guardian_phone_token"}


def utc(value):
    return datetime.fromisoformat(value)


def session(sid, status="Attended", start="2026-11-03 16:00:00", programme="Maths", learner_id="L0001",
            tutor_id="T001", is_deleted=False, event_ts="2026-11-15 09:00:00"):
    return (sid, learner_id, tutor_id, programme, utc(start), status, is_deleted, utc(event_ts))


def version(learner_id="L0001", school="100001", valid_from="2026-01-01 00:00:00", valid_to=None,
            dob=date(2015, 5, 1), phone_token="tokA"):
    return (learner_id, "ref_" + learner_id, dob, "SW1A", school, phone_token, utc(valid_from),
            utc(valid_to) if valid_to else None, valid_to is None)


def call(cid, queue="Bookings", wait=20, answered=True, abandoned=False, talk=100, hold=20, acw=30,
         contact_type="inbound", started="2026-11-03 10:00:00", interaction=None, phone_token="tokA",
         quarantined=False):
    return (cid, interaction or "INT_" + cid, contact_type, queue, phone_token, utc(started), wait, answered,
            abandoned, talk, hold, acw, [], quarantined)


@pytest.fixture
def frames(spark):
    def make(sessions=(), learners=(), contacts=()):
        return (spark.createDataFrame(list(sessions), SESSION_DDL),
                spark.createDataFrame(list(learners) or [version()], LEARNER_DDL),
                spark.createDataFrame(list(contacts), CONTACT_DDL))
    return make


def programme_metrics(spark, frames, sessions, learners=()):
    s, l, _ = frames(sessions, learners)
    return {(r["session_date"], r["programme"]): r.asDict()
            for r in gold.daily_programme_metrics(gold.build_fact_session(s, l)).collect()}


def queue_metrics(spark, frames, contacts):
    _, l, c = frames(contacts=contacts)
    return {(r["contact_date"], r["queue"]): r.asDict()
            for r in gold.daily_queue_metrics(gold.build_fact_contact(c, l)).collect()}


# G-01 ---------------------------------------------------------------------
def test_g01_programme_counts_and_no_show_rate(spark, frames):
    m = programme_metrics(spark, frames, [session("S1"), session("S2"), session("S3"),
                                          session("S4", "No-show"), session("S5", "Cancelled"),
                                          session("S6", "Booked")])
    row = m[(date(2026, 11, 3), "Maths")]
    assert (row["booked"], row["attended"], row["no_show"], row["pending"], row["cancelled"]) == (5, 3, 1, 1, 1)
    assert row["booked"] == row["attended"] + row["no_show"] + row["pending"]
    assert row["no_show_rate"] == pytest.approx(0.25)


# G-02 ---------------------------------------------------------------------
def test_g02_service_level(spark, frames):
    m = queue_metrics(spark, frames, [
        call("C1", wait=20), call("C2", wait=45),
        call("C3", wait=5, answered=False, abandoned=True), call("C4", wait=40, answered=False, abandoned=True),
        call("C5", contact_type="outbound", wait=None),
    ])
    row = m[(date(2026, 11, 3), "Bookings")]
    assert (row["inbound"], row["answered"], row["answered_within_sl"], row["abandoned_short"]) == (4, 2, 1, 1)
    assert row["service_level"] == pytest.approx(2 / 3)


# G-03 ---------------------------------------------------------------------
def test_g03_average_handle_time_skips_negative(spark, frames):
    m = queue_metrics(spark, frames, [call("C1"), call("C2", hold=-45),
                                      call("C3", answered=False, abandoned=True, talk=0, hold=0, acw=0)])
    assert m[(date(2026, 11, 3), "Bookings")]["avg_handle_time_s"] == pytest.approx(150.0)


# G-04 / G-05 --------------------------------------------------------------
@pytest.mark.parametrize("start, uk_day", [
    ("2026-10-03 23:30:00", date(2026, 10, 4)),   # BST: 00:30 next day
    ("2026-11-03 23:30:00", date(2026, 11, 3)),   # GMT: same day
], ids=["G-04-BST", "G-05-GMT"])
def test_g04_g05_uk_day_boundary(spark, frames, start, uk_day):
    m = programme_metrics(spark, frames, [session("S1", start=start)])
    assert list(m) == [(uk_day, "Maths")]
    _, l, c = frames(contacts=[call("C1", started=start)])
    [r] = gold.build_fact_contact(c, l).collect()
    assert r["contact_date"] == uk_day and r["date_key"] == int(uk_day.strftime("%Y%m%d"))


# G-06 ---------------------------------------------------------------------
def test_g06_orphan_learner(spark, frames):
    s, l, _ = frames([session("S1", learner_id="L0999")])
    [r] = gold.build_fact_session(s, l).collect()
    assert r["learner_key"] == -1 and r["learner_id"] == "L0999" and r["age_band"] == "unknown"


# G-07 ---------------------------------------------------------------------
def test_g07_transferred_call_counted_once_per_queue(spark, frames):
    m = queue_metrics(spark, frames, [call("C1", queue="Bookings", interaction="INT1"),
                                      call("C2", queue="Escalations", interaction="INT1")])
    assert m[(date(2026, 11, 3), "Bookings")]["inbound"] == 1
    assert m[(date(2026, 11, 3), "Escalations")]["inbound"] == 1


# G-08 ---------------------------------------------------------------------
def test_g08_deleted_sessions_excluded(spark, frames):
    s, l, _ = frames([session("S1"), session("S2", is_deleted=True)])
    assert [r["session_id"] for r in gold.build_fact_session(s, l).collect()] == ["S1"]


# G-09 ---------------------------------------------------------------------
def test_g09_threshold_boundaries(spark, frames):
    m = queue_metrics(spark, frames, [call("C1", wait=30),                                   # within (<= 30)
                                      call("C2", wait=10, answered=False, abandoned=True)])  # not short (< 10)
    row = m[(date(2026, 11, 3), "Bookings")]
    assert (row["answered_within_sl"], row["abandoned_short"]) == (1, 0)
    assert row["service_level"] == pytest.approx(0.5)


# G-10 ---------------------------------------------------------------------
def test_g10_learner_version_as_of_session(spark, frames):
    learners = [version(school="A", valid_from="2026-01-01 00:00:00", valid_to="2026-06-01 00:00:00"),
                version(school="B", valid_from="2026-06-01 00:00:00")]
    s, l, _ = frames([session("S_old", start="2025-12-01 10:00:00"), session("S_mid", start="2026-03-01 10:00:00"),
                      session("S_new", start="2026-07-01 10:00:00")], learners)
    dim = {r["learner_key"]: r["school_code"] for r in gold.build_dim_learner(l).collect()}
    got = {r["session_id"]: dim[r["learner_key"]] for r in gold.build_fact_session(s, l).collect()}
    assert got == {"S_old": "A", "S_mid": "A", "S_new": "B"}  # before first version -> first version


# G-11 ---------------------------------------------------------------------
def test_g11_tutor_double_booked_warning(spark, frames):
    s, l, _ = frames([session("S1"), session("S2", learner_id="L0002"),
                      session("S3", "Cancelled", learner_id="L0003"),
                      session("S4", start="2026-11-04 16:00:00")])
    got = {r["session_id"]: r["dq_warnings"] for r in gold.build_fact_session(s, l).collect()}
    assert got == {"S1": ["tutor_double_booked"], "S2": ["tutor_double_booked"], "S3": [], "S4": []}


# G-17 ---------------------------------------------------------------------
def test_g17_outcome_missing_for_past_booked_sessions(spark, frames):
    s, l, _ = frames([session("S_past", "Booked", start="2026-11-03 16:00:00"),
                      session("S_future", "Booked", start="2026-11-20 16:00:00"),
                      session("S_done", "Attended", start="2026-11-03 17:00:00", event_ts="2026-11-15 09:00:00")])
    got = {r["session_id"]: r["dq_warnings"] for r in gold.build_fact_session(s, l).collect()}
    assert got == {"S_past": ["outcome_missing"], "S_future": [], "S_done": []}  # latest event: 2026-11-15


# G-12 ---------------------------------------------------------------------
@pytest.mark.parametrize("start, band", [("2026-04-30 10:00:00", "7-10"), ("2026-05-01 10:00:00", "11-13")])
def test_g12_age_band_on_session_date(spark, frames, start, band):
    s, l, _ = frames([session("S1", start=start)], [version(dob=date(2015, 5, 1))])  # 11th birthday 2026-05-01
    [r] = gold.build_fact_session(s, l).collect()
    assert r["age_band"] == band


# G-13 ---------------------------------------------------------------------
def test_g13_quarantined_contacts_excluded(spark, frames):
    _, l, c = frames(contacts=[call("C1"), call("C2", quarantined=True)])
    assert [r["contact_id"] for r in gold.build_fact_contact(c, l).collect()] == ["C1"]


# G-14 ---------------------------------------------------------------------
def test_g14_contact_learner_link(spark, frames):
    learners = [version("L0001", phone_token="tokA"), version("L0002", phone_token="tokS"),
                version("L0003", phone_token="tokS")]
    _, l, c = frames(contacts=[call("C1", phone_token="tokA"), call("C2", phone_token="tokS"),
                               call("C3", phone_token="tokZ")], learners=learners)
    dim = {r["learner_key"]: r["learner_id"] for r in gold.build_dim_learner(l).collect()}
    got = {r["contact_id"]: r["learner_key"] for r in gold.build_fact_contact(c, l).collect()}
    assert dim[got["C1"]] == "L0001"
    assert got["C2"] == -2 and got["C3"] == -1  # shared guardian phone / no match


# G-15 ---------------------------------------------------------------------
def test_g15_dim_date_covers_all_days(spark, frames):
    s, l, c = frames([session("S1", start="2026-10-03 23:30:00")], contacts=[call("C1", started="2026-10-07 09:00:00")])
    dates = gold.build_dim_date(gold.build_fact_session(s, l), gold.build_fact_contact(c, l)).collect()
    assert [r["date"] for r in dates] == [date(2026, 10, d) for d in range(4, 8)]
    assert dates[0]["date_key"] == 20261004 and dates[0]["day_name"] == "Sunday"


# G-16 ---------------------------------------------------------------------
def test_g16_no_rate_when_nothing_to_divide(spark, frames):
    m = programme_metrics(spark, frames, [session("S1", "Booked")])
    assert m[(date(2026, 11, 3), "Maths")]["no_show_rate"] is None
    q = queue_metrics(spark, frames, [call("C1", contact_type="outbound", wait=None)])
    assert q[(date(2026, 11, 3), "Bookings")]["service_level"] is None


# E-01: full pipeline on real data ------------------------------------------
@pytest.fixture(scope="module")
def pipeline(spark, tmp_path_factory):
    import os

    from kestrel.silver_contacts import run_silver_contacts
    from kestrel.silver_learners import run_silver_learners
    from kestrel.silver_sessions import run_silver_sessions

    os.environ["KESTREL_HMAC_KEY"] = TEST_HMAC_KEY
    root = tmp_path_factory.mktemp("e2e")
    cfg = Config(landing_dir=gen.copy_real_landing(root / "landing"), lakehouse_dir=root / "lakehouse")
    run_bronze(spark, cfg)
    run_silver_sessions(spark, cfg)
    run_silver_learners(spark, cfg)
    run_silver_contacts(spark, cfg)
    stats = gold.run_gold(spark, cfg)
    return cfg, stats


def gold_rows(spark, cfg, table, sort):
    rows = [r.asDict() for r in spark.read.format("delta").load(cfg.table_path("gold", table)).collect()]
    return sorted(({k: (v.isoformat() if isinstance(v, date) else v) for k, v in r.items()} for r in rows),
                  key=lambda r: [r[k] for k in sort])


def approx_rows(rows):
    return [{k: (pytest.approx(v) if isinstance(v, float) else v) for k, v in r.items()} for r in rows]


def test_e01_metrics_match_expected(spark, pipeline):
    cfg, stats = pipeline
    for table, sort in [("daily_programme_metrics", ["session_date", "programme"]),
                        ("daily_queue_metrics", ["contact_date", "queue"])]:
        expected = [json.loads(x) for x in (EXPECTED / f"{table}.jsonl").read_text().splitlines()]
        assert gold_rows(spark, cfg, table, sort) == approx_rows(expected), table


def test_e01_counts_and_warnings(spark, pipeline):
    cfg, stats = pipeline
    summary = json.loads((EXPECTED / "summary.json").read_text())
    assert stats["fact_session"] == summary["fact_session"]
    assert stats["fact_contact"] == summary["fact_contact"]
    assert stats["dim_learner"] == summary["dim_learner"]
    facts = gold_rows(spark, cfg, "fact_session", ["session_id"])
    assert [r["session_id"] for r in facts if r["learner_key"] == -1] == summary["orphan_sessions"]
    assert [r["session_id"] for r in facts if "tutor_double_booked" in r["dq_warnings"]] == summary["tutor_double_booked"]
    assert [r["session_id"] for r in facts if "outcome_missing" in r["dq_warnings"]] == summary["outcome_missing"]
    contacts = gold_rows(spark, cfg, "fact_contact", ["contact_id"])
    links = {"none": -1, "shared_phone": -2}
    for name, key in links.items():
        assert sum(r["learner_key"] == key for r in contacts) == summary["contact_learner_links"][name]


def test_e01_no_pii_in_gold(spark, pipeline):
    cfg, _ = pipeline
    for table in ("fact_session", "fact_contact", "dim_learner", "dim_date",
                  "daily_programme_metrics", "daily_queue_metrics"):
        cols = set(spark.read.format("delta").load(cfg.table_path("gold", table)).columns)
        assert not cols & PII, (table, cols & PII)


def test_e01_rerun_gives_identical_gold(spark, pipeline):
    cfg, _ = pipeline
    before = gold_rows(spark, cfg, "daily_queue_metrics", ["contact_date", "queue"])
    gold.run_gold(spark, cfg)
    assert gold_rows(spark, cfg, "daily_queue_metrics", ["contact_date", "queue"]) == before
