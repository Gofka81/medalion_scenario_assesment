"""Deterministic landing zones with planted defects; imports nothing from src/."""

from __future__ import annotations

import json
import shutil
from pathlib import Path

REAL_DATA = Path(__file__).resolve().parents[1] / "data"


def copy_real_landing(landing: Path) -> Path:
    """Copy the six supplied source files into ``landing``."""
    landing.mkdir(parents=True, exist_ok=True)
    for src in sorted(REAL_DATA.iterdir()):
        if src.is_file():
            shutil.copy2(src, landing / src.name)
    return landing


def _cdc_line(op, session_id, lsn, status="Booked", learner_id="L0001",
              scheduled_start="2026-11-20T16:00:00Z", event_ts="2026-11-15T09:00:00Z"):
    return json.dumps({
        "op": op, "session_id": session_id, "learner_id": learner_id,
        "tutor_id": "T001", "programme": "Maths", "scheduled_start": scheduled_start,
        "status": status, "event_ts": event_ts, "lsn": lsn,
    })


def write_new_cdc_file(landing: Path, name: str = "sessions_cdc_2026-11-15.jsonl") -> dict:
    """A second CDC delivery with three new events (incremental pickup)."""
    lines = [
        _cdc_line("c", "S90001", 200001),
        _cdc_line("u", "S90001", 200002, status="Attended"),
        _cdc_line("c", "S90002", 200003),
    ]
    (landing / name).write_text("\n".join(lines) + "\n", encoding="utf-8")
    return {"file": name, "rows": 3}


def redeliver_learners(landing: Path) -> dict:
    """Same file name, new content: the source re-sent learners.csv with one extra row."""
    path = landing / "learners.csv"
    extra = "L0053,4918276113,Test,Learner,2015-01-01,AB1 2CD,100000,07000000000,2026-11-20 10:00:00"
    text = path.read_text(encoding="utf-8")
    if not text.endswith("\n"):
        text += "\n"
    path.write_text(text + extra + "\n", encoding="utf-8")
    return {"file": "learners.csv", "rows": 70, "extra_learner_id": "L0053"}


def write_empty_file(landing: Path, name: str = "sessions_cdc_empty.jsonl") -> dict:
    """A zero-byte delivery: must be rejected, never allowed to replace data."""
    (landing / name).write_text("", encoding="utf-8")
    return {"file": name}


TRUNCATED_LINE = '{"op": "u", "session_id": "S90003", "lsn": 2000'


def write_malformed_cdc_file(landing: Path, name: str = "sessions_cdc_malformed.jsonl") -> dict:
    """Two good events and one truncated line: the bad line is kept, not dropped."""
    lines = [
        _cdc_line("c", "S90003", 200010),
        TRUNCATED_LINE,
        _cdc_line("u", "S90003", 200011, status="Cancelled"),
    ]
    (landing / name).write_text("\n".join(lines) + "\n", encoding="utf-8")
    return {"file": name, "rows": 3, "bad_raw": TRUNCATED_LINE}


def write_contacts_page_with_new_field(landing: Path, name: str = "contacts_page_5.json") -> dict:
    """A later API page adds ``agent_id``, a field the Bronze schema does not know."""
    record = {
        "contact_id": "CT900001", "interaction_id": "INT90001", "contact_type": "inbound",
        "queue": "Bookings", "phone_number": "+447000000000",
        "started_at": "2026-11-15T10:00:00+00:00", "wait_time_s": 12, "answered": True,
        "abandoned": False, "talk_time_s": 300, "hold_time_s": 0, "acw_time_s": 30,
        "within_sl_threshold": True, "disposition_code": "Session booked",
        "agent_id": "AG042",
    }
    envelope = {"data": [record], "page": 5, "page_size": 1, "next_page_token": None}
    (landing / name).write_text(json.dumps(envelope, indent=2), encoding="utf-8")
    return {"file": name, "rows": 1, "contact_id": "CT900001", "new_field": "agent_id", "value": "AG042"}


# --- Silver: Bronze-shaped session rows ----------------------------------
BRONZE_SESSION_COLUMNS = [
    "op", "session_id", "learner_id", "tutor_id", "programme",
    "scheduled_start", "status", "event_ts", "lsn",
]


def cdc(op, session_id, lsn, status="Booked", learner_id="L0001", tutor_id="T001",
        programme="Maths", scheduled_start="2026-11-20T16:00:00Z", event_ts="2026-11-15T09:00:00Z"):
    """One CDC event as Bronze holds it: every value a string (or None)."""
    if op == "d":
        learner_id = tutor_id = programme = scheduled_start = status = None
    values = [op, session_id, learner_id, tutor_id, programme, scheduled_start, status, event_ts,
              None if lsn is None else str(lsn)]
    return dict(zip(BRONZE_SESSION_COLUMNS, values))


def bronze_session_rows(events: list[dict], source_file: str = "sessions_cdc_test.jsonl") -> list[dict]:
    """Add the Bronze metadata columns to CDC events."""
    rows = []
    for e in events:
        raw = json.dumps({k: (int(v) if k == "lsn" and v and v.isdigit() else v) for k, v in e.items()})
        rows.append({**e, "_raw": raw, "_source_file": source_file, "_file_sha256": "test",
                     "_run_id": "test"})
    return rows


# --- Silver: Bronze-shaped learner rows -----------------------------------
BRONZE_LEARNER_COLUMNS = [
    "learner_id", "learner_ref", "first_name", "last_name", "date_of_birth",
    "postcode", "school_code", "guardian_phone", "updated_at",
]
VALID_REF = "4918276113"  # passes Mod-11
TEST_HMAC_KEY = "kestrel-test-key"


def learner(learner_id="L0001", updated_at="2026-01-10 10:00:00", learner_ref=VALID_REF,
            date_of_birth="2015-05-01", postcode="SW1A 1AA", school_code="100001",
            guardian_phone="07123456789", first_name="Test", last_name="Learner"):
    """One learners.csv row as Bronze holds it: every value a string (or None)."""
    values = [learner_id, learner_ref, first_name, last_name, date_of_birth, postcode,
              school_code, guardian_phone, updated_at]
    return dict(zip(BRONZE_LEARNER_COLUMNS, values))


def bronze_learner_rows(rows: list[dict], source_file: str = "learners_test.csv") -> list[dict]:
    """Add the Bronze metadata columns to learner rows."""
    return [{**r, "_raw": ",".join(v or "" for v in r.values()), "_source_file": source_file,
             "_file_sha256": "test", "_run_id": "test"} for r in rows]


# --- Silver: Bronze-shaped contact rows -----------------------------------
BRONZE_CONTACT_COLUMNS = [
    "contact_id", "interaction_id", "contact_type", "queue", "phone_number", "started_at",
    "wait_time_s", "answered", "abandoned", "talk_time_s", "hold_time_s", "acw_time_s",
    "within_sl_threshold", "disposition_code",
]


def contact(contact_id="CT1", interaction_id="INT1", contact_type="inbound", queue="Bookings",
            phone_number="+447123456789", started_at="2026-11-03T10:00:00Z", wait_time_s="20",
            answered="true", abandoned="false", talk_time_s="100", hold_time_s="20", acw_time_s="30",
            within_sl_threshold="true", disposition_code=None, page="1"):
    """One API contact as Bronze holds it (every value a string or None), plus its page."""
    values = [contact_id, interaction_id, contact_type, queue, phone_number, started_at, wait_time_s,
              answered, abandoned, talk_time_s, hold_time_s, acw_time_s, within_sl_threshold, disposition_code]
    return {**dict(zip(BRONZE_CONTACT_COLUMNS, values)), "_page": page}


def bronze_contact_rows(rows: list[dict], source_file: str = "contacts_page_test.json") -> list[dict]:
    """Add the Bronze envelope + metadata columns to contact rows."""
    return [{**r, "_page_size": str(len(rows)), "_next_page_token": None,
             "_raw": json.dumps({k: v for k, v in r.items() if not k.startswith("_")}),
             "_source_file": source_file, "_file_sha256": "test", "_run_id": "test"} for r in rows]
