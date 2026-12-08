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
