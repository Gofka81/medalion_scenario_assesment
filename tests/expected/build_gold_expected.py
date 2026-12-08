"""Build expected Silver contacts + Gold metrics from data/ and the expected Silver files (stdlib only).

Run after the Silver builders: python3 tests/expected/build_gold_expected.py
"""

from __future__ import annotations

import hashlib
import hmac
import json
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[2]
SILVER = Path(__file__).resolve().parent / "silver"
OUT = Path(__file__).resolve().parent / "gold"
TEST_HMAC_KEY = "kestrel-test-key"
UK = ZoneInfo("Europe/London")
SL_THRESHOLD_S, SHORT_ABANDON_S = 30, 10
DURATIONS = ["talk_time_s", "hold_time_s", "acw_time_s"]


def token(value):
    return hmac.new(TEST_HMAC_KEY.encode(), value.encode(), hashlib.sha256).hexdigest() if value else None


def ts(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")) if value else None


def uk_date(value):
    return ts(value).astimezone(UK).date().isoformat()


def as_int(value):
    return None if value is None else int(value)


def silver_contacts():
    raw = []
    for page in range(1, 5):
        body = json.loads((ROOT / "data" / f"contacts_page_{page}.json").read_text())
        raw += [(page, r) for r in body["data"]]
    latest = {}
    for page, r in raw:  # repeated contact_id: the later page wins (it carries disposition_code)
        latest[r["contact_id"]] = (page, r)
    rows = []
    for _, r in latest.values():
        c = {k: r.get(k) for k in ("contact_id", "interaction_id", "contact_type", "queue", "answered", "abandoned")}
        c.update({k: as_int(r.get(k)) for k in ["wait_time_s", *DURATIONS]})
        c["started_at"] = r["started_at"]
        c["phone_token"] = token(r["phone_number"])
        failed = [] if r.get("contact_id") else ["contact_id_not_null"]
        warns = []
        if any(c[d] is not None and c[d] < 0 for d in ["wait_time_s", *DURATIONS]):
            warns.append("durations_non_negative")
        if c["contact_type"] == "inbound" and c["wait_time_s"] is not None and r.get("within_sl_threshold") is not None \
                and (c["wait_time_s"] <= SL_THRESHOLD_S) != r["within_sl_threshold"]:
            warns.append("sl_flag_consistent")
        c.update(dq_failed_rules=failed, dq_warnings=warns)
        rows.append(c)
    return len(raw), rows


def main() -> None:
    bronze_rows, contacts = silver_contacts()
    sessions = [json.loads(x) for x in (SILVER / "sessions.jsonl").read_text().splitlines()]
    learners = [json.loads(x) for x in (SILVER / "learners.jsonl").read_text().splitlines()]

    # Sessions: non-deleted, by UK date of scheduled_start.
    live = [s for s in sessions if not s["is_deleted"] and s["scheduled_start"]]
    slots = Counter((s["tutor_id"], s["scheduled_start"]) for s in live if s["status"] != "Cancelled")
    double_booked = sorted(s["session_id"] for s in live
                           if s["status"] != "Cancelled" and slots[(s["tutor_id"], s["scheduled_start"])] > 1)
    latest_event = max(s["event_ts"] for s in sessions if s["event_ts"])
    outcome_missing = sorted(s["session_id"] for s in live
                             if s["status"] == "Booked" and ts(s["scheduled_start"]) < ts(latest_event))
    prog = defaultdict(Counter)
    for s in live:
        prog[(uk_date(s["scheduled_start"]), s["programme"])][s["status"]] += 1
    programme_rows = []
    for (day, programme), n in sorted(prog.items()):
        attended, no_show = n["Attended"], n["No-show"]
        programme_rows.append({
            "session_date": day, "programme": programme,
            "booked": n["Booked"] + attended + no_show, "attended": attended, "no_show": no_show,
            "pending": n["Booked"], "cancelled": n["Cancelled"],
            "no_show_rate": no_show / (attended + no_show) if attended + no_show else None,
        })

    # Contacts: valid rows, by UK date of started_at.
    valid = [c for c in contacts if not c["dq_failed_rules"]]
    queue = defaultdict(list)
    for c in valid:
        queue[(uk_date(c["started_at"]), c["queue"])].append(c)
    queue_rows = []
    for (day, q), cs in sorted(queue.items()):
        inbound = [c for c in cs if c["contact_type"] == "inbound"]
        answered = [c for c in inbound if c["answered"]]
        within = [c for c in answered if c["wait_time_s"] <= SL_THRESHOLD_S]
        short = [c for c in inbound if c["abandoned"] and c["wait_time_s"] < SHORT_ABANDON_S]
        handled = [sum(c[d] for d in DURATIONS) for c in cs
                   if c["answered"] and all(c[d] is not None and c[d] >= 0 for d in DURATIONS)]
        denom = len(inbound) - len(short)
        queue_rows.append({
            "contact_date": day, "queue": q,
            "inbound": len(inbound), "answered": len(answered),
            "answered_within_sl": len(within), "abandoned_short": len(short),
            "service_level": (len(within) + len(short)) / denom if denom else None,
            "avg_handle_time_s": sum(handled) / len(handled) if handled else None,
        })

    phone_learners = defaultdict(set)
    for v in learners:
        phone_learners[v["guardian_phone_token"]].add(v["learner_id"])
    links = Counter(min(len(phone_learners.get(c["phone_token"], ())), 2) for c in valid)
    known = {v["learner_id"] for v in learners}

    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "daily_programme_metrics.jsonl").write_text("".join(json.dumps(r) + "\n" for r in programme_rows))
    (OUT / "daily_queue_metrics.jsonl").write_text("".join(json.dumps(r) + "\n" for r in queue_rows))
    flagged = sorted(({k: c[k] for k in ("contact_id", "dq_failed_rules", "dq_warnings")}
                      for c in contacts if c["dq_failed_rules"] or c["dq_warnings"]), key=lambda r: r["contact_id"])
    summary = {
        "contacts": {"bronze_rows": bronze_rows, "duplicates": bronze_rows - len(contacts), "contacts": len(contacts),
                     "quarantined": len(contacts) - len(valid), "flagged": flagged},
        "fact_session": len(live),
        "orphan_sessions": sorted(s["session_id"] for s in live if s["learner_id"] not in known),
        "tutor_double_booked": double_booked,
        "outcome_missing": outcome_missing,
        "fact_contact": len(valid),
        "contact_learner_links": {"none": links[0], "one": links[1], "shared_phone": links[2]},
        "dim_learner": len(learners) + 2,
        "dates": [min(r["session_date"] for r in programme_rows + [{"session_date": q["contact_date"]} for q in queue_rows]),
                  max(r["session_date"] for r in programme_rows + [{"session_date": q["contact_date"]} for q in queue_rows])],
    }
    (OUT / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
