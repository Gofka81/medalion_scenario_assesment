"""Build expected Silver sessions + quarantine from data/ (stdlib only). Run: python3 tests/expected/build_silver_sessions_expected.py"""

from __future__ import annotations

import json
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = Path(__file__).resolve().parent / "silver"
FAR_FUTURE_DAYS = 365
STATUS_MAP = {"booked": "Booked", "attended": "Attended", "no-show": "No-show", "cancelled": "Cancelled"}
ATTRS = ["learner_id", "tutor_id", "programme", "scheduled_start", "status"]


def ts(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")) if value else None


def norm_status(value):
    if value is None:
        return None
    key = " ".join(value.strip().lower().replace("_", " ").replace("-", " ").split()).replace(" ", "-")
    return STATUS_MAP.get(key, value)


def warnings(e):
    return ["event_ts_date_only"] if (e["event_ts"] or "").endswith("T00:00:00Z") else []


def failed_rules(e):
    rules = []
    if e["op"] not in ("c", "u", "d"):
        rules.append("op_valid")
    if not e["session_id"]:
        rules.append("session_id_not_null")
    if not str(e["lsn"] or "").isdigit():
        rules.append("lsn_valid")
    if e["op"] in ("c", "u"):
        if norm_status(e["status"]) not in STATUS_MAP.values():
            rules.append("status_valid")
        start, event = ts(e["scheduled_start"]), ts(e["event_ts"])
        if start and event and start > event + timedelta(days=FAR_FUTURE_DAYS):
            rules.append("scheduled_start_not_far_future")
    return rules


def main() -> None:
    lines = [ln for ln in (ROOT / "data" / "sessions_cdc.jsonl").read_text().splitlines() if ln.strip()]
    events = [json.loads(ln) for ln in lines]

    unique, seen = [], set()
    for e in events:
        key = json.dumps(e, sort_keys=True)
        if key not in seen:
            seen.add(key)
            unique.append(e)

    quarantine, valid = [], []
    for e in unique:
        rules = failed_rules(e)
        (quarantine if rules else valid).append((e, rules))

    state = {}
    for e, _ in sorted(valid, key=lambda x: int(x[0]["lsn"])):
        sid, lsn = e["session_id"], int(e["lsn"])
        current = state.get(sid)
        if current and lsn <= current["lsn"]:
            continue
        row = dict(current) if current else {"session_id": sid, **{a: None for a in ATTRS}}
        if e["op"] == "d":
            row.update(is_deleted=True)
        else:
            row.update({a: e[a] for a in ATTRS}, status=norm_status(e["status"]), is_deleted=False)
        row.update(lsn=lsn, event_ts=e["event_ts"], last_op=e["op"])
        state[sid] = row

    OUT.mkdir(parents=True, exist_ok=True)
    rows = sorted(state.values(), key=lambda r: r["session_id"])
    (OUT / "sessions.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
    q_rows = [{"session_id": e["session_id"], "lsn": e["lsn"], "dq_failed_rules": r} for e, r in quarantine]
    (OUT / "sessions_quarantine.jsonl").write_text("".join(json.dumps(r) + "\n" for r in q_rows))
    summary = {
        "bronze_rows": len(events),
        "duplicates": len(events) - len(unique),
        "events": len(unique),
        "quarantined": len(quarantine),
        "warned_events": sum(bool(warnings(e)) for e in unique),
        "applied_events": len(valid),
        "sessions": len(rows),
        "deleted_sessions": sum(r["is_deleted"] for r in rows),
        "status_counts": dict(Counter(r["status"] for r in rows if not r["is_deleted"])),
    }
    (OUT / "sessions_summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))
    print("quarantine:", q_rows)


if __name__ == "__main__":
    main()
