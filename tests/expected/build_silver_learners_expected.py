"""Build expected Silver learners (SCD2) from data/ (stdlib only). Run: python3 tests/expected/build_silver_learners_expected.py"""

from __future__ import annotations

import csv
import hashlib
import hmac
import json
import re
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = Path(__file__).resolve().parent / "silver"
TEST_HMAC_KEY = "kestrel-test-key"  # same value as tests/generators.py
TRACKED = ["learner_ref_token", "date_of_birth", "postcode_district", "school_code"]


def token(value):
    return hmac.new(TEST_HMAC_KEY.encode(), value.encode(), hashlib.sha256).hexdigest() if value else None


def parse_ts(value):
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%SZ"):
        try:
            return datetime.strptime((value or "").strip(), fmt).replace(tzinfo=timezone.utc)
        except ValueError:
            pass
    return None


def ref_valid(ref):
    if not re.fullmatch(r"\d{10}", ref):
        return False
    check = 11 - sum(int(d) * w for d, w in zip(ref[:9], range(10, 1, -1))) % 11
    check = 0 if check == 11 else check
    return check != 10 and check == int(ref[9])


def norm_phone(phone):
    s = re.sub(r"[\s\-()]", "", phone or "")
    if s.startswith("+"):
        s = "+" + s[1:]
    elif s.startswith("0044"):
        s = "+44" + s[4:]
    elif s.startswith("44"):
        s = "+" + s
    elif s.startswith("0"):
        s = "+44" + s[1:]
    return s if re.fullmatch(r"\+44\d{10}", s) else None


def district(postcode):
    s = re.sub(r"\s", "", (postcode or "").upper())
    return s[:-3] if len(s) >= 5 else None


def record(row, order):
    ref = re.sub(r"\s", "", row["learner_ref"] or "")
    phone = norm_phone(row["guardian_phone"])
    updated = parse_ts(row["updated_at"])
    failed, warns = [], []
    if not (row["learner_id"] or "").strip():
        failed.append("learner_id_not_null")
    if updated is None:
        failed.append("updated_at_valid")
    if not ref_valid(ref):
        warns.append("learner_ref_valid")
    if phone is None:
        warns.append("guardian_phone_valid")
    if updated is not None and updated.strftime("%H:%M:%S") == "00:00:00":
        warns.append("updated_at_date_only")
    return {
        "learner_id": (row["learner_id"] or "").strip() or None,
        "updated_at": updated.strftime("%Y-%m-%d %H:%M:%S") if updated else None,
        "learner_ref_token": token(ref) if ref_valid(ref) else None,
        "date_of_birth": row["date_of_birth"] or None,
        "postcode_district": district(row["postcode"]),
        "school_code": (row["school_code"] or "").strip() or None,
        "guardian_phone_token": token(phone),
        "dq_failed_rules": failed,
        "dq_warnings": warns,
        "_order": order,
    }


def content(r):
    return tuple(r[k] for k in ["learner_id", "updated_at", *TRACKED, "guardian_phone_token"])


def main() -> None:
    with open(ROOT / "data" / "learners.csv", newline="") as f:
        raw = list(csv.DictReader(f))

    records, seen = [], set()
    for i, row in enumerate(raw):
        r = record(row, i)
        if content(r) not in seen:
            seen.add(content(r))
            records.append(r)
    records = [dict(r) for r in records]

    by_instant = defaultdict(list)
    for r in records:
        by_instant[(r["learner_id"], r["updated_at"])].append(r)
    for group in by_instant.values():
        if len(group) > 1:
            for r in group:
                r["dq_warnings"].append("updated_at_tie")

    history = defaultdict(list)
    for r in records:
        if not r["dq_failed_rules"]:
            history[r["learner_id"]].append(dict(r))

    versions = []
    for lid, rs in history.items():
        latest = {}
        for r in sorted(rs, key=lambda x: x["_order"]):  # last loaded wins a tie
            latest[r["updated_at"]] = r
        ordered = [latest[t] for t in sorted(latest)]
        last_token = None
        for r in ordered:  # an invalid ref keeps the last valid token
            r["learner_ref_token"] = last_token = r["learner_ref_token"] or last_token
        mine = []
        for r in ordered:
            key = tuple(r[k] for k in TRACKED)
            if mine and mine[-1]["_key"] == key:
                mine[-1]["guardian_phone_token"] = r["guardian_phone_token"]
                continue
            mine.append({"learner_id": lid, **{k: r[k] for k in TRACKED},
                         "guardian_phone_token": r["guardian_phone_token"],
                         "valid_from": r["updated_at"], "_key": key})
        for a, b in zip(mine, mine[1:] + [None]):
            a["valid_to"] = b["valid_from"] if b else None
            a["is_current"] = b is None
        versions += mine

    OUT.mkdir(parents=True, exist_ok=True)
    rows = sorted(({k: v for k, v in r.items() if k != "_key"} for r in versions),
                  key=lambda r: (r["learner_id"], r["valid_from"]))
    (OUT / "learners.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
    flagged = [{k: r[k] for k in ("learner_id", "updated_at", "dq_failed_rules", "dq_warnings")}
               for r in records if r["dq_failed_rules"] or r["dq_warnings"]]
    (OUT / "learner_records_flagged.jsonl").write_text("".join(json.dumps(r) + "\n" for r in flagged))
    summary = {
        "bronze_rows": len(raw),
        "duplicates": len(raw) - len(records),
        "records": len(records),
        "quarantined": sum(bool(r["dq_failed_rules"]) for r in records),
        "warnings": dict(Counter(w for r in records for w in r["dq_warnings"])),
        "learners": len(history),
        "versions": len(rows),
        "current": sum(r["is_current"] for r in rows),
        "learners_with_history": sum(1 for rs in Counter(r["learner_id"] for r in rows).values() if rs > 1),
    }
    (OUT / "learners_summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))
    print("flagged:", flagged)


if __name__ == "__main__":
    main()
