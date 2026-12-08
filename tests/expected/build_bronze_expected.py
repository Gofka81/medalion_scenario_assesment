"""Build expected Bronze rows from data/ (stdlib only). Run: python3 tests/expected/build_bronze_expected.py"""

from __future__ import annotations

import csv
import hashlib
import io
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "data"
OUT = Path(__file__).resolve().parent / "bronze"

LEARNER_COLS = [
    "learner_id", "learner_ref", "first_name", "last_name", "date_of_birth",
    "postcode", "school_code", "guardian_phone", "updated_at",
]
SESSION_COLS = [
    "op", "session_id", "learner_id", "tutor_id", "programme",
    "scheduled_start", "status", "event_ts", "lsn",
]
CONTACT_COLS = [
    "contact_id", "interaction_id", "contact_type", "queue", "phone_number",
    "started_at", "wait_time_s", "answered", "abandoned", "talk_time_s",
    "hold_time_s", "acw_time_s", "within_sl_threshold", "disposition_code",
]
ENVELOPE_COLS = ["_page", "_page_size", "_next_page_token"]
METADATA_COLS = ["_source_file", "_file_sha256", "_ingested_at", "_run_id", "_raw"]


def as_string(value):
    """Render a JSON value the way Spark renders it into a StringType column."""
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return json.dumps(value)
    if isinstance(value, str):
        return value
    return json.dumps(value, separators=(",", ":"))


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def learners() -> tuple[list[dict], list[dict]]:
    path = DATA / "learners.csv"
    lines = path.read_text(encoding="utf-8").splitlines()
    header, body = lines[0], [ln for ln in lines[1:] if ln.strip()]
    assert header.split(",") == LEARNER_COLS, header
    rows = []
    for line in body:
        values = next(csv.reader(io.StringIO(line)))
        row = {c: (v if v != "" else None) for c, v in zip(LEARNER_COLS, values)}
        row.update(_source_file=path.name, _raw=line)
        rows.append(row)
    return rows, [{"file": path.name, "sha256": sha256(path), "rows": len(rows)}]


def sessions() -> tuple[list[dict], list[dict]]:
    path = DATA / "sessions_cdc.jsonl"
    rows = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        record = json.loads(line)
        row = {c: as_string(record.get(c)) for c in SESSION_COLS}
        row.update(_source_file=path.name, _raw=line)
        rows.append(row)
    return rows, [{"file": path.name, "sha256": sha256(path), "rows": len(rows)}]


def contacts() -> tuple[list[dict], list[dict]]:
    rows, files = [], []
    for path in sorted(DATA.glob("contacts_page_*.json")):
        envelope = json.loads(path.read_text(encoding="utf-8"))
        for record in envelope["data"]:
            row = {c: as_string(record.get(c)) for c in CONTACT_COLS}
            row.update(
                _page=as_string(envelope.get("page")),
                _page_size=as_string(envelope.get("page_size")),
                _next_page_token=as_string(envelope.get("next_page_token")),
                _source_file=path.name,
                # Compared semantically (json.loads) in tests: whitespace inside
                # the source file is not part of the contract.
                _raw=json.dumps(record, separators=(",", ":")),
            )
            rows.append(row)
        files.append({"file": path.name, "sha256": sha256(path), "rows": len(envelope["data"])})
    return rows, files


def write_jsonl(path: Path, rows: list[dict]) -> None:
    with path.open("w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    summary = {}
    for name, builder, cols in [
        ("learners", learners, LEARNER_COLS),
        ("sessions_cdc", sessions, SESSION_COLS),
        ("contacts", contacts, CONTACT_COLS + ENVELOPE_COLS),
    ]:
        rows, files = builder()
        write_jsonl(OUT / f"{name}.jsonl", rows)
        summary[name] = {
            "table": f"bronze.{name}",
            "business_columns": cols,
            "metadata_columns": METADATA_COLS,
            "row_count": len(rows),
            "files": files,
        }
    (OUT / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    for name, s in summary.items():
        print(f"{name:14s} rows={s['row_count']:4d} files={len(s['files'])}")


if __name__ == "__main__":
    main()
