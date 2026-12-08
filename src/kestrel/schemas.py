"""Explicit all-string Bronze schemas (no type inference)."""

from __future__ import annotations

from pyspark.sql.types import ArrayType, StringType, StructField, StructType

LEARNER_COLUMNS = [
    "learner_id", "learner_ref", "first_name", "last_name", "date_of_birth",
    "postcode", "school_code", "guardian_phone", "updated_at",
]

SESSION_COLUMNS = [
    "op", "session_id", "learner_id", "tutor_id", "programme",
    "scheduled_start", "status", "event_ts", "lsn",
]

CONTACT_COLUMNS = [
    "contact_id", "interaction_id", "contact_type", "queue", "phone_number",
    "started_at", "wait_time_s", "answered", "abandoned", "talk_time_s",
    "hold_time_s", "acw_time_s", "within_sl_threshold",
    "disposition_code",  # added by the API from page 3; null before that
]

# API envelope fields kept on every contact row.
CONTACT_ENVELOPE_COLUMNS = ["_page", "_page_size", "_next_page_token"]

METADATA_COLUMNS = ["_source_file", "_file_sha256", "_ingested_at", "_run_id", "_raw"]


def all_strings(columns: list[str]) -> StructType:
    return StructType([StructField(c, StringType(), True) for c in columns])


LEARNER_SCHEMA = all_strings(LEARNER_COLUMNS)
SESSION_SCHEMA = all_strings(SESSION_COLUMNS)
CONTACT_SCHEMA = all_strings(CONTACT_COLUMNS)

# Elements of ``data`` are kept as raw JSON text, then parsed per element, so
# each row's ``_raw`` is the exact record the API sent.
CONTACT_ENVELOPE_SCHEMA = StructType([
    StructField("data", ArrayType(StringType()), True),
    StructField("page", StringType(), True),
    StructField("page_size", StringType(), True),
    StructField("next_page_token", StringType(), True),
])
