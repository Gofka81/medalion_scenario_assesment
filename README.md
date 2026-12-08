# Kestrel Learning: medallion pipeline (local PySpark + Delta)

Bronze → Silver → Gold over `data/`. PySpark 3.5 + Delta 3.3, Python 3.11, Java 17. Tables live at `lakehouse/kl_<env>/<layer>/<table>` and are registered as `kl_dev_<layer>.<table>` (the local stand-in for Unity Catalog `kl_dev.<layer>`).

```bash
python3.11 -m venv .venv && .venv/bin/pip install pyspark==3.5.3 delta-spark==3.3.0 pytest jupyter
export KESTREL_HMAC_KEY="change-me" PYTHONPATH=src              # pseudonymisation key: use a real secret
.venv/bin/python -m kestrel.pipeline            # all layers in order (--env dev|prod, --lakehouse DIR)
.venv/bin/python -m kestrel.bronze              # or one layer at a time:
.venv/bin/python -m kestrel.silver_sessions
.venv/bin/python -m kestrel.silver_learners
.venv/bin/python -m kestrel.silver_contacts
.venv/bin/python -m kestrel.gold
.venv/bin/pytest                                # demos: notebooks/bronze_demo, silver_demo, gold_demo
```

**Design.** *Bronze*: explicit all-string schemas, raw record kept in `_raw`, ingestion metadata, a SHA-256 ledger that skips files already loaded, and `replaceWhere _source_file` so a re-sent file replaces its own rows: reruns add nothing. *Silver*: each table reads only new Bronze rows (Delta Change Data Feed + streaming checkpoint, `availableNow`). Sessions apply CDC in `lsn` order with a MERGE guard `s.lsn > t.lsn` (late/older events can't overwrite; deletes are soft tombstones). Learners are SCD2 (`learner_records` → `learners`); late records rebuild only that learner's history. *Gold*: star schema (`fact_session`, `fact_contact`, `dim_learner`, `dim_date`) + daily metrics by programme and by queue, rebuilt each run. **Pseudonymisation**: `learner_ref` (spaces removed, Mod-11 checked) and phone numbers (normalised to `+44…`) become HMAC-SHA256 tokens with a secret key. A plain hash of a 10-digit ref can be brute-forced in minutes; a keyed one can't. The same key on both sides lets calls join to learners. Names, raw ref/phone and full postcode are never stored in Silver/Gold (district only). **DQ**: rows are flagged on the table (`dq_failed_rules`, `dq_warnings`, `is_quarantined`); **quarantine** when the row can't be used (null key, bad `op`/`lsn`, conflicting `lsn`, unknown status, `scheduled_start` > 1 year after the event, unreadable `updated_at`), **warn** when only one field is suspect and the rest is still true (negative duration, invalid ref, midnight-only timestamp, tutor double-booked). Nothing is silently dropped. **Paginated API in production**: OAuth client-credentials token from a secret scope, follow `next_page_token` until null, land each page as a raw file, respect `429`/`Retry-After` with exponential backoff + jitter, idempotent re-pulls by an `updated_since` watermark.

**Assumptions.** `updated_at` without a zone is UTC (L0022 arrives as `15:16:00` and `15:16:00Z` with identical values in BST, so both are UTC). All phones are UK. "Booked" = Booked + Attended + No-show (cancelled reported separately); no-show rate = no-show ÷ (attended + no-show). A session's day = UK date of `scheduled_start`. Service Level counts inbound only; threshold ≤ 30 s, short abandon < 10 s. AHT = talk + hold + ACW over answered contacts. A new learner version opens only when a Gold attribute changes (ref token, date of birth, postcode district, school), compared after normalisation; an invalid ref keeps the last valid token.

**Data issues found → handling.**
| Source | Issue | Handling |
|---|---|---|
| sessions | 5 exact duplicate events; 9 out-of-order `lsn`s; 3 deletes with null payload | dedup; apply by `lsn`; tombstone keeps last known values |
| sessions | null `session_id` (lsn 100777); S00124 scheduled in 2062; `no show` spelling; 4 midnight `event_ts` | quarantine; quarantine; normalised to `No-show`; warn |
| sessions | S00123 learner L0999 not in learners; tutor T008 two attended sessions 2 Nov 15:00 | Gold learner key −1; `tutor_double_booked` warning |
| sessions | 6 sessions still "Booked" after their date (no outcome recorded) | `pending` column in daily metrics; `outcome_missing` warning (no-show rate may be understated) |
| learners | 2 duplicate rows; L0022 in two timestamp formats; refs with spaces | collapsed to one record; normalised before hashing |
| learners | L0051 missing ref, L0052 bad check digit; 3 phone formats | warn, null token; normalised to `+44…` |
| contacts | 3 contacts repeated on pages 2–3; `disposition_code` appears from page 3 | one row per contact, later page wins; column kept |
| contacts | `wait_time_s` as string; CT000044 hold −45 s; `Z` and `+00:00` offsets | cast; warn + excluded from AHT; parsed to UTC |
| contacts | `within_sl_threshold` also true for abandoned calls; transfers; siblings share a phone | SL recomputed from wait; one row per queue; learner key −2 |

**Testing.** 120+ pytest tests (see the test catalogue in the design doc): edge cases per layer, reconciliation (Bronze 256 = 5 duplicates + 2 quarantined + 249 applied), and real-data runs compared with expected outputs built by independent stdlib scripts in `tests/expected/`.

**AI use.** Claude Code (Anthropic) was my pair programmer for design review, code, tests and drafting this README. I set the rules of engagement: every idea, mine included, had to be checked against Databricks best practice and argued for; nothing was built before I approved the design; and for each layer the tests and expected outputs (from independent stdlib scripts, sharing no code with the pipeline) came first for my review. The decisions that shaped the result:

| Decision | My input | Reasoning |
|---|---|---|
| Idempotent Bronze | Proposed overwriting per source file instead of blind appends | A rerun or a re-sent file must replace, never duplicate. Became a SHA-256 ledger + `replaceWhere _source_file`; raw layer kept all-string with no inference so nothing is lost before Silver decides |
| Out-of-order CDC | Asked whether to replay events or take the latest, and had `event_ts` profiled first | `event_ts` is not trustworthy (4 midnight-only stamps), so order by `lsn`; events are full row images, so latest-by-`lsn` equals a full replay, and a MERGE guard stops late events overwriting newer state |
| Quarantine design | Challenged a separate quarantine table and shared view | Followed the Databricks pattern instead: flags on the row (`dq_failed_rules`, `dq_warnings`, `is_quarantined`), so bad data stays queryable next to good data with no second copy to drift |
| Incremental Silver | Rejected re-reading all of Bronze each run | Cost grows with history otherwise. Silver reads only new rows (Change Data Feed + checkpoint), and every table is built so late, duplicate or conflicting rows arriving in a later run still land correctly |
| Data minimisation | No names anywhere; postcode district only; pseudonymise only what is needed | Learners are children (UK GDPR special care). Only `learner_ref` and phones become keyed HMAC tokens: a plain hash of a 10-digit ref is brute-forceable in minutes |
| What a new SCD2 version is | Only a change in a column Gold reports on; case or format changes are not changes | Keeps history meaningful. I then insisted school be tracked, so sessions report against the school a learner attended at the time |
| Timezones | Let the data decide: UK time if it shows UK time, otherwise UTC | L0022 sent the same row as `15:16` and `15:16Z` during BST, which proves the zone-less values are UTC |
| What "booked" means | Asked whether a cancelled slot gets rebooked | Counting cancelled as booked would double count a rebooked hour, so cancelled is its own column |
| Quarantine vs warn | I first leaned to quarantining negative durations | Accepted the counter-argument: one bad field would remove a real call from inbound, answered and Service Level. The rule is quarantine only when the row cannot be used |
| Checking the numbers | Spotted that a daily row did not add up | Exposed sessions still "Booked" after their date: a `pending` column and an `outcome_missing` warning, as the no-show rate may be understated |
