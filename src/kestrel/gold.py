"""Gold: star schema (fact_session, fact_contact, dim_learner, dim_date) + daily metrics in UK local time."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from kestrel.config import Config
from kestrel.log import get_logger, setup_logging

log = get_logger(__name__)

LAYER = "gold"
UK_TZ = "Europe/London"
SL_THRESHOLD_S = 30
SHORT_ABANDON_S = 10
UNKNOWN_LEARNER, SHARED_PHONE = -1, -2
BOOKED = ["Booked", "Attended", "No-show"]
TABLES = ["dim_learner", "dim_date", "fact_session", "fact_contact", "daily_programme_metrics", "daily_queue_metrics"]


def uk_date(ts: Column) -> Column:
    return F.to_date(F.from_utc_timestamp(ts, UK_TZ))


def date_key(d: Column) -> Column:
    return F.date_format(d, "yyyyMMdd").cast("int")


def keyed_learners(learners: DataFrame) -> DataFrame:
    """Surrogate key per learner version; marks each learner's first version."""
    first = F.min("valid_from").over(Window.partitionBy("learner_id"))
    return (
        learners.withColumn("learner_key", F.row_number().over(Window.orderBy("learner_id", "valid_from")))
        .withColumn("_is_first", F.col("valid_from") == first)
    )


def as_of(at: Column) -> Column:
    """Version valid at `at`; a time before the first version uses the first version."""
    return ((F.col("k.valid_from") <= at) | F.col("k._is_first")) & (
        F.col("k.valid_to").isNull() | (at < F.col("k.valid_to"))
    )


def build_dim_learner(learners: DataFrame) -> DataFrame:
    dim = keyed_learners(learners).select(
        "learner_key", "learner_id", "learner_ref_token", "postcode_district", "school_code",
        "valid_from", "valid_to", "is_current",
    )
    unknown = learners.sparkSession.createDataFrame(
        [(UNKNOWN_LEARNER, "unknown"), (SHARED_PHONE, "shared guardian phone")], "learner_key int, learner_id string"
    )
    return dim.unionByName(unknown.withColumn("learner_key", F.col("learner_key").cast(dim.schema["learner_key"].dataType)),
                           allowMissingColumns=True)


def age_band(age: Column) -> Column:
    return (
        F.when(age.isNull(), "unknown").when(age < 7, "under 7").when(age <= 10, "7-10")
        .when(age <= 13, "11-13").when(age <= 16, "14-16").otherwise("17+")
    )


def build_fact_session(sessions: DataFrame, learners: DataFrame) -> DataFrame:
    """One row per non-deleted session, on the UK date of scheduled_start."""
    # "now" for outcome_missing = latest event in the data, so results don't depend on the run date
    latest_event = sessions.agg(F.max("event_ts").alias("_latest_event"))
    live = sessions.filter(~F.col("is_deleted") & F.col("scheduled_start").isNotNull()).withColumn(
        "session_date", uk_date(F.col("scheduled_start"))
    )
    k = keyed_learners(learners).alias("k")
    joined = live.alias("s").join(
        k, (F.col("s.learner_id") == F.col("k.learner_id")) & as_of(F.col("s.scheduled_start")), "left"
    ).crossJoin(latest_event)
    active = F.col("status") != "Cancelled"
    slot = Window.partitionBy("tutor_id", "scheduled_start")
    return joined.select(
        "s.session_id", date_key(F.col("session_date")).alias("date_key"), "session_date", "s.scheduled_start",
        "s.programme", "s.status", "s.tutor_id", "s.learner_id",
        F.coalesce("k.learner_key", F.lit(UNKNOWN_LEARNER)).alias("learner_key"),
        age_band(F.floor(F.months_between("session_date", "k.date_of_birth") / 12)).alias("age_band"),
        "_latest_event",
    ).withColumn(
        "dq_warnings",
        F.array_compact(F.array(
            F.when(active & (F.sum(active.cast("int")).over(slot) > 1), F.lit("tutor_double_booked")),
            F.when((F.col("status") == "Booked") & (F.col("scheduled_start") < F.col("_latest_event")),
                   F.lit("outcome_missing")),
        )),
    ).drop("_latest_event")


def build_fact_contact(contacts: DataFrame, learners: DataFrame) -> DataFrame:
    """One row per valid contact, on the UK date of started_at, linked to a learner by phone token."""
    valid = contacts.filter(~F.col("is_quarantined")).withColumn("contact_date", uk_date(F.col("started_at")))
    k = keyed_learners(learners).alias("k")
    matches = (
        valid.alias("c").join(k, (F.col("c.phone_token") == F.col("k.guardian_phone_token"))
                              & as_of(F.col("c.started_at")))
        .groupBy("c.contact_id")
        .agg(F.countDistinct("k.learner_id").alias("_n"), F.min("k.learner_key").alias("_key"))
    )
    inbound = F.col("contact_type") == "inbound"
    durations_ok = F.lit(True)
    for c in ["talk_time_s", "hold_time_s", "acw_time_s"]:
        durations_ok = durations_ok & F.coalesce(F.col(c) >= 0, F.lit(False))
    return valid.join(matches, "contact_id", "left").select(
        "contact_id", "interaction_id", date_key(F.col("contact_date")).alias("date_key"), "contact_date",
        "started_at", "queue", "contact_type", "answered", "abandoned", "wait_time_s",
        F.when(F.col("answered") & durations_ok,
               F.col("talk_time_s") + F.col("hold_time_s") + F.col("acw_time_s")).alias("handle_time_s"),
        F.coalesce(inbound & F.col("answered") & (F.col("wait_time_s") <= SL_THRESHOLD_S), F.lit(False))
        .alias("answered_within_sl"),
        F.coalesce(inbound & F.col("abandoned") & (F.col("wait_time_s") < SHORT_ABANDON_S), F.lit(False))
        .alias("abandoned_short"),
        F.when(F.col("_n") == 1, F.col("_key")).when(F.col("_n") > 1, SHARED_PHONE)
        .otherwise(UNKNOWN_LEARNER).alias("learner_key"),
        "phone_token", "dq_warnings",
    )


def build_dim_date(fact_session: DataFrame, fact_contact: DataFrame) -> DataFrame:
    days = fact_session.select(F.col("session_date").alias("d")).unionByName(
        fact_contact.select(F.col("contact_date").alias("d"))
    )
    bounds = days.agg(F.min("d").alias("lo"), F.max("d").alias("hi"))
    return (
        bounds.select(F.explode(F.sequence("lo", "hi")).alias("date"))
        .select(
            date_key(F.col("date")).alias("date_key"), "date",
            F.date_format("date", "EEEE").alias("day_name"),
            F.date_format("date", "yyyy-MM").alias("month"),
            F.dayofweek("date").isin(1, 7).alias("is_weekend"),
        )
        .orderBy("date")
    )


def daily_programme_metrics(fact_session: DataFrame) -> DataFrame:
    def count(cond: Column) -> Column:
        return F.sum(cond.cast("int"))

    status = F.col("status")
    agg = fact_session.groupBy("session_date", "programme").agg(
        count(status.isin(*BOOKED)).alias("booked"),
        count(status == "Attended").alias("attended"),
        count(status == "No-show").alias("no_show"),
        count(status == "Booked").alias("pending"),
        count(status == "Cancelled").alias("cancelled"),
    )
    shown = F.col("attended") + F.col("no_show")
    return agg.withColumn("no_show_rate", F.when(shown > 0, F.col("no_show") / shown))


def daily_queue_metrics(fact_contact: DataFrame) -> DataFrame:
    inbound = F.col("contact_type") == "inbound"
    agg = fact_contact.groupBy("contact_date", "queue").agg(
        F.sum(inbound.cast("int")).alias("inbound"),
        F.sum((inbound & F.col("answered")).cast("int")).alias("answered"),
        F.sum(F.col("answered_within_sl").cast("int")).alias("answered_within_sl"),
        F.sum(F.col("abandoned_short").cast("int")).alias("abandoned_short"),
        F.avg("handle_time_s").alias("avg_handle_time_s"),
    )
    denom = F.col("inbound") - F.col("abandoned_short")
    return agg.select(
        "contact_date", "queue", "inbound", "answered", "answered_within_sl", "abandoned_short",
        F.when(denom > 0, (F.col("answered_within_sl") + F.col("abandoned_short")) / denom).alias("service_level"),
        "avg_handle_time_s",
    )


def run_gold(spark: SparkSession, cfg: Config) -> dict[str, int]:
    """Rebuild all Gold tables from Silver (overwrite: small, deterministic, idempotent)."""
    log.info("Gold started")

    def silver(name: str) -> DataFrame:
        return spark.read.format("delta").load(cfg.table_path("silver", name))

    learners = silver("learners")
    fact_session = build_fact_session(silver("sessions"), learners).localCheckpoint()
    fact_contact = build_fact_contact(silver("contacts"), learners).localCheckpoint()
    tables = {
        "dim_learner": build_dim_learner(learners),
        "dim_date": build_dim_date(fact_session, fact_contact),
        "fact_session": fact_session,
        "fact_contact": fact_contact,
        "daily_programme_metrics": daily_programme_metrics(fact_session),
        "daily_queue_metrics": daily_queue_metrics(fact_contact),
    }
    stats = {}
    for name, df in tables.items():
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(cfg.table_path(LAYER, name))
        stats[name] = spark.read.format("delta").load(cfg.table_path(LAYER, name)).count()
    log.info("Gold finished")
    return stats


def main() -> None:  # pragma: no cover - thin CLI wrapper
    import argparse

    from kestrel.catalog import register_tables
    from kestrel.spark import build_spark

    parser = argparse.ArgumentParser(description="Build Gold from Silver")
    parser.add_argument("--lakehouse", default="lakehouse")
    parser.add_argument("--env", default="dev", choices=["dev", "prod"])
    args = parser.parse_args()

    setup_logging()
    cfg = Config(landing_dir=Path("data"), lakehouse_dir=Path(args.lakehouse), env=args.env)
    log.info("Spark session init")
    spark = build_spark("kestrel-gold")
    log.info("Spark started")
    try:
        run_gold(spark, cfg)
        register_tables(spark, cfg, LAYER, TABLES)
        log.info("Gold tables registered")
    finally:
        spark.stop()
        log.info("Spark finished")


if __name__ == "__main__":  # pragma: no cover
    main()
