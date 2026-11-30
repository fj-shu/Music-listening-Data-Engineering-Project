"""Clean the raw Last.fm 1K files and write them to the data lake as Parquet.

Input  (raw zone):
    userid-timestamp-artid-artname-traid-traname.tsv   tab-separated, no header
    userid-profile.csv                                  CSV with header

Output (processed zone), under --output:
    listens/year=YYYY/month=M/*.parquet   clean plays, partitioned by month so
                                          they can be loaded into Snowflake one
                                          month at a time
    users/*.parquet                       clean user profiles
    rejected_listens/*.parquet            rows that failed validation + reason
    quality_report/*.json                 row counts per outcome (one record)

Paths can be local (file://, plain paths) or ADLS (abfss://...).

Example:
    python spark/clean_lastfm.py \
        --listens-input data/raw/userid-timestamp-artid-artname-traid-traname.tsv \
        --users-input   data/raw/userid-profile.csv \
        --output        data/processed
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

LISTEN_FIELDS = ["user_id", "ts_raw", "artist_mbid", "artist_name", "track_mbid", "track_name"]
TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss'Z'"

# Last.fm started in 2002 and the dataset was collected in 2009. Anything outside
# this window is a client clock error, not a real play.
DEFAULT_MIN_TS = "2002-01-01"
DEFAULT_MAX_TS = "2010-01-01"


def blank_to_null(col: Column) -> Column:
    """Trim, and turn empty strings into NULL."""
    trimmed = F.trim(col)
    return F.when(trimmed == "", None).otherwise(trimmed)


def strip_control_chars(col: Column) -> Column:
    """Remove ASCII control characters (some names contain corrupted bytes)."""
    return F.regexp_replace(col, r"[\x00-\x08\x0B\x0C\x0E-\x1F\x7F]", "")


def parse_listens(lines: DataFrame, min_ts: str, max_ts: str) -> DataFrame:
    """Split raw TSV lines into typed columns and label each row with a reject reason.

    `lines` has one string column `value` (as produced by spark.read.text).
    Reading as text instead of CSV means quote characters or corrupted bytes in
    names can never shift columns: a line either has exactly 6 tab-separated
    fields or it is rejected.
    """
    parts = F.split(F.col("value"), "\t", -1)
    df = lines.select(F.col("value").alias("raw_line"), parts.alias("p"), F.size(parts).alias("n_fields"))

    for i, name in enumerate(LISTEN_FIELDS):
        df = df.withColumn(name, F.when(F.col("n_fields") == 6, F.col("p")[i]))

    df = (
        df.withColumn("user_id", blank_to_null(F.col("user_id")))
        .withColumn(
            "listened_at",
            F.try_to_timestamp(F.trim(F.col("ts_raw")), F.lit(TIMESTAMP_FORMAT)).cast("timestamp_ntz"),
        )
        .withColumn("artist_mbid", blank_to_null(F.col("artist_mbid")))
        .withColumn("artist_name", blank_to_null(strip_control_chars(F.col("artist_name"))))
        .withColumn("track_mbid", blank_to_null(F.col("track_mbid")))
        .withColumn("track_name", blank_to_null(strip_control_chars(F.col("track_name"))))
    )

    reason = (
        F.when(F.col("n_fields") != 6, "wrong_field_count")
        .when(F.col("user_id").isNull(), "missing_user")
        .when(F.col("listened_at").isNull(), "unparseable_timestamp")
        .when(
            (F.col("listened_at") < F.lit(min_ts).cast("timestamp_ntz"))
            | (F.col("listened_at") >= F.lit(max_ts).cast("timestamp_ntz")),
            "timestamp_out_of_range",
        )
        .when(F.col("artist_name").isNull() & F.col("artist_mbid").isNull(), "missing_artist")
        .when(F.col("track_name").isNull() & F.col("track_mbid").isNull(), "missing_track")
    )
    return df.withColumn("reject_reason", reason).drop("p", "ts_raw")


def valid_listens(parsed: DataFrame) -> DataFrame:
    return (
        parsed.where(F.col("reject_reason").isNull())
        .select(
            "user_id",
            "listened_at",
            "artist_mbid",
            "artist_name",
            "track_mbid",
            "track_name",
            F.year("listened_at").alias("year"),
            F.month("listened_at").alias("month"),
        )
    )


def rejected_listens(parsed: DataFrame) -> DataFrame:
    return parsed.where(F.col("reject_reason").isNotNull()).select("reject_reason", "n_fields", "raw_line")


def clean_users(raw: DataFrame) -> DataFrame:
    """`raw` is userid-profile.csv read with header=true and all columns as strings."""
    return raw.select(
        blank_to_null(F.col("`#id`")).alias("user_id"),
        blank_to_null(F.col("gender")).alias("gender"),
        blank_to_null(F.col("age")).alias("age"),
        blank_to_null(F.col("country")).alias("country"),
        blank_to_null(F.col("registered")).alias("registered"),
    ).where(F.col("user_id").isNotNull())


def build_spark(app_name: str = "clean_lastfm") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        # All timestamps in the source are UTC; never let the machine's zone leak in.
        .config("spark.sql.session.timeZone", "UTC")
        # Re-running for the same months only replaces those month folders.
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--listens-input", required=True)
    ap.add_argument("--users-input", required=True)
    ap.add_argument("--output", required=True, help="Base path of the processed zone")
    ap.add_argument("--min-ts", default=DEFAULT_MIN_TS)
    ap.add_argument("--max-ts", default=DEFAULT_MAX_TS)
    args = ap.parse_args()

    spark = build_spark()
    out = args.output.rstrip("/")

    # --- listens
    # Not cached on purpose: the parsed frame holds every raw line and does not
    # fit in memory on a laptop. Re-reading the text file is cheaper.
    lines = spark.read.text(args.listens_input)
    parsed = parse_listens(lines, args.min_ts, args.max_ts)

    (
        valid_listens(parsed)
        .repartition("year", "month")
        .sortWithinPartitions("listened_at")
        .write.mode("overwrite")
        .partitionBy("year", "month")
        .parquet(f"{out}/listens")
    )
    rejected_listens(parsed).coalesce(1).write.mode("overwrite").parquet(f"{out}/rejected_listens")

    # --- quality report, computed from what was actually written
    written = spark.read.parquet(f"{out}/listens")
    valid = written.agg(F.count("*"), F.min("listened_at"), F.max("listened_at")).first()
    rejected = {
        r["reject_reason"]: r["count"]
        for r in spark.read.parquet(f"{out}/rejected_listens").groupBy("reject_reason").count().collect()
    }
    report = {
        "run_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "input_lines": valid[0] + sum(rejected.values()),
        "valid": valid[0],
        "rejected": rejected,
        "min_listened_at": str(valid[1]),
        "max_listened_at": str(valid[2]),
        "months": written.select("year", "month").distinct().count(),
    }
    spark.createDataFrame([(str(report),)], "report string").coalesce(1).write.mode("overwrite").text(
        f"{out}/quality_report"
    )

    # --- users
    users_raw = spark.read.option("header", True).csv(args.users_input)
    clean_users(users_raw).coalesce(1).write.mode("overwrite").parquet(f"{out}/users")

    print("Quality report:", report)
    spark.stop()


if __name__ == "__main__":
    main()
