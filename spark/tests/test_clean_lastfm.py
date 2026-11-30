import datetime as dt
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import clean_lastfm as cl  # noqa: E402

MBID = "a7f7df4a-77d8-4f12-8acd-5c60c93f4de8"


@pytest.fixture(scope="module")
def spark():
    s = (
        SparkSession.builder.master("local[1]")
        .appName("test_clean_lastfm")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield s
    s.stop()


def parse(spark, lines):
    df = spark.createDataFrame([(l,) for l in lines], "value string")
    rows = cl.parse_listens(df, cl.DEFAULT_MIN_TS, cl.DEFAULT_MAX_TS).collect()
    return {r["raw_line"]: r for r in rows}


def test_valid_line_is_typed(spark):
    line = f"user_000001\t2009-05-04T13:54:10Z\t{MBID}\t坂本龍一\t\tHibari (Live_2009_4_15)"
    r = parse(spark, [line])[line]
    assert r["reject_reason"] is None
    assert r["listened_at"] == dt.datetime(2009, 5, 4, 13, 54, 10)
    assert r["artist_name"] == "坂本龍一"
    assert r["track_mbid"] is None  # empty string -> NULL


def test_quotes_do_not_break_columns(spark):
    line = 'user_000002\t2008-01-01T00:00:00Z\t\tSome "Band\t\tTrack "with" quotes'
    r = parse(spark, [line])[line]
    assert r["reject_reason"] is None
    assert r["artist_name"] == 'Some "Band'
    assert r["track_name"] == 'Track "with" quotes'


def test_control_characters_are_removed(spark):
    line = "user_000033\t2007-06-27T17:25:22Z\t\tMiyavi\t\tBw_R\x01Mkj"
    r = parse(spark, [line])[line]
    assert r["reject_reason"] is None
    assert r["track_name"] == "Bw_RMkj"


@pytest.mark.parametrize(
    "line, reason",
    [
        ("user_000003\t2008-01-01T00:00:00Z\tonly five fields\tx\ty", "wrong_field_count"),
        ("user_000003\t2008-01-01T00:00:00Z\t\tA\t\tB\textra", "wrong_field_count"),
        ("\t2008-01-01T00:00:00Z\t\tA\t\tB", "missing_user"),
        ("user_000003\tnot-a-date\t\tA\t\tB", "unparseable_timestamp"),
        ("user_000003\t1970-01-01T00:00:00Z\t\tA\t\tB", "timestamp_out_of_range"),
        ("user_000003\t2012-01-01T00:00:00Z\t\tA\t\tB", "timestamp_out_of_range"),
        ("user_000003\t2008-01-01T00:00:00Z\t\t \t\tB", "missing_artist"),
        ("user_000003\t2008-01-01T00:00:00Z\t\tA\t\t", "missing_track"),
    ],
)
def test_reject_reasons(spark, line, reason):
    assert parse(spark, [line])[line]["reject_reason"] == reason


def test_artist_with_mbid_but_no_name_is_kept(spark):
    line = f"user_000004\t2008-01-01T00:00:00Z\t{MBID}\t\t\tB"
    assert parse(spark, [line])[line]["reject_reason"] is None


def test_valid_listens_adds_partition_columns(spark):
    df = spark.createDataFrame([("user_000001\t2006-03-15T10:00:00Z\t\tA\t\tB",)], "value string")
    row = cl.valid_listens(cl.parse_listens(df, cl.DEFAULT_MIN_TS, cl.DEFAULT_MAX_TS)).first()
    assert (row["year"], row["month"]) == (2006, 3)


def test_clean_users(spark):
    raw = spark.createDataFrame(
        [("user_000001", "m", "", "Japan", "Aug 13, 2006"), ("", "f", "20", "Peru", "")],
        "`#id` string, gender string, age string, country string, registered string",
    )
    rows = cl.clean_users(raw).collect()
    assert len(rows) == 1  # row without id dropped
    assert rows[0]["user_id"] == "user_000001"
    assert rows[0]["age"] is None
