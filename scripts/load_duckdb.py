"""Load Last.fm 1K data into a local DuckDB `raw` schema.

Mirrors the Snowflake RAW tables (RAW.LASTFM_LISTENS, RAW.LASTFM_USERS) so the
dbt project can be developed and tested locally with `DBT_TARGET=dev`.

Two input modes:

  1. Spark output (recommended, same data that is loaded into Snowflake):
       python scripts/load_duckdb.py --processed data/processed --db data/lastfm_dev.duckdb

  2. Raw files, e.g. a quick sample taken with `head`:
       python scripts/load_duckdb.py \
           --listens data/sample/listens_sample.tsv \
           --users   data/raw/userid-profile.csv \
           --db      data/lastfm_dev.duckdb
"""

import argparse
from pathlib import Path

import duckdb

LISTENS_FROM_TSV = """
create or replace table raw.lastfm_listens as
select
    user_id,
    strptime(ts, '%Y-%m-%dT%H:%M:%SZ') as listened_at,   -- UTC
    nullif(artist_mbid, '') as artist_mbid,
    artist_name,
    nullif(track_mbid, '')  as track_mbid,
    track_name
from read_csv(
    ?,
    delim = '\t', header = false, quote = '', escape = '',
    ignore_errors = true,
    columns = {
        'user_id': 'VARCHAR', 'ts': 'VARCHAR',
        'artist_mbid': 'VARCHAR', 'artist_name': 'VARCHAR',
        'track_mbid': 'VARCHAR', 'track_name': 'VARCHAR'
    }
)
"""

USERS_FROM_CSV = """
create or replace table raw.lastfm_users as
select "#id" as user_id, gender, cast(age as varchar) as age, country, registered
from read_csv(?, header = true, all_varchar = true)
"""

LISTENS_FROM_PARQUET = """
create or replace table raw.lastfm_listens as
select user_id, listened_at, artist_mbid, artist_name, track_mbid, track_name
from read_parquet(?)
"""

USERS_FROM_PARQUET = """
create or replace table raw.lastfm_users as
select user_id, gender, age, country, registered
from read_parquet(?)
"""


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--processed", type=Path, help="Base folder written by spark/clean_lastfm.py")
    p.add_argument("--listens", type=Path, help="Raw listens TSV (alternative to --processed)")
    p.add_argument("--users", type=Path, help="Raw userid-profile.csv (alternative to --processed)")
    p.add_argument("--db", required=True, type=Path)
    args = p.parse_args()

    if not args.processed and not (args.listens and args.users):
        p.error("give either --processed, or both --listens and --users")

    args.db.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(args.db))
    con.execute("create schema if not exists raw")

    if args.processed:
        con.execute(LISTENS_FROM_PARQUET, [str(args.processed / "listens" / "**" / "*.parquet")])
        con.execute(USERS_FROM_PARQUET, [str(args.processed / "users" / "*.parquet")])
    else:
        con.execute(LISTENS_FROM_TSV, [str(args.listens)])
        con.execute(USERS_FROM_CSV, [str(args.users)])

    for t in ("raw.lastfm_listens", "raw.lastfm_users"):
        n = con.execute(f"select count(*) from {t}").fetchone()[0]
        print(f"{t}: {n:,} rows")
    con.close()


if __name__ == "__main__":
    main()
