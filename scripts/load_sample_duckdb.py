"""Load Last.fm 1K files into a local DuckDB `raw` schema.

Mirrors the Snowflake RAW tables (RAW.LASTFM_LISTENS, RAW.LASTFM_USERS) so the
dbt project can be developed locally with `DBT_TARGET=dev` before any cloud
resources exist.

Usage:
    python scripts/load_sample_duckdb.py \
        --listens data/sample/listens_sample.tsv \
        --users   data/sample/userid-profile.csv \
        --db      data/lastfm_dev.duckdb
"""

import argparse
from pathlib import Path

import duckdb


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--listens", required=True, type=Path)
    p.add_argument("--users", required=True, type=Path)
    p.add_argument("--db", required=True, type=Path)
    args = p.parse_args()

    args.db.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(args.db))
    con.execute("create schema if not exists raw")

    # The TSV has no header, and track names contain stray double quotes,
    # so quoting is disabled. Malformed lines are skipped and counted.
    con.execute(
        """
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
            delim = '\t',
            header = false,
            quote = '',
            escape = '',
            ignore_errors = true,
            columns = {
                'user_id': 'VARCHAR', 'ts': 'VARCHAR',
                'artist_mbid': 'VARCHAR', 'artist_name': 'VARCHAR',
                'track_mbid': 'VARCHAR', 'track_name': 'VARCHAR'
            }
        )
        """,
        [str(args.listens)],
    )

    con.execute(
        """
        create or replace table raw.lastfm_users as
        select
            "#id"      as user_id,
            gender,
            cast(age as varchar) as age,
            country,
            registered
        from read_csv(?, header = true, all_varchar = true)
        """,
        [str(args.users)],
    )

    for t in ("raw.lastfm_listens", "raw.lastfm_users"):
        n = con.execute(f"select count(*) from {t}").fetchone()[0]
        print(f"{t}: {n:,} rows")
    con.close()


if __name__ == "__main__":
    main()
