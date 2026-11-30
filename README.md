# Music Listening Data Engineering Project

An end-to-end batch data pipeline that turns 19 million raw Last.fm scrobbles into an analytics-ready
star schema and a dashboard about how people listen to music.

This project is inspired by [DataTalksClub Data Engineering Zoomcamp](https://github.com/DataTalksClub/data-engineering-zoomcamp).

> 🚧 **Work in progress.** Sections marked 🚧 describe components that are not built yet.
> The dbt project already runs end-to-end on a local sample (see [Quick start](#quick-start-local-no-cloud-account-needed)).

**Contents:**
[Problem](#problem-description) ·
[Dataset](#dataset) ·
[Architecture](#architecture) ·
[Data warehouse](#data-warehouse-design) ·
[Transformations](#transformations-dbt) ·
[Dashboard](#dashboard) ·
[Reproduce](#how-to-reproduce) ·
[Limitations](#limitations) ·
[Author](#author)

---

## Problem description

**Context.** Music streaming services log every track a user plays. A raw play log answers nothing by
itself: it is one huge, append-only file with no notion of sessions, inconsistent artist identifiers and
missing metadata. Before a product or editorial team can ask "what are people listening to?" someone has
to ingest, clean, model and aggregate it.

**Problem.** The [Last.fm 1K dataset](#dataset) contains the complete listening history of ~1,000
Last.fm users between 2005 and 2009: 19 million plays in a single 2.5 GB TSV file. It is not usable for
analysis as delivered:

- the file has no header, is sorted by user (not by time) and contains stray quote characters that break naive CSV parsing;
- **39% of artists have no MusicBrainz ID**, so artists and tracks have no reliable key;
- a play log has no concept of a *listening session*, which is the unit most behavioural questions are about;
- user attributes live in a separate file with free-text dates and mostly empty fields.

**This project** builds a reproducible pipeline that ingests the raw files into a data lake, cleans and
partitions them with Spark, loads them into Snowflake, and models them with dbt into a star schema and
reporting tables, so that the following questions can be answered from a dashboard:

1. **Activity over time** — how do listening volume and the number of active users change month by month, and how does this differ between countries?
2. **Popularity** — which artists are listened to most, by how many distinct listeners, and how do tastes differ by country?
3. **Listening behaviour** — how long is a typical listening session, and how often do users discover an artist they have never played before?

---

## Dataset

| | |
|---|---|
| Name | Last.fm Dataset – 1K users |
| Source | [ocelma.net](http://ocelma.net/MusicRecommendationDataset/lastfm-1K.html) (original), mirrored on [Kaggle](https://www.kaggle.com/datasets/neferfufi/lastfm) |
| Collected by | Òscar Celma (MTG / UPF) via the Last.fm API `user.getRecentTracks()` |
| Size | 19,150,868 plays · 992 users · 2.5 GB TSV |
| Period | 2005 – 2009 |
| License | Distributed with permission of Last.fm for **non-commercial use** |

### Files used

**`userid-timestamp-artid-artname-traid-traname.tsv`**: one row per play, tab-separated, no header.

| Column | Example | Notes |
|---|---|---|
| `user_id` | `user_000001` | |
| `timestamp` | `2009-05-04T13:54:10Z` | UTC |
| `artist_mbid` | `a7f7df4a-77d8-…` | MusicBrainz artist ID, **often empty** |
| `artist_name` | `坂本龍一` | UTF-8, many non-Latin names |
| `track_mbid` | | MusicBrainz recording ID, **often empty** |
| `track_name` | `Hibari (Live_2009_4_15)` | may contain `"` characters |

**`userid-profile.csv`**: one row per user: `#id, gender, age, country, registered`.

### Data quality findings

These were measured on the full user file and on a 221,701-row sample of the play log. They drive the
design decisions further down.

| Finding | Handling |
|---|---|
| No header, tab-separated | Explicit schema in Spark |
| 225 track names in the sample contain `"`; standard CSV quoting breaks the row | Quoting disabled (`quote=""`) |
| `artist_mbid` empty in ~5% of plays, `track_mbid` in ~15% | Surrogate keys: MBID if present, otherwise a hash of the normalised name |
| Same MBID spelled differently (e.g. 6 artists in the sample) | Dimensions keep the most frequent spelling |
| Same artist name under several MBIDs (57 names in the sample, 0.3% of plays), e.g. two IDs for "Moby" | MBID is trusted as the identity; names are **not** used to merge MBIDs (see [Artist identity](#artist-identity-and-missing-mbids)) |
| File sorted by user and newest-first, not globally by time | Spark repartitions by `year/month` so loads can be incremental |
| `age` empty for 71% of users, `gender` for 11%, `country` for 9% | Mapped to `Unknown`; age is not used as a main dashboard dimension |
| Registration date is free text (`Aug 13, 2006`) | Parsed in dbt with a cross-database macro |
| A few heavy users dominate play counts | Reports show **distinct listeners** next to play counts |

---

## Architecture

```mermaid
flowchart LR
    kaggle["Kaggle<br/>Last.fm 1K"]
    subgraph azure["Azure (provisioned by Terraform)"]
        raw[("ADLS Gen2<br/>raw/")]
        processed[("ADLS Gen2<br/>processed/<br/>year=/month=")]
    end
    subgraph snow["Snowflake (provisioned by Terraform)"]
        rawdb[("RAW")]
        marts[("STAGING → INTERMEDIATE → MARTS")]
    end
    spark["Spark<br/>clean + partition"]
    dash["Streamlit<br/>dashboard"]

    kaggle -- "Kestra: download" --> raw
    raw --> spark --> processed
    processed -- "Kestra: COPY INTO per month" --> rawdb
    rawdb -- "dbt build" --> marts
    marts --> dash
```

The whole pipeline is orchestrated by **Kestra**: one flow ingests and processes the raw files, and a
parametrised flow loads one month at a time into Snowflake and runs dbt, which makes backfilling the
2005–2009 history a matter of triggering it for each month.

### Technology choices

| Layer | Tool | Why |
|---|---|---|
| Cloud | **Azure** | Data lake and compute region shared with Snowflake |
| Infrastructure as code | **Terraform** (`azurerm` + `snowflakedb/snowflake`) | One `terraform apply` creates storage *and* the warehouse, schemas, roles and stage |
| Data lake | **ADLS Gen2** | Hierarchical namespace, so `year=/month=` partitions are real folders |
| Orchestration | **Kestra** | Declarative YAML flows, built-in Azure and Snowflake plugins, backfills |
| Batch processing | **Spark** | Parses the 2.5 GB malformed TSV and rewrites it as partitioned Parquet |
| Data warehouse | **Snowflake** | Separation of storage and compute, clustering keys, loads directly from ADLS |
| Transformations | **dbt Core** | Tested, documented SQL models; runs on DuckDB locally and on Snowflake in production |
| Dashboard | **Streamlit** | Python dashboard in the repo, publicly hosted on Streamlit Community Cloud |

**Tools not covered in the course:**

- **Azure** is Microsoft's cloud. Only its object storage (ADLS Gen2, the equivalent of GCS / S3) is used here.
- **Snowflake** is a cloud data warehouse, comparable to BigQuery. The account is created in an Azure region so data does not leave the cloud provider.
- **Streamlit** is a Python library for building data apps. It was shown in the course as a dashboard option; here it is also hosted publicly so reviewers can open it.
- **DuckDB** is an in-process analytical database. It is only used to develop and test the dbt project locally without a Snowflake account.

---

## Data warehouse design

### Schemas

| Schema | Contents | Written by |
|---|---|---|
| `RAW` | `LASTFM_LISTENS`, `LASTFM_USERS`, exactly as loaded from the lake | Kestra (`COPY INTO`) |
| `STAGING` | Typed, renamed, de-duplicated views | dbt |
| `INTERMEDIATE` | De-duplicated dimensions, sessionisation | dbt |
| `MARTS` | Star schema and reporting tables used by the dashboard | dbt |
| `SEEDS` | `countries` lookup (country → ISO code, continent) | dbt |

### Partitioning and clustering

Snowflake has **no user-defined partitions**. It automatically splits every table into
*micro-partitions* (50–500 MB of uncompressed data each) and stores the min/max of every column per
micro-partition. A query that filters on a column can skip ("prune") the micro-partitions whose range
does not match. A **clustering key** tells Snowflake to keep rows with similar key values in the same
micro-partitions, so that pruning is effective.

The fact table is clustered as follows:

```sql
-- fct_listens
cluster by (date_trunc('month', listened_at), user_country)
```

- **Month of `listened_at`**: every dashboard query filters on a time range. The month (≈ 55 distinct values) is used instead of the raw timestamp or date (≈ 1,600 days) because Snowflake recommends clustering keys of moderate cardinality.
- **`user_country`**: the second most common filter (country selector in the dashboard). Country is an attribute of the user, so it is deliberately **denormalised onto the fact table** to make it usable as a clustering key.
- Columns are ordered from lower to similar cardinality, as Snowflake recommends, and data is loaded month by month, so new data arrives already well clustered.

> **Honest note on scale:** compressed, this table is a few hundred MB, which is only tens of
> micro-partitions. Snowflake recommends clustering keys mainly for multi-terabyte tables, so the
> performance gain here is small. The key is chosen for the query pattern of the dashboard and would
> matter as data grows.
>
> 🚧 *Evidence to add: `SYSTEM$CLUSTERING_INFORMATION` output and a Query Profile screenshot showing partitions scanned vs. total for a month + country filter.*

---

## Transformations (dbt)

The dbt project lives in [`dbt/`](dbt/). It runs on **DuckDB** for local development (`--target dev`) and
on **Snowflake** in production (`--target prod`). The few syntax differences are isolated in
[`dbt/macros/cross_db.sql`](dbt/macros/cross_db.sql).

### Data model

```mermaid
erDiagram
    fct_listens }o--|| dim_user : user_id
    fct_listens }o--|| dim_artist : artist_key
    fct_listens }o--|| dim_track : track_key
    fct_listens }o--|| dim_date : listen_date
    fct_listens }o--|| fct_sessions : session_id
    dim_track }o--|| dim_artist : artist_key

    fct_listens {
        string listen_id PK
        string user_id FK
        string artist_key FK
        string track_key FK
        string session_id FK
        timestamp listened_at
        date listen_date
        string user_country "denormalised, clustering key"
    }
    fct_sessions {
        string session_id PK
        string user_id
        timestamp session_start
        int duration_minutes
        int n_listens
        int n_distinct_artists
    }
    dim_user {
        string user_id PK
        string gender
        string age_group
        string country
        string continent
        date registered_date
    }
    dim_artist {
        string artist_key PK
        string artist_mbid
        string artist_name
        boolean has_mbid
    }
    dim_track {
        string track_key PK
        string track_name
        string artist_key FK
    }
    dim_date {
        date date_day PK
        int year
        int month
        boolean is_weekend
    }
```

### Layers

| Layer | Model | What it does |
|---|---|---|
| staging | `stg_lastfm__listens` | Casts types, builds surrogate keys, removes exact duplicate plays |
| staging | `stg_lastfm__users` | Renames `#id`, parses registration date, normalises gender |
| intermediate | `int_artists_deduped`, `int_tracks_deduped` | One row per key, keeping the most frequent spelling |
| intermediate | `int_listen_sessions` | **Sessionisation**: a gap of more than 30 minutes (`var('session_gap_minutes')`) between two plays of the same user starts a new session |
| marts / core | `fct_listens` | Fact table, one row per play; **incremental** on `listened_at`, clustered (see above) |
| marts / core | `fct_sessions` | One row per session: duration, number of plays, distinct artists |
| marts / core | `dim_user`, `dim_artist`, `dim_track`, `dim_date` | Dimensions; `dim_date` is a continuous calendar so gaps are visible |
| marts / reporting | `rpt_monthly_activity` | Plays, active users and distinct artists per month × country |
| marts / reporting | `rpt_artist_monthly` | Plays and distinct listeners per artist × month × country |
| marts / reporting | `rpt_artist_discovery` | Artists heard for the first time per user × month |

### Key design decisions

- **Surrogate keys.** `artist_key = coalesce(artist_mbid, md5(lower(trim(artist_name))))`. The same
  pattern is used for tracks (hashing `artist|track`). Plays without an MBID are kept instead of being
  dropped, and artists that do have an MBID are still merged across spellings.
- **Sessions are computed over the full history** in the intermediate layer, so the incremental fact
  table assigns stable session IDs even when a session spans two loads.
- **Discovery is left-censored**: in a user's first month every artist is "new", so
  `rpt_artist_discovery` flags that month (`is_first_month`) for exclusion.

### Artist identity and missing MBIDs

A MusicBrainz ID (MBID) is a globally unique identifier for an artist or recording. Last.fm attaches
one when it can match the scrobble to MusicBrainz, which is not always the case:

| | Full dataset | Sample |
|---|---|---|
| Artists without MBID | 39% | 18% |
| Plays by artists without MBID | – | 5% |
| Plays of tracks without MBID | – | 15% |

Artists without an MBID are mostly the long tail (rarely played artists), so the share of affected
*plays* is far smaller than the share of affected *artists*. Without an MBID the key falls back to the
normalised name, which has known trade-offs:

| Case | Effect | Size |
|---|---|---|
| Two different artists share a name and both lack an MBID | Merged into one artist (cannot be detected from this data) | Unknown, long tail only |
| One artist is written two ways and lacks an MBID (`Beyonce` / `Beyoncé`) | Split into two artists | Long tail only |
| The same name has several MBIDs | Kept as separate artists; the minor IDs are either genuinely different artists (several bands are called "Air") or Last.fm matching errors, which cannot be told apart | 57 names, 0.3% of plays in the sample |
| No MBID at all | Cannot be enriched from MusicBrainz (genre, release year) | 5% of plays |

**Impact on results:** the top-artist rankings are essentially unaffected, because popular artists
almost always have an MBID. Counts of *distinct* artists and the discovery metric are approximate
(they can be slightly over- or under-counted in the long tail).

### Tests

46 dbt tests cover primary keys (`unique`, `not_null`), every foreign key of the fact table
(`relationships`), accepted values (`gender`, `age_group`, `continent`) and the grain of each reporting
table (`dbt_utils.unique_combination_of_columns`).

---

## Dashboard

🚧 *Link and screenshots will be added here.*

<!-- TODO: [Open the dashboard](https://<app>.streamlit.app) and add screenshots from images/ -->

**Filters** (apply to every tile): period, continent, country.

**Headline numbers:** total plays · active users · distinct artists · median session length.

| # | Tile | Type | Source | Answers |
|---|---|---|---|---|
| 1 | Plays and active users per month | Line chart (temporal) | `rpt_monthly_activity` | Question 1 |
| 2 | Top 10 artists for the selected country and period, by plays and by distinct listeners | Bar chart (categorical) | `rpt_artist_monthly` | Question 2 |
| 3 | Distribution of session length | Histogram | `fct_sessions` | Question 3 |
| 4 | New artists discovered per active user per month (first month of each user excluded) | Line chart | `rpt_artist_discovery` | Question 3 |

The dashboard connects to Snowflake with a read-only role and caches query results for one hour, so
visitors do not keep the warehouse running.

### Metric definitions

| Metric | Definition |
|---|---|
| Play | One scrobble, i.e. one row of the source file |
| Active users | Distinct users with at least one play in the calendar month (monthly active users). Not additive across months: for a multi-month period the headline number is a distinct count over the whole period |
| Distinct listeners | Distinct users who played an artist at least once in the selected period |
| Distinct artists | Distinct `artist_key` values (approximate in the long tail, see [Artist identity](#artist-identity-and-missing-mbids)) |
| Session | Consecutive plays of one user with no gap longer than 30 minutes; duration runs from the first to the last play |
| New artist | An artist a user plays for the first time in the dataset |

---

## How to reproduce

### Quick start (local, no cloud account needed)

Runs the full dbt project on a sample in a local DuckDB file. Takes a few minutes.

**Prerequisites:** Python 3.12, [uv](https://docs.astral.sh/uv/) (or `pip`), a Kaggle account with an
[API token](https://www.kaggle.com/docs/api) configured for the `kaggle` CLI.

```bash
# 0. Get the code
git clone https://github.com/fj-shu/Music-listening-Data-Engineering-Project.git
cd Music-listening-Data-Engineering-Project

# 1. Python environment
uv venv .venv --python 3.12
uv pip install --python .venv/bin/python dbt-duckdb duckdb kaggle

# 2. Download the two source files (the TSV arrives zipped)
mkdir -p data/raw data/sample
.venv/bin/kaggle datasets download neferfufi/lastfm -f userid-timestamp-artid-artname-traid-traname.tsv -p data/raw
.venv/bin/kaggle datasets download neferfufi/lastfm -f userid-profile.csv -p data/raw
unzip -o "data/raw/*.zip" -d data/raw

# 3. Take a sample (the full file also works, it just takes longer)
head -n 500000 data/raw/userid-timestamp-artid-artname-traid-traname.tsv > data/sample/listens_sample.tsv

# 4. Load into a local DuckDB "raw" schema
.venv/bin/python scripts/load_sample_duckdb.py \
    --listens data/sample/listens_sample.tsv \
    --users   data/raw/userid-profile.csv \
    --db      data/lastfm_dev.duckdb

# 5. Build and test all models
cd dbt
../.venv/bin/dbt deps  --profiles-dir .
../.venv/bin/dbt build --profiles-dir .
```

### Full pipeline on Azure + Snowflake 🚧

<!-- TODO: fill in as each component is built; keep commands in sync with the code. -->

1. **Accounts:** an Azure subscription and a Snowflake account created **in an Azure region**.
2. **Configuration:** `cp .env.example .env` and fill in the values; `cp terraform/terraform.tfvars.example terraform/terraform.tfvars`.
3. **Infrastructure:** `cd terraform && terraform init && terraform apply`
4. **Orchestration:** `docker compose -f kestra/docker-compose.yml up -d`, open Kestra at `http://localhost:8080`, add the secrets listed in `kestra/README.md`.
5. **Run:** execute the `lastfm_ingest` flow, then backfill `lastfm_load_month` for 2005-02 → 2009-06.
6. **Dashboard:** `streamlit run dashboard/app.py` locally, or open the hosted link above.
7. **Tear down:** `terraform destroy`

---

## Repository structure

```
.
├── dbt/                 dbt project (models, seeds, macros, tests)
├── scripts/             local helpers (load sample into DuckDB)
├── spark/               🚧 Spark cleaning jobs
├── kestra/              🚧 Kestra flows + docker-compose
├── terraform/           🚧 Azure + Snowflake infrastructure
├── dashboard/           🚧 Streamlit app
├── .env.example         all configuration, no secrets
└── README.md
```

---

## Limitations

- **Not representative of the music market.** The data covers ~1,000 self-selected Last.fm users, with
  the US and UK over-represented. Results describe this panel, not listeners in general.
- **The panel grows over time.** 83% of the users registered on Last.fm between 2004 and 2006, so the rise
  in active users over those years mostly reflects users joining, not listening growing.
- **Artist identity is approximate in the long tail** because of missing MBIDs (see
  [Artist identity](#artist-identity-and-missing-mbids)).
- **Timestamps are UTC.** Users' time zones are unknown, so "time of day" analyses would be skewed and are not included.
- **No track durations.** Session duration runs from the first to the last play and excludes the length of the final track.
- **Historical data.** The dataset ends in 2009; the "incremental" loads replay it month by month to demonstrate the pattern.

---

## Acknowledgements

- Data: [Last.fm](https://www.last.fm), collected by Òscar Celma.
  Celma, O. *Music Recommendation and Discovery in the Long Tail.* Springer, 2010.
- Course: [DataTalksClub Data Engineering Zoomcamp](https://github.com/DataTalksClub/data-engineering-zoomcamp).

---

## Author

**FANGJIE SHU** · [GitHub](https://github.com/fj-shu)
