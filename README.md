# India Air Quality & Weather Pipeline

[![CI](https://github.com/BadamiAmarnath/india-air-quality-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/BadamiAmarnath/india-air-quality-pipeline/actions/workflows/ci.yml)
[![Daily pipeline](https://github.com/BadamiAmarnath/india-air-quality-pipeline/actions/workflows/daily.yml/badge.svg)](https://github.com/BadamiAmarnath/india-air-quality-pipeline/actions/workflows/daily.yml)

**Which Indian cities have the worst air, at what hours, and does rain or wind clean it?**

A daily batch pipeline on real, public data. Every morning at 06:30 IST a GitHub Actions
schedule collects the previous day's hourly air quality (PM2.5, PM10, NO₂, SO₂, O₃, CO, AQI) and
weather (temperature, humidity, rain, wind) for 20 Indian cities, loads the raw JSON into DuckDB,
models it with dbt into a star schema with India's CPCB AQI categories, checks the result and
refreshes a live dashboard on GitHub Pages. The same steps are an Airflow DAG for local runs, the
loader can land the raw JSON in a Snowflake stage instead, and GitHub Actions tests every push.

**Stack:** Python · Open-Meteo APIs · Snowflake (internal stage, VARIANT) · dbt Core ·
Apache Airflow 3.4 (Docker) · DuckDB (local runs and CI) · GitHub Actions · GitHub Pages dashboard

## Architecture

```mermaid
flowchart LR
    API["Open-Meteo APIs<br/>air quality + weather<br/>free, no key"]
    FILES["Raw JSON files<br/>one per source/city/day"]
    STAGE[("Snowflake stage<br/>@raw.landing")]
    RAW[("RAW tables<br/>VARIANT, 1 row per city-day")]
    DBT["dbt: staging → intermediate → marts<br/>star schema + tests"]
    DASH["Dashboard<br/>GitHub Pages"]
    GHA["GitHub Actions schedule<br/>daily 06:30 IST, on DuckDB"]
    AF["Airflow 3.4 in Docker<br/>same steps, local runs"]
    CI["GitHub Actions<br/>ruff · pytest · dbt build on DuckDB"]

    API -- "extract.py: retries, validation" --> FILES
    FILES -- "load.py: PUT" --> STAGE
    STAGE -- "COPY INTO, replace the date" --> RAW
    RAW --> DBT
    DBT -- "export_marts.py: CSV" --> DASH
    GHA -. "runs every step" .-> API
    AF -. "runs every step" .-> API
    CI -. "tests every push" .-> DBT
```

The diagram shows the Snowflake path. On DuckDB (the daily GitHub Actions run, local runs and CI)
`load.py` reads the same JSON files straight into the RAW tables.

The daily Airflow DAG (`aq_daily_pipeline`):

```
resolve_target_date ─┬─> extract_air_quality ─┬─> load_raw ─> dbt_source_freshness ─> dbt_build ─> check_row_counts
                     └─> extract_weather ─────┘
```

## In numbers

| | |
|---|---|
| Cities | 20, every region of India |
| History | 1 Jan 2024 onward: 1,071 days on 6 Dec 2026, one new day every morning |
| Raw documents | 42,840 (21,420 per source = 20 cities × 1,071 days) |
| Hourly fact rows | 514,080 in `fct_city_hourly` (20 × 24 × 1,071) |
| Backfill | 1,400 API requests (one per city per month per source), 0 failed; then daily loads |
| dbt | 9 models, 1 seed, 62 data tests: all pass on the full history (build: 30 s on DuckDB) |
| Python tests | 42 pytest tests (no network) + 6 Airflow DAG tests |
| Cost | ₹0: free APIs, Snowflake trial, GitHub Actions free for public repos |

The counts above are from 6 Dec 2026. The daily run adds 20 city-days each morning; the
dashboard always shows the current range.

## Findings

From `dbt/aq/analyses/` (run them against the marts to reproduce every number):

1. **Delhi has the worst air, at almost four times Bengaluru's level.** Over the last 12 months
   Delhi averaged **90 µg/m³** of PM2.5, 2.25× India's annual standard of 40, with **145 days**
   rated Poor or worse. Bengaluru (22.9) and Chennai (23.4) were the cleanest. The five worst
   cities (Delhi, Patna, Lucknow, Kanpur, Kolkata) all lie on the Indo-Gangetic Plain; 9 of the
   20 cities were above the annual standard.
2. **November is smog season, every year, and 2026 was the worst of the three.** Delhi's
   November average was 115.5 (2024), 101.6 (2025) and **119.3 µg/m³ (2026)**, with 14, 8 and 14
   Very Poor days; Lucknow (110.3) and Kanpur (103.0) also had their worst November in 2026.
3. **The air is worst late at night.** From October to February, PM2.5 across all cities peaks
   at **22:00 IST (65.0 µg/m³)** and is lowest at **15:00 (39.8)**. In Delhi the late-night level
   is 2.1× the afternoon one (122.8 vs 57.5). Wind is weakest at night, so pollution builds up.
4. **Wind cleans the air more than rain.** Compared with the same city in the same month, windy
   days (15+ km/h average) have **21% less PM2.5** and calm days (under 5 km/h) **13% more**.
   Rainy days (2.5 mm or more) have 7.6% less, and dry days 2.8% more.

**About the data.** Open-Meteo's air quality comes from the CAMS global model, i.e. modelled
values for a coarse grid cell around each city, not readings from a street-level CPCB monitor.
Models smooth out the sharpest local peaks, so the dataset has only one Severe day (Delhi,
10 January 2025: 24-hour average 257 µg/m³), fewer than CPCB station data would show. The
trends, rankings and daily cycles are what this data is good for.

## Dashboard

**Live:** https://badamiamarnath.github.io/india-air-quality-pipeline/ (GitHub Pages, `docs/`)

The plan's four views, rebuilt from the marts every time `python -m ingestion.export_marts` runs:
city ranking, hour-of-day heatmap, days per CPCB category, and rain/wind vs PM2.5, plus a
monthly trend per city. A Tableau Public version can be built from the same marts
(`dashboard/README.md`).

![Hour-of-day heatmap](dashboard/web_dashboard_heatmap.jpg)

## Data model

| Layer | Model | Grain / what it does |
|---|---|---|
| Raw | `raw.air_quality_hourly`, `raw.weather_hourly` | One row per city per day: the API response untouched in `payload` (VARIANT), plus `city_id`, `data_date`, `source_file`, `extracted_at`, `loaded_at` |
| Raw | `raw.cities` | The 20 cities from `ingestion/cities.csv` |
| Staging | `stg_air_quality_hourly`, `stg_weather_hourly` | Flatten the hourly arrays (one row per city per hour), clear names and units, IST + UTC timestamps, keep only the newest load of each day |
| Intermediate | `int_city_hourly` | Air quality joined to weather on city + hour (full outer join, with flags for a missing side) |
| Marts | `dim_city` | City, state, region (North/South/East/West/Central/Northeast), coordinates, coastal flag |
| | `dim_date` | Date, month, weekday, IMD season (Winter, Summer, Monsoon, Post-monsoon) |
| | `fct_city_hourly` | **One row per city per hour:** all pollutants and weather, hour of day, PM2.5-above-limit flag |
| | `fct_city_daily` | **One row per city per day:** 24-hour average and max PM2.5, **Indian CPCB AQI category**, hours above the safe limit, rain, wind, rainy-day flag |
| | `rpt_pm25_by_hour_of_day` | Average PM2.5 by city, month and hour, for the dashboard heatmap |

**Indian AQI category.** Open-Meteo only gives US and European AQI, so the CPCB category is
computed in dbt from the 24-hour average PM2.5, using a seed (`cpcb_pm25_bands.csv`): Good 0–30,
Satisfactory 31–60, Moderate 61–90, Poor 91–120, Very Poor 121–250, Severe above 250 µg/m³
(checked against the CPCB National AQI table).

**Tests** (`dbt build` runs them all): unique and not-null keys; unique `city_id` + `hour_ts_ist`;
`relationships` from the facts to `dim_city` and `dim_date`; `accepted_values` for the AQI
category, region and season; `accepted_range` for PM2.5 (0–2000), humidity (0–100), wind and
temperature; one raw document per city per day (catches a double load); source freshness
(RAW loaded in the last 26 hours); and two custom tests: **every city has exactly 24 hourly rows
for every day** (generic test `expect_rows_per_group`) and **every day has all 20 cities**.

## How to run it

### 1. Locally on DuckDB (no accounts needed, about 5 minutes)

```bash
python -m venv .venv
.venv\Scripts\activate                 # macOS/Linux: source .venv/bin/activate
pip install -r requirements-dev.txt
copy .env.example .env                 # macOS/Linux: cp .env.example .env
python -m ingestion.backfill --start 2026-11-01 --end 2026-11-24 --load
python -m ingestion.run_dbt build
```

Then `python -m ingestion.checks --date 2026-11-24` checks the row counts and
`python -m ingestion.export_marts` writes the dashboard CSVs.

### 2. On Snowflake

1. Create a Snowflake trial (Standard edition, AWS, Asia Pacific Mumbai).
2. `python -m ingestion.snowflake_keygen` makes a key pair in `secrets/` (git-ignored) and
   `secrets/snowflake_setup.sql`. Paste that file into a Snowsight worksheet and **Run All**.
   It creates an X-Small warehouse (60 s auto-suspend), a resource monitor (10 credits a month),
   the `AQ_DB` database, a role and a key-pair-only service user.
3. In `.env`: `WAREHOUSE=snowflake` and `SNOWFLAKE_ACCOUNT=<your account identifier>`.
4. The same commands as above now load into Snowflake (PUT to `@raw.landing`, then COPY INTO).

### 3. Every day with Airflow (Docker)

```bash
docker compose up -d --build
```

Open http://localhost:8080 (user `airflow`, password `airflow`) and switch on
`aq_daily_pipeline`. It runs at 06:30 IST for the previous day. If the laptop was off,
Airflow catches up on the missed days when it starts again. To run one date by hand, trigger
it with `{"target_date": "2026-11-24"}`.

### 4. Every day on GitHub Actions (no laptop needed)

`.github/workflows/daily.yml` runs the same steps at 06:30 IST every day on DuckDB: extract
yesterday, load, dbt source freshness, `dbt build`, row-count checks, then it commits the
refreshed `docs/data.json`, so the GitHub Pages dashboard updates itself. The warehouse is kept
between runs in the Actions cache; the first run (or one after the cache expires) rebuilds the
history with the backfill, and a run after a missed day fetches every missing day. To process
one date by hand: Actions → Daily pipeline → Run workflow, with `target_date`.

## The commands

Every step is a small CLI. Airflow calls exactly these, so a step can always be run by hand.

| Command | What it does |
|---|---|
| `python -m ingestion.extract --date D` | Calls both APIs for every city for day D; writes `data/raw/<source>/date=D/<city>.json` |
| `python -m ingestion.backfill --start A --end B` | History: one request per city per **month**, split into the same daily files; resumable |
| `python -m ingestion.load --date D` (or `--start/--end`) | Replaces those dates in the RAW tables (DuckDB or Snowflake) |
| `python -m ingestion.run_dbt build` | Any dbt command, with settings from `.env` |
| `python -m ingestion.checks --date D` | 20 raw docs per source, 480 hourly rows, 20 complete days |
| `python -m ingestion.export_marts` | Dashboard CSVs in `dashboard/data/` and `docs/data.json` for the web dashboard |
| `python -m ingestion.snowflake_keygen` | Key pair + one-time Snowflake setup script |

## Design decisions

- **ELT, raw kept untouched.** The API response is stored as-is (VARIANT); all reshaping happens
  in dbt. If a model is wrong it can be fixed and rebuilt without calling the API again.
- **Idempotent loads.** A load deletes the date range and loads it again inside one
  transaction (DELETE + COPY INTO with `FORCE = TRUE`). Loading a date twice gives the same rows,
  and readers never see a half-loaded day. Extract files are overwritten in place, too.
- **Fail loudly, not silently.** The extractor checks every response (24 hours, every variable,
  not all null) and the loader refuses to run if any city's file is missing.
- **IST days at the source.** The API is asked for `timezone=Asia/Kolkata`, so each request is
  exactly one IST day (00:00–23:00). Staging derives UTC from the response's offset.
- **Two weather endpoints.** The forecast API only accepts dates from about 3 months back; older
  days come from the historical-forecast API, an archive of the same models.
- **Backfill by month, not by day.** One request per city per month instead of per day, with a
  pause between requests. That is about 1,400 requests for 35 months instead of 40,000+,
  well inside Open-Meteo's free limits.
- **Same dbt models on Snowflake and DuckDB.** The only warehouse-specific SQL (flattening JSON
  arrays) sits in one macro with `adapter.dispatch`. CI runs the full `dbt build` on DuckDB with a
  saved day of real data, so every push is tested end to end without secrets or Snowflake credits.
- **Airflow only orchestrates.** Each task runs one CLI in its own virtualenv inside the image, so
  Airflow's and dbt's dependencies never clash, and nothing in the DAG has to be re-tested by hand.
- **Secrets.** Snowflake uses key-pair (JWT) auth for a `TYPE = SERVICE` user; there is no
  password anywhere. `profiles.yml` only reads environment variables; `.env` and `secrets/` are
  git-ignored.
- **Cost control.** X-Small warehouse, 60-second auto-suspend, a 10-credit monthly resource monitor.

## Problems I hit and how I fixed them

| Problem | Fix |
|---|---|
| The weather forecast API rejected older dates: *"Parameter 'start_date' is out of allowed range from 2026-08-24 to 2026-12-10"* | Dates older than 80 days use the historical-forecast API (the same models, archived); the rule lives in one place (`Source.endpoint_for`) and is unit-tested |
| Loading 21,000 small JSON files into DuckDB: its multi-file reader took 287 s for 14,000 files on Windows, row-by-row inserts 60 s | The loader first joins the day files into one newline-delimited JSON file; DuckDB reads that in under a second |
| Airflow 3 manual runs can have no logical date, so `data_interval_start` is undefined in templates and every task would fail | A first task, `resolve_target_date`, picks one date for the whole run (param → data interval → trigger time) and passes it on by XCom; unit-tested |
| Airflow 3.4 changed `retry_exponential_backoff` from true/false to a multiplier | Set it to `2.0` (2, 4, 8 minutes), checked in the DAG tests |
| A repo folder named `airflow/` shadowed the real `airflow` package in pytest | Renamed it (`Dockerfile` at the root, runtime files in `airflow-runtime/`) |
| A loader option to load only some cities would have deleted the other cities' rows for those dates (the load replaces whole dates) | The loader always loads every city and refuses to start if any file is missing |
| The API reset the connection once during the backfill | The retry with backoff recovered after 2 s; the backfill finished with no failed requests |
| Snowflake no longer allows password-only logins for programs | Key-pair (JWT) auth for a `TYPE = SERVICE` user |

## What I would do next

- **Incremental dbt models** (`unique_key` = city + hour) once the history is large; today a full
  rebuild of ~1M hourly rows takes seconds.
- **500 cities:** Open-Meteo accepts many coordinates in one request; extract in batches with a
  thread pool and keep the per-minute limit with the existing throttle.
- **Data every 5 minutes:** move from daily files to a stream (Kafka or Snowpipe Streaming) into
  the same RAW table, and keep dbt for the hourly/daily marts.
- Terraform for the Snowflake objects, dbt docs on GitHub Pages, alerts to Slack.

## Project layout

```
├── ingestion/               Python package: extract, backfill, load, checks, export (+ tests/)
│   ├── cities.csv           the 20 cities: state, region, coordinates
│   └── sql/                 RAW-layer DDL for Snowflake and DuckDB
├── dbt/aq/                  dbt project: staging, intermediate, marts, seed, macros, tests, analyses
├── dags/                    Airflow DAG aq_daily_pipeline
├── Dockerfile               Airflow 3.4 image + a separate venv for the pipeline
├── docker-compose.yaml      Airflow (LocalExecutor) + Postgres
├── snowflake/               one-time account setup (warehouse, DB, role, service user, monitor)
├── dashboard/               exported CSVs, Tableau guide, screenshot
├── docs/                    web dashboard (GitHub Pages): index.html + data.json
├── tests/                   Airflow DAG tests (run in CI)
└── .github/workflows/ci.yml
```
