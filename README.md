# FlightIQ

A flight delay analytics warehouse that turns messy US flight data into clean, tested analytics, with a dashboard and an AI assistant that answers delay questions in plain English.

**Status:** week 1 of 6, ingestion.

## Architecture

```
BTS monthly zips -> Python ingestion -> raw Parquet (+ hash manifest)
                                          |
                     DuckDB warehouse, built and tested by dbt
                     staging -> intermediate -> marts (star schema)
                                          |
                     Streamlit dashboard  +  AI assistant (Claude, text-to-SQL)
```

| Layer | Tool |
| --- | --- |
| Source | [BTS Reporting Carrier On-Time Performance](https://www.transtats.bts.gov/), 2022 to 2025 |
| Ingestion | Python, requests, DuckDB (CSV to Parquet) |
| Warehouse | DuckDB |
| Transformation and tests | dbt Core with dbt-duckdb |
| Dashboard | Streamlit (coming in week 5) |
| AI assistant | Claude via the Anthropic API (coming in week 6) |
| CI | GitHub Actions: pytest and dbt parse |

## Setup

Use **Python 3.12** (dbt does not support 3.14 yet).

Windows (PowerShell):

```powershell
git clone https://github.com/<your-username>/flightiq.git
cd flightiq
py -3.12 -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

macOS or Linux:

```bash
git clone https://github.com/<your-username>/flightiq.git
cd flightiq
python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Load data

Start with one month (about 30 MB download), then load the rest:

```bash
python -m ingestion.download_bts --start 2024-01 --end 2024-01
python -m ingestion.check_raw
python -m ingestion.download_bts --start 2022-01 --end 2025-12
```

Re-running is safe: each zip's SHA-256 is stored in `data/raw/manifest.csv`, unchanged months are skipped, and a month that BTS re-published is reloaded. If the BTS site blocks the script, download the zips in your browser from `https://transtats.bts.gov/PREZIP/` and run with `--from-dir <folder>`.

Raw files land at `data/raw/flights/<year>/<month>/flights.parquet` with every column kept as text. Cleaning and typing happen in dbt, so nothing is silently changed at load time.

## Build the warehouse

```bash
cd flightiq_dbt
dbt build --profiles-dir .
```

## Tests

```bash
pytest -q
```

## Project layout

```
ingestion/        download_bts.py (raw loader), check_raw.py (row counts per month)
flightiq_dbt/     dbt project: sources, staging (intermediate and marts to come)
tests/            pytest tests for ingestion, using a small fake BTS zip
data/             local only, git-ignored: raw Parquet, manifest, flightiq.duckdb
```

## Roadmap

1. Ingestion: downloader, manifest, raw Parquet (done)
2. Staging models, schema contracts, first tests
3. Cleaning: UTC timestamps, overnight flights, status, diversions
4. Star schema marts, dbt docs
5. Streamlit dashboard
6. AI assistant with guardrails and an evaluation set
