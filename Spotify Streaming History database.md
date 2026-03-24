# Spotify Streaming History database

Personal data engineering project to ingest, transform, and analyze Spotify streaming history exports using a small OLAP architecture.

## Overview

This project builds a structured pipeline to process raw streaming history exports from Spotify into an analytics-ready dataset.

Pipeline stages:

1. **Bronze** – raw data ingestion
2. **Silver** – cleaned and normalized event data
3. **Gold** – analytical models and datamarts

Storage uses **Parquet** files for efficient analytical querying.

---

# Project Structure

```
spotify-streaming-history/
│
├── data/
│   ├── bronze/
│   │   ├── content_type=track/year=2016/
│   │   │   ├── streaming_history_0.parquet
│   │   │   └── streaming_history_1.parquet
│   │   ├── content_type=track/year=2017/
│   │   ├── content_type=podcast/year=2019/
│   │   └── content_type=audiobook/year=2021/
│   │
│   ├── silver/
│   │   └── listening_events/
│   │       ├── year=2016/
│   │       │   ├── part-000.parquet
│   │       │   └── part-001.parquet
│   │       └── year=2017/
│   │
│   ├── gold/
│   │   ├── listening_summary.parquet
│   │   ├── artist_metrics.parquet
│   │   └── daily_listening.parquet
│   │
│   └── .metadata/
│       └── processed_files.json  (tracks ingested files)
│
├── src/spotify_streaming_pipeline/
│   ├── __init__.py
│   ├── cli.py                  (Typer CLI interface)
│   ├── config.py               (config management)
│   ├── models.py               (pydantic schemas)
│   ├── stages/
│   │   ├── __init__.py
│   │   ├── bronze.py           (raw data ingestion)
│   │   ├── silver.py           (transformations & cleaning)
│   │   └── gold.py             (dimensional model & datamarts)
│   └── utils/
│       ├── __init__.py
│       ├── file_tracking.py    (incremental processing)
│       ├── schemas.py          (data schemas)
│       └── duckdb_utils.py     (DuckDB query helpers)
│
├── dashboard/
│   └── streamlit_app.py        (interactive analytics dashboard)
│
├── tests/
│   ├── test_bronze.py
│   ├── test_silver.py
│   ├── test_gold.py
│   └── test_integration.py
│
├── notebooks/
│   ├── exploratory_analysis.ipynb
│   └── analytics_examples.ipynb
│
├── config/
│   └── pipeline_config.yaml
│
├── pyproject.toml
├── README.md
└── .gitignore
```

---

# Data Layers

## Bronze – Raw Data

Raw PARQUET files extracted from the raw json files and sorted by year.

Characteristics:

* Immutable
* Partitioned by **content type** and **year**
* No schema changes or transformations
* Serves as the reproducible source of truth

Example fields:

```
ts
platform
ms_played
conn_country
ip_addr
master_metadata_track_name
spotify_track_uri
episode_name
audiobook_title
reason_start
reason_end
shuffle
skipped
offline
incognito_mode
```

---

## Silver – Clean Event Table

Normalized listening events stored as **Parquet**.

Transformations include:

* Standardized field names
* Media-type normalization
* Timestamp parsing
* Derived fields for analytics

Key derived columns:

```
ts_start  = original timestamp
ts_stop   = ts_start + ms_played
content_type
content_uri
content_name
show_or_artist
album_or_show
```

Example schema:

```
ts_start
ts_stop
ms_played
reason_start
reason_end
shuffle
skipped
offline
incognito_mode
platform
conn_country
ip_addr
content_type
content_uri
content_name
show_or_artist
album_or_show
```

---

## Gold – Analytical Models

Star schema dimensional model optimized for analytics queries.

**Fact Table: `listening_events`**
```
track_id (FK)
artist_id (FK)
album_id (FK)
date_id (FK)
ms_played
skipped
reason_end
platform
```

**Dimension Tables:**
```
dim_tracks (track_id, track_name, uri, duration_ms)
dim_artists (artist_id, artist_name, uri)
dim_albums (album_id, album_name, artist_id, uri)
dim_date (date_id, year, month, day, quarter, is_weekend, day_of_week)
```

This normalized structure enables efficient analytical queries and aggregations.


# Query Engine

Data can be queried directly using:

* **DuckDB** (recommended) – fast in-process OLAP engine for Parquet files, no external database needed
* Direct Parquet queries – Python libraries (Polars, Pandas) for ad-hoc analysis
* Streamlit dashboard – interactive analytics without SQL knowledge

Example DuckDB query:

```sql
SELECT 
  show_or_artist, 
  SUM(ms_played) / 3600000 AS hours_listened
FROM 'data/gold/listening_summary.parquet'
GROUP BY show_or_artist
ORDER BY hours_listened DESC;
```

Python usage:
```python
import duckdb
result = duckdb.query("""
  SELECT * FROM 'data/gold/listening_summary.parquet' 
  LIMIT 10
""").to_df()
```

---

# Tech Stack

| Component | Technology | Rationale |
|-----------|-----------|-----------|
| **Data Processing** | Polars | High performance, memory efficient transformations |
| **Analytics & OLAP** | DuckDB | Embedded SQL engine on Parquet, no external database |
| **CLI Interface** | Typer | Modern Python CLI with type hints, distributable |
| **Visualization** | Streamlit | Interactive dashboard for portfolio impact |
| **Packaging** | Poetry | Professional Python distribution via PyPI |
| **Testing** | pytest + coverage | Quality assurance and test metrics |
| **Storage Format** | Parquet | Columnar, compressed, schema-preserving |
| **CI/CD** | GitHub Actions | Automated testing on push (portfolio boost) |

---

# Incremental Processing

The pipeline tracks processed files on the **user's machine** to enable efficient re-runs:

```json
// .metadata/processed_files.json (stored locally on user's machine)
{
  "processed_files": [
    {
      "filename": "Streaming_History_Audio_2016_0.json",
      "file_hash": "abc123def456...",
      "processed_at": "2025-03-20T14:32:00Z",
      "row_count": 5432,
      "min_ts": "2016-01-01T00:00:00Z",
      "max_ts": "2016-12-31T23:59:59Z"
    }
  ]
}
```

**Processing Logic:**
1. Scan input directory for JSON files
2. Check against `.metadata/processed_files.json` (user's local metadata)
3. **If file hasn't been processed**: ingest to Bronze
4. **If file exists but is modified**: re-process
5. **If no new files**: skip to next stage
6. On successful run, update local metadata registry

This enables users to run `spotify-streaming-pipeline run` monthly with new exports—only new/modified files are processed.

CLI usage:
```bash
# Run full pipeline (auto-detects new files)
spotify-streaming-pipeline run --input-dir ~/spotify_data

# Run specific stages only
spotify-streaming-pipeline run --input-dir ~/spotify_data --stage bronze
spotify-streaming-pipeline run --input-dir ~/spotify_data --stage silver
spotify-streaming-pipeline run --input-dir ~/spotify_data --stage gold

# Force reprocessing all files
spotify-streaming-pipeline run --input-dir ~/spotify_data --force-all

# Launch interactive dashboard
streamlit run dashboard/streamlit_app.py
```

---

# Goals

* ✅ Build a **reproducible, incremental ETL pipeline** with intelligent local file tracking
* ✅ Preserve **full listening event history** with partitioned Parquet storage
* ✅ Enable **fast analytics queries** using DuckDB on dimensional Gold layer
* ✅ Provide **professional, distributable Python package** via PyPI + Poetry
* ✅ Create **interactive dashboard** (Streamlit) for insight discovery
* ✅ Support **advanced analytics** in dashboard:
  * Listening time trends by artist/album/track
  * Skip rate and engagement analysis over time
  * Platform/country usage patterns
  * Temporal listening patterns (by hour, day, week, month, year)
  * Session analysis and listening duration metrics
* ✅ Make it **easy for users** to run with their own Spotify data:
  ```bash
  pip install spotify-streaming-pipeline
  spotify-streaming-pipeline run --input-dir ~/spotify_data
  streamlit run dashboard/streamlit_app.py
  ```
* ✅ Showcase **modern data stack** on portfolio:
  * Polars + DuckDB (trending 2025 tools)
  * Professional Python packaging (Poetry, PyPI)
  * Full-stack: ETL → Analytics → Visualization
  * CI/CD with GitHub Actions

---
