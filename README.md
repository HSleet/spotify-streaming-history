# 🎵 Spotify Streaming History Pipeline

A modern, production-grade ETL pipeline for processing your personal Spotify streaming history exports. Built with **Polars**, **DuckDB**, and **Streamlit** for efficient data processing and interactive analytics.

## Features

- ✅ **Modular ETL Pipeline**: Bronze → Silver → Gold data architecture
- ✅ **Incremental Processing**: Smart file tracking—only new/modified files are reprocessed
- ✅ **Star Schema Analytics**: Dimensional model optimized for analytical queries
- ✅ **Interactive Dashboard**: Streamlit-based analytics dashboard
- ✅ **Modern Data Stack**: Polars for fast transformations, DuckDB for OLAP queries
- ✅ **Professional Packaging**: Distributed via PyPI with Poetry
- ✅ **Well-Tested**: pytest coverage, CI/CD ready

## Installation

### From PyPI

```bash
pip install spotify-streaming-pipeline
```

### From source (development)

Clone the repository, then install dependencies with [Poetry](https://python-poetry.org/docs/#installation):

```bash
git clone https://github.com/yourusername/spotify-streaming-pipeline.git
cd spotify-streaming-pipeline
poetry install
```

Use `poetry shell` or prefix CLI commands with `poetry run` (for example, `poetry run spotify-streaming-pipeline run --help`).

## Quick Start

### 1. Export Your Spotify Data

1. Go to [Spotify Account Settings](https://www.spotify.com/account)
2. Request "Extended Streaming History" (takes 30 days)
3. Download the ZIP file containing JSON files

### 2. Initialize Configuration

```bash
spotify-streaming-pipeline init-config
```

This creates `config/pipeline_config.yaml`. Edit it to point to your Spotify data directory.

### 3. Run the Pipeline

```bash
spotify-streaming-pipeline run --input-dir ~/spotify_data
```

This runs all three stages (Bronze → Silver → Gold). To run specific stages:

```bash
# Bronze layer only (raw ingestion)
spotify-streaming-pipeline run --input-dir ~/spotify_data --stage bronze

# Silver + Gold (transformations)
spotify-streaming-pipeline run --input-dir ~/spotify_data --stage silver --stage gold

# Force reprocessing all files
spotify-streaming-pipeline run --input-dir ~/spotify_data --force-all
```

### 4. Launch Interactive Dashboard

```bash
streamlit run dashboard/streamlit_app.py
```

Opens an interactive dashboard showing:
- Top artists by listening time
- Listening patterns by day/hour
- Skip rate analysis
- Summary statistics

## Architecture

### Bronze Layer (Raw Data)
Immutable raw Parquet files extracted from JSON exports, partitioned by `content_type` (track/podcast/audiobook) and `year`.

### Silver Layer (Clean Events)
Standardized listening events with:
- Parsed timestamps (`ts_start`, `ts_stop`)
- Unified column names across content types
- Derived fields (content_type, content_uri, etc.)

### Gold Layer (Dimensional Model)
Star schema optimized for analytics:
- **Fact Table**: `listening_events` (join keys + metrics)
- **Dimensions**: `dim_tracks`, `dim_artists`, `dim_albums`, `dim_date`

## Usage Examples

### Python API

```python
from pathlib import Path
from spotify_streaming_pipeline.utils.duckdb_utils import DuckDBAnalytics

# Query Gold layer
analytics = DuckDBAnalytics(Path("data/gold"))

# Top 10 artists
top_artists = analytics.top_artists(limit=10)
print(top_artists)

# Custom DuckDB query
result = analytics.query("""
    SELECT 
        da.artist_name,
        SUM(fe.ms_played) / 3600000 as hours_listened
    FROM listening_events fe
    JOIN dim_artists da ON fe.artist_id = da.artist_id
    GROUP BY da.artist_name
    ORDER BY hours_listened DESC
""")
```

### CLI

```bash
# Run full pipeline monthly with new exports
spotify-streaming-pipeline run --input-dir ~/spotify_data

# The pipeline automatically detects new files and only processes them
# (old files are skipped via .metadata/processed_files.json)
```

## Configuration

Edit `config/pipeline_config.yaml`:

```yaml
input_dir: ~/spotify_data
output_dir: data

# Listening session inactivity threshold (minutes)
session_inactivity_minutes: 30

# Track skip threshold (milliseconds)
skip_threshold_ms: 30000
```

## Development

### Setup

```bash
poetry install
```

### Run Tests

```bash
pytest
poetry run pytest --cov=src/spotify_streaming_pipeline
```

### Format Code

```bash
black .
ruff check --fix .
```

## Tech Stack

| Component | Technology | Purpose |
|-----------|-----------|---------|
| Processing | Polars | Fast, memory-efficient data transformations |
| Analytics | DuckDB | Embedded OLAP engine, SQL on Parquet |
| CLI | Typer | Modern Python CLI with type hints |
| Visualization | Streamlit | Interactive dashboard |
| Testing | pytest | Unit & integration tests |
| Packaging | Poetry | Dependency management & PyPI distribution |
| Storage | Parquet | Columnar, compressed data format |

## Data Privacy

- **No data is shipped** with this package
- Metadata (`processed_files.json`) is stored locally on your machine
- All processing happens locally on your computer
- Choose what you export to Spotify's servers

## Roadmap

- [ ] dbt integration (optional) for SQL-based transformations
- [ ] Advanced analytics (sessionization, cohort analysis)
- [ ] PostgreSQL sync for team sharing
- [ ] Scheduled pipeline execution (APScheduler)
- [ ] Docker/containerization

## Contributing

Contributions welcome! Please open issues or PRs for:
- Bug fixes
- Feature requests
- Documentation improvements
- Performance optimizations

## License

MIT License - see [LICENSE](LICENSE) for details

## Support

- 📖 [Full Documentation](https://github.com/yourusername/spotify-streaming-pipeline)
- 🐛 [Issue Tracker](https://github.com/yourusername/spotify-streaming-pipeline/issues)
- 💬 [Discussions](https://github.com/yourusername/spotify-streaming-pipeline/discussions)

---

Built with ❤️ for Spotify data enthusiasts
