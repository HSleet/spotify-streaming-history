"""Tests for Silver layer."""

from pathlib import Path

import pytest
import polars as pl

from spotify_streaming_pipeline.config import PipelineConfig
from spotify_streaming_pipeline.stages.bronze import ingest_bronze
from spotify_streaming_pipeline.stages.silver import transform_to_silver


@pytest.fixture
def pipeline_with_bronze_data(tmp_path):
    """Create pipeline with sample Bronze data."""
    import json

    config = PipelineConfig(
        input_dir=tmp_path / "input",
        output_dir=tmp_path / "output",
        bronze_dir=tmp_path / "output/bronze",
        silver_dir=tmp_path / "output/silver",
        gold_dir=tmp_path / "output/gold",
        metadata_dir=tmp_path / "output/.metadata",
    )

    # Create input data
    config.input_dir.mkdir()
    sample_data = [
        {
            "ts": "2023-01-01T10:00:00Z",
            "platform": "Linux",
            "ms_played": 180000,
            "conn_country": "US",
            "ip_addr_decrypted": "192.168.1.1",
            "master_metadata_track_name": "Test Track",
            "spotify_track_uri": "spotify:track:123",
            "master_metadata_album_artist_name": "Test Artist",
            "master_metadata_album_album_name": "Test Album",
            "episode_name": None,
            "episode_uri": None,
            "podcast_name": None,
            "reason_start": "trackdone",
            "reason_end": "trackdone",
            "shuffle": False,
            "skipped": False,
            "offline": False,
            "incognito_mode": False,
        }
    ]

    json_file = config.input_dir / "test_data.json"
    with open(json_file, "w") as f:
        json.dump(sample_data, f)

    # Ingest to Bronze
    ingest_bronze(config)

    return config


def test_silver_transformation(pipeline_with_bronze_data):
    """Test Silver layer transformation."""
    config = pipeline_with_bronze_data

    # Transform to Silver
    transform_to_silver(config)

    # Verify output
    expected_path = config.silver_dir / "listening_events/year=2023/data.parquet"
    assert expected_path.exists()

    # Verify structure
    df = pl.read_parquet(expected_path)
    assert "ts_start" in df.columns
    assert "ts_stop" in df.columns
    assert "content_type" in df.columns
    assert "content_name" in df.columns
    assert len(df) == 1
