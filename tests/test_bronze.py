"""Tests for Bronze layer."""

import json
from pathlib import Path

import pytest
import polars as pl

from spotify_streaming_pipeline.config import PipelineConfig
from spotify_streaming_pipeline.stages.bronze import ingest_bronze


@pytest.fixture
def temp_pipeline_dir(tmp_path):
    """Create temporary directories for testing."""
    input_dir = tmp_path / "input"
    output_dir = tmp_path / "output"
    input_dir.mkdir()
    output_dir.mkdir()

    config = PipelineConfig(
        input_dir=input_dir,
        output_dir=output_dir,
        bronze_dir=output_dir / "bronze",
        silver_dir=output_dir / "silver",
        gold_dir=output_dir / "gold",
        metadata_dir=output_dir / ".metadata",
    )

    return config, input_dir, output_dir


def test_ingest_bronze_tracks(temp_pipeline_dir):
    """Test Bronze layer ingestion with track data."""
    config, input_dir, output_dir = temp_pipeline_dir

    # Create sample track data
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

    # Write sample data
    json_file = input_dir / "test_data.json"
    with open(json_file, "w") as f:
        json.dump(sample_data, f)

    # Run Bronze ingestion
    ingest_bronze(config)

    # Verify output
    expected_path = config.bronze_dir / "content_type=track/year=2023/data.parquet"
    assert expected_path.exists()

    # Verify data
    df = pl.read_parquet(expected_path)
    assert len(df) == 1
    assert df["master_metadata_track_name"][0] == "Test Track"

    # Verify metadata was tracked
    metadata_file = config.metadata_dir / "processed_files.json"
    assert metadata_file.exists()
