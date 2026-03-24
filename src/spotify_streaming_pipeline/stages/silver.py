"""Silver layer - data cleaning and normalization."""

from datetime import datetime, timedelta
from pathlib import Path

import polars as pl

from spotify_streaming_pipeline.config import PipelineConfig
from spotify_streaming_pipeline.utils.schemas import SilverSchema


def transform_to_silver(config: PipelineConfig) -> None:
    """Transform Bronze data to Silver layer.

    Args:
        config: Pipeline configuration.
    """
    config.ensure_dirs()

    bronze_dir = config.bronze_dir
    if not bronze_dir.exists():
        raise ValueError(f"Bronze directory does not exist: {bronze_dir}")

    print("Transforming Bronze to Silver layer...")

    # Find all Parquet files in Bronze
    bronze_files = list(bronze_dir.rglob("*.parquet"))

    if not bronze_files:
        print("No Bronze data found.")
        return

    dfs = []

    for bronze_file in sorted(bronze_files):
        print(f"Processing {bronze_file.relative_to(bronze_dir)}...")

        # Read Bronze data
        df = pl.read_parquet(bronze_file)

        # Parse timestamp once
        df = df.with_columns(
            pl.col("ts").str.strptime(pl.Datetime, "%Y-%m-%dT%H:%M:%SZ").alias("ts_start")
        )

        # Determine content type based on Bronze file path
        file_path_str = str(bronze_file)
        is_video = "content_type=video" in file_path_str
        is_podcast = "content_type=podcast" in file_path_str
        is_audiobook = "content_type=audiobook" in file_path_str
        is_track = "content_type=track" in file_path_str

        # Determine content type and normalize
        # Check what columns have actual data to determine type
        if is_track and "spotify_track_uri" in df.columns and df["spotify_track_uri"].is_not_null().any():
            # Regular track data
            df = df.select(
                "ts_start",
                "ms_played",
                "reason_start",
                "reason_end",
                "shuffle",
                "skipped",
                "offline",
                "incognito_mode",
                "platform",
                "conn_country",
                pl.lit("track").alias("content_type"),
                pl.col("spotify_track_uri").alias("content_uri"),
                pl.col("master_metadata_track_name").alias("content_name"),
                pl.col("master_metadata_album_artist_name").alias("show_or_artist"),
                pl.col("master_metadata_album_album_name").alias("album_or_show"),
            )

        elif is_video and "spotify_episode_uri" in df.columns:
            # Video data - treat as track type
            df = df.select(
                "ts_start",
                "ms_played",
                "reason_start",
                "reason_end",
                "shuffle",
                "skipped",
                "offline",
                "incognito_mode",
                "platform",
                "conn_country",
                pl.lit("track").alias("content_type"),
                pl.col("spotify_episode_uri").alias("content_uri"),
                pl.col("episode_name").alias("content_name"),
                pl.col("episode_show_name").alias("show_or_artist"),
                pl.lit(None, pl.Utf8).alias("album_or_show"),
            )

        elif is_podcast and "episode_name" in df.columns and df["episode_name"].is_not_null().any():
            # Podcast data
            df = df.select(
                "ts_start",
                "ms_played",
                "reason_start",
                "reason_end",
                "shuffle",
                "skipped",
                "offline",
                "incognito_mode",
                "platform",
                "conn_country",
                pl.lit("podcast").alias("content_type"),
                pl.col("spotify_episode_uri").alias("content_uri"),
                pl.col("episode_name").alias("content_name"),
                pl.col("episode_show_name").alias("show_or_artist"),
                pl.lit(None, pl.Utf8).alias("album_or_show"),
            )

        elif is_audiobook and "audiobook_title" in df.columns and df["audiobook_title"].is_not_null().any():
            # Audiobook data
            df = df.select(
                "ts_start",
                "ms_played",
                "reason_start",
                "reason_end",
                "shuffle",
                "skipped",
                "offline",
                "incognito_mode",
                "platform",
                "conn_country",
                pl.lit("audiobook").alias("content_type"),
                pl.col("audiobook_uri").alias("content_uri"),
                pl.col("audiobook_chapter_title").alias("content_name"),
                pl.col("audiobook_title").alias("show_or_artist"),
                pl.lit(None, pl.Utf8).alias("album_or_show"),
            )

        else:
            # Unknown content type - try to capture what we have
            print(f"  Warning: Could not detect content type for {bronze_file.name}")
            continue

        # Calculate ts_stop (ts_start + ms_played)
        # Cast ms_played to Int64 since it was cast to Utf8 in Bronze normalization
        df = df.with_columns(
            (pl.col("ts_start") + pl.duration(milliseconds=pl.col("ms_played").cast(pl.Int64))).alias(
                "ts_stop"
            )
        )

        # Reorder columns and cast ms_played to Int64
        df = df.with_columns(
            pl.col("ms_played").cast(pl.Int64)
        ).select(
            "ts_start",
            "ts_stop",
            "ms_played",
            "reason_start",
            "reason_end",
            "shuffle",
            "skipped",
            "offline",
            "incognito_mode",
            "platform",
            "conn_country",
            "content_type",
            "content_uri",
            "content_name",
            "show_or_artist",
            "album_or_show",
        )

        dfs.append(df)

    if not dfs:
        print("No data could be transformed.")
        return

    # Combine all data
    silver_df = pl.concat(dfs)

    # Sort by timestamp
    silver_df = silver_df.sort("ts_start")

    # Partition by year
    silver_df = silver_df.with_columns(
        pl.col("ts_start").dt.year().alias("year")
    )

    for year in silver_df["year"].unique().sort():
        year_df = silver_df.filter(pl.col("year") == year).drop("year")

        output_dir = config.silver_dir / "listening_events" / f"year={year}"
        output_dir.mkdir(parents=True, exist_ok=True)

        output_path = output_dir / "data.parquet"
        year_df.write_parquet(output_path)
        print(f"  ✓ Saved {len(year_df)} rows to {output_path.relative_to(config.silver_dir)}")

    print("Silver layer transformation complete!")
