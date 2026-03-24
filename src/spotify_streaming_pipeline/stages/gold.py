"""Gold layer - dimensional model and analytical datamarts."""

from datetime import datetime, timedelta
from pathlib import Path

import polars as pl

from spotify_streaming_pipeline.config import PipelineConfig


def transform_to_gold(config: PipelineConfig) -> None:
    """Transform Silver data to Gold layer (star schema).

    Args:
        config: Pipeline configuration.
    """
    config.ensure_dirs()

    silver_dir = config.silver_dir / "listening_events"
    if not silver_dir.exists():
        raise ValueError(f"Silver directory does not exist: {silver_dir}")

    print("Transforming Silver to Gold layer (dimensional model)...")

    # Read all Silver data
    silver_files = list(silver_dir.rglob("*.parquet"))

    if not silver_files:
        print("No Silver data found.")
        return

    dfs = []
    for silver_file in sorted(silver_files):
        dfs.append(pl.read_parquet(silver_file))

    silver_df = pl.concat(dfs).sort("ts_start")

    # Build Dimension Tables
    print("  Building dimension tables...")

    # dim_date - create date dimension for all dates in data
    min_date = silver_df["ts_start"].min().date()
    max_date = silver_df["ts_start"].max().date()

    date_range = []
    current = min_date
    while current <= max_date:
        date_range.append(current)
        current += timedelta(days=1)

    dim_date = pl.DataFrame({"date_id": date_range}).with_columns(
        year=pl.col("date_id").dt.year(),
        month=pl.col("date_id").dt.month(),
        day=pl.col("date_id").dt.day(),
        quarter=((pl.col("date_id").dt.month() - 1) // 3) + 1,
        is_weekend=pl.col("date_id").dt.weekday().is_in([6, 7]),
        day_of_week=pl.col("date_id").dt.strftime("%A"),
    )

    output_path = config.gold_dir / "dim_date.parquet"
    dim_date.write_parquet(output_path)
    print(f"    ✓ dim_date: {len(dim_date)} rows")

    # dim_artists
    dim_artists = (
        silver_df.select("show_or_artist")
        .filter(pl.col("show_or_artist").is_not_null())
        .unique()
        .with_columns(
            pl.col("show_or_artist")
            .hash()
            .abs()
            .cast(pl.Utf8)
            .alias("artist_id")
        )
        .rename({"show_or_artist": "artist_name"})
        .select("artist_id", "artist_name")
    )
    dim_artists = dim_artists.with_columns(
        pl.col("artist_id").hash().abs().cast(pl.Utf8).str.slice(0, 16).alias("uri")
    )

    output_path = config.gold_dir / "dim_artists.parquet"
    dim_artists.write_parquet(output_path)
    print(f"    ✓ dim_artists: {len(dim_artists)} rows")

    # dim_albums
    dim_albums = (
        silver_df.select("album_or_show", "show_or_artist")
        .filter(pl.col("album_or_show").is_not_null())
        .unique()
        .with_columns(
            pl.col("album_or_show")
            .hash()
            .abs()
            .cast(pl.Utf8)
            .alias("album_id")
        )
        .rename(
            {
                "album_or_show": "album_name",
                "show_or_artist": "artist_name",
            }
        )
    )

    # Join with dim_artists to get artist_id
    dim_albums = dim_albums.join(
        dim_artists.select("artist_id", "artist_name"),
        on="artist_name",
        how="left",
    ).select("album_id", "album_name", "artist_id")

    dim_albums = dim_albums.with_columns(
        pl.col("album_id").hash().abs().cast(pl.Utf8).str.slice(0, 16).alias("uri")
    )

    output_path = config.gold_dir / "dim_albums.parquet"
    dim_albums.write_parquet(output_path)
    print(f"    ✓ dim_albums: {len(dim_albums)} rows")

    # dim_tracks
    dim_tracks = (
        silver_df.select("content_uri", "content_name")
        .filter(pl.col("content_uri").is_not_null())
        .unique()
        .with_columns(
            pl.col("content_uri")
            .hash()
            .abs()
            .cast(pl.Utf8)
            .str.slice(0, 16)
            .alias("track_id")
        )
        .rename({"content_name": "track_name"})
        .select("track_id", "track_name", "content_uri")
    )

    output_path = config.gold_dir / "dim_tracks.parquet"
    dim_tracks.write_parquet(output_path)
    print(f"    ✓ dim_tracks: {len(dim_tracks)} rows")

    # Build Fact Table
    print("  Building fact table...")

    # Start with normalized keys from silver
    fact = silver_df.select(
        "ts_start",
        "ts_stop",
        "ms_played",
        "skipped",
        "reason_end",
        "platform",
        "content_uri",
        "show_or_artist",
        "album_or_show",
    )

    # Join with dim_tracks
    fact = fact.join(
        dim_tracks.select("track_id", "content_uri"),
        on="content_uri",
        how="left",
    )

    # Join with dim_artists (rename dimension column to match fact key)
    artist_dim = dim_artists.select("artist_id", "artist_name").rename({"artist_name": "show_or_artist"})
    fact = fact.join(artist_dim, on="show_or_artist", how="left")

    # Join with dim_albums (rename dimension column to match fact key)
    album_dim = dim_albums.select("album_id", "album_name").rename({"album_name": "album_or_show"})
    fact = fact.join(album_dim, on="album_or_show", how="left")

    # Drop old keys and keep only IDs
    fact = fact.drop("content_uri", "show_or_artist", "album_or_show")

    # Add date_id
    fact = fact.with_columns(
        pl.col("ts_start").dt.date().alias("date_id")
    )

    # Select final columns in order
    fact = fact.select(
        "track_id",
        "artist_id",
        "album_id",
        "date_id",
        "ts_start",
        "ts_stop",
        "ms_played",
        "skipped",
        "reason_end",
        "platform",
    )

    output_path = config.gold_dir / "listening_events.parquet"
    fact.write_parquet(output_path)
    print(f"    ✓ listening_events: {len(fact)} rows")

    print("Gold layer transformation complete!")
