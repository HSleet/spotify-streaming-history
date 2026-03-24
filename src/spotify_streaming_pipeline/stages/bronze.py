"""Bronze layer - raw data ingestion."""

import json
from pathlib import Path
from typing import Optional

import polars as pl

from spotify_streaming_pipeline.config import PipelineConfig
from spotify_streaming_pipeline.utils.file_tracking import FileTracker
from spotify_streaming_pipeline.utils.schemas import BronzeSchema


def ingest_bronze(config: PipelineConfig, force: bool = False) -> None:
    """Ingest raw JSON files to Bronze layer.

    Args:
        config: Pipeline configuration.
        force: If True, reprocess all files.
    """
    config.ensure_dirs()
    tracker = FileTracker(config.metadata_dir)

    input_dir = config.input_dir
    if not input_dir.exists():
        raise ValueError(f"Input directory does not exist: {input_dir}")
    
    # check if input is a zip file and extract if necessary
    if input_dir.is_file() and input_dir.suffix == ".zip":
        import zipfile

        with zipfile.ZipFile(input_dir, "r") as zip_ref:
            zip_ref.extractall(config.input_dir.parent)
        print(f"Extracted {input_dir} to {config.input_dir.parent}, now changing input_dir to {config.input_dir.parent}")
        input_dir = config.input_dir.parent

    # Get files to process
    if force:
        json_files = sorted(input_dir.rglob("*.json"))
    else:
        json_files = tracker.get_unprocessed_files(input_dir)

    if not json_files:
        print("No new files to process.")
        return

    print(f"Processing {len(json_files)} files...")

    all_dfs_by_type = {}

    for json_file in json_files:
        print(f"Ingesting {json_file.name}...")

        # Read JSON file
        with open(json_file) as f:
            raw_data = json.load(f)

        # Convert to DataFrame
        try: 
            df = pl.DataFrame(raw_data, infer_schema_length=None)
        except Exception as e:
            print(f"  Error occurred while converting {json_file.name} to DataFrame: {e}")
            continue

        # Detect content type based on filename and columns
        # Check filename first (videos are in Streaming_History_Video_*.json files)
        if "video" in json_file.name.lower():
            print("  Detected content type: video. Not in scope for now, skipping.")
            continue
        elif "spotify_track_uri" in df.columns and df["spotify_track_uri"].is_not_null().any():
            print("  Detected content type: track")
            content_type = "track"
        elif "audiobook_title" in df.columns and df["audiobook_title"].is_not_null().any():
            print("  Detected content type: audiobook")
            content_type = "audiobook"
        elif "episode_name" in df.columns and df["episode_name"].is_not_null().any():
            print("  Detected content type: podcast")
            content_type = "podcast"
        else:
            print("  Warning: Could not detect content type, defaulting to 'unknown'")
            content_type = "unknown"

        # Parse timestamps and extract year for partitioning
        df = df.with_columns(
            pl.col("ts").str.strptime(pl.Datetime, "%Y-%m-%dT%H:%M:%SZ").alias("ts_parsed")
        ).with_columns(
            pl.col("ts_parsed").dt.year().alias("year")
        )

        # Get min/max timestamps for metadata
        min_ts = df["ts_parsed"].min()
        max_ts = df["ts_parsed"].max()

        # Remove temporary columns
        df = df.drop("ts_parsed", "year")

        # Store by content type and file metadata
        
        if content_type not in all_dfs_by_type:
            all_dfs_by_type[content_type] = {"dfs": [df], "min_ts": min_ts, "max_ts": max_ts, "last_file": json_file}
        else:
            all_dfs_by_type[content_type]["dfs"].append(df)
            if min_ts < all_dfs_by_type[content_type]["min_ts"]:
                all_dfs_by_type[content_type]["min_ts"] = min_ts
            if max_ts > all_dfs_by_type[content_type]["max_ts"]:
                all_dfs_by_type[content_type]["max_ts"] = max_ts
            all_dfs_by_type[content_type]["last_file"] = json_file

    # Now write all accumulated data by content_type/year partition
    for content_type, data in all_dfs_by_type.items():
        if not data["dfs"]:
            continue

        # Normalize schemas before concatenating
        # Collect all unique columns across all dataframes
        all_columns = set()
        for df in data["dfs"]:
            all_columns.update(df.columns)
        
        # Ensure all dataframes have the same columns with consistent types (all as Utf8)
        normalized_dfs = []
        for df in data["dfs"]:
            for col in all_columns:
                if col not in df.columns:
                    # Add missing column as null Utf8
                    df = df.with_columns(pl.lit(None, pl.Utf8).alias(col))
                else:
                    # Cast existing column to Utf8 to ensure consistency
                    df = df.with_columns(pl.col(col).cast(pl.Utf8, strict=False))
            normalized_dfs.append(df)
        
        # Combine all files of this content type
        print(f"Combining {len(normalized_dfs)} dataframes for content type '{content_type}'...")
        combined_df = pl.concat(normalized_dfs)
        
        # Extract year for partitioning
        combined_df = combined_df.with_columns(
            pl.col("ts").str.slice(0, 4).cast(pl.Int32).alias("year")
        )

        # Write each year partition
        for year in combined_df["year"].unique().sort():
            year_df = combined_df.filter(pl.col("year") == year).drop("year")
            
            output_dir = config.bronze_dir / f"content_type={content_type}/year={year}"
            output_dir.mkdir(parents=True, exist_ok=True)
            output_path = output_dir / "data.parquet"
            year_df.write_parquet(output_path)
            
            print(
                f"  ✓ Saved {len(year_df)} rows to {output_path.relative_to(config.bronze_dir)}"
            )

        # Track processing (use file-level info)
        tracker.mark_processed(
            data["last_file"],
            row_count=len(combined_df),
            min_ts=data["min_ts"],
            max_ts=data["max_ts"],
        )

    print("Bronze layer ingestion complete!")
