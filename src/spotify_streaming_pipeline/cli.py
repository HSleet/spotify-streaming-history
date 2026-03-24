"""Command-line interface using Typer."""

from pathlib import Path
from typing import Optional

import typer

from spotify_streaming_pipeline.config import load_config, create_sample_config
from spotify_streaming_pipeline.stages.bronze import ingest_bronze
from spotify_streaming_pipeline.stages.silver import transform_to_silver
from spotify_streaming_pipeline.stages.gold import transform_to_gold

app = typer.Typer(
    help="Spotify Streaming History ETL Pipeline",
    no_args_is_help=True,
)


@app.command()
def run(
    input_dir: Optional[Path] = typer.Option(
        None,
        "--input-dir",
        help="Directory containing Spotify JSON export files",
    ),
    output_dir: Optional[Path] = typer.Option(
        None,
        "--output-dir",
        help="Output directory for pipeline data",
    ),
    stage: Optional[str] = typer.Option(
        None,
        "--stage",
        help="Run specific stage: bronze, silver, gold (default: all)",
    ),
    config_file: Optional[Path] = typer.Option(
        None,
        "--config",
        help="Path to configuration file",
    ),
    force_all: bool = typer.Option(
        False,
        "--force-all",
        help="Reprocess all files, ignoring metadata",
    ),
) -> None:
    """Run the Spotify streaming pipeline.

    By default, runs the full pipeline (bronze -> silver -> gold).
    Use --stage to run a specific stage.
    """
    # Load configuration
    config = load_config(config_file)

    # Override with CLI options
    if input_dir:
        config.input_dir = input_dir
    if output_dir:
        config.output_dir = output_dir

    try:
        # Determine which stages to run
        stages = []
        if stage:
            if stage not in ["bronze", "silver", "gold"]:
                typer.echo(
                    f"Invalid stage: {stage}. Must be one of: bronze, silver, gold",
                    err=True,
                )
                raise typer.Exit(1)
            stages = [stage]
        else:
            stages = ["bronze", "silver", "gold"]

        # Run pipeline
        if "bronze" in stages:
            typer.echo("🟫 Running Bronze layer ingestion...")
            ingest_bronze(config, force=force_all)

        if "silver" in stages:
            typer.echo("🔶 Running Silver layer transformation...")
            transform_to_silver(config)

        if "gold" in stages:
            typer.echo("🟨 Running Gold layer transformation...")
            transform_to_gold(config)

        typer.echo("✅ Pipeline complete!")

    except Exception as e:
        typer.echo(f"❌ Error: {e}", err=True)
        raise typer.Exit(1)


@app.command()
def init_config(
    output_path: Path = typer.Option(
        "config/pipeline_config.yaml",
        "--output",
        help="Where to save the sample config file",
    ),
) -> None:
    """Create a sample configuration file.

    Use this to customize pipeline settings like input directory,
    session inactivity threshold, and skip detection threshold.
    """
    output_path.parent.mkdir(parents=True, exist_ok=True)
    create_sample_config(output_path)
    typer.echo(f"✅ Sample config created at {output_path}")
    typer.echo(f"📝 Edit the file to customize your pipeline settings")


if __name__ == "__main__":
    app()
