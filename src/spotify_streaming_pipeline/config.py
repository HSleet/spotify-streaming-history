"""Configuration management for the pipeline."""

from pathlib import Path
from typing import Optional

import yaml
from pydantic import BaseModel, ConfigDict, Field


class PipelineConfig(BaseModel):
    """Pipeline configuration."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    input_dir: Path = Field(description="Directory containing raw Spotify JSON files")
    output_dir: Path = Field(
        default=Path("data"), description="Output directory for pipeline data"
    )
    bronze_dir: Path = Field(default=Path("data/bronze"), description="Bronze layer directory")
    silver_dir: Path = Field(default=Path("data/silver"), description="Silver layer directory")
    gold_dir: Path = Field(default=Path("data/gold"), description="Gold layer directory")
    metadata_dir: Path = Field(default=Path("data/.metadata"), description="Metadata directory")

    # Processing settings
    session_inactivity_minutes: int = Field(
        default=30,
        description="Minutes of inactivity to split listening sessions",
    )
    skip_threshold_ms: int = Field(
        default=15000,
        description="Milliseconds threshold for skipped tracks",
    )

    def ensure_dirs(self) -> None:
        """Create all necessary directories."""
        for dir_path in [self.bronze_dir, self.silver_dir, self.gold_dir, self.metadata_dir]:
            dir_path.mkdir(parents=True, exist_ok=True)


def load_config(config_path: Optional[Path] = None) -> PipelineConfig:
    """Load configuration from YAML file or use defaults.

    Args:
        config_path: Path to configuration file. If None, uses default.

    Returns:
        PipelineConfig object.
    """
    if config_path and config_path.exists():
        with open(config_path) as f:
            config_dict = yaml.safe_load(f)
        return PipelineConfig(**config_dict)
    return PipelineConfig(input_dir=Path.cwd())


def create_sample_config(output_path: Path) -> None:
    """Create a sample configuration file.

    Args:
        output_path: Path where to save the sample config.
    """
    config = PipelineConfig(input_dir=Path("~/spotify_data").expanduser())
    with open(output_path, "w") as f:
        yaml.dump(config.model_dump(), f, default_flow_style=False)
