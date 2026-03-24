"""File tracking and incremental processing utilities."""

import hashlib
import json
from pathlib import Path
from typing import Optional

from datetime import datetime

from spotify_streaming_pipeline.models import ProcessingMetadata, ProcessedFile


def calculate_file_hash(file_path: Path) -> str:
    """Calculate MD5 hash of a file.

    Args:
        file_path: Path to the file.

    Returns:
        MD5 hash string.
    """
    md5 = hashlib.md5()
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(4096), b""):
            md5.update(chunk)
    return md5.hexdigest()


class FileTracker:
    """Tracks processed files for incremental processing."""

    def __init__(self, metadata_dir: Path):
        """Initialize file tracker.

        Args:
            metadata_dir: Directory to store metadata files.
        """
        self.metadata_dir = metadata_dir
        self.metadata_dir.mkdir(parents=True, exist_ok=True)
        self.metadata_file = self.metadata_dir / "processed_files.json"
        self.metadata = self._load_metadata()

    def _load_metadata(self) -> ProcessingMetadata:
        """Load metadata from disk."""
        if self.metadata_file.exists():
            with open(self.metadata_file) as f:
                data = json.load(f)
            # Convert datetime strings back to datetime objects
            for file_info in data.get("processed_files", []):
                file_info["processed_at"] = datetime.fromisoformat(file_info["processed_at"])
                file_info["min_ts"] = datetime.fromisoformat(file_info["min_ts"])
                file_info["max_ts"] = datetime.fromisoformat(file_info["max_ts"])
            return ProcessingMetadata(**data)
        return ProcessingMetadata()

    def _save_metadata(self) -> None:
        """Save metadata to disk."""
        with open(self.metadata_file, "w") as f:
            data = {
                "processed_files": [
                    {
                        **f.model_dump(),
                        "processed_at": f.processed_at.isoformat(),
                        "min_ts": f.min_ts.isoformat(),
                        "max_ts": f.max_ts.isoformat(),
                    }
                    for f in self.metadata.processed_files
                ]
            }
            json.dump(data, f, indent=2)

    def is_processed(self, file_path: Path) -> bool:
        """Check if a file has already been processed.

        Args:
            file_path: Path to the file.

        Returns:
            True if file has been processed and hasn't changed.
        """
        file_hash = calculate_file_hash(file_path)
        return self.metadata.has_processed(file_path.name, file_hash)

    def get_unprocessed_files(self, input_dir: Path) -> list[Path]:
        """Get list of unprocessed JSON files.

        Args:
            input_dir: Directory containing JSON files.

        Returns:
            List of unprocessed file paths.
        """
        print(f"Checking for unprocessed files in {input_dir}...")
        json_files = sorted(input_dir.rglob("*.json"))
        return [f for f in json_files if not self.is_processed(f)]

    def mark_processed(
        self,
        file_path: Path,
        row_count: int,
        min_ts: datetime,
        max_ts: datetime,
    ) -> None:
        """Mark a file as processed.

        Args:
            file_path: Path to the file.
            row_count: Number of rows in the file.
            min_ts: Minimum timestamp in the file.
            max_ts: Maximum timestamp in the file.
        """
        file_hash = calculate_file_hash(file_path)
        file_info = ProcessedFile(
            filename=file_path.name,
            file_hash=file_hash,
            processed_at=datetime.now(),
            row_count=row_count,
            min_ts=min_ts,
            max_ts=max_ts,
        )
        self.metadata.add_processed(file_info)
        self._save_metadata()
