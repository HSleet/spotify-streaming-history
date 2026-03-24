"""Data models and schemas."""

from datetime import datetime
from typing import Optional

from pydantic import BaseModel


class StreamingEvent(BaseModel):
    """Raw streaming event from Spotify JSON."""

    ts: str
    platform: str
    ms_played: int
    conn_country: Optional[str] = None
    ip_addr_decrypted: Optional[str] = None
    master_metadata_track_name: Optional[str] = None
    spotify_track_uri: Optional[str] = None
    master_metadata_album_artist_name: Optional[str] = None
    master_metadata_album_album_name: Optional[str] = None
    episode_name: Optional[str] = None
    episode_uri: Optional[str] = None
    podcast_name: Optional[str] = None
    reason_start: str
    reason_end: str
    shuffle: Optional[bool] = None
    skipped: Optional[bool] = None
    offline: Optional[bool] = None
    incognito_mode: Optional[bool] = None


class ProcessedFile(BaseModel):
    """Metadata for a processed file."""

    filename: str
    file_hash: str
    processed_at: datetime
    row_count: int
    min_ts: datetime
    max_ts: datetime


class ProcessingMetadata(BaseModel):
    """Container for processing metadata."""

    processed_files: list[ProcessedFile] = []

    def has_processed(self, filename: str, file_hash: str) -> bool:
        """Check if a file has been processed."""
        return any(
            f.filename == filename and f.file_hash == file_hash for f in self.processed_files
        )

    def add_processed(self, file_info: ProcessedFile) -> None:
        """Add a processed file to the registry."""
        # Remove any existing entry for this file
        self.processed_files = [f for f in self.processed_files if f.filename != file_info.filename]
        # Add the new entry
        self.processed_files.append(file_info)
