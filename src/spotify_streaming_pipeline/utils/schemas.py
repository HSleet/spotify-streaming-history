"""Data schemas for Bronze, Silver, and Gold layers."""

import polars as pl


class BronzeSchema:
    """Schema for Bronze layer (raw data)."""

    @staticmethod
    def get_schema() -> dict:
        """Get Bronze layer schema."""
        return {
            "ts": pl.Utf8,
            "platform": pl.Utf8,
            "ms_played": pl.Int64,
            "conn_country": pl.Utf8,
            "ip_addr_decrypted": pl.Utf8,
            "master_metadata_track_name": pl.Utf8,
            "spotify_track_uri": pl.Utf8,
            "master_metadata_album_artist_name": pl.Utf8,
            "master_metadata_album_album_name": pl.Utf8,
            "episode_name": pl.Utf8,
            "episode_uri": pl.Utf8,
            "podcast_name": pl.Utf8,
            "reason_start": pl.Utf8,
            "reason_end": pl.Utf8,
            "shuffle": pl.Boolean,
            "skipped": pl.Boolean,
            "offline": pl.Boolean,
            "incognito_mode": pl.Boolean,
        }


class SilverSchema:
    """Schema for Silver layer (cleaned event data)."""

    @staticmethod
    def get_schema() -> dict:
        """Get Silver layer schema."""
        return {
            "ts_start": pl.Datetime,
            "ts_stop": pl.Datetime,
            "ms_played": pl.Int64,
            "reason_start": pl.Utf8,
            "reason_end": pl.Utf8,
            "shuffle": pl.Boolean,
            "skipped": pl.Boolean,
            "offline": pl.Boolean,
            "incognito_mode": pl.Boolean,
            "platform": pl.Utf8,
            "conn_country": pl.Utf8,
            "content_type": pl.Utf8,
            "content_uri": pl.Utf8,
            "content_name": pl.Utf8,
            "show_or_artist": pl.Utf8,
            "album_or_show": pl.Utf8,
        }


class GoldSchema:
    """Schema for Gold layer (dimensional model)."""

    @staticmethod
    def get_listening_events_schema() -> dict:
        """Get listening events fact table schema."""
        return {
            "track_id": pl.Utf8,
            "artist_id": pl.Utf8,
            "album_id": pl.Utf8,
            "date_id": pl.Date,
            "ts_start": pl.Datetime,
            "ts_stop": pl.Datetime,
            "ms_played": pl.Int64,
            "skipped": pl.Boolean,
            "reason_end": pl.Utf8,
            "platform": pl.Utf8,
        }

    @staticmethod
    def get_dim_tracks_schema() -> dict:
        """Get dim_tracks dimension table schema."""
        return {
            "track_id": pl.Utf8,
            "track_name": pl.Utf8,
            "uri": pl.Utf8,
        }

    @staticmethod
    def get_dim_artists_schema() -> dict:
        """Get dim_artists dimension table schema."""
        return {
            "artist_id": pl.Utf8,
            "artist_name": pl.Utf8,
            "uri": pl.Utf8,
        }

    @staticmethod
    def get_dim_albums_schema() -> dict:
        """Get dim_albums dimension table schema."""
        return {
            "album_id": pl.Utf8,
            "album_name": pl.Utf8,
            "artist_id": pl.Utf8,
            "uri": pl.Utf8,
        }

    @staticmethod
    def get_dim_date_schema() -> dict:
        """Get dim_date dimension table schema."""
        return {
            "date_id": pl.Date,
            "year": pl.Int32,
            "month": pl.Int32,
            "day": pl.Int32,
            "quarter": pl.Int32,
            "is_weekend": pl.Boolean,
            "day_of_week": pl.Utf8,
        }
