"""DuckDB utilities for querying Gold layer."""

from pathlib import Path
from typing import Optional

import duckdb
import polars as pl


class DuckDBAnalytics:
    """Wrapper for DuckDB analytics on Gold layer."""

    def __init__(self, gold_dir: Path):
        """Initialize DuckDB analytics.

        Args:
            gold_dir: Path to Gold layer directory.
        """
        self.gold_dir = gold_dir
        self.conn = duckdb.connect(":memory:")
        self._register_tables()

    def _register_tables(self) -> None:
        """Register Parquet files as tables."""
        # Register fact table
        fact_table_path = self.gold_dir / "listening_events.parquet"
        if fact_table_path.exists():
            self.conn.execute(
                f"CREATE TABLE listening_events AS SELECT * FROM read_parquet('{fact_table_path}')"
            )

        # Register dimension tables
        for dim_table in ["dim_tracks", "dim_artists", "dim_albums", "dim_date"]:
            dim_path = self.gold_dir / f"{dim_table}.parquet"
            if dim_path.exists():
                self.conn.execute(
                    f"CREATE TABLE {dim_table} AS SELECT * FROM read_parquet('{dim_path}')"
                )

    def query(self, sql: str) -> pl.DataFrame:
        """Execute SQL query on Gold layer.

        Args:
            sql: SQL query string.

        Returns:
            Query results as Polars DataFrame.
        """
        return self.conn.execute(sql).pl()

    def top_artists(self, limit: int = 10) -> pl.DataFrame:
        """Get top artists by listening time.

        Args:
            limit: Number of results to return.

        Returns:
            DataFrame with artist names and hours listened.
        """
        sql = f"""
        SELECT 
            da.artist_name,
            SUM(fe.ms_played) / 3600000 AS hours_listened,
            COUNT(*) AS track_count
        FROM listening_events fe
        JOIN dim_artists da ON fe.artist_id = da.artist_id
        GROUP BY da.artist_name
        ORDER BY hours_listened DESC
        LIMIT {limit}
        """
        return self.query(sql)

    def listening_by_day(self) -> pl.DataFrame:
        """Get listening time by day of week.

        Returns:
            DataFrame with day of week and hours listened.
        """
        sql = """
        SELECT 
            dd.day_of_week,
            SUM(fe.ms_played) / 3600000 AS hours_listened
        FROM listening_events fe
        JOIN dim_date dd ON fe.date_id = dd.date_id
        GROUP BY dd.day_of_week
        ORDER BY 
            CASE dd.day_of_week
                WHEN 'Monday' THEN 1
                WHEN 'Tuesday' THEN 2
                WHEN 'Wednesday' THEN 3
                WHEN 'Thursday' THEN 4
                WHEN 'Friday' THEN 5
                WHEN 'Saturday' THEN 6
                WHEN 'Sunday' THEN 7
            END
        """
        return self.query(sql)

    def skip_rate_by_artist(self, limit: int = 10) -> pl.DataFrame:
        """Get skip rate by artist.

        Args:
            limit: Number of results to return.

        Returns:
            DataFrame with artist names and skip rates.
        """
        sql = f"""
        SELECT 
            da.artist_name,
            SUM(CASE WHEN fe.skipped THEN 1 ELSE 0 END) * 100.0 / COUNT(*) AS skip_rate,
            COUNT(*) AS track_count
        FROM listening_events fe
        JOIN dim_artists da ON fe.artist_id = da.artist_id
        GROUP BY da.artist_name
        HAVING COUNT(*) >= 5
        ORDER BY skip_rate DESC
        LIMIT {limit}
        """
        return self.query(sql)
