"""Streamlit dashboard for Spotify streaming analysis."""

from pathlib import Path

import streamlit as st

from spotify_streaming_pipeline.utils.duckdb_utils import DuckDBAnalytics


def main():
    """Main dashboard app."""
    st.set_page_config(
        page_title="Spotify Streaming Analytics",
        page_icon="🎵",
        layout="wide",
    )

    st.title("🎵 Spotify Streaming Analytics")
    st.markdown("Interactive analysis of your personal Spotify listening history")

    # Sidebar for configuration
    st.sidebar.header("⚙️ Configuration")
    gold_dir = Path(
        st.sidebar.text_input(
            "Gold layer directory",
            value="data/gold",
        )
    )

    if not gold_dir.exists():
        st.error(f"Gold directory not found: {gold_dir}")
        st.info("Run `spotify-streaming-pipeline run` to generate the Gold layer first.")
        return

    # Initialize analytics
    try:
        analytics = DuckDBAnalytics(gold_dir)
    except Exception as e:
        st.error(f"Error loading data: {e}")
        return

    # Main tabs
    tab1, tab2, tab3, tab4 = st.tabs(
        ["📊 Overview", "🎤 Artists", "📅 Temporal Patterns", "⏭️ Skip Analysis"]
    )

    with tab1:
        st.header("Overview")
        col1, col2, col3 = st.columns(3)

        try:
            total_events = analytics.query("SELECT COUNT(*) as count FROM listening_events")[
                "count"
            ][0]
            total_hours = analytics.query(
                "SELECT SUM(ms_played) / 3600000 as hours FROM listening_events"
            )["hours"][0]
            avg_track_length = analytics.query(
                "SELECT AVG(ms_played) / 60000 as minutes FROM listening_events"
            )["minutes"][0]

            col1.metric("Total Listening Events", f"{total_events:,}")
            col2.metric("Total Hours Listened", f"{total_hours:,.1f}")
            col3.metric("Average Track Length", f"{avg_track_length:.1f} min")
        except Exception as e:
            st.error(f"Error loading overview metrics: {e}")

    with tab2:
        st.header("Top Artists")

        col1, col2 = st.columns([3, 1])
        with col2:
            limit = st.number_input("Show top N artists", min_value=5, max_value=50, value=10)

        try:
            top_artists = analytics.top_artists(limit=limit)

            # Display as table
            st.dataframe(
                top_artists,
                use_container_width=True,
                hide_index=True,
            )

            # Display as bar chart (convert Polars to pandas)
            st.bar_chart(
                data=top_artists.to_pandas().set_index("artist_name")["hours_listened"],
                use_container_width=True,
            )
        except Exception as e:
            st.error(f"Error loading top artists: {e}")

    with tab3:
        st.header("Temporal Patterns")

        col1, col2 = st.columns(2)

        with col1:
            st.subheader("Listening by Day of Week")
            try:
                by_day = analytics.listening_by_day()
                st.bar_chart(
                    data=by_day.to_pandas().set_index("day_of_week")["hours_listened"],
                    use_container_width=True,
                )
            except Exception as e:
                st.error(f"Error loading day-of-week analysis: {e}")

        with col2:
            st.subheader("Listening by Hour")
            try:
                by_hour = analytics.query(
                    """
                    SELECT 
                        strftime(ts_start, '%H') as hour,
                        SUM(ms_played) / 3600000 as hours_listened
                    FROM listening_events
                    GROUP BY hour
                    ORDER BY hour
                    """
                )
                if len(by_hour) > 0:
                    st.line_chart(
                        data=by_hour.to_pandas().set_index("hour")["hours_listened"],
                        use_container_width=True,
                    )
                else:
                    st.info("No hourly data available")
            except Exception as e:
                st.error(f"Error loading hourly analysis: {e}")

    with tab4:
        st.header("Skip Analysis")

        col1, col2 = st.columns([3, 1])
        with col2:
            limit = st.number_input(
                "Show top N artists by skip rate", min_value=5, max_value=50, value=10
            )

        try:
            skip_rate = analytics.skip_rate_by_artist(limit=limit)

            st.dataframe(
                skip_rate,
                use_container_width=True,
                hide_index=True,
            )

            st.bar_chart(
                data=skip_rate.to_pandas().set_index("artist_name")["skip_rate"],
                use_container_width=True,
            )
        except Exception as e:
            st.error(f"Error loading skip analysis: {e}")

    # Footer
    st.divider()
    st.markdown(
        """
        **Spotify Streaming Pipeline** | [GitHub](https://github.com) | Made with ❤️
        """
    )


if __name__ == "__main__":
    main()
