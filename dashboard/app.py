import os

import psycopg
import streamlit as st
from streamlit_autorefresh import st_autorefresh


st.set_page_config(page_title="FinTech Telemetry", layout="wide")
st.title("Real-Time FinTech & Operations Telemetry")
st.caption("Aggregates refresh every five seconds from the Flink PostgreSQL sink.")
st_autorefresh(interval=5_000, key="metrics-refresh")


def load_metrics():
    with psycopg.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=3,
    ) as connection:
        return connection.execute(
            """
            SELECT window_start, region, transaction_count, total_amount, avg_amount
            FROM transaction_window_metrics
            ORDER BY window_start DESC, region
            LIMIT 100
            """
        ).fetchall()


try:
    rows = load_metrics()
except psycopg.Error as error:
    st.error(f"Could not load metrics from PostgreSQL: {error}")
    st.stop()

if not rows:
    st.info("Waiting for Flink to publish the first transaction window.")
else:
    latest = rows[0]
    columns = st.columns(3)
    columns[0].metric("Latest window", latest[0].strftime("%Y-%m-%d %H:%M:%S UTC"))
    columns[1].metric("Transactions", f"{latest[2]:,}")
    columns[2].metric("Throughput", f"{latest[3]:,.2f}")
    st.subheader("Recent regional windows")
    st.dataframe(
        [
            {
                "window_start": row[0],
                "region": row[1],
                "transaction_count": row[2],
                "total_amount": float(row[3]),
                "avg_amount": float(row[4]),
            }
            for row in rows
        ],
        use_container_width=True,
        hide_index=True,
    )
