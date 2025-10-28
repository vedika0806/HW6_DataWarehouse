from airflow import DAG
from airflow.decorators import task
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from datetime import datetime
import logging

"""
This ELT DAG joins the two raw tables into analytics.session_summary
and includes a duplicate record check with explicit transaction control.
"""

def return_snowflake_conn():
    """Return an active Snowflake cursor using Airflow connection."""
    hook = SnowflakeHook(snowflake_conn_id="my_snowflake_connection")
    conn = hook.get_conn()
    return conn.cursor()

@task
def build_session_summary():
    """Joins raw tables and builds analytics.session_summary table."""
    cur = return_snowflake_conn()

    try:
        logging.info("Starting transaction for session_summary build.")
        cur.execute("BEGIN;")

        # Step 1: Create temp table using join
        cur.execute("""
            CREATE OR REPLACE TABLE analytics.temp_session_summary AS
            SELECT DISTINCT
                u.userId,
                u.sessionId,
                u.channel,
                s.ts AS session_ts
            FROM raw.user_session_channel u
            JOIN raw.session_timestamp s
                ON u.sessionId = s.sessionId;
        """)

        # Step 2: Check for duplicate sessionIds
        logging.info("Checking for duplicate sessionIds...")
        cur.execute("""
            SELECT sessionId, COUNT(*) AS cnt
            FROM analytics.temp_session_summary
            GROUP BY sessionId
            HAVING COUNT(*) > 1
            LIMIT 1;
        """)
        duplicate = cur.fetchone()
        if duplicate is not None:
            raise Exception(f"❌ Duplicate sessionId found: {duplicate}")

        # Step 3: Create main table if not exists
        cur.execute("""
            CREATE TABLE IF NOT EXISTS analytics.session_summary AS
            SELECT * FROM analytics.temp_session_summary WHERE 1=0;
        """)

        # Step 4: Swap tables for atomic replace
        cur.execute("""
            ALTER TABLE analytics.session_summary
            SWAP WITH analytics.temp_session_summary;
        """)

        cur.execute("COMMIT;")
        logging.info("✅ session_summary successfully built and committed!")

    except Exception as e:
        cur.execute("ROLLBACK;")
        logging.error(f"❌ Transaction rolled back due to: {e}")
        raise
    finally:
        cur.close()


# Define the DAG
with DAG(
    dag_id="elt_build_summary",
    start_date=datetime(2025, 10, 1),
    schedule_interval="@once",
    catchup=False,
    tags=["ELT", "Snowflake", "analytics"],
) as dag:
    build_session_summary()
