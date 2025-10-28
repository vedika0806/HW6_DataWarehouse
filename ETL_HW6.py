from airflow import DAG
from airflow.decorators import task
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from datetime import datetime

# Connection ID configured in Airflow UI (Admin > Connections)
SNOWFLAKE_CONN_ID = "my_snowflake_connection"

def return_snowflake_conn():
    """Helper function to return Snowflake cursor"""
    hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
    conn = hook.get_conn()
    return conn.cursor()

# Define the DAG
with DAG(
    dag_id='etl_import_raw',
    schedule_interval=None,
    start_date=datetime(2025, 10, 1),
    catchup=False,
    tags=['ETL', 'Snowflake'],
) as dag:

    @task
    def create_tables():
        """Create raw tables, stage, and load CSVs into Snowflake with explicit transaction."""
        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
        conn = hook.get_conn()
        cur = conn.cursor()

        try:
            cur.execute("BEGIN;")

            # Create raw tables
            cur.execute("""
                CREATE TABLE IF NOT EXISTS raw.user_session_channel (
                    userId INT NOT NULL,
                    sessionId VARCHAR(32) PRIMARY KEY,
                    channel VARCHAR(32) DEFAULT 'direct'
                );
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS raw.session_timestamp (
                    sessionId VARCHAR(32) PRIMARY KEY,
                    ts TIMESTAMP
                );
            """)

            # Create or replace S3 stage
            cur.execute("""
                CREATE OR REPLACE STAGE raw.blob_stage
                URL = 's3://s3-geospatial/readonly/'
                FILE_FORMAT = (TYPE = CSV, SKIP_HEADER = 1, FIELD_OPTIONALLY_ENCLOSED_BY = '"');
            """)

            # Copy data into tables
            cur.execute("""
                COPY INTO raw.user_session_channel
                FROM @raw.blob_stage/user_session_channel.csv;
            """)

            cur.execute("""
                COPY INTO raw.session_timestamp
                FROM @raw.blob_stage/session_timestamp.csv;
            """)

            cur.execute("COMMIT;")
            print("✅ Tables created and data loaded successfully!")

        except Exception as e:
            cur.execute("ROLLBACK;")
            print(f"❌ Transaction rolled back due to error: {e}")
            raise
        finally:
            cur.close()
            conn.close()

    # Define the task in the DAG
    create_tables()
