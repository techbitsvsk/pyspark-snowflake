"""Optional: run the production job as one step in an Airflow pipeline.

Needs apache-airflow-providers-snowflake, and an Airflow connection called "snowflake_tpch"
that sets the account, user, key, role, warehouse, database and schema.
Deploy the job first with deploy.py --job. This DAG only runs it.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

SOURCE = "SNOWFLAKE_SAMPLE_DATA.TPCH_SF1"
TARGET = "TPCH_PROD.PYSPARK"

with DAG(
    dag_id="tpch_revenue",
    schedule="0 6 * * *",  # UTC. Use None to start it only by hand or from another DAG
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,  # two runs at once would write to the same staging tables
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
):
    revenue_job = SQLExecuteQueryOperator(
        task_id="run_tpch_revenue_job",
        conn_id="snowflake_tpch",
        # Waits for the job, and fails the Airflow task if the job fails.
        sql=f"""
            EXECUTE CODE BUNDLE {TARGET}.TPCH_REVENUE_JOB
              ENTRYPOINT = 'main.py'
              ARGUMENTS = ('--source', '{SOURCE}', '--target', '{TARGET}', '--top-n', '5')
        """,
        execution_timeout=timedelta(hours=1),
    )
