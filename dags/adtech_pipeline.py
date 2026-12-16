
import os
import sys
from sqlalchemy import create_engine
from sqlalchemy.engine import URL
import subprocess
from datetime import datetime
from pathlib import Path

from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

PROJECT_ROOT = Path("/mnt/d/adtech-data-engineering")

sys.path.insert(0, str(PROJECT_ROOT))


@dag(
    dag_id="adtech_data_pipeline",
    description="End-to-end AdTech data engineering pipeline",
    start_date=datetime(2026, 12, 13),
    schedule=None,  # Manual execution while validating integration
    catchup=False,
    tags=["adtech", "data-engineering", "pyspark", "aws"],
)
def adtech_data_pipeline():

    @task
    def start_pipeline():
        print("AdTech pipeline started!")

    @task
    def validate_data():
        from src.data_quality.validate_event_data import main

        print("Starting source data quality validation...")
        main()
        print("Source data validation completed!")

    @task
    def run_silver_transformation():

        env = os.environ.copy()
        env["PYTHONPATH"] = str(PROJECT_ROOT)

        script_path = (
            PROJECT_ROOT
            / "src"
            / "aws"
            / "convert_s3_csv_to_parquet.py"
        )

        python_path = (
            PROJECT_ROOT
            / "pyspark_env"
            / "bin"
            / "python"
        )

        print("Starting Bronze to Silver transformation...")

        subprocess.run(
            [
                str(python_path),
                str(script_path),
            ],
            cwd=str(PROJECT_ROOT),
            env=env,
            check=True,
        )

        print("Silver transformation completed successfully!")

    @task
    def run_gold_transformation():

        env = os.environ.copy()
        env["PYTHONPATH"] = str(PROJECT_ROOT)

        script_path = (
            PROJECT_ROOT
            / "src"
            / "transformations"
            / "daily_campaign_performance.py"
        )

        python_path = (
            PROJECT_ROOT
            / "pyspark_env"
            / "bin"
            / "python"
        )

        print("Starting Silver to Gold transformation...")

        subprocess.run(
            [
                str(python_path),
                str(script_path),
            ],
            cwd=str(PROJECT_ROOT),
            env=env,
            check=True,
        )

        print("Gold transformation completed successfully!")

    @task
    def test_postgres_connection():

        hook = PostgresHook(
            postgres_conn_id="adtech_postgres"
        )

        conn = hook.get_conn()

        try:
            with conn.cursor() as cur:

                cur.execute(
                    "SELECT current_database(), current_user"
                )

                print("PostgreSQL connection successful!")
                print(cur.fetchone())

                for table in [
                    "dim_advertiser",
                    "dim_campaign",
                    "dim_date",
                    "fact_campaign_daily",
                ]:
                    cur.execute(f"SELECT COUNT(*) FROM {table}")
                    print(f"{table}: {cur.fetchone()[0]}")

        finally:
            conn.close()

    @task
    def load_warehouse():

        from src.warehouse.extract_data import extract_parquet
        from src.warehouse.transform_data import (
            load_advertisers,
            get_advertiser_mapping,
            load_campaigns,
            load_dates,
            load_fact_campaign_daily,
        )

        hook = PostgresHook(
            postgres_conn_id="adtech_postgres"
        )

        conn = hook.get_connection("adtech_postgres")

        connection_url = URL.create(
            "postgresql+psycopg2",
            username=conn.login,
            password=conn.password,
            host=conn.host,
            port=conn.port,
            database=conn.schema,
        )

        engine = create_engine(connection_url)

        try:
            advertisers_df = extract_parquet(
                "data/silver/advertisers"
            )

            load_advertisers(advertisers_df, engine)

            mapping_df = get_advertiser_mapping(engine)

            campaigns_df = extract_parquet(
                "data/silver/campaigns"
            )

            load_campaigns(campaigns_df, mapping_df, engine)

            daily_df = extract_parquet(
                "data/gold/daily_campaign_performance"
            )

            load_dates(daily_df, engine)
            load_fact_campaign_daily(daily_df, engine)

            print("Warehouse loading completed!")

        finally:
            engine.dispose()



    @task
    def reconcile_warehouse():

        hook = PostgresHook(
            postgres_conn_id="adtech_postgres"
        )

        conn = hook.get_connection("adtech_postgres")

        env = os.environ.copy()
        env.update({
            "DB_USER": conn.login,
            "DB_PASSWORD": conn.password,
            "DB_HOST": conn.host,
            "DB_PORT": str(conn.port),
            "DB_NAME": conn.schema,
        })

        script_path = (
            PROJECT_ROOT
            / "src"
            / "warehouse"
            / "reconcile_data.py"
        )

        python_path = (
            PROJECT_ROOT
            / "pyspark_env"
            / "bin"
            / "python"
        )

        print("Starting Gold vs Warehouse reconciliation...")

        subprocess.run(
            [
                str(python_path),
                str(script_path),
            ],
            cwd=str(PROJECT_ROOT),
            env=env,
            check=True,
        )

        print("Warehouse reconciliation completed successfully!")



    @task
    def end_pipeline():
        print("AdTech pipeline completed successfully!")

    start = start_pipeline()

    validation = validate_data()

    silver = run_silver_transformation()

    gold = run_gold_transformation()

    postgres = test_postgres_connection()

    warehouse = load_warehouse()

    reconciliation = reconcile_warehouse()

    end = end_pipeline()

    start >> validation >> silver >> gold >> postgres >> warehouse >> reconciliation >> end


adtech_data_pipeline()
