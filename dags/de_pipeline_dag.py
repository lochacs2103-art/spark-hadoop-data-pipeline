from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_DIR = "/home/dloc/DE_Project"

default_args = {
    "owner": "dloc",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="de_pipeline_bronze_silver_gold",
    default_args=default_args,
    description="Bronze to Silver to Gold pipeline",
    schedule=None,
    start_date=datetime(2026, 4, 1),
    catchup=False,
    tags=["de", "spark", "hdfs"],
) as dag:

    bronze_users = BashOperator(
        task_id="bronze_users",
        bash_command=f"cd {PROJECT_DIR} && spark-submit jobs/01_bronze_ingest_users.py",
    )

    bronze_cards = BashOperator(
        task_id="bronze_cards",
        bash_command=f"cd {PROJECT_DIR} && spark-submit jobs/02_bronze_ingest_cards.py",
    )

    bronze_transactions = BashOperator(
        task_id="bronze_transactions",
        bash_command=f"cd {PROJECT_DIR} && spark-submit jobs/03_bronze_ingest_transactions.py",
    )

    silver_users = BashOperator(
        task_id="silver_users",
        bash_command=f"cd {PROJECT_DIR} && spark-submit jobs/21_silver_transform_users.py",
    )

    silver_cards = BashOperator(
        task_id="silver_cards",
        bash_command=f"cd {PROJECT_DIR} && spark-submit jobs/22_silver_transform_cards.py",
    )

    silver_transactions = BashOperator(
        task_id="silver_transactions",
        bash_command=f"cd {PROJECT_DIR} && spark-submit jobs/23_silver_transform_transactions.py",
    )

    gold_star_schema = BashOperator(
        task_id="gold_star_schema",
        bash_command=f"cd {PROJECT_DIR} && spark-submit jobs/gold_star_schema.py",
    )

    simulate_card_scd2 = BashOperator(
        task_id="simulate_card_scd2",
        bash_command=f"cd {PROJECT_DIR} && spark-submit jobs/24_simulate_card_scd2.py",
    )

    rebuild_fact_transactions = BashOperator(
        task_id="rebuild_fact_transactions",
        bash_command=f"cd {PROJECT_DIR} && spark-submit jobs/25_rebuild_fact_transactions.py",
    )

    bronze_users >> silver_users
    bronze_cards >> silver_cards
    bronze_transactions >> silver_transactions

    [silver_users, silver_cards, silver_transactions] >> gold_star_schema
    gold_star_schema >> simulate_card_scd2 >> rebuild_fact_transactions
