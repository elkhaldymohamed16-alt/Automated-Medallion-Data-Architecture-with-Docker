from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
import os

# --- Configuration ---
# Inside Docker, we use the system python, not the venv
PYTHON_BIN = "python3"
PROJECT_DIR = "/app"

default_args = {
    'owner': 'amine',
    'depends_on_past': False,
    'start_date': datetime(2026, 4, 26),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'news_medallion_pipeline',
    default_args=default_args,
    description='Automates the Full Medallion Pipeline',
    schedule=timedelta(minutes=15),
    catchup=False
) as dag:

    # Task 1: Scrape News to Kafka
    scrape_task = BashOperator(
        task_id='scrape_news',
        bash_command=f'{PYTHON_BIN} {PROJECT_DIR}/scraper/news_scraper.py'
    )

    # Task 2: Move from Kafka to MinIO Bronze (New!)
    kafka_to_bronze_task = BashOperator(
        task_id='kafka_to_bronze',
        bash_command=f'{PYTHON_BIN} {PROJECT_DIR}/processing/kafka_to_bronze.py'
    )

    # Task 3: Clean Data (Bronze -> Silver)
    bronze_to_silver_task = BashOperator(
        task_id='bronze_to_silver',
        bash_command=f'{PYTHON_BIN} {PROJECT_DIR}/processing/bronze_to_silver.py'
    )

    # Task 4: Load Data Warehouse (Silver -> Gold)
    silver_to_gold_task = BashOperator(
        task_id='silver_to_gold',
        bash_command=f'{PYTHON_BIN} {PROJECT_DIR}/processing/silver_to_gold.py'
    )

    # --- Pipeline Order ---
    scrape_task >> kafka_to_bronze_task >> bronze_to_silver_task >> silver_to_gold_task