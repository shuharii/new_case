from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.utils.dates import days_ago

PROJECT_ID = "spry-dispatcher-469920-m8"
DATASET = "hepsiburada_ds"
TABLE = "gold_itemcategories"

default_args = {
    "retries": 1,
}

with DAG(
    dag_id="bq_gold_itemcategories",
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    default_args=default_args,
    tags=["bigquery", "gold"],
) as dag:

    create_gold_itemcategories = BigQueryInsertJobOperator(
    task_id="create_gold_itemcategories",
    configuration={
        "query": {
            "query": f"""
            BEGIN

            CREATE OR REPLACE TABLE `{PROJECT_ID}.{DATASET}.silver_itemcategories` AS
            SELECT * FROM `{PROJECT_ID}.{DATASET}.bronze_itemcategories`;

            CREATE OR REPLACE TABLE `{PROJECT_ID}.{DATASET}.{TABLE}` AS
            SELECT * FROM `{PROJECT_ID}.{DATASET}.silver_itemcategories`;

            END;
            """,
            "useLegacySql": False,
        }
    },
    )
