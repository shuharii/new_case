from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.utils.dates import days_ago

PROJECT_ID = "spry-dispatcher-469920-m8"
DATASET = "hepsiburada_ds"
TABLE = "gold_brands"

default_args = {
    "retries": 1,
}

with DAG(
    dag_id="bq_gold_brands",
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    default_args=default_args,
    tags=["bigquery", "gold"],
) as dag:

    create_gold_brands = BigQueryInsertJobOperator(
    task_id="create_gold_brands",
    configuration={
        "query": {
            "query": f"""
            BEGIN
            
            CREATE TABLE IF NOT EXISTS `{PROJECT_ID}.{DATASET}.silver_brands` (
              brand STRING,
              sku STRING
            );

            TRUNCATE TABLE `{PROJECT_ID}.{DATASET}.silver_brands`;

            INSERT INTO `{PROJECT_ID}.{DATASET}.silver_brands` 
            SELECT * FROM `{PROJECT_ID}.{DATASET}.bronze_brands`;

            CREATE TABLE IF NOT EXISTS `{PROJECT_ID}.{DATASET}.{TABLE}` (
              brand STRING,
              sku STRING
            );

            TRUNCATE TABLE `{PROJECT_ID}.{DATASET}.{TABLE}`;

            INSERT INTO `{PROJECT_ID}.{DATASET}.{TABLE}` 
            SELECT * FROM `{PROJECT_ID}.{DATASET}.silver_brands`;
              
            END;
            """,
            "useLegacySql": False,
        }
    },
    )
