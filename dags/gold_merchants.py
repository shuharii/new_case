from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.utils.dates import days_ago

PROJECT_ID = "spry-dispatcher-469920-m8"
DATASET = "hepsiburada_ds"
TABLE = "gold_merchants"

default_args = {
    "retries": 1,
}

with DAG(
    dag_id="bq_gold_merchants",
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    default_args=default_args,
    tags=["bigquery", "gold"],
) as dag:

    create_gold_merchants = BigQueryInsertJobOperator(
    task_id="create_gold_merchants",
    configuration={
        "query": {
            "query": f"""
            BEGIN

            CREATE TABLE IF NOT EXISTS `{PROJECT_ID}.{DATASET}.silver_merchants` (
                merchant_no STRING,
                merchant_name STRING
            );

            TRUNCATE TABLE `{PROJECT_ID}.{DATASET}.silver_merchants`

            INSERT INTO `{PROJECT_ID}.{DATASET}.silver_merchants`
            SELECT DISTINCT * FROM `{PROJECT_ID}.{DATASET}.bronze_merchants`;

            CREATE TABLE IF NOT EXISTS `{PROJECT_ID}.{DATASET}.{TABLE}` (
                merchant_no STRING,
                merchant_name STRING
            );

            UPDATE `{PROJECT_ID}.{DATASET}.{TABLE}` g
            SET 
                g.merchant_name   = s.merchant_name
            FROM `{PROJECT_ID}.{DATASET}.silver_merchants` s
            WHERE g.merchant_no = s.merchant_no AND 
                (
                g.merchant_name IS DISTINCT FROM s.merchant_name
                );

            INSERT INTO `{PROJECT_ID}.{DATASET}.{TABLE}`
            SELECT 
                merchant_no, 
                merchant_name
            FROM `{PROJECT_ID}.{DATASET}.silver_merchants` s
            WHERE NOT EXISTS (
            SELECT 1
            FROM `{PROJECT_ID}.{DATASET}.{TABLE}` g
            WHERE g.merchant_no = s.merchant_no
            );

            END;
            """,
            "useLegacySql": False,
        }
    },
    )
