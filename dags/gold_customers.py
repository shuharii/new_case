from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.utils.dates import days_ago

PROJECT_ID = "spry-dispatcher-469920-m8"
DATASET = "hepsiburada_ds"
TABLE = "gold_customers"

default_args = {
    "retries": 1,
}

with DAG(
    dag_id="bq_gold_customers",
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    default_args=default_args,
    tags=["bigquery", "gold"],
) as dag:

    create_gold_customers = BigQueryInsertJobOperator(
    task_id="create_gold_customers",
    configuration={
        "query": {
            "query": f"""
            BEGIN

            CREATE TABLE IF NOT EXISTS `{PROJECT_ID}.{DATASET}.silver_customers` (
                order_no STRING,
                customer STRING,
                bolge STRING
            );

            TRUNCATE TABLE `{PROJECT_ID}.{DATASET}.silver_customers`;

            INSERT INTO `{PROJECT_ID}.{DATASET}.silver_customers`
            SELECT DISTINCT
                order_no,
                customer,
                CASE WHEN bolge = 'Akden' THEN 'Akdeniz' ELSE bolge END AS bolge
            FROM `{PROJECT_ID}.{DATASET}.bronze_customers`;

            CREATE TABLE IF NOT EXISTS `{PROJECT_ID}.{DATASET}.{TABLE}` (
                order_no STRING,
                customer STRING,
                bolge STRING
            );

            INSERT INTO `{PROJECT_ID}.{DATASET}.{TABLE}`
            SELECT 
                order_no, 
                customer, 
                bolge
            FROM `{PROJECT_ID}.{DATASET}.silver_customers` s
            WHERE NOT EXISTS (
            SELECT 1
            FROM `{PROJECT_ID}.{DATASET}.{TABLE}` g
            WHERE g.order_no = s.order_no AND
                g.customer = s.customer AND
                g.bolge = g.bolge 
            );

            END;
            """,
            "useLegacySql": False,
        }
    },
    )
