from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.utils.dates import days_ago

PROJECT_ID = "spry-dispatcher-469920-m8"
DATASET = "hepsiburada_ds"
TABLE = "gold_orders"

default_args = {
    "retries": 1,
}

with DAG(
    dag_id="bq_gold_orders",
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    default_args=default_args,
    tags=["bigquery", "gold"],
) as dag:

    create_gold_orders = BigQueryInsertJobOperator(
    task_id="create_gold_orders",
    configuration={
        "query": {
            "query": f"""
            BEGIN

            CREATE TABLE IF NOT EXISTS `{PROJECT_ID}.{DATASET}.silver_orders` (
                buying_category STRING,
                order_no STRING,
                sku STRING,
                item_category STRING,
                merchant_no STRING,
                update_date TIMESTAMP,
                sales INTEGER,
                pcs INTEGER,
                return_sales INTEGER,
                cancel_sales INTEGER
            );

            TRUNCATE TABLE `{PROJECT_ID}.{DATASET}.silver_orders`;

            INSERT INTO `{PROJECT_ID}.{DATASET}.silver_orders`
            SELECT * FROM `{PROJECT_ID}.{DATASET}.bronze_orders`;

            CREATE TABLE IF NOT EXISTS `{PROJECT_ID}.{DATASET}.{TABLE}` (
                buying_category STRING,
                order_no STRING,
                sku STRING,
                item_category STRING,
                merchant_no STRING,
                update_date TIMESTAMP,
                sales INTEGER,
                pcs INTEGER,
                return_sales INTEGER,
                cancel_sales INTEGER
            );

            UPDATE `{PROJECT_ID}.{DATASET}.{TABLE}` g
            SET 
                g.buying_category   = s.buying_category, 
                g.item_category     = s.item_category,  
                g.update_date       = s.update_date,
                g.sales             = s.sales,
                g.pcs               = s.pcs,
                g.return_sales      = s.return_sales,
                g.cancel_sales      = s.cancel_sales
            FROM `{PROJECT_ID}.{DATASET}.silver_orders` s
            WHERE g.order_no = s.order_no AND
                g.sku = s.sku AND
                g.merchant_no = s.merchant_no AND 
                (
                g.buying_category IS DISTINCT FROM s.buying_category OR
                g.item_category   IS DISTINCT FROM s.item_category OR
                g.update_date     IS DISTINCT FROM s.update_date OR
                g.sales           IS DISTINCT FROM s.sales OR
                g.pcs             IS DISTINCT FROM s.pcs OR
                g.return_sales    IS DISTINCT FROM s.return_sales OR
                g.cancel_sales    IS DISTINCT FROM s.cancel_sales
                );

            INSERT INTO `{PROJECT_ID}.{DATASET}.{TABLE}`
            SELECT buying_category, 
                order_no, 
                sku, 
                item_category, 
                merchant_no, 
                update_date,
                sales,
                pcs,
                return_sales,
                cancel_sales
            FROM `{PROJECT_ID}.{DATASET}.silver_orders` s
            WHERE NOT EXISTS (
            SELECT 1
            FROM `{PROJECT_ID}.{DATASET}.{TABLE}` g
            WHERE g.order_no = s.order_no AND
                g.sku = s.sku AND
                g.merchant_no = s.merchant_no
            );
              
            END;
            """,
            "useLegacySql": False,
        }
    },
    )
