from airflow import DAG
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator
from airflow.utils.dates import days_ago

BUCKET_NAME = "hepsiburada_case_bucket"
SOURCE_OBJECT = "orders.csv"
BQ_DATASET = "hepsiburada_ds"
BQ_TABLE = "bronze_orders"

# ---- DAG TANIMI ----
with DAG(
    dag_id="gcs_to_bq_orders",
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=["gcs", "bigquery"],
) as dag:

    load_orders = GCSToBigQueryOperator(
        task_id="load_orders",
        bucket=BUCKET_NAME,
        source_objects=[SOURCE_OBJECT],
        destination_project_dataset_table=f"{BQ_DATASET}.{BQ_TABLE}",
        autodetect=True,
        skip_leading_rows=1,
        field_delimiter=";",
        write_disposition="WRITE_TRUNCATE",
        schema_fields=[
            {"name": "BuyingCategory", "type": "STRING", "mode": "NULLABLE"},
            {"name": "OrderNo", "type": "STRING", "mode": "NULLABLE"},
            {"name": "Sku", "type": "STRING", "mode": "NULLABLE"},
            {"name": "item_category", "type": "STRING", "mode": "NULLABLE"},
            {"name": "MerchantNo", "type": "STRING", "mode": "NULLABLE"},
            {"name": "Update_Date", "type": "STRING", "mode": "NULLABLE"},
            {"name": "Sales", "type": "STRING", "mode": "NULLABLE"},
            {"name": "ReturnSales", "type": "STRING", "mode": "NULLABLE"},
            {"name": "CancelSales", "type": "STRING", "mode": "NULLABLE"},
        ],
    )
