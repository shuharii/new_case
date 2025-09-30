from airflow import DAG
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator
from airflow.utils.dates import days_ago

BUCKET_NAME = "hepsiburada_case_bucket"
SOURCE_OBJECT = "itemcategories.csv"
BQ_DATASET = "hepsiburada_ds"
BQ_TABLE = "bronze_itemcategories"

# ---- DAG TANIMI ----
with DAG(
    dag_id="gcs_to_bq_itemcategories",
    schedule_interval=None,
    start_date=days_ago(1),
    catchup=False,
    tags=["gcs", "bigquery"],
) as dag:

    load_itemcategories = GCSToBigQueryOperator(
        task_id="load_itemcategories",
        bucket=BUCKET_NAME,
        source_objects=[SOURCE_OBJECT],
        destination_project_dataset_table=f"{BQ_DATASET}.{BQ_TABLE}",
        autodetect=True,
        skip_leading_rows=1,
        field_delimiter=";",
        write_disposition="WRITE_TRUNCATE",
        schema_fields=[
            {"name": "item_category", "type": "STRING", "mode": "NULLABLE"},
            {"name": "name", "type": "STRING", "mode": "NULLABLE"},
        ],
        
    )
