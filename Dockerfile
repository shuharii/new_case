FROM apache/airflow:2.9.2-python3.9

# GCP libraries
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# copy DAG folders
COPY dags/ /opt/airflow/dags/


COPY entrypoint.sh /entrypoint.sh
USER root
RUN chmod 755 /entrypoint.sh
USER airflow

ENTRYPOINT ["/entrypoint.sh"]
