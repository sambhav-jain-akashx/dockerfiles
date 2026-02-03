from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2026, 2, 1),
    'retries': 0,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'insert_users_data',
    default_args=default_args,
    description='Insert dummy data into sambhav_test.users',
    schedule=None,
    catchup=False,
) as dag:
    
    submit_spark_job = SparkSubmitOperator(
        task_id='submit_insert_job',
        application='/opt/airflow/dags/insert_users.py', 
        conn_id='spark_default',
        jars=(
        "/opt/airflow/dags/gcs-connector-hadoop3-2.2.3-shaded.jar,"
        "/opt/airflow/dags/unitycatalog-spark_2.12-0.2.1.jar,"
        "/opt/airflow/dags/unitycatalog-client-0.2.1.jar,"
        "/opt/airflow/dags/delta-spark_2.12-3.3.2.jar,"
        "/opt/airflow/dags/delta-storage-3.3.2.jar"
    ),
    )