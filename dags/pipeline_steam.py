from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import sys
import os

sys.path.insert(0, '/opt/airflow/src')

os.environ["MINIO_ENDPOINT"] = "minio:9000"
os.environ["MINIO_ACCESS_KEY"] = "minioadmin"
os.environ["MINIO_SECRET_KEY"] = "minioadmin"
os.environ["MINIO_BUCKET"] = "steam-raw"
os.environ["GCP_PROJECT_ID"] = "steam-pipeline-495803"
os.environ["GCP_BUCKET"] = "steam-pipeline-495803-data-lake"
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = "/opt/airflow/credentials/credentials.json"

default_args = {
    'owner': 'lucas',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'pipeline_steam',
    default_args=default_args,
    description='Pipeline de dados da Steam — precos, jogadores e avaliacoes',
    schedule_interval='0 12 * * *',
    catchup=False,
    tags=['steam', 'games', 'gcp'],
) as dag:

    def extract_task():
        from extract.steam_api import extract
        extract()

    def transform_task():
        from transform.spark_transform import transform
        transform()

    def load_postgres_task():
        from load.load_postgres import load
        load()

    def load_gcp_task():
        from load.load_gcp import load
        load()

    t1 = PythonOperator(task_id='extrair_steam', python_callable=extract_task)
    t2 = PythonOperator(task_id='transformar_com_spark', python_callable=transform_task)
    t3 = PythonOperator(task_id='carregar_postgresql', python_callable=load_postgres_task)
    t4 = PythonOperator(task_id='carregar_bigquery_gcs', python_callable=load_gcp_task)

    t1 >> t2 >> [t3, t4]
