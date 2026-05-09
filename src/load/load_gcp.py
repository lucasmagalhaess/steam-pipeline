import json
import os
from minio import Minio
from google.cloud import bigquery, storage
from dotenv import load_dotenv
from datetime import datetime

load_dotenv()

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9004")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "steam-raw")
GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID", "steam-pipeline-495803")
GCP_BUCKET = os.getenv("GCP_BUCKET", "steam-pipeline-495803-data-lake")

os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = "/workspaces/steam-pipeline/terraform/steam-pipeline-495803-262587654e97.json"

def read_from_minio(filename):
    client = Minio(MINIO_ENDPOINT, access_key=MINIO_ACCESS_KEY, secret_key=MINIO_SECRET_KEY, secure=False)
    response = client.get_object(MINIO_BUCKET, filename)
    return json.loads(response.read().decode("utf-8"))

def upload_to_gcs(data, filename):
    client = storage.Client()
    bucket = client.bucket(GCP_BUCKET)
    blob = bucket.blob(f"steam/{filename}")
    blob.upload_from_string(json.dumps(data, ensure_ascii=False), content_type="application/json")
    print(f"GCS: steam/{filename}")

def load_to_bigquery(table_id, rows, schema):
    client = bigquery.Client()
    full_table = f"{GCP_PROJECT_ID}.analytics.{table_id}"
    job_config = bigquery.LoadJobConfig(schema=schema, write_disposition="WRITE_TRUNCATE")
    job = client.load_table_from_json(rows, full_table, job_config=job_config)
    job.result()
    print(f"BigQuery: {full_table} — {len(rows)} registros")

def load():
    print("Iniciando carga no GCP...")
    today = datetime.now().strftime("%Y-%m-%d")

    data = read_from_minio(f"processed/games/{today}/games_processed.json")
    games = data["games"]

    upload_to_gcs(data, f"games/{today}/games_processed.json")

    schema = [
        bigquery.SchemaField("appid", "INTEGER"),
        bigquery.SchemaField("rank", "INTEGER"),
        bigquery.SchemaField("name", "STRING"),
        bigquery.SchemaField("price_brl", "FLOAT"),
        bigquery.SchemaField("discount_percent", "INTEGER"),
        bigquery.SchemaField("is_free", "BOOLEAN"),
        bigquery.SchemaField("metacritic_score", "INTEGER"),
        bigquery.SchemaField("current_players", "INTEGER"),
        bigquery.SchemaField("peak_players", "INTEGER"),
        bigquery.SchemaField("genres", "STRING"),
        bigquery.SchemaField("developers", "STRING"),
        bigquery.SchemaField("release_date", "STRING"),
        bigquery.SchemaField("cost_per_1k_players", "FLOAT"),
        bigquery.SchemaField("has_discount", "BOOLEAN"),
        bigquery.SchemaField("extraction_date", "STRING"),
    ]

    load_to_bigquery("steam_games", games, schema)
    print("Carga no GCP concluida!")

if __name__ == "__main__":
    load()
