import json
import os
import psycopg2
from minio import Minio
from dotenv import load_dotenv
from datetime import datetime

load_dotenv()

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9004")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "steam-raw")

DB_CONFIG = {
    "host": "localhost",
    "port": 5434,
    "database": "airflow",
    "user": "airflow",
    "password": "airflow"
}

def read_from_minio(filename):
    client = Minio(MINIO_ENDPOINT, access_key=MINIO_ACCESS_KEY, secret_key=MINIO_SECRET_KEY, secure=False)
    response = client.get_object(MINIO_BUCKET, filename)
    return json.loads(response.read().decode("utf-8"))

def load():
    print("Iniciando carga no PostgreSQL...")
    today = datetime.now().strftime("%Y-%m-%d")
    conn = psycopg2.connect(**DB_CONFIG)
    cursor = conn.cursor()

    cursor.execute("""
        CREATE TABLE IF NOT EXISTS steam_games (
            appid INTEGER,
            rank INTEGER,
            name VARCHAR(500),
            price_brl FLOAT,
            discount_percent INTEGER,
            is_free BOOLEAN,
            metacritic_score INTEGER,
            current_players INTEGER,
            peak_players INTEGER,
            genres TEXT,
            developers TEXT,
            release_date VARCHAR(50),
            cost_per_1k_players FLOAT,
            has_discount BOOLEAN,
            extraction_date VARCHAR(20),
            PRIMARY KEY (appid, extraction_date)
        )
    """)
    conn.commit()

    data = read_from_minio(f"processed/games/{today}/games_processed.json")
    games = data["games"]

    inserted = 0
    for g in games:
        cursor.execute("""
            INSERT INTO steam_games VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (appid, extraction_date) DO UPDATE SET
                current_players=EXCLUDED.current_players,
                rank=EXCLUDED.rank,
                price_brl=EXCLUDED.price_brl,
                discount_percent=EXCLUDED.discount_percent
        """, (
            g["appid"], g["rank"], g["name"], g.get("price_brl"),
            g.get("discount_percent", 0), g.get("is_free", False),
            g.get("metacritic_score"), g["current_players"],
            g.get("peak_players", 0), g.get("genres", ""),
            g.get("developers", ""), g.get("release_date", ""),
            g.get("cost_per_1k_players"), g.get("has_discount", False),
            g["extraction_date"]
        ))
        inserted += 1

    conn.commit()
    conn.close()
    print(f"Carregado: {inserted} jogos no PostgreSQL!")
    return inserted

if __name__ == "__main__":
    load()
