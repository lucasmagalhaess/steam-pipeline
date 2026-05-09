import json
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, lit
from minio import Minio
from io import BytesIO
from dotenv import load_dotenv
from datetime import datetime

load_dotenv()

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9004")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "steam-raw")

def read_from_minio(filename):
    client = Minio(MINIO_ENDPOINT, access_key=MINIO_ACCESS_KEY, secret_key=MINIO_SECRET_KEY, secure=False)
    response = client.get_object(MINIO_BUCKET, filename)
    return json.loads(response.read().decode("utf-8"))

def save_to_minio(data, filename):
    client = Minio(MINIO_ENDPOINT, access_key=MINIO_ACCESS_KEY, secret_key=MINIO_SECRET_KEY, secure=False)
    json_data = json.dumps(data, ensure_ascii=False, indent=2).encode("utf-8")
    client.put_object(MINIO_BUCKET, filename, BytesIO(json_data), length=len(json_data), content_type="application/json")
    print(f"Salvo: {filename}")

def transform():
    print("Iniciando transformacao com Spark...")

    spark = SparkSession.builder \
        .appName("steam-pipeline") \
        .master("local[*]") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    today = datetime.now().strftime("%Y-%m-%d")
    raw_data = read_from_minio(f"raw/games/{today}/games.json")
    games = raw_data["games"]
    print(f"Total de jogos para processar: {len(games)}")

    rows = []
    for g in games:
        price = g.get("price_brl")
        players = g.get("current_players", 0)
        cost_per_player = None
        if price and price > 0 and players > 0:
            cost_per_player = round(float(price / players * 1000), 4)

        rows.append({
            "appid": g["appid"],
            "rank": g["rank"],
            "name": g["name"],
            "price_brl": price,
            "discount_percent": g.get("discount_percent", 0),
            "is_free": g.get("is_free", False) or price is None,
            "metacritic_score": g.get("metacritic_score"),
            "current_players": players,
            "peak_players": g.get("peak_players", 0),
            "genres": ", ".join(g.get("genres", [])),
            "developers": ", ".join(g.get("developers", [])),
            "release_date": g.get("release_date", ""),
            "cost_per_1k_players": cost_per_player,
            "has_discount": g.get("discount_percent", 0) > 0,
            "extraction_date": today
        })

    df = spark.createDataFrame(rows)

    print("\nTop 10 jogos mais jogados agora:")
    df.orderBy(col("current_players").desc()).select(
        "rank", "name", "current_players", "price_brl", "is_free"
    ).show(10, truncate=False)

    print("\nJogos em promocao:")
    df.filter(col("has_discount") == True).select(
        "name", "price_brl", "discount_percent", "current_players"
    ).orderBy(col("discount_percent").desc()).show(10, truncate=False)

    print("\nMelhor custo-beneficio (pagos):")
    df.filter(col("is_free") == False).filter(col("cost_per_1k_players").isNotNull()).select(
        "name", "price_brl", "current_players", "cost_per_1k_players"
    ).orderBy(col("current_players").desc()).show(10, truncate=False)

    result = [row.asDict() for row in df.collect()]
    save_to_minio({"games": result, "total": len(result)}, f"processed/games/{today}/games_processed.json")

    spark.stop()
    print(f"\nTransformacao concluida! {len(result)} jogos processados.")
    return result

if __name__ == "__main__":
    transform()
