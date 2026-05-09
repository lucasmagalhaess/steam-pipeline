import requests
import json
import os
import time
from datetime import datetime
from minio import Minio
from io import BytesIO
from dotenv import load_dotenv

load_dotenv()

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9004")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "steam-raw")

def get_top_games(limit=50):
    url = "https://api.steampowered.com/ISteamChartsService/GetMostPlayedGames/v1/"
    response = requests.get(url, timeout=10)
    response.raise_for_status()
    ranks = response.json().get("response", {}).get("ranks", [])
    return ranks[:limit]

def get_game_details(appid):
    url = f"https://store.steampowered.com/api/appdetails?appids={appid}&cc=br&l=portuguese"
    response = requests.get(url, timeout=10)
    response.raise_for_status()
    data = response.json()
    return data.get(str(appid), {}).get("data", {})

def get_current_players(appid):
    url = f"https://api.steampowered.com/ISteamUserStats/GetNumberOfCurrentPlayers/v1/?appid={appid}"
    response = requests.get(url, timeout=10)
    response.raise_for_status()
    return response.json().get("response", {}).get("player_count", 0)

def save_to_minio(data, filename):
    client = Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=False
    )
    if not client.bucket_exists(MINIO_BUCKET):
        client.make_bucket(MINIO_BUCKET)

    json_data = json.dumps(data, ensure_ascii=False, indent=2).encode("utf-8")
    client.put_object(
        MINIO_BUCKET,
        filename,
        BytesIO(json_data),
        length=len(json_data),
        content_type="application/json"
    )
    print(f"Salvo: {filename}")

def extract():
    today = datetime.now().strftime("%Y-%m-%d")
    print("Iniciando extracao da Steam...")

    print("Buscando top 50 jogos mais jogados...")
    top_games = get_top_games(50)
    save_to_minio({"ranks": top_games}, f"raw/top_games/{today}/top_games.json")
    print(f"Top jogos encontrados: {len(top_games)}")

    games_data = []
    for i, game in enumerate(top_games):
        appid = game["appid"]
        rank = game["rank"]
        peak = game["peak_in_game"]

        print(f"[{rank}/50] Buscando appid {appid}...")
        try:
            details = get_game_details(appid)
            players = get_current_players(appid)

            if not details:
                print(f"  Sem detalhes disponiveis")
                continue

            price = None
            discount = 0
            if details.get("price_overview"):
                price_data = details["price_overview"]
                price = price_data.get("final", 0) / 100
                discount = price_data.get("discount_percent", 0)

            games_data.append({
                "appid": appid,
                "rank": rank,
                "name": details.get("name", f"App {appid}"),
                "type": details.get("type", "unknown"),
                "price_brl": price,
                "discount_percent": discount,
                "is_free": details.get("is_free", False),
                "metacritic_score": details.get("metacritic", {}).get("score"),
                "developers": details.get("developers", []),
                "publishers": details.get("publishers", []),
                "genres": [g["description"] for g in details.get("genres", [])],
                "current_players": players,
                "peak_players": peak,
                "windows": details.get("platforms", {}).get("windows", False),
                "release_date": details.get("release_date", {}).get("date", ""),
                "extraction_date": today
            })
            print(f"  {details.get('name', appid)} | R${price} | {players:,} jogadores | desconto: {discount}%")
            time.sleep(0.5)

        except Exception as e:
            print(f"  Erro: {e}")
            time.sleep(1)

    save_to_minio({"games": games_data, "total": len(games_data)}, f"raw/games/{today}/games.json")
    print(f"\nExtracao concluida! {len(games_data)} jogos extraidos.")
    return games_data

if __name__ == "__main__":
    result = extract()
