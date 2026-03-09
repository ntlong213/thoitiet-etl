from datetime import datetime
import requests
import psycopg2
import os
from pathlib import Path

def load_local_env_file(env_path: str = ".env"):
    path = Path(env_path)
    if not path.exists():
        return

    for line in path.read_text(encoding="utf-8").splitlines():
        raw = line.strip()
        if not raw or raw.startswith("#") or "=" not in raw:
            continue

        key, value = raw.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        # Keep existing environment values if already set.
        os.environ.setdefault(key, value)


load_local_env_file()
API_KEY = os.getenv("OPENWEATHER_API_KEY")

def fetch_weather(lat, lon, city_name):
    if not API_KEY:
        raise ValueError("Missing API key. Set OPENWEATHER_API_KEY in your environment or .env file.")

    url = f"https://api.openweathermap.org/data/2.5/weather?lat={lat}&lon={lon}&appid={API_KEY}&units=metric"
    response = requests.get(url, timeout=15)
    response.raise_for_status()
    data = response.json()

    if "main" not in data or "weather" not in data:
        raise ValueError(f"Unexpected API response: {data}")

    weather = {
       "city": city_name,
        "temperature": data["main"]["temp"],
        "humidity": data["main"]["humidity"],
        "description": data["weather"][0]["description"],
        "date": datetime.utcnow().date()
    }
    return weather

{"name": "Quy Nhon", "lat": 13.7820, "lon": 109.2197}
weather = fetch_weather(13.7820, 109.2197, "Quy Nhon")

print(weather)