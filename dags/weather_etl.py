from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import requests
import psycopg2
import os


# Retrieve API key from environment variable (set via Docker Compose)
API_KEY = os.getenv("OPENWEATHER_API_KEY")

# List of major Vietnam cities with coordinates for weather data
VIETNAM_CITIES = [
    {"name": "Hanoi", "lat": 21.0278, "lon": 105.8342},
    {"name": "Ho Chi Minh City", "lat": 10.8231, "lon": 106.6297},
    {"name": "Da Nang", "lat": 16.0544, "lon": 108.2022},
    {"name": "Haiphong", "lat": 20.8449, "lon": 106.6881},
    {"name": "Can Tho City", "lat": 10.0452, "lon": 105.7469},
    {"name": "Hue City", "lat": 16.4637, "lon": 107.5909},
    {"name": "Nha Trang", "lat": 12.2388, "lon": 109.1967},
    {"name": "Dalat", "lat": 11.9404, "lon": 108.4583},
    {"name": "Vung Tau City", "lat": 10.4113, "lon": 107.1362},
    {"name": "Quy Nhon", "lat": 13.7820, "lon": 109.2197}
]


# Function to fetch current weather data from OpenWeatherMap
def fetch_weather(lat, lon, city_name):
    url = f"https://api.openweathermap.org/data/2.5/weather?lat={lat}&lon={lon}&appid={API_KEY}&units=metric"
    response = requests.get(url)
    data = response.json()
    weather = {
        "city": city_name,
        "temperature": data["main"]["temp"],
        "humidity": data["main"]["humidity"],
        "description": data["weather"][0]["description"],
        "date": datetime.utcnow().date()
    }
    return weather


# Function to connect to PostgreSQL and store weather data
def store_weather():
    import logging

    # Connect to PostgreSQL container (host is service name in Docker Compose)
    conn = psycopg2.connect(
        host="postgres",
        database= os.getenv("POSTGRES_DB"),
        user= os.getenv("POSTGRES_USER"),
        password= os.getenv("POSTGRES_PASSWORD")
    )
    cur = conn.cursor()

    for city in VIETNAM_CITIES:
        try:
            # Fetch and log weather data
            weather = fetch_weather(city["lat"], city["lon"], city["name"])
            logging.info(f"Fetched weather for {city['name']}: {weather}")

            # Insert weather data into the weather table
            insert_query = """
            INSERT INTO weather (city, temperature, humidity, weather_description, date)
            VALUES (%s, %s, %s, %s, %s)
            """
            cur.execute(insert_query, (
                weather["city"],
                weather["temperature"],
                weather["humidity"],
                weather["description"],
                weather["date"]
            ))

            logging.info(f"Inserted weather for {city['name']} successfully.")
        except Exception as e:
            logging.error(f"Error with {city['name']}: {e}")

    conn.commit()
    cur.close()
    conn.close()


# Define Airflow DAG
default_args = {
    "start_date": datetime(2026, 3, 9),
}

# DAG definition: runs daily and triggers weather fetch/store task
with DAG(
    dag_id="weather_etl",
    schedule_interval="@daily",
    default_args=default_args,
    catchup=False
) as dag:
    
    store_weather_task = PythonOperator(
        task_id="store_weather",
        python_callable=store_weather
    )

    store_weather_task