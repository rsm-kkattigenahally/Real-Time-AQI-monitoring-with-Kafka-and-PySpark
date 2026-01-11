import os
import time
import json
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer
from dotenv import load_dotenv

load_dotenv()
print(os.path.dirname(__file__))
WAQI_TOKEN = os.getenv("WAQI_TOKEN")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("TOPIC", "air_quality_raw")
POLL_SECONDS = int(os.getenv("POLL_SECONDS", "30"))

# Pick a few cities to start (you can expand later)
CITIES = ["delhi", "los angeles", "london", "beijing", "sydney"]

def fetch_values_from_resp(iaqi, key):
    v = iaqi.get(key)
    return v.get("v") if isinstance(v, dict) else None

def fetch_city_aqi(city: str) -> dict | None:
    """
    Call WAQI API for a city and return a normalized record.
    """
    url = f"https://api.waqi.info/feed/{city}"
    params = {"token": WAQI_TOKEN}

    r = requests.get(url, params=params, timeout=10)
    r.raise_for_status()
    payload = r.json()
    if payload.get("status") != "ok":
        return None

    data = payload.get("data", {})
    iaqi = data.get("iaqi", {})
    time_info = data.get("time", {})
    
    return {
        "source": "waqi",
        "city": city.lower(),
        "aqi": data.get("aqi"),
        "dominant_pollutant": data.get("dominentpol"),
        "pm25": fetch_values_from_resp(iaqi, "pm25"),
        "pm10": fetch_values_from_resp(iaqi, "pm10"),
        "o3": fetch_values_from_resp(iaqi, "o3"),
        "no2": fetch_values_from_resp(iaqi, "no2"),
        "so2": fetch_values_from_resp(iaqi, "so2"),
        "co": fetch_values_from_resp(iaqi, "co"),
        "ts": time_info.get("iso"),
        "ingested_at": datetime.now(timezone.utc).isoformat(),
    }

def main():
    if not WAQI_TOKEN:
        raise RuntimeError("WAQI_TOKEN not set. Put it in .env")
    
    producer = KafkaProducer(
        bootstrap_servers = KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        acks='all',
        retries=5,
        linger_ms=10,
    )
    while True:
        for city in CITIES:
            record = fetch_city_aqi(city)
            if record:
                producer.send(TOPIC, key=city.encode("utf-8"), value=record)
                print(f"Sent record for {city}: {record}")
            else:
                print(f"Failed to fetch data for {city}")
        producer.flush()
        time.sleep(POLL_SECONDS)
    
if __name__ == "__main__":
    main()