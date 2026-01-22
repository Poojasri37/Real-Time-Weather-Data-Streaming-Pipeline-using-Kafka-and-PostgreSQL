import json
import time
import os
import requests
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

# ======================
# Configuration
# ======================
API_KEY = os.getenv("WEATHER_API_KEY", "f9a0024d49904223a1644732262101")
CITY = "Chennai"
API_URL = f"https://api.weatherapi.com/v1/current.json?key={API_KEY}&q={CITY}&aqi=yes"

KAFKA_BROKER = "kafka:9092"
TOPIC = "weather"

# ======================
# Connect to Kafka (retry loop)
# ======================
producer = None

while producer is None:
    try:
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BROKER],
            value_serializer=lambda v: json.dumps(v).encode("utf-8")
        )
        print("✅ Connected to Kafka broker")
    except NoBrokersAvailable:
        print("⏳ Kafka not ready, retrying in 5 seconds...")
        time.sleep(5)

# ======================
# Produce weather data
# ======================
while True:
    try:
        response = requests.get(API_URL, timeout=10)
        response.raise_for_status()
        data = response.json()

        weather_event = {
            "city": CITY,
            "temperature_c": data["current"]["temp_c"],
            "humidity": data["current"]["humidity"],
            "condition": data["current"]["condition"]["text"]
        }

        producer.send(TOPIC, value=weather_event)
        producer.flush()

        print(f"📤 Sent weather data: {weather_event}")
        time.sleep(10)

    except Exception as e:
        print(f"❌ Error fetching or sending weather data: {e}")
        time.sleep(5)
