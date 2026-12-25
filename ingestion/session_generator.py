import json
import math
import random
import time
import uuid
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import yaml
from kafka import KafkaProducer

ROOT = Path(__file__).resolve().parents[1]
with open(ROOT / "config" / "city_config.yaml") as f:
    cfg = yaml.safe_load(f)

box = cfg["city"]["bounding_box"]
servers = cfg["kafka"].get("bootstrap_servers", "localhost:9092")
topic = cfg["kafka"]["topics"]["charging_sessions"]

# --- Simulation settings ---
NUM_STATIONS = 30
SPEED = 300          # 1 real second = 5 simulated minutes
BASE_RATE = 4        # average new sessions per tick across the city

# Relative demand for each hour of the day (peaks at morning and evening)
HOURLY = [0.2, 0.1, 0.1, 0.1, 0.1, 0.2, 0.4, 0.7, 1.0, 0.8, 0.6, 0.6,
          0.7, 0.6, 0.5, 0.6, 0.9, 1.3, 1.8, 2.0, 1.6, 1.0, 0.6, 0.3]

random.seed(42)
stations = [
    {
        "station_id": f"ST{i:03d}",
        "lat": round(random.uniform(box["min_lat"], box["max_lat"]), 5),
        "lon": round(random.uniform(box["min_lon"], box["max_lon"]), 5),
        "power_kw": random.choice([7, 22, 50]),
        "num_chargers": random.randint(2, 10),
    }
    for i in range(NUM_STATIONS)
]

producer = KafkaProducer(
    bootstrap_servers=servers,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)


def temperature(sim_time):
    """Simple daily temperature curve (Celsius) with some noise."""
    h = sim_time.hour + sim_time.minute / 60
    return round(30 + 6 * math.sin((h - 9) * math.pi / 12) + random.gauss(0, 0.5), 1)


sim_time = datetime.now().replace(minute=0, second=0, microsecond=0)
print(f"Streaming to topic '{topic}' ... press Ctrl+C to stop")

while True:
    temp = temperature(sim_time)
    heat_boost = 1.15 if temp > 34 else 1.0   # hot days increase demand
    rate = BASE_RATE * HOURLY[sim_time.hour] * heat_boost
    n_sessions = np.random.poisson(rate)

    for _ in range(n_sessions):
        st = random.choice(stations)
        duration = random.randint(20, 180)  # minutes
        event = {
            "session_id": str(uuid.uuid4()),
            "station_id": st["station_id"],
            "lat": st["lat"],
            "lon": st["lon"],
            "power_kw": st["power_kw"],
            "start_time": sim_time.isoformat(),
            "duration_min": duration,
            "energy_kwh": round(st["power_kw"] * duration / 60 * random.uniform(0.5, 0.9), 2),
            "temperature_c": temp,
        }
        producer.send(topic, event)

    producer.flush()
    print(f"{sim_time:%H:%M} | temp {temp}C | new sessions: {n_sessions}")
    sim_time += timedelta(seconds=SPEED)
    time.sleep(1)