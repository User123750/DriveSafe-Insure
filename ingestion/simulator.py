import json
import random
import time
import uuid
from datetime import datetime, timezone
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

# Profils cohérents avec postgres/init.sql
VEHICLES = {
    "VEH_001": {"profile": "prudent", "zone": "Casablanca-Maarif"},
    "VEH_002": {"profile": "risque", "zone": "Casablanca-AinDiab"},
    "VEH_003": {"profile": "moyen", "zone": "Rabat-Agdal"},
}

def generate_event():
    vehicle_id = random.choice(list(VEHICLES.keys()))
    info = VEHICLES[vehicle_id]
    profile = info["profile"]

    if profile == "prudent":
        speed = round(random.uniform(30, 85), 1)
        accel = round(random.uniform(-2.5, 2.0), 2)
        is_night = random.random() < 0.1
    elif profile == "risque":
        speed = round(random.uniform(60, 155), 1)
        accel = round(random.uniform(-7.5, 4.5), 2)
        is_night = random.random() < 0.45
    else:
        speed = round(random.uniform(40, 110), 1)
        accel = round(random.uniform(-4.5, 3.0), 2)
        is_night = random.random() < 0.2

    event = {
        "event_id": f"evt_{uuid.uuid4().hex[:8]}",
        "trip_id": f"trip_{random.randint(100, 120)}",
        "vehicle_id": vehicle_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "speed_kmh": speed,
        "acceleration_ms2": accel,
        "harsh_braking": accel <= -4.5,
        "sharp_turn": random.random() < (0.25 if profile == "risque" else 0.05),
        "is_night": is_night,
        "zone": info["zone"],
    }

    # ~5% d'anomalies volontaires pour tester Great Expectations
    if random.random() < 0.05:
        anomaly = random.choice(["speed_high", "speed_neg", "null_vehicle"])
        if anomaly == "speed_high":
            event["speed_kmh"] = 350.0
        elif anomaly == "speed_neg":
            event["speed_kmh"] = -25.0
        else:
            event["vehicle_id"] = None

    return event

if __name__ == "__main__":
    print("Envoi des événements télématiques vers Kafka (Ctrl+C pour arrêter)...")
    try:
        count = 0
        while True:
            evt = generate_event()
            producer.send("telematics_events", value=evt)
            count += 1
            print(f"[{count}] {evt['vehicle_id']} | {evt['speed_kmh']} km/h | freinage={evt['harsh_braking']}")
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nArrêt du simulateur.")
    finally:
        producer.flush()
        producer.close()
