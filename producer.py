# producer.py
import json
import random
import time
from datetime import datetime
import numpy as np
from kafka import KafkaProducer

# --------------------------
# Kafka setup
# --------------------------
BROKER = "localhost:9092"
TOPIC = "sensor_data"

producer = KafkaProducer(
    bootstrap_servers=[BROKER],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    retries=5,
)

# -----------------------------
# Machine simulation parameters
# ----------------------------
TEMP_MODE = "safe"
current_temp = random.uniform(30.0, 45.0)

# Force overheating to stay for long (Grafana compatibility)
OVERHEAT_HOLD_SECONDS = 15  
OVERHEAT_TIMER = 0   

INTERVAL = 2.0  # send every 2 seconds


# -----------------------------
# Generate Temperature with HOLD
# -----------------------------
def update_temp():
    global TEMP_MODE, current_temp, OVERHEAT_TIMER

    if TEMP_MODE == "safe":
        current_temp += random.uniform(-0.3, 0.4)
        if current_temp > 48:
            TEMP_MODE = "heating"

    elif TEMP_MODE == "heating":
        current_temp += random.uniform(0.8, 2.5)
        if current_temp > 65:
            TEMP_MODE = "overheating"
            OVERHEAT_TIMER = OVERHEAT_HOLD_SECONDS

    elif TEMP_MODE == "overheating":
        # force temperature to stay high
        if OVERHEAT_TIMER > 0:
            OVERHEAT_TIMER -= INTERVAL
            current_temp += random.uniform(0.2, 2.0)
            current_temp = max(current_temp, 80.0)   # ensure stays above 80
        else:
            if current_temp > 70:
                current_temp -= random.uniform(0.4, 1.2)
            else:
                TEMP_MODE = "cooling"

    elif TEMP_MODE == "cooling":
        current_temp -= random.uniform(0.8, 1.8)
        if current_temp < 48:
            TEMP_MODE = "safe"

    # clamp limits
    current_temp = max(25, min(current_temp, 98))
    return round(current_temp, 2)


# -----------------------------
# Sensors
# -----------------------------

def generate_vibration(temp):
    base = random.uniform(0.3, 1.2)
    if temp > 80:
        base += random.uniform(1.0, 3.0)
    return round(base, 3)

def generate_pressure(temp):
    base = random.uniform(1.0, 3.0)
    if temp > 80:
        base += random.uniform(1.0, 2.5)
    return round(base, 2)

def generate_torque(temp):
    torque = random.uniform(20, 90)
    if temp > 80:
        torque += random.uniform(10, 30)
    return round(torque, 2)

# -----------------------------
# Failure detection
# -----------------------------
def detect_failure(data):
    if data["process_temperature"] > 85:
        return True
    if data["vibration"] > 3:
        return True
    if data["pressure"] > 5:
        return True
    return False


# -----------------------------
# Main Loop
# -----------------------------
print("🔥 Producer started — sending sensor data every 2 seconds...")
print("🔥 Overheat spikes will last 15 seconds so Grafana always catches them!")

while True:
    temp = update_temp()
    vib = generate_vibration(temp)
    pressure = generate_pressure(temp)
    torque = generate_torque(temp)

    data = {
        "timestamp": datetime.utcnow().isoformat() + "Z",
        "machine_id": "M-101",
        "process_temperature": temp,
        "vibration": vib,
        "pressure": pressure,
        "torque": torque,
        "failure": 1 if detect_failure({"process_temperature": temp, "vibration": vib, "pressure": pressure}) else 0
    }

    if data["failure"] == 1:
        print(f"★ Failure event → Temp={temp} Vib={vib} Press={pressure}")
    else:
        print(f"✔ Wrote → Temp={temp} | Vib={vib} | Pressure={pressure} | Torque={torque}")

    producer.send(TOPIC, data)
    time.sleep(INTERVAL)
