# consumer_to_influx.py
import json
from kafka import KafkaConsumer
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS
from datetime import datetime
import os

# --- CONFIG: update these if needed ---
INFLUX_URL = os.getenv("INFLUX_URL", "http://localhost:8086")
INFLUX_TOKEN = os.getenv("INFLUX_TOKEN", "kuY8rBo4tRVClU2Vi1V9SU10DT9cSUcRfeGE5OZKXV3PqPl5ATb54oyQc9ycWlQQjmBiShoGvraDjPdgd_2YIA==")
INFLUX_ORG = os.getenv("INFLUX_ORG", "iotorg")
INFLUX_BUCKET = os.getenv("INFLUX_BUCKET", "machine_project3")

BROKER = "localhost:9092"
TOPIC = "sensor_data"
GROUP_ID = "project3-group"

# Kafka consumer: we will decode json
consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=[BROKER],
    auto_offset_reset="latest",
    enable_auto_commit=True,
    group_id=GROUP_ID,
    value_deserializer=lambda m: json.loads(m.decode("utf-8"))
)

# Influx client
client = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
write_api = client.write_api(write_options=SYNCHRONOUS)

print("✔ Consumer connected, waiting for data...")

for msg in consumer:
    try:
        d = msg.value  # already deserialized by lambda
        # default-safe extraction
        process_temp = float(d.get("process_temperature", 0.0))
        vibration = float(d.get("vibration", 0.0))
        pressure = float(d.get("pressure", 0.0))
        torque = float(d.get("torque", 0.0))
        air_temp = float(d.get("air_temperature", 0.0))
        rotational_speed = float(d.get("rotational_speed", 0.0))
        tool_wear = float(d.get("tool_wear", 0.0))
        risk_score = int(d.get("risk_score", 0))
        status_code = int(d.get("status_code", 0))
        failure_flag = int(d.get("failure", 0))
        machine_id = str(d.get("machine_id", "M-101"))
        ts = d.get("timestamp")
        # parse timestamp if provided, else use now
        time_to_write = None
        try:
            if ts:
                # ensure it's datetime object or ISO string
                # Influx accepts datetime + WritePrecision when passing datetime in .time()
                time_to_write = datetime.fromisoformat(ts.replace("Z", "+00:00"))
            else:
                time_to_write = datetime.utcnow()
        except Exception:
            time_to_write = datetime.utcnow()

        # Write main time-series measurement
        point = (
            Point("machine_metrics")
            .tag("machine_id", machine_id)
            .field("process_temperature", process_temp)
            .field("vibration", vibration)
            .field("pressure", pressure)
            .field("torque", torque)
            .field("air_temperature", air_temp)
            .field("rotational_speed", rotational_speed)
            .field("tool_wear", tool_wear)
            .field("risk_score", risk_score)
            .field("status_code", status_code)
            .time(time_to_write, WritePrecision.NS)
        )
        write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=point)

        # If this is a detected real failure, write to machine_failures measurement (rare)
        if failure_flag == 1:
            fail_point = (
                Point("machine_failures")
                .tag("machine_id", machine_id)
                .field("status_code", status_code)
                .field("risk_score", risk_score)
                .field("process_temperature", process_temp)
                .field("vibration", vibration)
                .field("pressure", pressure)
                .time(time_to_write, WritePrecision.NS)
            )
            write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=fail_point)
            print(f"★ Failure event written → Temp={process_temp} Vib={vibration} Press={pressure} ")

        print(f"✔ Wrote → Temp={process_temp} | Vib={vibration} | Pressure={pressure} | Torque={torque} | Status={status_code}")

    except Exception as e:
        print("X Error while processing message:", e)
