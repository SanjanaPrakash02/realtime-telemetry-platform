import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path
import paho.mqtt.client as mqtt
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

MQTT_HOST = os.getenv("MQTT_HOST", "127.0.0.1")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_TOPIC = os.getenv("MQTT_TOPIC", "telemetry/#")

INFLUX_URL = os.getenv("INFLUX_URL", "http://127.0.0.1:8086")
INFLUX_TOKEN = os.getenv("INFLUX_TOKEN", "local-dev-super-secret-token")
INFLUX_ORG = os.getenv("INFLUX_ORG", "telemetry-org")
INFLUX_BUCKET = os.getenv("INFLUX_BUCKET", "telemetry")

ARCHIVE_DIR = Path(os.getenv("ARCHIVE_DIR", "data/s3-mock"))
ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)

influx_client = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
write_api = influx_client.write_api(write_options=SYNCHRONOUS)

batch_buffer: list[dict] = []
processed_total = 0


def flush_archive(records: list[dict]) -> None:
    if not records:
        return
    ts_str = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_file = ARCHIVE_DIR / f"telemetry_batch_{ts_str}_{int(time.time() * 1000)}.json"
    out_file.write_text(json.dumps(records, indent=2), encoding="utf-8")


def on_connect(client: mqtt.Client, userdata, flags, reason_code, properties) -> None:
    print(f"Processor connected to MQTT (rc={reason_code}), subscribing to {MQTT_TOPIC}")
    client.subscribe(MQTT_TOPIC)


def on_message(client: mqtt.Client, userdata, msg: mqtt.MQTTMessage) -> None:
    global processed_total
    try:
        data = json.loads(msg.payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return

    point = (
        Point("vehicle_telemetry")
        .tag("vehicle_id", str(data["vehicle_id"]))
        .tag("status", str(data["status"]))
        .field("seq_num", int(data["seq_num"]))
        .field("theta", float(data["theta"]))
        .field("phi", float(data["phi"]))
        .field("psi", float(data["psi"]))
        .field("altitude_m", float(data["altitude_m"]))
        .field("airspeed_mps", float(data["airspeed_mps"]))
        .field("battery_voltage", float(data["battery_voltage"]))
        .field("core_temp_c", float(data["core_temp_c"]))
        .field("dropped_total", int(data.get("dropped_total", 0)))
        .time(int(data["timestamp_ns"]), WritePrecision.NS)
    )
    write_api.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=point)

    batch_buffer.append(data)
    processed_total += 1

    if data["status"] != "NOMINAL":
        print(
            f"ALERT [{data['vehicle_id']}]: {data['status']} | "
            f"temp={data['core_temp_c']}C volt={data['battery_voltage']}V phi={data['phi']}"
        )

    if len(batch_buffer) >= 50:
        flush_archive(batch_buffer.copy())
        batch_buffer.clear()
        print(f"Stored & archived {processed_total} packets total")


def run() -> None:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="telemetry-processor")
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)

    try:
        client.loop_forever()
    except KeyboardInterrupt:
        print("\nFlushing remaining archive buffer and shutting down...")
        flush_archive(batch_buffer)
    finally:
        client.disconnect()
        influx_client.close()


if __name__ == "__main__":
    run()