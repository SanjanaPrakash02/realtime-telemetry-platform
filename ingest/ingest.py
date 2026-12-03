import json
import os
import socket
import time
import paho.mqtt.client as mqtt

UDP_HOST = os.getenv("UDP_HOST", "0.0.0.0")
UDP_PORT = int(os.getenv("UDP_PORT", "5005"))
MQTT_HOST = os.getenv("MQTT_HOST", "127.0.0.1")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))

REQUIRED_FIELDS = {
    "vehicle_id",
    "timestamp_ns",
    "seq_num",
    "theta",
    "phi",
    "psi",
    "altitude_m",
    "airspeed_mps",
    "battery_voltage",
    "core_temp_c",
    "status",
}


def create_mqtt_client() -> mqtt.Client:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="udp-ingest-service")
    client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
    client.loop_start()
    return client


def run() -> None:
    mqtt_client = create_mqtt_client()
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((UDP_HOST, UDP_PORT))

    last_seq: dict[str, int] = {}
    dropped_total = 0
    received_total = 0

    print(f"Ingest listening on UDP {UDP_HOST}:{UDP_PORT} -> MQTT {MQTT_HOST}:{MQTT_PORT}")

    try:
        while True:
            raw_bytes, _ = sock.recvfrom(4096)
            try:
                packet = json.loads(raw_bytes.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                print("WARN: Dropped malformed UDP packet")
                continue

            if not REQUIRED_FIELDS.issubset(packet.keys()):
                print("WARN: Dropped packet missing required fields")
                continue

            vid = str(packet["vehicle_id"])
            seq = int(packet["seq_num"])
            received_total += 1

            if vid in last_seq and seq > last_seq[vid] + 1:
                gap = seq - last_seq[vid] - 1
                dropped_total += gap
                print(f"WARN [{vid}]: Detected {gap} dropped packet(s) before seq={seq}")
            last_seq[vid] = seq

            packet["ingest_ts_ns"] = time.time_ns()
            packet["dropped_total"] = dropped_total

            topic = f"telemetry/{vid}"
            mqtt_client.publish(topic, json.dumps(packet), qos=0)

            if received_total % 20 == 0 or packet["status"] != "NOMINAL":
                print(
                    f"Forwarded seq={seq:<6} topic={topic} "
                    f"status={packet['status']:<18} dropped={dropped_total}"
                )
    except KeyboardInterrupt:
        print(f"\nIngest stopped. Received={received_total}, Dropped={dropped_total}")
    finally:
        sock.close()
        mqtt_client.loop_stop()
        mqtt_client.disconnect()


if __name__ == "__main__":
    run()