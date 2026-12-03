import json
import os
import socket
import boto3
import paho.mqtt.client as mqtt

UDP_HOST = os.getenv("UDP_HOST", "0.0.0.0")
UDP_PORT = int(os.getenv("UDP_PORT", "5005"))
STREAM_BACKEND = os.getenv("STREAM_BACKEND", "mqtt").lower()

MQTT_HOST = os.getenv("MQTT_HOST", "127.0.0.1")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))

AWS_ENDPOINT = os.getenv("AWS_ENDPOINT_URL", "http://localhost:4566")
KINESIS_STREAM = os.getenv("KINESIS_STREAM", "telemetry-ingest-stream")


def create_mqtt_client() -> mqtt.Client:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="udp-ingest-gateway")
    client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
    client.loop_start()
    return client


def create_kinesis_client():
    return boto3.client(
        "kinesis",
        region_name="us-east-1",
        endpoint_url=AWS_ENDPOINT,
        aws_access_key_id="test",
        aws_secret_access_key="test",
    )


def run() -> None:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((UDP_HOST, UDP_PORT))

    mqtt_client = create_mqtt_client() if STREAM_BACKEND == "mqtt" else None
    kinesis_client = create_kinesis_client() if STREAM_BACKEND == "kinesis" else None

    print(f"Ingest listening on UDP {UDP_HOST}:{UDP_PORT} -> backend={STREAM_BACKEND.upper()}")

    last_seq: dict[str, int] = {}
    dropped_total = 0

    try:
        while True:
            raw_bytes, _ = sock.recvfrom(4096)
            try:
                payload = json.loads(raw_bytes.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                continue

            vehicle_id = str(payload.get("vehicle_id", "UNKNOWN"))
            seq_num = int(payload.get("seq_num", 0))

            if vehicle_id in last_seq and seq_num > last_seq[vehicle_id] + 1:
                dropped_total += seq_num - (last_seq[vehicle_id] + 1)
            last_seq[vehicle_id] = seq_num
            payload["dropped_total"] = dropped_total

            encoded = json.dumps(payload).encode("utf-8")

            if STREAM_BACKEND == "kinesis" and kinesis_client is not None:
                kinesis_client.put_record(
                    StreamName=KINESIS_STREAM,
                    Data=encoded,
                    PartitionKey=vehicle_id,
                )
            elif mqtt_client is not None:
                mqtt_client.publish(f"telemetry/{vehicle_id}", encoded, qos=0)

            if seq_num % 20 == 0 or payload.get("status") != "NOMINAL":
                print(
                    f"Forwarded seq={seq_num} vehicle={vehicle_id} "
                    f"status={payload.get('status')} dropped={dropped_total}"
                )
    except KeyboardInterrupt:
        print("\nShutting down UDP ingest service...")
    finally:
        if mqtt_client is not None:
            mqtt_client.loop_stop()
            mqtt_client.disconnect()
        sock.close()


if __name__ == "__main__":
    run()