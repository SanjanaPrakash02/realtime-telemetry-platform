import json
import os
import time
from datetime import datetime, timezone
import boto3
import paho.mqtt.client as mqtt
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

STREAM_BACKEND = os.getenv("STREAM_BACKEND", "mqtt").lower()
MQTT_HOST = os.getenv("MQTT_HOST", "127.0.0.1")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_TOPIC = os.getenv("MQTT_TOPIC", "telemetry/#")

AWS_ENDPOINT = os.getenv("AWS_ENDPOINT_URL", "http://localhost:4566")
KINESIS_STREAM = os.getenv("KINESIS_STREAM", "telemetry-ingest-stream")
S3_BUCKET = os.getenv("S3_BUCKET", "telemetry-cold-storage-archive")
SNS_TOPIC_ARN = os.getenv("SNS_TOPIC_ARN", "arn:aws:sns:us-east-1:000000000000:telemetry-anomaly-alerts")

INFLUX_URL = os.getenv("INFLUX_URL", "http://127.0.0.1:8086")
INFLUX_TOKEN = os.getenv("INFLUX_TOKEN", "local-dev-super-secret-token")
INFLUX_ORG = os.getenv("INFLUX_ORG", "telemetry-org")
INFLUX_BUCKET = os.getenv("INFLUX_BUCKET", "telemetry")

influx_client = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
write_api = influx_client.write_api(write_options=SYNCHRONOUS)

boto_kwargs = {
    "region_name": "us-east-1",
    "endpoint_url": AWS_ENDPOINT,
    "aws_access_key_id": "test",
    "aws_secret_access_key": "test",
}
s3_client = boto3.client("s3", **boto_kwargs)
sns_client = boto3.client("sns", **boto_kwargs)
kinesis_client = boto3.client("kinesis", **boto_kwargs)

batch_buffer: list[dict] = []
processed_total = 0


def flush_to_s3(records: list[dict]) -> None:
    if not records:
        return
    ts_str = datetime.now(timezone.utc).strftime("%Y/%m/%d/%H%M%S")
    key = f"archives/{ts_str}_{int(time.time() * 1000)}.json"
    s3_client.put_object(
        Bucket=S3_BUCKET,
        Key=key,
        Body=json.dumps(records, indent=2).encode("utf-8"),
        ContentType="application/json",
    )


def handle_record(data: dict) -> None:
    global processed_total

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
        alert_msg = (
            f"ALERT [{data['vehicle_id']}]: {data['status']} | "
            f"temp={data['core_temp_c']}C volt={data['battery_voltage']}V phi={data['phi']}"
        )
        print(alert_msg)
        sns_client.publish(TopicArn=SNS_TOPIC_ARN, Subject=f"Telemetry Alert: {data['status']}", Message=alert_msg)

    if len(batch_buffer) >= 50:
        flush_to_s3(batch_buffer.copy())
        batch_buffer.clear()
        print(f"Stored in InfluxDB & uploaded batch to S3 ({processed_total} packets total)")


def consume_kinesis() -> None:
    desc = kinesis_client.describe_stream(StreamName=KINESIS_STREAM)
    shard_id = desc["StreamDescription"]["Shards"][0]["ShardId"]
    iterator = kinesis_client.get_shard_iterator(
        StreamName=KINESIS_STREAM,
        ShardId=shard_id,
        ShardIteratorType="LATEST",
    )["ShardIterator"]

    print(f"Processor polling Kinesis stream '{KINESIS_STREAM}' (shard={shard_id})...")
    while iterator:
        resp = kinesis_client.get_records(ShardIterator=iterator, Limit=100)
        for rec in resp["Records"]:
            try:
                handle_record(json.loads(rec["Data"].decode("utf-8")))
            except (UnicodeDecodeError, json.JSONDecodeError):
                continue
        iterator = resp.get("NextShardIterator")
        time.sleep(0.2)


def consume_mqtt() -> None:
    def on_connect(client, userdata, flags, reason_code, properties):
        print(f"Processor connected to MQTT (rc={reason_code}), subscribing to {MQTT_TOPIC}")
        client.subscribe(MQTT_TOPIC)

    def on_message(client, userdata, msg):
        try:
            handle_record(json.loads(msg.payload.decode("utf-8")))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="telemetry-processor")
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
    client.loop_forever()


def run() -> None:
    try:
        if STREAM_BACKEND == "kinesis":
            consume_kinesis()
        else:
            consume_mqtt()
    except KeyboardInterrupt:
        print("\nFlushing remaining S3 batch and shutting down...")
        flush_to_s3(batch_buffer)
    finally:
        influx_client.close()


if __name__ == "__main__":
    run()