# Real-Time Flight & Satellite Telemetry Platform

End-to-end real-time telemetry ingestion, stream processing, time-series storage, cold archiving, and alerting pipeline supporting both local MQTT and AWS Kinesis/S3/SNS backends.

## Architecture

```mermaid
flowchart TD
    Sim["Python UDP Simulator<br/>(Pitch, Roll, Yaw, Temp, Voltage)"] -->|UDP Port 5005| Ingest["UDP Ingest Gateway<br/>(Sequence Gap & Packet Loss Tracker)"]

    Ingest -->|STREAM_BACKEND=mqtt| MQTT["Eclipse Mosquitto<br/>(Local MQTT Broker)"]
    Ingest -->|STREAM_BACKEND=kinesis| Kinesis["AWS Kinesis Data Streams<br/>(LocalStack)"]

    MQTT --> Proc["Stream Processor<br/>(Python)"]
    Kinesis --> Proc

    Proc -->|Real-Time Metrics| Influx[("InfluxDB 2.x<br/>Time-Series DB")]
    Proc -->|50-Packet JSON Batches| S3[("AWS S3 Bucket<br/>Cold Storage Archive")]
    Proc -->|Threshold Breaches| SNS["AWS SNS Topic<br/>Anomaly Alerts"]

    Influx -->|Flux Queries| Grafana["Grafana Dashboard<br/>(localhost:3000)"]
```

## Tech Stack
* **Simulation & Services:** Python 3.13, `paho-mqtt`, `boto3`, `influxdb-client`
* **Streaming & Storage:** Eclipse Mosquitto, InfluxDB 2.7, Grafana 11.4
* **Cloud Emulation & IaC:** LocalStack 4.0 (Kinesis, S3, SNS), Terraform
* **CI/CD:** GitHub Actions (Python syntax/import checks & Terraform validation)

## Quick Start (Local MQTT Mode)
1. **Start infrastructure containers:**
   ```powershell
   docker compose -f infra/docker-compose.yml up -d
   ```
2. **Start the UDP ingest gateway (Terminal 1):**
   ```powershell
   python ingest/ingest.py
   ```
3. **Start the stream processor (Terminal 2):**
   ```powershell
   python processor/processor.py
   ```
4. **Start the flight/satellite telemetry simulator (Terminal 3):**
   ```powershell
   python simulator/simulator.py --rate 10 --id SAT-01
   ```
5. **View live telemetry:** Open `http://localhost:3000` and log in with `admin` / `admin`.

## Cloud Mode (AWS Kinesis + S3 + SNS via LocalStack)
1. **Provision local AWS resources with Terraform:**
   ```powershell
   cd infra/terraform
   terraform init
   terraform apply -auto-approve
   cd ../..
   ```
2. **Run ingest and processor in Kinesis mode:**
   ```powershell
   $env:STREAM_BACKEND="kinesis"; python ingest/ingest.py
   $env:STREAM_BACKEND="kinesis"; python processor/processor.py
   ```