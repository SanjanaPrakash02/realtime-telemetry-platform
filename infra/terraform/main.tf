resource "aws_kinesis_stream" "telemetry_stream" {
  name             = "telemetry-ingest-stream"
  shard_count      = 1
  retention_period = 24

  stream_mode_details {
    stream_mode = "PROVISIONED"
  }
}

resource "aws_s3_bucket" "telemetry_archive" {
  bucket        = "telemetry-cold-storage-archive"
  force_destroy = true
}

resource "aws_sns_topic" "telemetry_alerts" {
  name = "telemetry-anomaly-alerts"
}