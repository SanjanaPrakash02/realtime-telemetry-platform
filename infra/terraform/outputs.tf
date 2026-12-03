output "kinesis_stream_name" {
  value = aws_kinesis_stream.telemetry_stream.name
}

output "s3_bucket_name" {
  value = aws_s3_bucket.telemetry_archive.bucket
}

output "sns_topic_arn" {
  value = aws_sns_topic.telemetry_alerts.arn
}