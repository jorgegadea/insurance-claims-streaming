output "alerts_topic_arn" {
  description = "SNS topic for every alarm and failed lake run."
  value       = aws_sns_topic.alerts.arn
}

output "alarm_names" {
  description = "CloudWatch alarm names (mirror the Prometheus alert names)."
  value = [
    aws_cloudwatch_metric_alarm.job_not_running.alarm_name,
    aws_cloudwatch_metric_alarm.job_restarting.alarm_name,
    aws_cloudwatch_metric_alarm.checkpoints_failing.alarm_name,
    aws_cloudwatch_metric_alarm.checkpoints_slow.alarm_name,
    aws_cloudwatch_metric_alarm.consumer_lag.alarm_name,
    aws_cloudwatch_metric_alarm.dlq_rate.alarm_name,
    aws_cloudwatch_metric_alarm.late_events.alarm_name,
  ]
}
