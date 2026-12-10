# CloudWatch equivalents of observability/prometheus/alerts.yml (runbook: docs/runbook.md).
#
# Managed Flink publishes our custom counters (metric group KinesisAnalytics, see
# flink_jobs/claims_job.py:metric_group) with the `Application` dimension. Counters are
# cumulative and the service samples them 4 times a minute per subtask, so the per-minute
# increase is DIFF(SUM/4) (AWS's documented metric math for these metrics).

locals {
  app  = { Application = var.flink_application_name }
  page = [aws_sns_topic.alerts.arn]

  # counters turned into per-minute increases
  counters = {
    parsed = "parsed_records"
    dlq    = "dlq_records_total"
    late   = "late_events_total"
  }
}

resource "aws_sns_topic" "alerts" {
  name = "${var.name}-alerts"
}

resource "aws_sns_topic_subscription" "email" {
  for_each  = toset(var.alert_emails)
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = each.value
}

data "aws_iam_policy_document" "topic" {
  statement {
    sid       = "EventBridgePublish"
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.alerts.arn]
    principals {
      type        = "Service"
      identifiers = ["events.amazonaws.com"]
    }
  }
}

resource "aws_sns_topic_policy" "alerts" {
  arn    = aws_sns_topic.alerts.arn
  policy = data.aws_iam_policy_document.topic.json
}

# ---------------------------------------------------------------- job health (service)
resource "aws_cloudwatch_metric_alarm" "job_not_running" {
  alarm_name          = "${var.name}-ClaimsJobNotRunning"
  alarm_description   = "Flink job down or recovering. Runbook: ClaimsJobNotRunning"
  namespace           = "AWS/KinesisAnalytics"
  metric_name         = "downtime"
  dimensions          = local.app
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 2
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching" # app stopped on purpose = no datapoints
  alarm_actions       = local.page
  ok_actions          = local.page
}

resource "aws_cloudwatch_metric_alarm" "job_restarting" {
  alarm_name          = "${var.name}-ClaimsJobRestarting"
  alarm_description   = "Full restarts in the last 10 min. Runbook: ClaimsJobRestarting"
  evaluation_periods  = 10
  datapoints_to_alarm = 1
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = local.page

  metric_query {
    id          = "restarts"
    expression  = "DIFF(m)"
    label       = "full restarts / min"
    return_data = true
  }

  metric_query {
    id = "m"
    metric {
      namespace   = "AWS/KinesisAnalytics"
      metric_name = "fullRestarts"
      dimensions  = local.app
      stat        = "Maximum"
      period      = 60
    }
  }
}

resource "aws_cloudwatch_metric_alarm" "checkpoints_failing" {
  alarm_name          = "${var.name}-CheckpointsFailing"
  alarm_description   = "2+ failed checkpoints in 10 min: exactly-once output stalls. Runbook: CheckpointsFailing"
  evaluation_periods  = 1
  threshold           = 2
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = local.page

  metric_query {
    id          = "failed"
    expression  = "MAX(m) - MIN(m)" # increase within the window, like max-min in PromQL
    label       = "failed checkpoints in window"
    return_data = true
  }

  metric_query {
    id = "m"
    metric {
      namespace   = "AWS/KinesisAnalytics"
      metric_name = "numberOfFailedCheckpoints"
      dimensions  = local.app
      stat        = "Maximum"
      period      = 600
    }
  }
}

resource "aws_cloudwatch_metric_alarm" "checkpoints_slow" {
  alarm_name          = "${var.name}-CheckpointsSlow"
  alarm_description   = "Checkpoints over 60 s for 5 min. Runbook: CheckpointsSlow"
  namespace           = "AWS/KinesisAnalytics"
  metric_name         = "lastCheckpointDuration"
  dimensions          = local.app
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 5
  threshold           = 60000
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = local.page
}

# ------------------------------------------------------------------ Kafka (MSK Serverless)
resource "aws_cloudwatch_metric_alarm" "consumer_lag" {
  alarm_name          = "${var.name}-ConsumerLagHigh"
  alarm_description   = "Flink falling behind the raw topic. Runbook: ConsumerLagHigh"
  namespace           = "AWS/Kafka"
  metric_name         = "MaxOffsetLag"
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 10
  threshold           = var.consumer_lag_threshold
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = local.page

  dimensions = {
    "Cluster Name"   = var.msk_cluster_name
    "Consumer Group" = var.consumer_group
    "Topic"          = var.raw_topic
  }
}

# ------------------------------------------------------------- data (custom job metrics)
resource "aws_cloudwatch_metric_alarm" "dlq_rate" {
  alarm_name          = "${var.name}-DlqRateHigh"
  alarm_description   = "More than ${var.dlq_rate_threshold_pct}% of records to the DLQ. Runbook: DlqRateHigh"
  evaluation_periods  = 5
  threshold           = var.dlq_rate_threshold_pct
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = local.page

  metric_query {
    id          = "rate"
    expression  = "IF(d_parsed + d_dlq > 0, 100 * d_dlq / (d_parsed + d_dlq), 0)"
    label       = "DLQ %"
    return_data = true
  }

  dynamic "metric_query" {
    for_each = { parsed = local.counters.parsed, dlq = local.counters.dlq }
    content {
      id          = "d_${metric_query.key}"
      expression  = "DIFF(s_${metric_query.key} / 4)"
      return_data = false
    }
  }

  dynamic "metric_query" {
    for_each = { parsed = local.counters.parsed, dlq = local.counters.dlq }
    content {
      id = "s_${metric_query.key}"
      metric {
        namespace   = "AWS/KinesisAnalytics"
        metric_name = metric_query.value
        dimensions  = local.app
        stat        = "Sum"
        period      = 60
      }
    }
  }
}

resource "aws_cloudwatch_metric_alarm" "late_events" {
  alarm_name          = "${var.name}-LateEventsHigh"
  alarm_description   = "Late events above ${var.late_events_per_min}/min: producer delay or watermark bound too tight. Runbook: LateEventsHigh"
  evaluation_periods  = 10
  threshold           = var.late_events_per_min
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = local.page

  metric_query {
    id          = "late"
    expression  = "DIFF(s / 4)"
    label       = "late events / min"
    return_data = true
  }

  metric_query {
    id = "s"
    metric {
      namespace   = "AWS/KinesisAnalytics"
      metric_name = local.counters.late
      dimensions  = local.app
      stat        = "Sum"
      period      = 60
    }
  }
}

# --------------------------------------------------------------- lake jobs (EMR Serverless)
resource "aws_cloudwatch_event_rule" "spark_failed" {
  name        = "${var.name}-spark-job-failed"
  description = "A lake refresh run failed"
  event_pattern = jsonencode({
    source        = ["aws.emr-serverless"]
    "detail-type" = ["EMR Serverless Job Run State Change"]
    detail = {
      applicationId = [var.emr_application_id]
      state         = ["FAILED"]
    }
  })
}

resource "aws_cloudwatch_event_target" "spark_failed" {
  rule = aws_cloudwatch_event_rule.spark_failed.name
  arn  = aws_sns_topic.alerts.arn
}
