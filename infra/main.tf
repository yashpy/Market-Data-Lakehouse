# Terraform sketch of the fan-out + DLQ topology.
# SNS topic -> SQS queue (with a redrive policy to a DLQ) -> Lambda -> S3 lake.
# Illustrative: variables and IAM are trimmed for readability.

resource "aws_sns_topic" "clickstream" {
  name = "clickstream-events"
}

resource "aws_sqs_queue" "dlq" {
  name = "clickstream-dlq"
}

resource "aws_sqs_queue" "ingest" {
  name = "clickstream-ingest"

  # Poison messages are redriven here after maxReceiveCount attempts — never dropped.
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.dlq.arn
    maxReceiveCount     = 5
  })
}

resource "aws_sns_topic_subscription" "fanout" {
  topic_arn = aws_sns_topic.clickstream.arn
  protocol  = "sqs"
  endpoint  = aws_sqs_queue.ingest.arn

  # Deliver the event itself, not the SNS envelope, so the Lambda can validate it directly.
  raw_message_delivery = true
}

resource "aws_s3_bucket" "lake" {
  bucket = var.lake_bucket
}

resource "aws_lambda_function" "transformer" {
  function_name = "clickstream-transformer"
  runtime       = "python3.11"
  handler       = "clickstream.lambda_handler.handler"
  filename      = var.lambda_zip

  environment {
    variables = {
      LAKE_BUCKET = aws_s3_bucket.lake.bucket
      LAKE_PREFIX = "clickstream"
    }
  }
}

# Lambda scales out per message; partial-batch-response lets one bad record fail alone.
resource "aws_lambda_event_source_mapping" "sqs_to_lambda" {
  event_source_arn                   = aws_sqs_queue.ingest.arn
  function_name                      = aws_lambda_function.transformer.arn
  batch_size                         = 100
  maximum_batching_window_in_seconds = 5
  function_response_types            = ["ReportBatchItemFailures"]
}

variable "lake_bucket" { type = string }
variable "lambda_zip" { type = string }
