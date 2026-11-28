# Email when a batch run started by a benchmark ends (batch/fraud_batch/notify.py, sent by batch/deploy/run.sh).
# Each address gets a confirmation email from AWS first: the subscription only delivers once it is confirmed.
# The addresses live in terraform.tfvars (notify_emails), which is not committed.

resource "aws_sns_topic" "notify" {
  name = "${var.project}-notify"
}

resource "aws_sns_topic_subscription" "notify_email" {
  for_each  = toset(var.notify_emails)
  topic_arn = aws_sns_topic.notify.arn
  protocol  = "email"
  endpoint  = each.value
}
