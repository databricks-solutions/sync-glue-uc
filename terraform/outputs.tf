output "sql_queue_url" { value = aws_sqs_queue.sql.url }
output "columns_queue_url" { value = aws_sqs_queue.columns.url }
output "uc_service_credential_role_arn" {
  value       = aws_iam_role.uc_service.arn
  description = "Create a Databricks SERVICE credential with this role, then re-apply with uc_service_credential_external_id."
}
output "dead_letter_queues" { value = [aws_sqs_queue.sql_dlq.url, aws_sqs_queue.columns_dlq.url, aws_sqs_queue.events_dlq.url] }
output "lambda_function_names" {
  value = {
    handler  = aws_lambda_function.handler.function_name
    executor = aws_lambda_function.executor.function_name
    columns  = aws_lambda_function.uc_glue_columns.function_name
  }
}
output "log_group_names" {
  value = {
    handler  = aws_cloudwatch_log_group.handler.name
    executor = aws_cloudwatch_log_group.executor.name
    columns  = aws_cloudwatch_log_group.columns.name
  }
}
output "dead_letter_queue_map" {
  value = { sql = aws_sqs_queue.sql_dlq.url, columns = aws_sqs_queue.columns_dlq.url, events = aws_sqs_queue.events_dlq.url }
}
