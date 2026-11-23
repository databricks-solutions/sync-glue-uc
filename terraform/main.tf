terraform {
  required_version = ">= 1.5"
  required_providers {
    aws     = { source = "hashicorp/aws", version = ">= 5.40" }
    archive = { source = "hashicorp/archive", version = ">= 2.4" }
  }
}

provider "aws" {
  region = var.aws_region
  default_tags { tags = var.tags }
}

data "aws_caller_identity" "me" {}
data "aws_partition" "p" {}

# Powertools publishes its layer ARNs as public SSM parameters, so no version is pinned here.
data "aws_ssm_parameter" "powertools" {
  count = var.powertools_layer_arn == "" ? 1 : 0
  name  = "/aws/service/powertools/python/arm64/${var.lambda_runtime}/latest"
}

locals {
  acct       = data.aws_caller_identity.me.account_id
  p          = var.name_prefix
  q_suffix   = var.sql_queue_fifo ? ".fifo" : ""
  powertools = var.powertools_layer_arn != "" ? var.powertools_layer_arn : nonsensitive(data.aws_ssm_parameter.powertools[0].value)
  # Roles whose Glue writes must never be synced back to UC (loop prevention).
  sync_writer_role_arns = [aws_iam_role.uc_glue_columns.arn, aws_iam_role.glue_change_handler.arn, aws_iam_role.uc_service.arn]
}

# =====================================================================  secrets
resource "aws_secretsmanager_secret" "databricks" {
  name_prefix = "${local.p}-databricks-sp-"
}
resource "aws_secretsmanager_secret_version" "databricks" {
  secret_id     = aws_secretsmanager_secret.databricks.id
  secret_string = jsonencode({ client_id = var.databricks_sp_client_id, client_secret = var.databricks_sp_client_secret })
}

# =====================================================================  queues
resource "aws_sqs_queue" "sql_dlq" {
  name                      = "${local.p}-sql-dlq${local.q_suffix}"
  fifo_queue                = var.sql_queue_fifo
  message_retention_seconds = 1209600
}
resource "aws_sqs_queue" "sql" {
  name                       = "${local.p}-sql${local.q_suffix}"
  fifo_queue                 = var.sql_queue_fifo
  fifo_throughput_limit      = var.sql_queue_fifo ? "perMessageGroupId" : null
  deduplication_scope        = var.sql_queue_fifo ? "messageGroup" : null
  visibility_timeout_seconds = 6 * aws_lambda_function.executor.timeout # AWS guidance: >= 6x function timeout
  message_retention_seconds  = 1209600
  redrive_policy             = jsonencode({ deadLetterTargetArn = aws_sqs_queue.sql_dlq.arn, maxReceiveCount = 5 })
}
resource "aws_sqs_queue" "columns_dlq" {
  name                      = "${local.p}-columns-dlq"
  message_retention_seconds = 1209600
}
resource "aws_sqs_queue" "columns" {
  name                       = "${local.p}-columns"
  visibility_timeout_seconds = 6 * aws_lambda_function.uc_glue_columns.timeout
  message_retention_seconds  = 1209600
  redrive_policy             = jsonencode({ deadLetterTargetArn = aws_sqs_queue.columns_dlq.arn, maxReceiveCount = 5 })
}
resource "aws_sqs_queue" "events_dlq" {
  name                      = "${local.p}-glue-events-dlq"
  message_retention_seconds = 1209600
}
resource "aws_sqs_queue_policy" "events_dlq" {
  queue_url = aws_sqs_queue.events_dlq.id
  policy = jsonencode({ Version = "2012-10-17", Statement = [{
    Effect   = "Allow", Principal = { Service = "events.amazonaws.com" }, Action = "sqs:SendMessage",
    Resource = aws_sqs_queue.events_dlq.arn, Condition = { ArnEquals = { "aws:SourceArn" = aws_cloudwatch_event_rule.glue_changes.arn } }
  }] })
}

# =====================================================================  IAM
data "aws_iam_policy_document" "lambda_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "glue_change_handler" {
  name               = "${local.p}-glue-change-handler"
  assume_role_policy = data.aws_iam_policy_document.lambda_trust.json
}
resource "aws_iam_role_policy" "glue_change_handler" {
  role = aws_iam_role.glue_change_handler.id
  policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Action = ["logs:CreateLogStream", "logs:PutLogEvents"], Resource = "${aws_cloudwatch_log_group.handler.arn}:*" },
    { Effect = "Allow", Action = ["sqs:SendMessage"], Resource = aws_sqs_queue.sql.arn },
    { Effect = "Allow", Action = ["glue:GetDatabase", "glue:GetTable", "glue:GetTables", "glue:UpdateTable"], Resource = [
      "arn:${data.aws_partition.p.partition}:glue:${var.aws_region}:${local.acct}:catalog",
      "arn:${data.aws_partition.p.partition}:glue:${var.aws_region}:${local.acct}:database/*",
    "arn:${data.aws_partition.p.partition}:glue:${var.aws_region}:${local.acct}:table/*/*"] },
    { Effect = "Allow", Action = ["secretsmanager:GetSecretValue"], Resource = aws_secretsmanager_secret.databricks.arn },
  ] })
}

resource "aws_iam_role" "executor" {
  name               = "${local.p}-executor"
  assume_role_policy = data.aws_iam_policy_document.lambda_trust.json
}
resource "aws_iam_role_policy" "executor" {
  role = aws_iam_role.executor.id
  policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Action = ["logs:CreateLogStream", "logs:PutLogEvents"], Resource = "${aws_cloudwatch_log_group.executor.arn}:*" },
    { Effect = "Allow", Action = ["sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:GetQueueAttributes", "sqs:ChangeMessageVisibility"], Resource = aws_sqs_queue.sql.arn },
    # GetDatabase: recreate a UC schema whose CreateDatabase event was missed
    { Effect = "Allow", Action = ["glue:GetDatabase", "glue:GetTable", "glue:GetTables"], Resource = [
      "arn:${data.aws_partition.p.partition}:glue:${var.aws_region}:${local.acct}:catalog",
      "arn:${data.aws_partition.p.partition}:glue:${var.aws_region}:${local.acct}:database/*",
    "arn:${data.aws_partition.p.partition}:glue:${var.aws_region}:${local.acct}:table/*/*"] },
    { Effect = "Allow", Action = ["secretsmanager:GetSecretValue"], Resource = aws_secretsmanager_secret.databricks.arn },
  ] })
}

resource "aws_iam_role" "uc_glue_columns" {
  name               = "${local.p}-uc-glue-columns"
  assume_role_policy = data.aws_iam_policy_document.lambda_trust.json
}
resource "aws_iam_role_policy" "uc_glue_columns" {
  role = aws_iam_role.uc_glue_columns.id
  policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Action = ["logs:CreateLogStream", "logs:PutLogEvents"], Resource = "${aws_cloudwatch_log_group.columns.arn}:*" },
    { Effect = "Allow", Action = ["sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:GetQueueAttributes", "sqs:ChangeMessageVisibility"], Resource = aws_sqs_queue.columns.arn },
    { Effect = "Allow", Action = ["glue:GetDatabase", "glue:GetTable", "glue:UpdateTable"], Resource = [
      "arn:${data.aws_partition.p.partition}:glue:${var.aws_region}:${local.acct}:catalog",
      "arn:${data.aws_partition.p.partition}:glue:${var.aws_region}:${local.acct}:database/*",
    "arn:${data.aws_partition.p.partition}:glue:${var.aws_region}:${local.acct}:table/*/*"] },
  ] })
}

# UC service credential role for the UC->Glue job and partition tracker (read Glue, send to both queues).
# Self-assume via account root + aws:PrincipalArn avoids the "role does not exist yet" chicken-and-egg.
# Unity Catalog requires the trust policy to name the role itself; IAM rejects a self-reference while the role
# does not exist yet (and UC rejects the root + aws:PrincipalArn workaround as "non self-assuming").
# So: apply once with uc_service_self_assume = false, create the service credential, then re-apply with
# uc_service_credential_external_id set and uc_service_self_assume = true.
resource "aws_iam_role" "uc_service" {
  name = "${local.p}-uc-service-credential"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Action = "sts:AssumeRole",
      Principal = { AWS = concat([var.uc_master_role_arn],
      var.uc_service_self_assume ? ["arn:${data.aws_partition.p.partition}:iam::${local.acct}:role/${local.p}-uc-service-credential"] : []) },
  Condition = { StringEquals = { "sts:ExternalId" = var.uc_service_credential_external_id } } }] })
}
resource "aws_iam_role_policy" "uc_service" {
  role = aws_iam_role.uc_service.id
  policy = jsonencode({ Version = "2012-10-17", Statement = [
    # UpdateTable: the initial sync's legacy-Parquet upgrade. This role is in sync_writer_role_arns, so its Glue writes never echo.
    { Effect = "Allow", Action = ["glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables", "glue:GetPartitions", "glue:UpdateTable"], Resource = [
      "arn:${data.aws_partition.p.partition}:glue:${var.aws_region}:${local.acct}:catalog",
      "arn:${data.aws_partition.p.partition}:glue:${var.aws_region}:${local.acct}:database/*",
    "arn:${data.aws_partition.p.partition}:glue:${var.aws_region}:${local.acct}:table/*/*"] },
    { Effect = "Allow", Action = ["sqs:SendMessage"], Resource = [aws_sqs_queue.sql.arn, aws_sqs_queue.columns.arn] },
    { Effect = "Allow", Action = ["sts:AssumeRole"], Resource = "arn:${data.aws_partition.p.partition}:iam::${local.acct}:role/${local.p}-uc-service-credential" },
  ] })
}

# =====================================================================  Lambdas
resource "aws_cloudwatch_log_group" "handler" {
  name              = "/aws/lambda/${local.p}-handle-glue-catalog-change"
  retention_in_days = 30
}
resource "aws_cloudwatch_log_group" "executor" {
  name              = "/aws/lambda/${local.p}-execute-databricks-query"
  retention_in_days = 30
}
resource "aws_cloudwatch_log_group" "columns" {
  name              = "/aws/lambda/${local.p}-uc-glue-columns"
  retention_in_days = 30
}

data "archive_file" "handler" {
  type        = "zip"
  source_dir  = "${var.lambda_build_dir}/handle-glue-catalog-change"
  output_path = "${path.module}/.zips/handle-glue-catalog-change.zip"
}
data "archive_file" "executor" {
  type        = "zip"
  source_dir  = "${var.lambda_build_dir}/glue-uc-execute-databricks-query"
  output_path = "${path.module}/.zips/glue-uc-execute-databricks-query.zip"
}
data "archive_file" "columns" {
  type        = "zip"
  source_dir  = "${var.lambda_build_dir}/uc-glue-columns"
  output_path = "${path.module}/.zips/uc-glue-columns.zip"
}

resource "aws_lambda_function" "handler" {
  function_name    = "${local.p}-handle-glue-catalog-change"
  role             = aws_iam_role.glue_change_handler.arn
  handler          = "handle-glue-catalog-change.lambda_handler"
  runtime          = var.lambda_runtime
  architectures    = ["arm64"]
  timeout          = 60
  memory_size      = 256
  filename         = data.archive_file.handler.output_path
  source_code_hash = data.archive_file.handler.output_base64sha256
  logging_config {
    log_format = "Text"
    log_group  = aws_cloudwatch_log_group.handler.name
  }
  environment {
    variables = {
      QUEUE_URL              = aws_sqs_queue.sql.url
      SYNC_CONFIG_JSON       = jsonencode(var.sync_config)
      DATABRICKS_HOST        = var.databricks_host
      DATABRICKS_SECRET_ID   = aws_secretsmanager_secret.databricks.arn
      IGNORED_PRINCIPAL_ARNS = join(",", [aws_iam_role.uc_glue_columns.arn, aws_iam_role.uc_service.arn])
      UPGRADE_LEGACY_PARQUET = "true"
      SYNC_MODE              = var.glue_to_uc_mode
    }
  }
}

resource "aws_lambda_function" "executor" {
  function_name    = "${local.p}-execute-databricks-query"
  role             = aws_iam_role.executor.arn
  handler          = "glue-uc-execute-databricks-query.lambda_handler"
  runtime          = var.lambda_runtime
  architectures    = ["arm64"]
  timeout          = 600 # a SYNC may wait for the all-purpose cluster to start
  memory_size      = 512
  filename         = data.archive_file.executor.output_path
  source_code_hash = data.archive_file.executor.output_base64sha256
  layers           = [local.powertools]
  logging_config {
    log_format = "Text"
    log_group  = aws_cloudwatch_log_group.executor.name
  }
  environment {
    variables = {
      DATABRICKS_HOST      = var.databricks_host
      DATABRICKS_SECRET_ID = aws_secretsmanager_secret.databricks.arn
      WAREHOUSE_ID         = var.databricks_warehouse_id
      CLUSTER_HTTP_PATH    = var.databricks_cluster_http_path
      SYNC_HISTORY_TABLE   = var.sync_history_table
    }
  }
}

resource "aws_lambda_function" "uc_glue_columns" {
  function_name    = "${local.p}-uc-glue-columns"
  role             = aws_iam_role.uc_glue_columns.arn
  handler          = "uc-glue-columns.lambda_handler"
  runtime          = var.lambda_runtime
  architectures    = ["arm64"]
  timeout          = 60
  memory_size      = 256
  filename         = data.archive_file.columns.output_path
  source_code_hash = data.archive_file.columns.output_base64sha256
  layers           = [local.powertools]
  logging_config {
    log_format = "Text"
    log_group  = aws_cloudwatch_log_group.columns.name
  }
}

# SQS -> Lambda. ReportBatchItemFailures is REQUIRED: without it Lambda ignores the
# batchItemFailures the handlers return and deletes failed messages.
resource "aws_lambda_event_source_mapping" "executor" {
  event_source_arn        = aws_sqs_queue.sql.arn
  function_name           = aws_lambda_function.executor.arn
  batch_size              = var.executor_batch_size
  function_response_types = ["ReportBatchItemFailures"]
  dynamic "scaling_config" {
    for_each = var.sql_queue_fifo ? [] : [1]
    content { maximum_concurrency = var.executor_max_concurrency }
  }
}
resource "aws_lambda_event_source_mapping" "columns" {
  event_source_arn        = aws_sqs_queue.columns.arn
  function_name           = aws_lambda_function.uc_glue_columns.arn
  batch_size              = 10
  function_response_types = ["ReportBatchItemFailures"]
  scaling_config { maximum_concurrency = 10 }
}

# =====================================================================  EventBridge (Glue API calls via CloudTrail)
resource "aws_cloudwatch_event_rule" "glue_changes" {
  name        = "${local.p}-glue-changes"
  description = "Glue Data Catalog changes -> UC sync"
  event_pattern = templatefile("${path.module}/glue-change-event-pattern.json.tftpl", {
    excluded_schemas = jsonencode(length(var.excluded_glue_schemas) > 0 ? var.excluded_glue_schemas : ["__none__"])
    excluded_roles   = jsonencode(local.sync_writer_role_arns)
  })
}
resource "aws_cloudwatch_event_target" "handler" {
  rule = aws_cloudwatch_event_rule.glue_changes.name
  arn  = aws_lambda_function.handler.arn
  retry_policy {
    maximum_retry_attempts       = 10
    maximum_event_age_in_seconds = 3600
  }
  dead_letter_config { arn = aws_sqs_queue.events_dlq.arn }
}
# Without this EventBridge cannot invoke the function.
resource "aws_lambda_permission" "eventbridge" {
  statement_id  = "AllowEventBridge"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.handler.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.glue_changes.arn
}
resource "aws_lambda_function_event_invoke_config" "handler" {
  function_name                = aws_lambda_function.handler.function_name
  maximum_retry_attempts       = 2
  maximum_event_age_in_seconds = 3600
  destination_config {
    on_failure { destination = aws_sqs_queue.events_dlq.arn }
  }
}
resource "aws_iam_role_policy" "handler_dlq" {
  role = aws_iam_role.glue_change_handler.id
  policy = jsonencode({ Version = "2012-10-17", Statement = [
  { Effect = "Allow", Action = ["sqs:SendMessage"], Resource = aws_sqs_queue.events_dlq.arn }] })
}

# =====================================================================  optional CloudTrail
resource "aws_s3_bucket" "trail" {
  count         = var.create_cloudtrail ? 1 : 0
  bucket_prefix = "${local.p}-trail-"
  force_destroy = true
}
resource "aws_s3_bucket_policy" "trail" {
  count  = var.create_cloudtrail ? 1 : 0
  bucket = aws_s3_bucket.trail[0].id
  policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Principal = { Service = "cloudtrail.amazonaws.com" }, Action = "s3:GetBucketAcl", Resource = aws_s3_bucket.trail[0].arn },
    { Effect   = "Allow", Principal = { Service = "cloudtrail.amazonaws.com" }, Action = "s3:PutObject",
      Resource = "${aws_s3_bucket.trail[0].arn}/AWSLogs/${local.acct}/*",
  Condition = { StringEquals = { "s3:x-amz-acl" = "bucket-owner-full-control" } } }] })
}
resource "aws_cloudtrail" "this" {
  count                         = var.create_cloudtrail ? 1 : 0
  name                          = "${local.p}-glue-management-events"
  s3_bucket_name                = aws_s3_bucket.trail[0].id
  include_global_service_events = false
  is_multi_region_trail         = false
  depends_on                    = [aws_s3_bucket_policy.trail]
}

# =====================================================================  Lake Formation grants (optional)
locals {
  # role -> table-level permissions it needs (every role also gets DESCRIBE on the database)
  lf_role_table_perms = {
    handler  = { arn = aws_iam_role.glue_change_handler.arn, perms = ["DESCRIBE", "ALTER"] }  # reads tables, upgrades legacy parquet
    executor = { arn = aws_iam_role.executor.arn, perms = ["DESCRIBE"] }                      # re-checks Glue before DROP
    columns  = { arn = aws_iam_role.uc_glue_columns.arn, perms = ["DESCRIBE", "ALTER"] }      # UpdateTable from UC changes
    service  = { arn = aws_iam_role.uc_service.arn, perms = ["DESCRIBE", "SELECT", "ALTER"] } # UC->Glue job, tracker, initial sync
  }
  lf_pairs = { for p in setproduct(keys(local.lf_role_table_perms), var.lakeformation_databases) : "${p[0]}/${p[1]}" => { role = p[0], db = p[1] } }
}
resource "aws_lakeformation_permissions" "db" {
  for_each    = local.lf_pairs
  principal   = local.lf_role_table_perms[each.value.role].arn
  permissions = ["DESCRIBE"]
  database { name = each.value.db }
}
resource "aws_lakeformation_permissions" "tables" {
  for_each    = local.lf_pairs
  principal   = local.lf_role_table_perms[each.value.role].arn
  permissions = local.lf_role_table_perms[each.value.role].perms
  table {
    database_name = each.value.db
    wildcard      = true
  }
}
