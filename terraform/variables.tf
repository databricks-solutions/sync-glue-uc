variable "aws_region" {
  type        = string
  description = "Region of the Glue Data Catalog to sync."
}
variable "name_prefix" {
  type    = string
  default = "uc-glue-sync"
}
variable "tags" {
  type    = map(string)
  default = {}
}

# ---------------- Databricks
variable "databricks_host" {
  type        = string
  description = "https://<workspace>.cloud.databricks.com"
}
variable "databricks_sp_client_id" {
  type        = string
  description = "Client ID of the Databricks service principal the Lambdas use (OAuth M2M)."
}
variable "databricks_sp_client_secret" {
  type      = string
  sensitive = true
}
variable "databricks_warehouse_id" {
  type        = string
  description = "SQL warehouse for CREATE SCHEMA / VIEW / DROP statements (Glue->UC) and hive_metastore DDL (UC->Glue). For UC->Glue CREATE TABLE it must be a pro/classic warehouse whose data access config uses the Glue catalog."
}
variable "databricks_cluster_http_path" {
  type        = string
  description = "sql/protocolv1/o/<org-id>/<cluster-id> of the all-purpose cluster (Glue as hive_metastore, spark.databricks.sync.command.disableSourceTableWrites=true) that runs SYNC."
}
variable "sync_history_table" {
  type        = string
  description = "catalog.schema.table created from sql/ddl.sql; read by the UC->Glue job to suppress echoes."
}
variable "sync_config" {
  type        = any
  description = "Name-mapping rules (see src/common/uc_glue_sync_common/config.py)."
}

# ---------------- Glue -> UC event filter
variable "excluded_glue_schemas" {
  type        = list(string)
  default     = []
  description = "EventBridge wildcard patterns of Glue databases never to sync (cheap pre-filter; sync_config.exclude_glue_schemas is authoritative)."
}
variable "create_cloudtrail" {
  type        = bool
  default     = false
  description = "EventBridge only receives Glue API calls if a CloudTrail trail logs management events in this region (an organization trail counts). Set true only if none exists: the trail inherits the provider default tags, so the deploying role needs cloudtrail:CreateTrail, cloudtrail:AddTags and (to destroy) cloudtrail:DeleteTrail, which organization SCPs often deny."
}
variable "sql_queue_fifo" {
  type        = bool
  default     = false
  description = "FIFO keeps per-table statement order (lower throughput). Standard is safe because the executor re-checks Glue before DROP and SYNC retries."
}
variable "lambda_build_dir" {
  type    = string
  default = "../build"
}
variable "powertools_layer_arn" {
  type        = string
  default     = ""
  description = "Defaults to the public AWSLambdaPowertoolsPythonV3 arm64 layer in aws_region."
}
variable "lambda_runtime" {
  type    = string
  default = "python3.13"
}

# ---------------- UC service credential (UC->Glue job, partition tracker)
variable "uc_master_role_arn" {
  type = string
  # Databricks-published Unity Catalog master role for AWS commercial (same for every customer):
  # https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/storage-credentials
  default     = "arn:aws:iam::414351767826:role/unity-catalog-prod-UCMasterRole-14S5ZJVKOTYTL"
  description = "Databricks Unity Catalog master role (AWS commercial). Use the GovCloud value where applicable."
}
variable "uc_service_credential_external_id" {
  type        = string
  default     = "0000"
  description = "external_id of the Databricks service credential (create the credential with this role ARN, then re-apply with its external_id)."
}
variable "uc_service_self_assume" {
  type        = bool
  default     = false
  description = "Second apply: add the role itself to its trust policy (required by Unity Catalog)."
}
variable "glue_to_uc_mode" {
  type        = string
  default     = "register"
  description = "register (default) = CREATE TABLE ... LOCATION on the SQL warehouse; works on every workspace. sync = SYNC TABLE on the all-purpose cluster; SYNC reports DBFS_ROOT_LOCATION for every table on workspaces with legacy DBFS disabled (the default for new workspaces), so use it only where SYNC is known to work."
  validation {
    condition     = contains(["sync", "register"], var.glue_to_uc_mode)
    error_message = "glue_to_uc_mode must be sync or register."
  }
}
variable "executor_max_concurrency" {
  type        = number
  default     = 10
  description = "Max concurrent executor Lambdas (standard SQL queue). Throughput scales with this up to what the warehouse can absorb; measured ~264 tables/min at 10 on a 2X-Small warehouse."
  validation {
    condition     = var.executor_max_concurrency >= 2 && var.executor_max_concurrency <= 1000
    error_message = "executor_max_concurrency must be between 2 and 1000 (AWS limit)."
  }
}
variable "executor_batch_size" {
  type        = number
  default     = 10
  description = "SQS messages per executor invocation (1-10)."
  validation {
    condition     = var.executor_batch_size >= 1 && var.executor_batch_size <= 10
    error_message = "executor_batch_size must be between 1 and 10."
  }
}

# ---------------- Lake Formation (only if Lake Formation permissions are enforced on the Glue databases)
variable "lakeformation_databases" {
  type        = list(string)
  default     = []
  description = <<-EOT
    Glue databases to grant the sync roles Lake Formation permissions on. Needed when Lake Formation enforces
    permissions (CreateDatabaseDefaultPermissions empty, i.e. not IAM_ALLOWED_PRINCIPALS): without grants, Glue hides
    the databases from the sync roles and every sync call fails with AccessDenied. The deploying principal must be a
    Lake Formation data lake admin. Lake Formation has no database wildcard, so re-apply when new databases are added.
  EOT
}
