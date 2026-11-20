terraform {
  required_providers {
    databricks = { source = "databricks/databricks" }
  }
}
provider "databricks" {} # workspace host + SP client id/secret from env (written by e2e/configure.py)

# All values come from e2e/inputs.json + phase1 outputs via e2e/configure.py (-> e2e.auto.tfvars.json).
variable "aws_region" { type = string }
variable "name_prefix" { type = string }
variable "data_bucket" { type = string }
variable "glue_instance_profile_arn" { type = string }
variable "sp_client_id" { type = string }
variable "uc_storage_role_arn" { type = string }
variable "uc_catalogs" { type = map(string) } # {primary = "...", secondary = "..."}
variable "ops_schema" { type = string }       # catalog.schema
variable "warehouse_size" {
  type    = string
  default = "2X-Small"
}
variable "job_spark_version" {
  type    = string
  default = "17.3.x-scala2.13"
}
variable "cluster_node_type" {
  type    = string
  default = "m5d.xlarge"
}

locals {
  p          = "${var.name_prefix}-e2e"
  ops_parts  = split(".", var.ops_schema)
}

resource "databricks_storage_credential" "data" {
  name = "${local.p}-data"
  aws_iam_role { role_arn = var.uc_storage_role_arn }
  skip_validation = true
}
resource "databricks_external_location" "data" {
  name            = "${local.p}-data"
  url             = "s3://${var.data_bucket}"
  credential_name = databricks_storage_credential.data.name
  skip_validation = true
}
resource "databricks_catalog" "c" {
  for_each     = var.uc_catalogs
  name         = each.value
  storage_root = "s3://${var.data_bucket}/uc/${each.value}"
  depends_on   = [databricks_external_location.data]
}
resource "databricks_schema" "ops" {
  catalog_name = local.ops_parts[0]
  name         = local.ops_parts[1]
  depends_on   = [databricks_catalog.c]
}
resource "databricks_instance_profile" "glue" {
  instance_profile_arn = var.glue_instance_profile_arn
}
resource "databricks_cluster" "sync" {
  cluster_name            = "${local.p}-sync"
  spark_version           = var.job_spark_version
  node_type_id            = var.cluster_node_type
  num_workers             = 0
  autotermination_minutes = 120
  data_security_mode      = "SINGLE_USER"
  single_user_name        = var.sp_client_id
  spark_conf = {
    "spark.master"                                           = "local[*]"
    "spark.databricks.cluster.profile"                       = "singleNode"
    "spark.databricks.hive.metastore.glueCatalog.enabled"    = "true"
    "spark.hadoop.aws.region"                                = var.aws_region
    "spark.databricks.sync.command.disableSourceTableWrites" = "true"
  }
  custom_tags = { ResourceClass = "SingleNode" }
  aws_attributes {
    instance_profile_arn = databricks_instance_profile.glue.id
    availability         = "ON_DEMAND"
  }
}
resource "databricks_sql_global_config" "this" {
  instance_profile_arn = databricks_instance_profile.glue.id
  data_access_config = {
    "spark.databricks.hive.metastore.glueCatalog.enabled" = "true"
    "spark.hadoop.aws.region"                             = var.aws_region
  }
}
resource "databricks_sql_endpoint" "wh" {
  name                      = "${local.p}-wh"
  cluster_size              = var.warehouse_size
  max_num_clusters          = 1
  auto_stop_mins            = 30
  warehouse_type            = "PRO"
  enable_serverless_compute = false
  depends_on                = [databricks_sql_global_config.this]
}
output "cluster_id" { value = databricks_cluster.sync.id }
output "warehouse_id" { value = databricks_sql_endpoint.wh.id }
output "storage_credential" { value = databricks_storage_credential.data.name }
output "storage_credential_external_id" { value = databricks_storage_credential.data.aws_iam_role[0].external_id }
