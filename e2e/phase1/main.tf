terraform {
  required_providers {
    aws        = { source = "hashicorp/aws" }
    databricks = { source = "databricks/databricks" }
    random     = { source = "hashicorp/random" }
    time       = { source = "hashicorp/time" }
  }
}
# All values come from e2e/inputs.json via e2e/configure.py (-> e2e.auto.tfvars.json).
variable "aws_region" { type = string }
variable "aws_profile" { type = string }
variable "metastore_id" { type = string }
variable "databricks_account_id" { type = string }
variable "databricks_account_profile" { type = string }
variable "admin_user" { type = string }
variable "name_prefix" { type = string }
variable "tags" { type = map(string) }
variable "uc_master_role_arn" {
  type = string
  # Databricks-published Unity Catalog master role for AWS commercial (same for every customer):
  # https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/storage-credentials
  default = "arn:aws:iam::414351767826:role/unity-catalog-prod-UCMasterRole-14S5ZJVKOTYTL"
}
locals {
  p    = "${var.name_prefix}-e2e"
  tags = var.tags
}
provider "aws" {
  region  = var.aws_region
  profile = var.aws_profile
  default_tags { tags = local.tags }
}
provider "databricks" {
  alias      = "acct"
  host       = "https://accounts.cloud.databricks.com"
  account_id = var.databricks_account_id
  profile    = var.databricks_account_profile
}
data "aws_caller_identity" "me" {}
resource "random_string" "s" {
  length  = 6
  special = false
  upper   = false
}

# ---------------- cross-account role (Databricks-managed VPC)
data "databricks_aws_assume_role_policy" "x" {
  provider    = databricks.acct
  external_id = var.databricks_account_id
}
data "databricks_aws_crossaccount_policy" "x" { provider = databricks.acct }
resource "aws_iam_role" "xacct" {
  name               = "${local.p}-xacct"
  assume_role_policy = data.databricks_aws_assume_role_policy.x.json
}
resource "aws_iam_role_policy" "xacct" {
  role   = aws_iam_role.xacct.id
  policy = data.databricks_aws_crossaccount_policy.x.json
}
# allow the cross-account role to pass the Glue instance profile role
resource "aws_iam_role_policy" "passrole" {
  role   = aws_iam_role.xacct.id
  policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Action = "iam:PassRole", Resource = aws_iam_role.glue_ip.arn }] })
}

# ---------------- root bucket
resource "aws_s3_bucket" "root" {
  bucket        = "${local.p}-root-${random_string.s.result}"
  force_destroy = true
}
resource "aws_s3_bucket_public_access_block" "root" {
  bucket                  = aws_s3_bucket.root.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
data "databricks_aws_bucket_policy" "root" {
  provider = databricks.acct
  bucket   = aws_s3_bucket.root.bucket
}
resource "aws_s3_bucket_policy" "root" {
  bucket     = aws_s3_bucket.root.id
  policy     = data.databricks_aws_bucket_policy.root.json
  depends_on = [aws_s3_bucket_public_access_block.root]
}

# ---------------- data bucket (Glue tables live here) + UC storage role + Glue instance profile
resource "aws_s3_bucket" "data" {
  bucket        = "${local.p}-data-${random_string.s.result}"
  force_destroy = true
}
locals { uc_role_name = "${local.p}-uc-storage" }
resource "aws_iam_role" "uc_storage" {
  name = local.uc_role_name
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Action = "sts:AssumeRole",
      Principal = { AWS = concat([var.uc_master_role_arn],
      var.self_assume ? ["arn:aws:iam::${data.aws_caller_identity.me.account_id}:role/${local.uc_role_name}"] : []) },
  Condition = { StringEquals = { "sts:ExternalId" = var.uc_external_id } } }] })
}
variable "self_assume" { default = false }
variable "uc_external_id" { default = "0000" }
resource "aws_iam_role_policy" "uc_storage" {
  role = aws_iam_role.uc_storage.id
  policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket", "s3:GetBucketLocation"],
    Resource = [aws_s3_bucket.data.arn, "${aws_s3_bucket.data.arn}/*"] },
  { Effect = "Allow", Action = "sts:AssumeRole", Resource = "arn:aws:iam::${data.aws_caller_identity.me.account_id}:role/${local.uc_role_name}" }] })
}
resource "aws_iam_role" "glue_ip" {
  name = "${local.p}-glue-ip"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [
  { Effect = "Allow", Action = "sts:AssumeRole", Principal = { Service = "ec2.amazonaws.com" } }] })
}
resource "aws_iam_role_policy" "glue_ip" {
  role = aws_iam_role.glue_ip.id
  policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Action = ["glue:*"], Resource = "*" },
    { Effect = "Allow", Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket", "s3:GetBucketLocation"],
  Resource = [aws_s3_bucket.data.arn, "${aws_s3_bucket.data.arn}/*"] }] })
}
resource "aws_iam_instance_profile" "glue_ip" {
  name = "${local.p}-glue-ip"
  role = aws_iam_role.glue_ip.name
}

# ---------------- workspace
resource "time_sleep" "iam" {
  depends_on      = [aws_iam_role_policy.xacct]
  create_duration = "20s"
}
resource "databricks_mws_credentials" "c" {
  provider         = databricks.acct
  credentials_name = "${local.p}-cred"
  role_arn         = aws_iam_role.xacct.arn
  depends_on       = [time_sleep.iam]
}
resource "databricks_mws_storage_configurations" "s" {
  provider                   = databricks.acct
  account_id                 = var.databricks_account_id
  storage_configuration_name = "${local.p}-root"
  bucket_name                = aws_s3_bucket.root.bucket
}
resource "databricks_mws_workspaces" "w" {
  provider                 = databricks.acct
  account_id               = var.databricks_account_id
  workspace_name           = local.p
  aws_region               = var.aws_region
  credentials_id           = databricks_mws_credentials.c.credentials_id
  storage_configuration_id = databricks_mws_storage_configurations.s.storage_configuration_id
  custom_tags              = local.tags
}
resource "databricks_metastore_assignment" "m" {
  provider     = databricks.acct
  workspace_id = databricks_mws_workspaces.w.workspace_id
  metastore_id = var.metastore_id
}

# ---------------- service principal used by Terraform phase 2, the Lambdas and the jobs
resource "databricks_service_principal" "sp" {
  provider     = databricks.acct
  display_name = "${local.p}-sp"
}
resource "databricks_service_principal_secret" "sp" {
  provider             = databricks.acct
  service_principal_id = databricks_service_principal.sp.id
}
resource "databricks_mws_permission_assignment" "sp" {
  provider     = databricks.acct
  workspace_id = databricks_mws_workspaces.w.workspace_id
  principal_id = databricks_service_principal.sp.id
  permissions  = ["ADMIN"]
  depends_on   = [databricks_metastore_assignment.m]
}
data "databricks_user" "me" {
  provider  = databricks.acct
  user_name = var.admin_user
}
resource "databricks_mws_permission_assignment" "me" {
  provider     = databricks.acct
  workspace_id = databricks_mws_workspaces.w.workspace_id
  principal_id = data.databricks_user.me.id
  permissions  = ["ADMIN"]
  depends_on   = [databricks_metastore_assignment.m]
}

output "workspace_url" { value = databricks_mws_workspaces.w.workspace_url }
output "workspace_id" { value = databricks_mws_workspaces.w.workspace_id }
output "sp_client_id" { value = databricks_service_principal.sp.application_id }
output "sp_secret" {
  value     = databricks_service_principal_secret.sp.secret
  sensitive = true
}
output "data_bucket" { value = aws_s3_bucket.data.bucket }
output "uc_storage_role_arn" { value = aws_iam_role.uc_storage.arn }
output "glue_instance_profile_arn" { value = aws_iam_instance_profile.glue_ip.arn }
output "glue_ip_role_arn" { value = aws_iam_role.glue_ip.arn }

# Lake Formation in strict mode: the Glue-backed cluster/warehouse role may create databases (and, as creator,
# gets ALL on them). Only takes effect if the deploying principal is a data lake admin.
variable "lakeformation_strict" { default = true }
resource "aws_lakeformation_permissions" "glue_ip_create_db" {
  count            = var.lakeformation_strict ? 1 : 0
  principal        = aws_iam_role.glue_ip.arn
  permissions      = ["CREATE_DATABASE"]
  catalog_resource = true
}
# Databricks' Glue metastore client checks the `default` database on startup.
resource "aws_lakeformation_permissions" "glue_ip_default_db" {
  count       = var.lakeformation_strict ? 1 : 0
  principal   = aws_iam_role.glue_ip.arn
  permissions = ["DESCRIBE"]
  database { name = "default" }
}
