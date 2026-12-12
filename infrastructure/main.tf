terraform {
  required_version = ">= 1.5.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

variable "aws_region" {
  type    = string
  default = "us-east-1"
}

variable "project_name" {
  type    = string
  default = "ecommerce-de-platform"
}

variable "environment" {
  type    = string
  default = "dev"
}

variable "alert_email" {
  type    = string
  default = "alerts@example.com"
}

variable "monthly_budget_limit_usd" {
  type    = string
  default = "10"
}

resource "aws_s3_bucket" "data_lake" {
  bucket        = "${var.project_name}-${var.environment}-lake"
  force_destroy = false
}

resource "aws_s3_bucket_versioning" "data_lake" {
  bucket = aws_s3_bucket.data_lake.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "data_lake" {
  bucket = aws_s3_bucket.data_lake.id

  rule {
    id     = "bronze-tiering-and-expiry"
    status = "Enabled"

    filter {
      prefix = "bronze/"
    }

    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }

    expiration {
      days = 180
    }
  }
}

resource "aws_kinesis_stream" "orders_stream" {
  name             = "${var.project_name}-orders-${var.environment}"
  shard_count      = 1
  retention_period = 24
}

resource "aws_glue_catalog_database" "ecommerce" {
  name = "${replace(var.project_name, "-", "_")}_${var.environment}"
}

resource "aws_iam_role" "glue_service_role" {
  name = "${var.project_name}-glue-role-${var.environment}"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action = "sts:AssumeRole"
      Effect = "Allow"
      Principal = {
        Service = "glue.amazonaws.com"
      }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "glue_managed" {
  role       = aws_iam_role.glue_service_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

resource "aws_iam_role_policy" "glue_s3_access" {
  name = "${var.project_name}-glue-s3-${var.environment}"
  role = aws_iam_role.glue_service_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"]
      Resource = [
        aws_s3_bucket.data_lake.arn,
        "${aws_s3_bucket.data_lake.arn}/*"
      ]
    }]
  })
}

resource "aws_glue_job" "medallion_transform" {
  name              = "${var.project_name}-medallion-${var.environment}"
  role_arn          = aws_iam_role.glue_service_role.arn
  glue_version      = "4.0"
  worker_type       = "G.1X"
  number_of_workers = 2

  command {
    script_location = "s3://${aws_s3_bucket.data_lake.bucket}/scripts/transform_silver.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language" = "python"
    "--S3_BUCKET"    = aws_s3_bucket.data_lake.bucket
  }
}

resource "aws_budgets_budget" "monthly_cost_guard" {
  name              = "${var.project_name}-monthly-budget"
  budget_type       = "COST"
  limit_amount      = var.monthly_budget_limit_usd
  limit_unit        = "USD"
  time_unit         = "MONTHLY"

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 80
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.alert_email]
  }
}

output "s3_bucket_name" {
  value = aws_s3_bucket.data_lake.bucket
}

output "kinesis_stream_name" {
  value = aws_kinesis_stream.orders_stream.name
}

output "glue_database_name" {
  value = aws_glue_catalog_database.ecommerce.name
}
