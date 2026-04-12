# Isolated S3 bucket for Glue-extracted SQL Server → Snowpipe (Path B only)
terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 5.0"
    }
    random = {
      source  = "hashicorp/random"
      version = ">= 3.5"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

resource "random_id" "suffix" {
  byte_length = 4
}

resource "aws_s3_bucket" "glue_mssql" {
  bucket = "${var.project_name}-mssql-glue-${random_id.suffix.hex}"

  tags = {
    Project     = var.project_name
    Path        = "GLUE"
    Purpose     = "sqlserver-glue-to-snowpipe"
    Environment = var.environment
  }
}

resource "aws_s3_bucket_versioning" "glue_mssql" {
  bucket = aws_s3_bucket.glue_mssql.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "glue_mssql" {
  bucket = aws_s3_bucket.glue_mssql.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_public_access_block" "glue_mssql" {
  bucket                  = aws_s3_bucket.glue_mssql.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

output "glue_s3_bucket_name" {
  value = aws_s3_bucket.glue_mssql.bucket
}

output "glue_s3_bucket_arn" {
  value = aws_s3_bucket.glue_mssql.arn
}
