terraform {
  required_version = ">= 1.5.0"

  required_providers {
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.38.0"
    }
  }
}

provider "databricks" {
  host  = var.databricks_host
  token = var.databricks_token
}

# ---------------------------------------------------------------------------
# Local values
# ---------------------------------------------------------------------------

locals {
  notebook_base_path = "/Shared/patchit_labs"

  cluster_spec = {
    spark_version = "13.3.x-scala2.12"
    node_type_id  = "Standard_DS3_v2"
    num_workers   = 2

    spark_conf = {
      "spark.databricks.io.cache.enabled"               = "true"
      "spark.sql.adaptive.enabled"                      = "true"
      "spark.sql.adaptive.coalescePartitions.enabled"   = "true"
      "spark.databricks.delta.optimizeWrite.enabled"    = "true"
      "spark.databricks.delta.autoCompact.enabled"      = "true"
    }

    spark_env_vars = {
      PYSPARK_PYTHON = "/databricks/python3/bin/python3"
    }

    azure_attributes = {
      availability       = "ON_DEMAND_AZURE"
      first_on_demand    = 1
      spot_bid_max_price = -1
    }
  }
}

# ---------------------------------------------------------------------------
# Schema (hive_metastore does not support Unity Catalog schema resources,
# so we create it via a notebook task at job init time if needed)
# ---------------------------------------------------------------------------

resource "databricks_notebook" "create_schema" {
  path     = "${local.notebook_base_path}/init/create_schema"
  language = "PYTHON"
  content_base64 = base64encode(<<-PYTHON
    # Auto-generated schema initialisation notebook
    # Creates the patchit_labs schema in hive_metastore if it does not exist.
    spark.sql("CREATE SCHEMA IF NOT EXISTS ${var.catalog}.${var.schema}")
    print("Schema ${var.catalog}.${var.schema} is ready.")
    PYTHON
  )
}

# ---------------------------------------------------------------------------
# Notebooks — source Python scripts uploaded as Databricks notebooks
# ---------------------------------------------------------------------------

resource "databricks_notebook" "churn_risk_scorer" {
  path     = "${local.notebook_base_path}/churn_risk_scorer"
  language = "PYTHON"
  source   = "${path.module}/../src/churn_risk_scorer.py"
}

resource "databricks_notebook" "product_affinity_matrix" {
  path     = "${local.notebook_base_path}/product_affinity_matrix"
  language = "PYTHON"
  source   = "${path.module}/../src/product_affinity_matrix.py"
}

# ---------------------------------------------------------------------------
# Job: patchit-churn-risk-scorer
# ---------------------------------------------------------------------------

resource "databricks_job" "churn_risk_scorer" {
  name                = "patchit-churn-risk-scorer"
  timeout_seconds     = 3600
  max_concurrent_runs = 1

  email_notifications {
    no_alert_for_skipped_runs = true
  }

  task {
    task_key = "score_churn_risk"

    notebook_task {
      notebook_path = databricks_notebook.churn_risk_scorer.path
      base_parameters = {
        catalog       = var.catalog
        schema        = var.schema
        output_table  = "churn_predictions"
        lookback_days = "90"
        min_orders    = "1"
      }
    }

    new_cluster {
      spark_version = local.cluster_spec.spark_version
      node_type_id  = local.cluster_spec.node_type_id
      num_workers   = local.cluster_spec.num_workers
      spark_conf    = local.cluster_spec.spark_conf

      spark_env_vars = local.cluster_spec.spark_env_vars

      azure_attributes {
        availability       = local.cluster_spec.azure_attributes.availability
        first_on_demand    = local.cluster_spec.azure_attributes.first_on_demand
        spot_bid_max_price = local.cluster_spec.azure_attributes.spot_bid_max_price
      }

      cluster_log_conf {
        dbfs {
          destination = "dbfs:/cluster-logs/patchit-churn-risk-scorer"
        }
      }

      custom_tags = {
        Project     = "patchit-labs"
        Job         = "churn-risk-scorer"
        ManagedBy   = "terraform"
        Environment = "production"
      }
    }

    library {
      pypi {
        package = "scikit-learn>=1.3.0"
      }
    }
  }

  schedule {
    quartz_cron_expression = "0 0 2 * * ?"
    timezone_id            = "UTC"
    pause_status           = "UNPAUSED"
  }

  tags = {
    Project   = "patchit-labs"
    Component = "churn-scoring"
  }
}

# ---------------------------------------------------------------------------
# Job: patchit-product-affinity-matrix
# ---------------------------------------------------------------------------

resource "databricks_job" "product_affinity_matrix" {
  name                = "patchit-product-affinity-matrix"
  timeout_seconds     = 3600
  max_concurrent_runs = 1

  email_notifications {
    no_alert_for_skipped_runs = true
  }

  task {
    task_key = "compute_affinity"

    notebook_task {
      notebook_path = databricks_notebook.product_affinity_matrix.path
      base_parameters = {
        catalog          = var.catalog
        schema           = var.schema
        output_table     = "product_recommendations"
        min_support      = "2"
        als_rank         = "20"
        als_reg_param    = "0.1"
        als_alpha        = "1.0"
        top_n_products   = "5"
        top_n_users      = "10"
      }
    }

    new_cluster {
      spark_version = local.cluster_spec.spark_version
      node_type_id  = local.cluster_spec.node_type_id
      num_workers   = local.cluster_spec.num_workers
      spark_conf    = local.cluster_spec.spark_conf

      spark_env_vars = local.cluster_spec.spark_env_vars

      azure_attributes {
        availability       = local.cluster_spec.azure_attributes.availability
        first_on_demand    = local.cluster_spec.azure_attributes.first_on_demand
        spot_bid_max_price = local.cluster_spec.azure_attributes.spot_bid_max_price
      }

      cluster_log_conf {
        dbfs {
          destination = "dbfs:/cluster-logs/patchit-product-affinity-matrix"
        }
      }

      custom_tags = {
        Project     = "patchit-labs"
        Job         = "product-affinity-matrix"
        ManagedBy   = "terraform"
        Environment = "production"
      }
    }
  }

  schedule {
    quartz_cron_expression = "0 0 3 * * ?"
    timezone_id            = "UTC"
    pause_status           = "UNPAUSED"
  }

  tags = {
    Project   = "patchit-labs"
    Component = "product-affinity"
  }
}

# ---------------------------------------------------------------------------
# Outputs
# ---------------------------------------------------------------------------

output "churn_scorer_job_id" {
  description = "Databricks Job ID for the churn risk scorer"
  value       = databricks_job.churn_risk_scorer.id
}

output "affinity_matrix_job_id" {
  description = "Databricks Job ID for the product affinity matrix"
  value       = databricks_job.product_affinity_matrix.id
}

output "churn_scorer_notebook_path" {
  description = "Workspace path for the churn scorer notebook"
  value       = databricks_notebook.churn_risk_scorer.path
}

output "affinity_matrix_notebook_path" {
  description = "Workspace path for the product affinity notebook"
  value       = databricks_notebook.product_affinity_matrix.path
}
