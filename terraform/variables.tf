variable "databricks_host" {
  description = "The URL of the Databricks workspace (e.g. https://adb-xxxxxxxxxxxxxxxx.xx.azuredatabricks.net)"
  type        = string

  validation {
    condition     = can(regex("^https://", var.databricks_host))
    error_message = "databricks_host must be a full HTTPS URL."
  }
}

variable "databricks_token" {
  description = <<-EOT
    A Databricks personal access token (PAT) or Azure AD token used to
    authenticate the provider.  Pass this value via the TF_VAR_databricks_token
    environment variable — do NOT store it in terraform.tfvars or version control.
  EOT
  type        = string
  sensitive   = true

  validation {
    condition     = length(var.databricks_token) > 10
    error_message = "databricks_token must be a non-empty token string."
  }
}

variable "catalog" {
  description = "The Databricks catalog (or hive_metastore) that contains the target schema."
  type        = string
  default     = "hive_metastore"

  validation {
    condition     = length(trimspace(var.catalog)) > 0
    error_message = "catalog must not be blank."
  }
}

variable "schema" {
  description = "The schema (database) within the catalog where output tables will be created."
  type        = string
  default     = "patchit_labs"

  validation {
    condition     = can(regex("^[a-zA-Z_][a-zA-Z0-9_]*$", var.schema))
    error_message = "schema must be a valid SQL identifier (letters, digits, underscores; must not start with a digit)."
  }
}
