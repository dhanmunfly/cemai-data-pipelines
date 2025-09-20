# Variables for Terraform configuration

variable "project_id" {
  description = "Google Cloud Project ID"
  type        = string
}

variable "region" {
  description = "Google Cloud region"
  type        = string
  default     = "us-central1"
}

variable "zone" {
  description = "Google Cloud zone"
  type        = string
  default     = "us-central1-f"
}

variable "environment" {
  description = "Environment name (development, staging, production)"
  type        = string
  validation {
    condition     = contains(["development", "staging", "production"], var.environment)
    error_message = "Environment must be one of: development, staging, production."
  }
}

variable "kms_key_name" {
  description = "Customer-managed encryption key name for BigQuery (required for production)"
  type        = string
  default     = ""
}

variable "enable_private_networking" {
  description = "Enable private networking with VPC"
  type        = bool
  default     = false
}

# Service account configurations
variable "dataflow_service_account_id" {
  description = "Service account ID for Dataflow"
  type        = string
  default     = ""
}

variable "bigquery_service_account_id" {
  description = "Service account ID for BigQuery"
  type        = string
  default     = ""
}

variable "alloydb_service_account_id" {
  description = "Service account ID for AlloyDB"
  type        = string
  default     = ""
}

variable "monitoring_service_account_id" {
  description = "Service account ID for monitoring"
  type        = string
  default     = ""
}

# BigQuery configuration
variable "bigquery_dataset_name" {
  description = "BigQuery dataset name"
  type        = string
  default     = "cemai_lakehouse"
}

variable "bigquery_dataset_description" {
  description = "BigQuery dataset description"
  type        = string
  default     = "Data warehouse for CemAI operational data"
}

variable "bigquery_dataset_location" {
  description = "BigQuery dataset location"
  type        = string
  default     = "US"
}

# Pub/Sub configuration
variable "pubsub_topics" {
  description = "Pub/Sub topics to create"
  type = map(object({
    name                       = string
    message_retention_duration = optional(string, "604800s")
    enable_message_ordering    = optional(bool, false)
  }))
  default = {
    sensor_data         = { name = "sensor-data" }
    sensor_data_dlq     = { name = "sensor-data-dlq" }
    operational_hub_dlq = { name = "operational-hub-dlq" }
    pipeline_alerts     = { name = "pipeline-alerts" }
  }
}

# Storage configuration
variable "storage_bucket_name" {
  description = "Cloud Storage bucket name for Dataflow temp files"
  type        = string
  default     = ""
}

variable "storage_bucket_location" {
  description = "Cloud Storage bucket location"
  type        = string
  default     = "US"
}

variable "storage_bucket_class" {
  description = "Cloud Storage bucket storage class"
  type        = string
  default     = "STANDARD"
}

# VPC configuration
variable "vpc_name" {
  description = "VPC network name"
  type        = string
  default     = ""
}

variable "subnet_name" {
  description = "Subnet name"
  type        = string
  default     = ""
}

variable "subnet_cidr" {
  description = "Subnet CIDR range"
  type        = string
  default     = "10.0.0.0/24"
}

# Dataflow configuration
variable "dataflow_machine_type" {
  description = "Machine type for Dataflow workers"
  type        = string
  default     = "n1-standard-4"
}

variable "dataflow_disk_size_gb" {
  description = "Disk size for Dataflow workers in GB"
  type        = number
  default     = 50
}

variable "dataflow_max_workers" {
  description = "Maximum number of Dataflow workers"
  type        = number
  default     = 10
}

# Monitoring configuration
variable "monitoring_metrics" {
  description = "Custom monitoring metrics to create"
  type = map(object({
    name        = string
    description = string
    type        = string
  }))
  default = {
    data_quality_score = {
      name        = "data_quality_score"
      description = "Overall data quality score"
      type        = "gauge"
    }
    pipeline_health_rate = {
      name        = "pipeline_health_rate"
      description = "Pipeline health rate"
      type        = "gauge"
    }
  }
}

# Alert configuration
variable "alert_policies" {
  description = "Alert policies to create"
  type = map(object({
    display_name = string
    combiner     = string
    conditions = list(object({
      display_name = string
      condition_threshold = object({
        filter     = string
        duration   = string
        comparison = string
        threshold_value = number
      })
    }))
    notification_channels = list(string)
  }))
  default = {}
}

# Resource labels
variable "resource_labels" {
  description = "Labels to apply to all resources"
  type        = map(string)
  default = {
    service = "cemai-data-pipelines"
  }
}

# Environment-specific configurations
variable "environment_configs" {
  description = "Environment-specific configurations"
  type = map(object({
    enable_private_networking = bool
    enable_cmek              = bool
    kms_key_name            = string
    retention_days          = number
    machine_type            = string
    max_workers             = number
  }))
  default = {
    development = {
      enable_private_networking = false
      enable_cmek              = false
      kms_key_name            = ""
      retention_days          = 30
      machine_type            = "n1-standard-1"
      max_workers             = 3
    }
    staging = {
      enable_private_networking = true
      enable_cmek              = false
      kms_key_name            = ""
      retention_days          = 90
      machine_type            = "n1-standard-2"
      max_workers             = 5
    }
    production = {
      enable_private_networking = true
      enable_cmek              = true
      kms_key_name            = ""
      retention_days          = 2555  # 7 years
      machine_type            = "n1-standard-4"
      max_workers             = 10
    }
  }
}
