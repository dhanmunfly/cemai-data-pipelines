# Terraform configuration for CemAI Data Pipelines
# This file defines the Google Cloud infrastructure for the data pipelines

terraform {
  required_version = ">= 1.0.0"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 4.0"
    }
  }
}

# Provider configuration
provider "google" {
  project = var.project_id
  region  = var.region
  zone    = var.zone
}

# Random ID for unique resource naming
resource "random_id" "suffix" {
  byte_length = 4
}

# Service Account for Dataflow
resource "google_service_account" "dataflow_sa" {
  account_id   = "dataflow-service-account-${random_id.suffix.hex}"
  display_name = "CemAI Dataflow Service Account"
  description  = "Service account for running Dataflow pipelines"
}

# Service Account for BigQuery operations
resource "google_service_account" "bigquery_sa" {
  account_id   = "bigquery-service-account-${random_id.suffix.hex}"
  display_name = "CemAI BigQuery Service Account"
  description  = "Service account for BigQuery operations"
}

# Service Account for AlloyDB operations
resource "google_service_account" "alloydb_sa" {
  account_id   = "alloydb-service-account-${random_id.suffix.hex}"
  display_name = "CemAI AlloyDB Service Account"
  description  = "Service account for AlloyDB operations"
}

# Service Account for monitoring
resource "google_service_account" "monitoring_sa" {
  account_id   = "monitoring-service-account-${random_id.suffix.hex}"
  display_name = "CemAI Monitoring Service Account"
  description  = "Service account for monitoring and alerting"
}

# IAM roles for Dataflow service account
resource "google_project_iam_member" "dataflow_roles" {
  for_each = toset([
    "roles/dataflow.worker",
    "roles/pubsub.subscriber",
    "roles/pubsub.publisher",
    "roles/bigquery.dataEditor",
    "roles/bigquery.jobUser",
    "roles/storage.objectAdmin",
    "roles/monitoring.metricWriter",
    "roles/logging.logWriter",
    "roles/stackdriver.resourceMetadata.writer"
  ])

  project = var.project_id
  role    = each.key
  member  = "serviceAccount:${google_service_account.dataflow_sa.email}"
}

# IAM roles for BigQuery service account
resource "google_project_iam_member" "bigquery_roles" {
  for_each = toset([
    "roles/bigquery.dataEditor",
    "roles/bigquery.jobUser",
    "roles/storage.objectViewer"
  ])

  project = var.project_id
  role    = each.key
  member  = "serviceAccount:${google_service_account.bigquery_sa.email}"
}

# IAM roles for AlloyDB service account
resource "google_project_iam_member" "alloydb_roles" {
  for_each = toset([
    "roles/alloydb.client",
    "roles/cloudsql.client"
  ])

  project = var.project_id
  role    = each.key
  member  = "serviceAccount:${google_service_account.alloydb_sa.email}"
}

# IAM roles for monitoring service account
resource "google_project_iam_member" "monitoring_roles" {
  for_each = toset([
    "roles/monitoring.admin",
    "roles/logging.admin",
    "roles/stackdriver.resourceMetadata.writer"
  ])

  project = var.project_id
  role    = each.key
  member  = "serviceAccount:${google_service_account.monitoring_sa.email}"
}

# Pub/Sub topics
resource "google_pubsub_topic" "sensor_data" {
  name    = "sensor-data-${var.environment}"
  project = var.project_id

  labels = {
    environment = var.environment
    service     = "cemai-data-pipelines"
  }
}

resource "google_pubsub_topic" "sensor_data_dlq" {
  name    = "sensor-data-dlq-${var.environment}"
  project = var.project_id

  labels = {
    environment = var.environment
    service     = "cemai-data-pipelines"
  }
}

resource "google_pubsub_topic" "operational_hub_dlq" {
  name    = "operational-hub-dlq-${var.environment}"
  project = var.project_id

  labels = {
    environment = var.environment
    service     = "cemai-data-pipelines"
  }
}

resource "google_pubsub_topic" "pipeline_alerts" {
  name    = "pipeline-alerts-${var.environment}"
  project = var.project_id

  labels = {
    environment = var.environment
    service     = "cemai-data-pipelines"
  }
}

# Pub/Sub subscriptions
resource "google_pubsub_subscription" "sensor_data_sub" {
  name    = "sensor-data-sub-${var.environment}"
  project = var.project_id
  topic   = google_pubsub_topic.sensor_data.name

  labels = {
    environment = var.environment
    service     = "cemai-data-pipelines"
  }

  # Dead letter queue configuration
  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.sensor_data_dlq.id
    max_delivery_attempts = 5
  }

  # Message retention
  message_retention_duration = "604800s"  # 7 days

  # Enable exactly-once delivery
  enable_exactly_once_delivery = true
}

# BigQuery dataset
resource "google_bigquery_dataset" "lakehouse" {
  dataset_id    = "cemai_lakehouse"
  project       = var.project_id
  friendly_name = "CemAI Data Lakehouse"
  description   = "Data warehouse for CemAI operational data"

  labels = {
    environment = var.environment
    service     = "cemai-data-pipelines"
  }

  # Data location
  location = var.region

  # Default table expiration
  default_table_expiration_ms = var.environment == "development" ? 2592000000 : 0  # 30 days for dev, never for prod

  # Enable customer-managed encryption key (CMEK) for production
  dynamic "default_encryption_configuration" {
    for_each = var.environment == "production" ? [1] : []
    content {
      kms_key_name = var.kms_key_name
    }
  }
}

# BigQuery tables
resource "google_bigquery_table" "sensor_data" {
  dataset_id = google_bigquery_dataset.lakehouse.dataset_id
  table_id   = "sensor_data"
  project    = var.project_id

  labels = {
    environment = var.environment
    service     = "cemai-data-pipelines"
  }

  schema = file("${path.module}/../schemas/sensor_data.json")

  # Time partitioning
  time_partitioning {
    type  = "DAY"
    field = "timestamp"
  }

  # Clustering
  clustering = ["sensor_type", "location"]

  # Table expiration (for development)
  expiration_time = var.environment == "development" ? timeadd(timestamp(), "2592000s") : null  # 30 days

  # Enable table clustering optimization
  require_partition_filter = true
}

resource "google_bigquery_table" "kpi_aggregations" {
  dataset_id = google_bigquery_dataset.lakehouse.dataset_id
  table_id   = "kpi_aggregations"
  project    = var.project_id

  labels = {
    environment = var.environment
    service     = "cemai-data-pipelines"
  }

  schema = file("${path.module}/../schemas/kpi_aggregations.json")

  # Time partitioning
  time_partitioning {
    type  = "HOUR"
    field = "calculation_time"
  }

  # Clustering
  clustering = ["kpi_name", "location"]
}

# Cloud Storage bucket for Dataflow temp files
resource "google_storage_bucket" "dataflow_temp" {
  name                        = "${var.project_id}-dataflow-temp-${random_id.suffix.hex}"
  location                    = var.region
  uniform_bucket_level_access = true
  force_destroy              = var.environment == "development"

  labels = {
    environment = var.environment
    service     = "cemai-data-pipelines"
  }

  # Lifecycle rule for temp files
  lifecycle_rule {
    condition {
      age = 7
    }
    action {
      type = "Delete"
    }
  }

  # Enable versioning for production
  dynamic "versioning" {
    for_each = var.environment == "production" ? [1] : []
    content {
      enabled = true
    }
  }
}

# VPC Network for private connectivity
resource "google_compute_network" "vpc" {
  count                   = var.enable_private_networking ? 1 : 0
  name                    = "cemai-vpc-${var.environment}"
  project                 = var.project_id
  auto_create_subnetworks = false

  labels = {
    environment = var.environment
    service     = "cemai-data-pipelines"
  }
}

resource "google_compute_subnetwork" "subnet" {
  count         = var.enable_private_networking ? 1 : 0
  name          = "cemai-subnet-${var.environment}"
  project       = var.project_id
  network       = google_compute_network.vpc[0].id
  ip_cidr_range = "10.0.0.0/24"
  region        = var.region

  labels = {
    environment = var.environment
    service     = "cemai-data-pipelines"
  }

  private_ip_google_access = true
}

# Firewall rules
resource "google_compute_firewall" "allow_internal" {
  count   = var.enable_private_networking ? 1 : 0
  name    = "cemai-allow-internal-${var.environment}"
  network = google_compute_network.vpc[0].name
  project = var.project_id

  allow {
    protocol = "tcp"
    ports    = ["0-65535"]
  }

  allow {
    protocol = "udp"
    ports    = ["0-65535"]
  }

  allow {
    protocol = "icmp"
  }

  source_ranges = ["10.0.0.0/24"]

  labels = {
    environment = var.environment
    service     = "cemai-data-pipelines"
  }
}

# Outputs
output "dataflow_service_account_email" {
  description = "Email address of the Dataflow service account"
  value       = google_service_account.dataflow_sa.email
}

output "bigquery_service_account_email" {
  description = "Email address of the BigQuery service account"
  value       = google_service_account.bigquery_sa.email
}

output "alloydb_service_account_email" {
  description = "Email address of the AlloyDB service account"
  value       = google_service_account.alloydb_sa.email
}

output "monitoring_service_account_email" {
  description = "Email address of the monitoring service account"
  value       = google_service_account.monitoring_sa.email
}

output "sensor_data_topic" {
  description = "Name of the sensor data Pub/Sub topic"
  value       = google_pubsub_topic.sensor_data.name
}

output "sensor_data_dlq_topic" {
  description = "Name of the sensor data dead letter queue topic"
  value       = google_pubsub_topic.sensor_data_dlq.name
}

output "bigquery_dataset" {
  description = "ID of the BigQuery dataset"
  value       = google_bigquery_dataset.lakehouse.dataset_id
}

output "dataflow_temp_bucket" {
  description = "Name of the Dataflow temporary storage bucket"
  value       = google_storage_bucket.dataflow_temp.name
}
