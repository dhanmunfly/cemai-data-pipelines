# Outputs for Terraform configuration

output "project_id" {
  description = "Google Cloud Project ID"
  value       = var.project_id
}

output "region" {
  description = "Google Cloud region"
  value       = var.region
}

output "environment" {
  description = "Deployment environment"
  value       = var.environment
}

# Service Accounts
output "dataflow_service_account" {
  description = "Dataflow service account details"
  value = {
    email = google_service_account.dataflow_sa.email
    name  = google_service_account.dataflow_sa.name
    id    = google_service_account.dataflow_sa.account_id
  }
}

output "bigquery_service_account" {
  description = "BigQuery service account details"
  value = {
    email = google_service_account.bigquery_sa.email
    name  = google_service_account.bigquery_sa.name
    id    = google_service_account.bigquery_sa.account_id
  }
}

output "alloydb_service_account" {
  description = "AlloyDB service account details"
  value = {
    email = google_service_account.alloydb_sa.email
    name  = google_service_account.alloydb_sa.name
    id    = google_service_account.alloydb_sa.account_id
  }
}

output "monitoring_service_account" {
  description = "Monitoring service account details"
  value = {
    email = google_service_account.monitoring_sa.email
    name  = google_service_account.monitoring_sa.name
    id    = google_service_account.monitoring_sa.account_id
  }
}

# Pub/Sub Topics
output "pubsub_topics" {
  description = "Pub/Sub topics created"
  value = {
    sensor_data         = google_pubsub_topic.sensor_data.name
    sensor_data_dlq     = google_pubsub_topic.sensor_data_dlq.name
    operational_hub_dlq = google_pubsub_topic.operational_hub_dlq.name
    pipeline_alerts     = google_pubsub_topic.pipeline_alerts.name
  }
}

output "pubsub_subscriptions" {
  description = "Pub/Sub subscriptions created"
  value = {
    sensor_data_sub = google_pubsub_subscription.sensor_data_sub.name
  }
}

# BigQuery Resources
output "bigquery_dataset" {
  description = "BigQuery dataset details"
  value = {
    id          = google_bigquery_dataset.lakehouse.dataset_id
    name        = google_bigquery_dataset.lakehouse.friendly_name
    description = google_bigquery_dataset.lakehouse.description
    location    = google_bigquery_dataset.lakehouse.location
    project     = google_bigquery_dataset.lakehouse.project
  }
}

output "bigquery_tables" {
  description = "BigQuery tables created"
  value = {
    sensor_data       = google_bigquery_table.sensor_data.table_id
    kpi_aggregations  = google_bigquery_table.kpi_aggregations.table_id
  }
}

# Storage Resources
output "storage_bucket" {
  description = "Cloud Storage bucket details"
  value = {
    name     = google_storage_bucket.dataflow_temp.name
    location = google_storage_bucket.dataflow_temp.location
    url      = google_storage_bucket.dataflow_temp.url
  }
}

# Network Resources
output "vpc_network" {
  description = "VPC network details"
  value = var.enable_private_networking ? {
    name     = google_compute_network.vpc[0].name
    id       = google_compute_network.vpc[0].id
    self_link = google_compute_network.vpc[0].self_link
  } : null
}

output "subnet" {
  description = "Subnet details"
  value = var.enable_private_networking ? {
    name     = google_compute_subnetwork.subnet[0].name
    id       = google_compute_subnetwork.subnet[0].id
    network  = google_compute_subnetwork.subnet[0].network
    region   = google_compute_subnetwork.subnet[0].region
    cidr     = google_compute_subnetwork.subnet[0].ip_cidr_range
  } : null
}

# IAM Bindings
output "iam_bindings" {
  description = "IAM role bindings created"
  value = {
    dataflow  = google_project_iam_member.dataflow_roles
    bigquery  = google_project_iam_member.bigquery_roles
    alloydb   = google_project_iam_member.alloydb_roles
    monitoring = google_project_iam_member.monitoring_roles
  }
}

# Pipeline Configuration
output "pipeline_config" {
  description = "Pipeline configuration for deployment"
  value = {
    dataflow_service_account = google_service_account.dataflow_sa.email
    input_topic              = google_pubsub_topic.sensor_data.name
    output_table             = "${var.project_id}:${google_bigquery_dataset.lakehouse.dataset_id}.${google_bigquery_table.sensor_data.table_id}"
    dead_letter_topic        = google_pubsub_topic.sensor_data_dlq.name
    monitoring_project       = var.project_id
    region                   = var.region
    zone                     = var.zone
  }
}

# Monitoring Configuration
output "monitoring_config" {
  description = "Monitoring configuration"
  value = {
    project_id = var.project_id
    dataset    = "monitoring"
    table      = "data_quality_metrics"
    alert_topic = google_pubsub_topic.pipeline_alerts.name
  }
}

# Resource Summary
output "resource_summary" {
  description = "Summary of all resources created"
  value = {
    service_accounts = 4
    pubsub_topics    = 4
    pubsub_subscriptions = 1
    bigquery_datasets = 1
    bigquery_tables  = 2
    storage_buckets  = 1
    vpc_networks     = var.enable_private_networking ? 1 : 0
    subnets          = var.enable_private_networking ? 1 : 0
    firewall_rules   = var.enable_private_networking ? 1 : 0
  }
}

# Connection Strings
output "connection_strings" {
  description = "Connection strings for external services"
  value = {
    bigquery = "bigquery://${var.project_id}/${google_bigquery_dataset.lakehouse.dataset_id}"
    pubsub   = "projects/${var.project_id}/topics/${google_pubsub_topic.sensor_data.name}"
  }
}

# Security Configuration
output "security_config" {
  description = "Security configuration details"
  value = {
    private_networking_enabled = var.enable_private_networking
    cmek_enabled              = var.environment == "production"
    iam_auth_enabled         = true
    encryption_at_rest       = true
    data_classification      = {
      sensor_data = "confidential"
      kpi_data    = "internal"
      monitoring_data = "public"
    }
  }
}

# Cost Estimation
output "cost_estimation" {
  description = "Estimated monthly costs (rough estimates)"
  value = {
    dataflow    = "Variable based on usage, ~$0.10-$0.50 per GB processed"
    bigquery    = "Variable based on storage and queries, ~$20-$50 per TB"
    pubsub      = "~$0.40 per million messages"
    storage     = "~$0.02 per GB per month"
    monitoring  = "~$0.06 per GB of logs"
    networking  = var.enable_private_networking ? "~$30 per month" : "$0"
    total_estimate = "Contact Google Cloud sales for accurate pricing"
  }
}

# Deployment Instructions
output "deployment_instructions" {
  description = "Instructions for deploying the pipelines"
  value = {
    step_1 = "Ensure all required APIs are enabled: Dataflow, BigQuery, Pub/Sub, Cloud Storage, Monitoring"
    step_2 = "Grant necessary permissions to the service accounts"
    step_3 = "Deploy the infrastructure using: terraform apply"
    step_4 = "Configure environment variables for pipeline deployment"
    step_5 = "Deploy Dataflow pipelines using the provided configuration"
    step_6 = "Set up monitoring dashboards and alerting rules"
  }
}
