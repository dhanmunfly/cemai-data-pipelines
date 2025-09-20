#!/bin/bash
# Deployment script for CemAI Data Pipelines
# This script handles the deployment of the data pipelines to Google Cloud

set -euo pipefail

# Configuration
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
ENVIRONMENT="${1:-development}"
PROJECT_ID="${2:-}"
REGION="${3:-us-central1}"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Logging functions
log_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

log_warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Check prerequisites
check_prerequisites() {
    log_info "Checking prerequisites..."

    # Check if gcloud is installed
    if ! command -v gcloud &> /dev/null; then
        log_error "gcloud CLI is not installed. Please install it first."
        exit 1
    fi

    # Check if terraform is installed
    if ! command -v terraform &> /dev/null; then
        log_error "Terraform is not installed. Please install it first."
        exit 1
    fi

    # Check if python3 is installed
    if ! command -v python3 &> /dev/null; then
        log_error "Python 3 is not installed. Please install it first."
        exit 1
    fi

    log_info "Prerequisites check passed."
}

# Setup Google Cloud project
setup_gcp_project() {
    log_info "Setting up Google Cloud project..."

    if [ -z "$PROJECT_ID" ]; then
        log_error "Project ID is required. Usage: $0 <environment> <project_id> [region]"
        exit 1
    fi

    # Set gcloud project
    gcloud config set project "$PROJECT_ID"

    # Authenticate if not already authenticated
    if ! gcloud auth list --filter=status:ACTIVE --format="value(account)" | head -n1 > /dev/null; then
        log_warn "Not authenticated with Google Cloud. Please run: gcloud auth login"
        exit 1
    fi

    # Enable required APIs
    log_info "Enabling required Google Cloud APIs..."
    gcloud services enable \
        dataflow.googleapis.com \
        bigquery.googleapis.com \
        pubsub.googleapis.com \
        storage.googleapis.com \
        monitoring.googleapis.com \
        logging.googleapis.com \
        cloudresourcemanager.googleapis.com

    log_info "Google Cloud project setup completed."
}

# Deploy infrastructure with Terraform
deploy_infrastructure() {
    log_info "Deploying infrastructure with Terraform..."

    cd "${PROJECT_ROOT}/infrastructure/terraform"

    # Initialize Terraform
    terraform init

    # Create terraform.tfvars file
    cat > terraform.tfvars << EOF
project_id = "$PROJECT_ID"
region = "$REGION"
environment = "$ENVIRONMENT"
enable_private_networking = $([ "$ENVIRONMENT" = "production" ] && echo "true" || echo "false")
EOF

    # Plan deployment
    log_info "Planning Terraform deployment..."
    terraform plan -var-file=terraform.tfvars

    # Ask for confirmation
    read -p "Do you want to proceed with the deployment? (y/N): " confirm
    if [[ $confirm != [yY] ]]; then
        log_info "Deployment cancelled."
        exit 0
    fi

    # Apply deployment
    log_info "Applying Terraform configuration..."
    terraform apply -var-file=terraform.tfvars

    # Extract outputs
    terraform output -json > "${PROJECT_ROOT}/infrastructure/deployment/terraform_outputs.json"

    log_info "Infrastructure deployment completed."
}

# Build and deploy pipelines
deploy_pipelines() {
    log_info "Building and deploying pipelines..."

    # Create virtual environment
    cd "$PROJECT_ROOT"
    python3 -m venv venv
    source venv/bin/activate

    # Install dependencies
    pip install -r requirements.txt

    # Build pipeline packages
    log_info "Building pipeline packages..."
    for pipeline in ingestion operational_hub data_quality; do
        if [ -d "pipelines/$pipeline" ]; then
            log_info "Building $pipeline pipeline..."
            cd "pipelines/$pipeline"
            python setup.py sdist
            cd "$PROJECT_ROOT"
        fi
    done

    log_info "Pipeline building completed."
}

# Deploy Dataflow templates
deploy_dataflow_templates() {
    log_info "Deploying Dataflow templates..."

    # Set environment variables
    export GOOGLE_CLOUD_PROJECT="$PROJECT_ID"
    export GOOGLE_APPLICATION_CREDENTIALS="${GOOGLE_APPLICATION_CREDENTIALS:-}"

    # Deploy ingestion pipeline template
    log_info "Deploying ingestion pipeline template..."
    python pipelines/ingestion/main.py \
        --runner=DataflowRunner \
        --project="$PROJECT_ID" \
        --region="$REGION" \
        --template_location="gs://${PROJECT_ID}-dataflow-templates/ingestion" \
        --staging_location="gs://${PROJECT_ID}-dataflow-temp/staging" \
        --temp_location="gs://${PROJECT_ID}-dataflow-temp/temp"

    # Deploy operational hub pipeline template
    log_info "Deploying operational hub pipeline template..."
    python pipelines/operational_hub/main.py \
        --runner=DataflowRunner \
        --project="$PROJECT_ID" \
        --region="$REGION" \
        --template_location="gs://${PROJECT_ID}-dataflow-templates/operational_hub" \
        --staging_location="gs://${PROJECT_ID}-dataflow-temp/staging" \
        --temp_location="gs://${PROJECT_ID}-dataflow-temp/temp"

    # Deploy data quality pipeline template
    log_info "Deploying data quality pipeline template..."
    python pipelines/data_quality/main.py \
        --runner=DataflowRunner \
        --project="$PROJECT_ID" \
        --region="$REGION" \
        --template_location="gs://${PROJECT_ID}-dataflow-templates/data_quality" \
        --staging_location="gs://${PROJECT_ID}-dataflow-temp/staging" \
        --temp_location="gs://${PROJECT_ID}-dataflow-temp/temp"

    log_info "Dataflow template deployment completed."
}

# Setup monitoring and alerting
setup_monitoring() {
    log_info "Setting up monitoring and alerting..."

    # Create monitoring workspace
    gcloud monitoring workspaces create \
        --project="$PROJECT_ID" \
        --display-name="CemAI Data Pipelines"

    # Import dashboards
    if [ -f "${PROJECT_ROOT}/monitoring/dashboards/pipeline_metrics.json" ]; then
        gcloud monitoring dashboards create \
            --project="$PROJECT_ID" \
            --config-from-file="${PROJECT_ROOT}/monitoring/dashboards/pipeline_metrics.json"
    fi

    # Create alert policies
    if [ -f "${PROJECT_ROOT}/monitoring/alerts/alert_rules.yaml" ]; then
        log_info "Alert policies configuration found. Please create manually via Google Cloud Console."
        log_info "Alert rules file: ${PROJECT_ROOT}/monitoring/alerts/alert_rules.yaml"
    fi

    log_info "Monitoring setup completed."
}

# Create deployment summary
create_deployment_summary() {
    log_info "Creating deployment summary..."

    SUMMARY_FILE="${PROJECT_ROOT}/infrastructure/deployment/deployment_summary.md"

    cat > "$SUMMARY_FILE" << EOF
# CemAI Data Pipelines Deployment Summary

## Deployment Information
- **Environment**: $ENVIRONMENT
- **Project ID**: $PROJECT_ID
- **Region**: $REGION
- **Deployment Date**: $(date -u +"%Y-%m-%d %H:%M:%S UTC")

## Infrastructure Components

### Service Accounts
$(terraform output -json service_accounts | jq -r 'keys[] as $k | "- \($k): \(.[$k].email)"')

### Pub/Sub Topics
$(terraform output -json pubsub_topics | jq -r 'keys[] as $k | "- \($k): \(.[$k])"')

### BigQuery Resources
$(terraform output -json bigquery_dataset | jq -r '"- Dataset: \(.[$k])"' | head -1)

### Storage Resources
$(terraform output -json storage_bucket | jq -r '"- Bucket: \(.[$k])"' | head -1)

## Pipeline Configuration

### Ingestion Pipeline
- **Input Topic**: $(terraform output -json pipeline_config | jq -r '.input_topic')
- **Output Table**: $(terraform output -json pipeline_config | jq -r '.output_table')
- **Service Account**: $(terraform output -json dataflow_service_account | jq -r '.email')

### Operational Hub Pipeline
- **Source Project**: $PROJECT_ID
- **BigQuery Dataset**: $(terraform output -json bigquery_dataset | jq -r '.id')
- **Schedule**: Every 1 minute

### Data Quality Pipeline
- **Monitoring Project**: $PROJECT_ID
- **Quality Threshold**: 80%
- **Check Interval**: 5 minutes

## Next Steps

1. **Verify Infrastructure**: Check that all resources were created successfully
2. **Test Pipelines**: Run test jobs to verify functionality
3. **Configure Monitoring**: Set up alerting rules in Google Cloud Monitoring
4. **Update DNS**: Update any DNS records if using custom domains
5. **Security Review**: Review IAM permissions and security settings

## Access Information

- **Google Cloud Console**: https://console.cloud.google.com/
- **Dataflow Jobs**: https://console.cloud.google.com/dataflow
- **BigQuery**: https://console.cloud.google.com/bigquery
- **Pub/Sub**: https://console.cloud.google.com/cloudpubsub
- **Monitoring**: https://console.cloud.google.com/monitoring

## Support

For issues or questions:
- Check the logs in Google Cloud Logging
- Review the monitoring dashboards
- Consult the documentation in the \`docs/\` directory
EOF

    log_info "Deployment summary created: $SUMMARY_FILE"
}

# Main deployment function
main() {
    log_info "Starting deployment of CemAI Data Pipelines..."
    log_info "Environment: $ENVIRONMENT"
    log_info "Project ID: $PROJECT_ID"
    log_info "Region: $REGION"

    # Validate arguments
    if [ -z "$PROJECT_ID" ]; then
        log_error "Usage: $0 <environment> <project_id> [region]"
        log_error "Example: $0 production my-cemai-project us-central1"
        exit 1
    fi

    # Run deployment steps
    check_prerequisites
    setup_gcp_project
    deploy_infrastructure
    deploy_pipelines
    deploy_dataflow_templates
    setup_monitoring
    create_deployment_summary

    log_info "🎉 Deployment completed successfully!"
    log_info "Check the deployment summary for details: infrastructure/deployment/deployment_summary.md"
}

# Run main function
main "$@"
