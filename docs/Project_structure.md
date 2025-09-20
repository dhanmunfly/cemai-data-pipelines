# Project Structure
# CemAI Data Pipelines

## Overview

This document describes the overall structure and organization of the CemAI data pipelines codebase.

## Directory Structure

```
cemai-data-pipelines/
├── .cursor/
│   └── rules/
│       ├── generate.mdc          # Code generation rules
│       └── workflow.mdc          # Development workflow guidelines
├── docs/
│   ├── PRD.md                    # Product Requirements Document
│   ├── Implementation.md         # Implementation guide
│   ├── Project_structure.md      # This file
│   ├── Bug_tracking.md          # Bug tracking procedures
│   └── UI_UX_doc.md             # UI/UX documentation
├── pipelines/
│   ├── ingestion/
│   │   ├── main.py              # Main pipeline implementation
│   │   ├── transforms.py        # Data transformation functions
│   │   ├── schemas.py           # Data schemas and validation
│   │   └── config.yaml          # Pipeline configuration
│   ├── operational_hub/
│   │   ├── main.py              # Main operational hub pipeline
│   │   ├── queries.sql          # SQL queries for data processing
│   │   └── config.yaml          # Pipeline configuration
│   └── data_quality/
│       ├── validation.py        # Data quality validation logic
│       └── monitoring.py        # Monitoring and alerting
├── configs/
│   ├── global_config.yaml       # Global configuration settings
│   ├── schemas/
│   │   ├── sensor_data.json     # Schema for sensor data
│   │   └── kpi_data.json        # Schema for KPI data
│   └── environments/
│       ├── dev.yaml             # Development environment config
│       ├── staging.yaml         # Staging environment config
│       └── prod.yaml            # Production environment config
├── infrastructure/
│   ├── terraform/
│   │   ├── main.tf              # Main Terraform configuration
│   │   ├── variables.tf         # Terraform variables
│   │   └── outputs.tf           # Terraform outputs
│   ├── docker/
│   │   ├── Dockerfile           # Docker image for pipeline workers
│   │   └── requirements.txt     # Python dependencies
│   └── deployment/
│       ├── deploy.sh            # Deployment script
│       └── templates/
│           └── dataflow_template.yaml
├── tests/
│   ├── unit/
│   │   ├── test_transforms.py   # Unit tests for transforms
│   │   └── test_validation.py   # Unit tests for validation
│   ├── integration/
│   │   └── test_pipelines.py    # Integration tests
│   └── fixtures/
│       └── sample_data.json     # Test data fixtures
├── monitoring/
│   ├── dashboards/
│   │   └── pipeline_metrics.json # Monitoring dashboard config
│   └── alerts/
│       └── alert_rules.yaml     # Alert configuration
├── scripts/
│   ├── setup.sh                 # Project setup script
│   ├── build.sh                 # Build script
│   └── cleanup.sh               # Cleanup script
├── requirements.txt             # Python dependencies
├── requirements-dev.txt         # Development dependencies
├── pyproject.toml              # Python project configuration
├── README.md                   # Project README
└── LICENSE                     # Project license
```

## Key Directories Explained

### `/docs`
Contains all project documentation including PRD, implementation guides, and user-facing documentation.

### `/pipelines`
Core pipeline implementations organized by functionality:
- `ingestion/`: Real-time data ingestion from on-premise systems
- `operational_hub/`: Operational data processing for dashboards
- `data_quality/`: Data validation and quality monitoring

### `/configs`
Configuration files for different environments and pipeline settings:
- Global configuration shared across pipelines
- Environment-specific settings (dev/staging/prod)
- Data schemas and validation rules

### `/infrastructure`
Infrastructure as Code and deployment configurations:
- Terraform configurations for cloud resources
- Docker configurations for containerized deployments
- Deployment scripts and templates

### `/tests`
Comprehensive test suite:
- Unit tests for individual components
- Integration tests for complete pipeline flows
- Test data fixtures

### `/monitoring`
Observability and alerting configurations:
- Pre-configured dashboards for key metrics
- Alert rules for operational monitoring

### `/scripts`
Utility scripts for development and operations:
- Project setup and initialization
- Build and deployment automation
- Maintenance and cleanup tasks

## File Naming Conventions

### Python Files
- Use snake_case for filenames
- Start with verb for scripts (setup.py, deploy.py)
- Use descriptive names for pipeline components

### Configuration Files
- Use .yaml for configuration files
- Use .json for schema definitions
- Include environment name in environment-specific configs

### Documentation Files
- Use .md for markdown documentation
- Use descriptive names that match the content

## Module Organization

### Pipeline Modules
Each pipeline should be organized as a Python package with:
- `__init__.py`: Package initialization
- `main.py`: Main pipeline execution logic
- `transforms.py`: Data transformation functions
- `config.yaml`: Pipeline-specific configuration

### Shared Modules
Common functionality should be extracted into shared modules:
- Data validation utilities
- Schema definitions
- Configuration management
- Logging utilities

## Dependencies

### Production Dependencies
- `apache-beam[gcp]`: Core data processing framework
- `google-cloud-pubsub`: Pub/Sub client library
- `google-cloud-bigquery`: BigQuery client library
- `google-cloud-alloydb`: AlloyDB client library

### Development Dependencies
- `pytest`: Testing framework
- `black`: Code formatting
- `flake8`: Linting
- `pre-commit`: Pre-commit hooks

## Configuration Management

### Environment Variables
Use environment-specific configuration files rather than hardcoded values:
- Development: `configs/environments/dev.yaml`
- Staging: `configs/environments/staging.yaml`
- Production: `configs/environments/prod.yaml`

### Secrets Management
- Use Google Cloud Secret Manager for sensitive configuration
- Never commit secrets to version control
- Use service accounts for authentication

This structure ensures maintainability, scalability, and clear separation of concerns across the project.
