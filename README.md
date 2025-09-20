# CemAI Data Pipelines

[![Python](https://img.shields.io/badge/Python-3.8+-blue.svg)](https://python.org)
[![Apache Beam](https://img.shields.io/badge/Apache%20Beam-2.48+-orange.svg)](https://beam.apache.org)
[![Google Cloud](https://img.shields.io/badge/Google%20Cloud-Platform-blue.svg)](https://cloud.google.com)

Real-time data pipelines for the CemAI platform, providing the foundational data circulatory system for all plant operations.

## Overview

The CemAI data pipelines are the **single source of truth** for all plant operations. This system delivers a continuous, high-volume stream of clean, reliable, and timely data from on-premise systems to Google Cloud Platform, enabling the agent swarm's intelligence and powering real-time insights in the operator's Control Tower.

## Architecture

The system consists of three main pipeline types:

### 1. Real-time OT Data Ingestion Pipeline (Historian-to-BigQuery)
- **Purpose**: Ingest live data from plant sensors and systems
- **Technology**: Apache Beam with Google Cloud Dataflow
- **Source**: On-premise OT systems via Pub/Sub
- **Sink**: BigQuery data warehouse
- **Latency**: < 30 seconds end-to-end

### 2. Operational Data Hub Pipeline (BigQuery-to-AlloyDB)
- **Purpose**: Calculate real-time KPIs for the Control Tower dashboard
- **Technology**: Scheduled Dataflow jobs
- **Source**: BigQuery aggregated data
- **Sink**: AlloyDB for low-latency queries
- **Schedule**: Every 1 minute

### 3. Data Quality & Governance Pipeline
- **Purpose**: Monitor data quality and system health
- **Technology**: Streaming Dataflow jobs
- **Features**: Validation, error handling, monitoring, alerting

## Key Features

- **Streaming First**: Real-time data processing for operational intelligence
- **Exactly-Once Processing**: Guaranteed data integrity and no duplication
- **Schema Enforcement**: Strict data validation against predefined schemas
- **Auto-scaling**: Handles fluctuating data volumes automatically
- **Comprehensive Monitoring**: Real-time metrics and alerting
- **Error Handling**: Dead-letter queues for failed records
- **Multi-environment**: Development, staging, and production configurations

## Project Structure

```
cemai-data-pipelines/
├── .cursor/rules/              # Development guidelines and rules
├── docs/                       # Comprehensive documentation
│   ├── PRD.md                 # Product Requirements Document
│   ├── Implementation.md      # Implementation guide
│   ├── Project_structure.md   # Project organization
│   ├── Bug_tracking.md        # Bug tracking procedures
│   └── UI_UX_doc.md          # UI/UX documentation
├── pipelines/                  # Core pipeline implementations
│   ├── ingestion/             # Real-time data ingestion
│   ├── operational_hub/       # KPI calculation pipeline
│   └── data_quality/          # Data validation pipeline
├── configs/                    # Configuration files
│   ├── global_config.yaml     # Global settings
│   ├── schemas/               # Data validation schemas
│   └── environments/          # Environment-specific configs
├── infrastructure/             # Infrastructure as Code
│   ├── terraform/             # Google Cloud resources
│   ├── docker/                # Container configurations
│   └── deployment/            # Deployment scripts
├── tests/                      # Test suite
│   ├── unit/                  # Unit tests
│   ├── integration/           # Integration tests
│   └── fixtures/              # Test data
├── monitoring/                 # Observability configuration
│   ├── dashboards/            # Monitoring dashboards
│   └── alerts/                # Alert rules
└── scripts/                    # Utility scripts
```

## Quick Start

### Prerequisites

1. **Python 3.8+**
2. **Google Cloud SDK** with authentication configured
3. **Project permissions** for Dataflow, BigQuery, Pub/Sub, and AlloyDB

### Installation

```bash
# Clone the repository
git clone https://github.com/dhanmunfly/cemai-data-pipelines.git
cd cemai-data-pipelines

# Create virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt

# Set up environment variables
export GOOGLE_CLOUD_PROJECT=your-project-id
export GOOGLE_APPLICATION_CREDENTIALS=path/to/service-account.json
```

### Local Development

```bash
# Run ingestion pipeline locally
cd pipelines/ingestion
python main.py \
  --input_topic=projects/your-project/topics/sensor-data-dev \
  --output_table=your-project:cemai_dev.sensor_data_dev \
  --dead_letter_topic=projects/your-project/topics/sensor-data-dlq-dev

# Run operational hub pipeline
cd pipelines/operational_hub
python main.py \
  --source_project=your-project \
  --source_dataset=cemai_dev \
  --alloydb_instance=your-project:us-central1:cemai-alloydb-dev \
  --alloydb_database=operational_db_dev \
  --alloydb_table=real_time_kpis_dev
```

### Deployment

```bash
# Deploy to Google Cloud Dataflow
python pipelines/ingestion/main.py \
  --runner=DataflowRunner \
  --project=your-project \
  --region=us-central1 \
  --input_topic=projects/your-project/topics/sensor-data-prod \
  --output_table=your-project:cemai_lakehouse.sensor_data \
  --dead_letter_topic=projects/your-project/topics/sensor-data-dlq-prod \
  --job_name=cemai-ot-ingestion-pipeline
```

## Configuration

The system uses YAML configuration files for different environments:

- `configs/global_config.yaml` - Global settings
- `configs/environments/dev.yaml` - Development configuration
- `configs/environments/prod.yaml` - Production configuration
- `configs/schemas/sensor_data.json` - Data validation schema

## Monitoring

The system provides comprehensive monitoring through:

- **Google Cloud Monitoring**: Dashboards and metrics
- **Cloud Logging**: Structured logging and error tracking
- **Alert Manager**: Configurable alerting rules
- **Custom Dashboards**: Real-time pipeline health visualization

Key metrics monitored:
- Pipeline throughput and latency
- Error rates and data quality scores
- Resource utilization
- Business KPIs and operational metrics

## Data Quality

Data quality is enforced through:

- **Schema Validation**: JSON Schema validation for all records
- **Type Checking**: Automatic data type conversion and validation
- **Range Validation**: Sensor-specific value range checking
- **Freshness Checks**: Data staleness detection
- **Dead Letter Queues**: Failed records are captured for analysis

## Security

Security measures include:

- **IAM Authentication**: Service account-based access control
- **Private Networking**: VPC Service Controls and private IPs
- **Encryption**: Data encrypted in transit and at rest
- **Audit Logging**: Comprehensive security event logging
- **Compliance**: SOC 2, GDPR, and industry-specific compliance

## Development

### Testing

```bash
# Run unit tests
pytest tests/unit/

# Run integration tests
pytest tests/integration/

# Run all tests with coverage
pytest --cov=. --cov-report=html
```

### Code Quality

```bash
# Format code
black pipelines/ configs/ tests/

# Sort imports
isort pipelines/ configs/ tests/

# Lint code
flake8 pipelines/ configs/ tests/
```

### Documentation

```bash
# Build documentation
mkdocs build

# Serve documentation locally
mkdocs serve
```

## Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Follow the development workflow in `.cursor/rules/workflow.mdc`
4. Commit your changes (`git commit -m 'Add amazing feature'`)
5. Push to the branch (`git push origin feature/amazing-feature`)
6. Open a Pull Request

## Support

- **Documentation**: [docs/](docs/)
- **Issues**: [GitHub Issues](https://github.com/dhanmunfly/cemai-data-pipelines/issues)
- **Discussions**: [GitHub Discussions](https://github.com/dhanmunfly/cemai-data-pipelines/discussions)

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## Acknowledgments

- Built with [Apache Beam](https://beam.apache.org)
- Hosted on [Google Cloud Platform](https://cloud.google.com)
- Part of the CemAI platform ecosystem

---

**Note**: This system processes critical operational data. Ensure proper testing and monitoring before deploying to production environments.