#!/usr/bin/env python3
"""
Data Quality and Governance Pipeline
Monitoring and Validation Pipeline Implementation

This module implements the data quality monitoring pipeline that continuously
validates data quality, monitors system health, and provides governance
over the entire data pipeline ecosystem.
"""

import argparse
import logging
import sys
from datetime import datetime, timedelta
from typing import Dict, Any, Optional, List

import apache_beam as beam
from apache_beam import Pipeline, DoFn, ParDo, Map, CombineGlobally
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions

from .validation import DataQualityValidator, QualityMetricsCalculator
from .monitoring import PipelineHealthMonitor, AlertManager


class DataQualityPipelineOptions(PipelineOptions):
    """Pipeline options for the data quality pipeline."""

    @classmethod
    def _add_argparse_args(cls, parser):
        parser.add_argument(
            '--monitoring_project',
            required=True,
            help='Project ID for monitoring metrics'
        )
        parser.add_argument(
            '--source_project',
            required=True,
            help='Source project ID for data validation'
        )
        parser.add_argument(
            '--bigquery_dataset',
            required=True,
            help='BigQuery dataset to monitor'
        )
        parser.add_argument(
            '--quality_threshold',
            type=float,
            default=0.8,
            help='Minimum data quality score threshold'
        )
        parser.add_argument(
            '--monitoring_interval_minutes',
            type=int,
            default=5,
            help='Interval for quality monitoring in minutes'
        )
        parser.add_argument(
            '--alert_webhook',
            help='Webhook URL for alerts'
        )


def create_data_quality_pipeline(options: DataQualityPipelineOptions) -> Pipeline:
    """
    Create and configure the data quality monitoring pipeline.

    Args:
        options: Pipeline configuration options

    Returns:
        Configured Apache Beam pipeline
    """

    pipeline = beam.Pipeline(options=options)

    # Define time windows for analysis
    end_time = datetime.utcnow()
    start_time = end_time - timedelta(minutes=options.monitoring_interval_minutes)

    # Monitor data ingestion pipeline health
    ingestion_health = (pipeline
        | 'MonitorIngestionPipeline' >> ParDo(
            PipelineHealthMonitor('ingestion', options.source_project)
        )
    )

    # Monitor operational hub pipeline health
    operational_health = (pipeline
        | 'MonitorOperationalPipeline' >> ParDo(
            PipelineHealthMonitor('operational_hub', options.source_project)
        )
    )

    # Validate data quality in BigQuery
    data_quality_metrics = (pipeline
        | 'GenerateQualityMetrics' >> ParDo(
            QualityMetricsCalculator(
                options.source_project,
                options.bigquery_dataset,
                start_time,
                end_time
            )
        )
    )

    # Calculate overall system health
    system_health = ([
        ingestion_health,
        operational_health,
        data_quality_metrics
    ] | 'CombineHealthMetrics' >> beam.Flatten()
        | 'CalculateSystemHealth' >> CombineGlobally(
            SystemHealthCalculator()
        )
    )

    # Generate alerts based on health metrics
    alerts = (system_health
        | 'GenerateAlerts' >> ParDo(
            AlertManager(options.alert_webhook, options.quality_threshold)
        )
    )

    # Store metrics for historical analysis
    (data_quality_metrics
        | 'StoreQualityMetrics' >> ParDo(
            StoreQualityMetrics(options.monitoring_project)
        )
    )

    return pipeline


class SystemHealthCalculator(beam.CombineFn):
    """Combine function to calculate overall system health."""

    def create_accumulator(self) -> Dict[str, Any]:
        """Create empty accumulator."""
        return {
            'total_pipelines': 0,
            'healthy_pipelines': 0,
            'total_quality_score': 0.0,
            'quality_checks': 0,
            'alerts': []
        }

    def add_input(self, accumulator: Dict[str, Any], element: Dict[str, Any]) -> Dict[str, Any]:
        """Add input element to accumulator."""
        accumulator['total_pipelines'] += element.get('pipeline_count', 1)
        accumulator['healthy_pipelines'] += element.get('healthy_pipelines', 0)
        accumulator['total_quality_score'] += element.get('quality_score', 0.0)
        accumulator['quality_checks'] += 1

        if element.get('alerts'):
            accumulator['alerts'].extend(element['alerts'])

        return accumulator

    def merge_accumulators(self, accumulators: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Merge multiple accumulators."""
        merged = self.create_accumulator()
        for acc in accumulators:
            merged['total_pipelines'] += acc['total_pipelines']
            merged['healthy_pipelines'] += acc['healthy_pipelines']
            merged['total_quality_score'] += acc['total_quality_score']
            merged['quality_checks'] += acc['quality_checks']
            merged['alerts'].extend(acc['alerts'])
        return merged

    def extract_output(self, accumulator: Dict[str, Any]) -> Dict[str, Any]:
        """Extract final result from accumulator."""
        overall_health = {
            'timestamp': datetime.utcnow().isoformat(),
            'pipeline_health_rate': (
                accumulator['healthy_pipelines'] / accumulator['total_pipelines']
                if accumulator['total_pipelines'] > 0 else 0.0
            ),
            'average_quality_score': (
                accumulator['total_quality_score'] / accumulator['quality_checks']
                if accumulator['quality_checks'] > 0 else 0.0
            ),
            'system_status': self._determine_system_status(accumulator),
            'alerts': accumulator['alerts'],
            'total_pipelines': accumulator['total_pipelines'],
            'healthy_pipelines': accumulator['healthy_pipelines']
        }
        return overall_health

    def _determine_system_status(self, accumulator: Dict[str, Any]) -> str:
        """Determine overall system status."""
        health_rate = (
            accumulator['healthy_pipelines'] / accumulator['total_pipelines']
            if accumulator['total_pipelines'] > 0 else 0.0
        )

        if health_rate < 0.5:
            return 'CRITICAL'
        elif health_rate < 0.8:
            return 'WARNING'
        else:
            return 'HEALTHY'


class StoreQualityMetrics(DoFn):
    """Store data quality metrics for historical analysis."""

    def __init__(self, project_id: str):
        """
        Initialize metrics storage.

        Args:
            project_id: Google Cloud project ID
        """
        self.project_id = project_id
        self.bq_client = None

    def setup(self):
        """Set up BigQuery client."""
        try:
            from google.cloud import bigquery
            self.bq_client = bigquery.Client(project=self.project_id)
        except ImportError:
            logging.error("BigQuery client not available")
            self.bq_client = None

    def process(self, element: Dict[str, Any], **kwargs):
        """
        Store quality metrics in BigQuery.

        Args:
            element: Quality metrics to store
        """
        if not self.bq_client:
            logging.error("BigQuery client not available")
            return

        try:
            # Store metrics in BigQuery table
            table_id = f"{self.project_id}.monitoring.data_quality_metrics"

            row = {
                'timestamp': element['timestamp'],
                'pipeline_name': element.get('pipeline_name', 'unknown'),
                'metric_name': element.get('metric_name', 'quality_score'),
                'metric_value': element.get('value', 0.0),
                'threshold': element.get('threshold', 0.0),
                'status': element.get('status', 'unknown'),
                'metadata': str(element.get('metadata', {}))
            }

            # Insert into BigQuery
            errors = self.bq_client.insert_rows_json(table_id, [row])

            if errors:
                logging.error(f"Failed to store quality metrics: {errors}")
            else:
                logging.info(f"Stored quality metrics for {element.get('pipeline_name', 'unknown')}")

        except Exception as e:
            logging.error(f"Error storing quality metrics: {str(e)}")


def run_data_quality_pipeline(argv: Optional[list] = None) -> int:
    """
    Main entry point for running the data quality pipeline.

    Args:
        argv: Command line arguments

    Returns:
        Exit code (0 for success, non-zero for failure)
    """
    if argv is None:
        argv = sys.argv[1:]

    parser = argparse.ArgumentParser(
        description='CemAI Data Quality and Governance Pipeline'
    )

    # Add pipeline options
    args, pipeline_args = parser.parse_known_args(argv)

    # Parse pipeline options
    options = DataQualityPipelineOptions(pipeline_args)

    # Configure logging
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )

    logger = logging.getLogger(__name__)
    logger.info("Starting CemAI Data Quality Pipeline")
    logger.info(f"Monitoring project: {options.monitoring_project}")
    logger.info(f"Quality threshold: {options.quality_threshold}")
    logger.info(f"Monitoring interval: {options.monitoring_interval_minutes} minutes")

    try:
        # Create and run pipeline
        pipeline = create_data_quality_pipeline(options)
        result = pipeline.run()
        result.wait_until_finish()

        logger.info("Data quality pipeline completed successfully")
        return 0

    except Exception as e:
        logger.error(f"Data quality pipeline failed with error: {str(e)}")
        logger.exception("Full exception details:")
        return 1


if __name__ == '__main__':
    sys.exit(run_data_quality_pipeline())
