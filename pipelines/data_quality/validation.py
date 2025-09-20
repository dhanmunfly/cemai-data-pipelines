"""
Data quality validation logic for the data quality pipeline.

This module contains data quality validation functions and metrics
calculation for monitoring pipeline health and data quality.
"""

import logging
from datetime import datetime, timedelta
from typing import Dict, Any, List, Iterator, Optional

import apache_beam as beam
from apache_beam import DoFn, ParDo, Map

from ..ingestion.schemas import SENSOR_DATA_SCHEMA, validate_sensor_type, calculate_data_quality_score


logger = logging.getLogger(__name__)


class DataQualityValidator(DoFn):
    """Validate data quality against defined schemas and rules."""

    def __init__(self, schema: Dict[str, Any]):
        """
        Initialize data quality validator.

        Args:
            schema: Validation schema definition
        """
        self.schema = schema

    def process(self, element: Dict[str, Any], **kwargs) -> Iterator[Dict[str, Any]]:
        """
        Validate data quality for a single record.

        Args:
            element: Data record to validate

        Yields:
            Quality validation results
        """
        try:
            validation_results = {
                'record_id': element.get('sensor_id', 'unknown'),
                'validation_timestamp': datetime.utcnow().isoformat(),
                'validation_checks': [],
                'quality_score': 1.0,
                'is_valid': True,
                'errors': [],
                'warnings': []
            }

            # Check required fields
            self._validate_required_fields(element, validation_results)

            # Check field types and formats
            self._validate_field_types(element, validation_results)

            # Check value ranges
            self._validate_value_ranges(element, validation_results)

            # Check data freshness
            self._validate_data_freshness(element, validation_results)

            # Check for duplicates (if applicable)
            self._validate_uniqueness(element, validation_results)

            # Calculate overall quality score
            validation_results['quality_score'] = self._calculate_overall_score(validation_results)

            yield validation_results

        except Exception as e:
            logger.error(f"Error in data quality validation: {str(e)}")
            yield {
                'record_id': element.get('sensor_id', 'unknown'),
                'validation_timestamp': datetime.utcnow().isoformat(),
                'quality_score': 0.0,
                'is_valid': False,
                'errors': [f'Validation error: {str(e)}'],
                'validation_checks': []
            }

    def _validate_required_fields(self, element: Dict[str, Any], results: Dict[str, Any]):
        """Validate presence of required fields."""
        for field in self.schema.get('required_fields', {}):
            if field not in element or element[field] is None:
                results['errors'].append(f"Missing required field: {field}")
                results['is_valid'] = False
                results['quality_score'] -= 0.2

            results['validation_checks'].append({
                'check': 'required_fields',
                'field': field,
                'passed': field in element and element[field] is not None
            })

    def _validate_field_types(self, element: Dict[str, Any], results: Dict[str, Any]):
        """Validate field data types."""
        # This would implement type checking logic
        # For now, using a simplified version
        for field, value in element.items():
            if field == 'timestamp':
                try:
                    datetime.fromisoformat(str(value).replace('Z', '+00:00'))
                    results['validation_checks'].append({
                        'check': 'field_types',
                        'field': field,
                        'passed': True
                    })
                except ValueError:
                    results['errors'].append(f"Invalid timestamp format: {value}")
                    results['is_valid'] = False
                    results['quality_score'] -= 0.1
                    results['validation_checks'].append({
                        'check': 'field_types',
                        'field': field,
                        'passed': False
                    })

    def _validate_value_ranges(self, element: Dict[str, Any], results: Dict[str, Any]):
        """Validate value ranges for numeric fields."""
        # This would implement range validation logic
        numeric_fields = ['value', 'temperature', 'pressure', 'flow_rate']

        for field in numeric_fields:
            if field in element and isinstance(element[field], (int, float)):
                value = float(element[field])
                sensor_type = element.get('sensor_type', '')

                # Basic range checks
                if field == 'value' and sensor_type:
                    validation = validate_sensor_type(sensor_type, element.get('unit', ''), value)
                    if not validation['valid']:
                        results['warnings'].append(validation['error'])
                        results['quality_score'] -= 0.1
                        results['validation_checks'].append({
                            'check': 'value_ranges',
                            'field': field,
                            'passed': False
                        })
                    else:
                        results['validation_checks'].append({
                            'check': 'value_ranges',
                            'field': field,
                            'passed': True
                        })

    def _validate_data_freshness(self, element: Dict[str, Any], results: Dict[str, Any]):
        """Validate data freshness."""
        if 'timestamp' in element:
            try:
                record_time = datetime.fromisoformat(str(element['timestamp']).replace('Z', '+00:00'))
                now = datetime.utcnow()
                age_hours = (now - record_time).total_seconds() / 3600

                if age_hours > 24:
                    results['warnings'].append(f"Data is {age_hours".1f"} hours old")
                    results['quality_score'] -= 0.1

                results['validation_checks'].append({
                    'check': 'data_freshness',
                    'field': 'timestamp',
                    'passed': age_hours <= 24
                })

            except ValueError:
                results['errors'].append("Invalid timestamp for freshness check")
                results['is_valid'] = False
                results['quality_score'] -= 0.2

    def _validate_uniqueness(self, element: Dict[str, Any], results: Dict[str, Any]):
        """Validate record uniqueness (simplified)."""
        # In a real implementation, this would check against a database
        # For now, just mark as passed
        results['validation_checks'].append({
            'check': 'uniqueness',
            'field': 'sensor_id',
            'passed': True
        })

    def _calculate_overall_score(self, results: Dict[str, Any]) -> float:
        """Calculate overall quality score."""
        base_score = 1.0

        # Deduct for errors
        base_score -= len(results['errors']) * 0.2

        # Deduct for warnings
        base_score -= len(results['warnings']) * 0.1

        return max(0.0, min(1.0, base_score))


class QualityMetricsCalculator(DoFn):
    """Calculate quality metrics from BigQuery data."""

    def __init__(self, project_id: str, dataset: str, start_time: datetime, end_time: datetime):
        """
        Initialize quality metrics calculator.

        Args:
            project_id: BigQuery project ID
            dataset: BigQuery dataset name
            start_time: Start time for analysis
            end_time: End time for analysis
        """
        self.project_id = project_id
        self.dataset = dataset
        self.start_time = start_time
        self.end_time = end_time
        self.bq_client = None

    def setup(self):
        """Set up BigQuery client."""
        try:
            from google.cloud import bigquery
            self.bq_client = bigquery.Client(project=self.project_id)
        except ImportError:
            logger.error("BigQuery client not available")
            self.bq_client = None

    def process(self, element: str, **kwargs) -> Iterator[Dict[str, Any]]:
        """
        Calculate quality metrics from BigQuery data.

        Args:
            element: Pipeline identifier (not used in calculation)

        Yields:
            Quality metrics for the time period
        """
        if not self.bq_client:
            logger.error("BigQuery client not available")
            return

        try:
            # Query for data quality metrics
            query = f"""
                SELECT
                    COUNT(*) as total_records,
                    COUNTIF(timestamp IS NULL OR timestamp = '') as null_timestamps,
                    COUNTIF(value IS NULL) as null_values,
                    COUNTIF(sensor_type IS NULL OR sensor_type = '') as null_sensor_types,
                    COUNTIF(location IS NULL OR location = '') as null_locations,
                    AVG(CASE WHEN value IS NOT NULL THEN value END) as avg_value,
                    MIN(CASE WHEN value IS NOT NULL THEN value END) as min_value,
                    MAX(CASE WHEN value IS NOT NULL THEN value END) as max_value
                FROM `{self.project_id}.{self.dataset}.sensor_data`
                WHERE timestamp BETWEEN '{self.start_time.isoformat()}' AND '{self.end_time.isoformat()}'
            """

            query_job = self.bq_client.query(query)
            results = query_job.result()

            for row in results:
                quality_metrics = {
                    'pipeline_name': 'data_quality',
                    'metric_name': 'data_completeness',
                    'value': 1.0 - (
                        (row.null_timestamps + row.null_values + row.null_sensor_types + row.null_locations) /
                        row.total_records if row.total_records > 0 else 0
                    ),
                    'timestamp': datetime.utcnow().isoformat(),
                    'metadata': {
                        'total_records': row.total_records,
                        'null_timestamps': row.null_timestamps,
                        'null_values': row.null_values,
                        'null_sensor_types': row.null_sensor_types,
                        'null_locations': row.null_locations,
                        'avg_value': row.avg_value,
                        'min_value': row.min_value,
                        'max_value': row.max_value,
                        'start_time': self.start_time.isoformat(),
                        'end_time': self.end_time.isoformat()
                    }
                }

                yield quality_metrics

            # Additional metrics
            yield {
                'pipeline_name': 'data_quality',
                'metric_name': 'data_freshness',
                'value': self._calculate_freshness_score(),
                'timestamp': datetime.utcnow().isoformat(),
                'metadata': {
                    'start_time': self.start_time.isoformat(),
                    'end_time': self.end_time.isoformat()
                }
            }

            yield {
                'pipeline_name': 'data_quality',
                'metric_name': 'schema_compliance',
                'value': self._calculate_schema_compliance(),
                'timestamp': datetime.utcnow().isoformat(),
                'metadata': {
                    'start_time': self.start_time.isoformat(),
                    'end_time': self.end_time.isoformat()
                }
            }

        except Exception as e:
            logger.error(f"Error calculating quality metrics: {str(e)}")
            yield {
                'pipeline_name': 'data_quality',
                'metric_name': 'error_rate',
                'value': 0.0,
                'timestamp': datetime.utcnow().isoformat(),
                'metadata': {'error': str(e)}
            }

    def _calculate_freshness_score(self) -> float:
        """Calculate data freshness score."""
        try:
            # Query for most recent data timestamp
            query = f"""
                SELECT MAX(TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), timestamp, MINUTE)) as max_age_minutes
                FROM `{self.project_id}.{self.dataset}.sensor_data`
                WHERE timestamp BETWEEN '{self.start_time.isoformat()}' AND '{self.end_time.isoformat()}'
            """

            query_job = self.bq_client.query(query)
            result = query_job.result()

            for row in result:
                if row.max_age_minutes and row.max_age_minutes < 30:
                    return 1.0
                elif row.max_age_minutes < 60:
                    return 0.8
                elif row.max_age_minutes < 120:
                    return 0.6
                else:
                    return 0.4

            return 0.5  # Default score

        except Exception as e:
            logger.error(f"Error calculating freshness score: {str(e)}")
            return 0.0

    def _calculate_schema_compliance(self) -> float:
        """Calculate schema compliance score."""
        try:
            # Query for schema validation issues
            query = f"""
                SELECT
                    COUNT(*) as total_records,
                    COUNTIF(
                        sensor_id IS NOT NULL AND sensor_id != '' AND
                        sensor_type IS NOT NULL AND sensor_type != '' AND
                        value IS NOT NULL AND
                        unit IS NOT NULL AND unit != '' AND
                        timestamp IS NOT NULL AND timestamp != '' AND
                        location IS NOT NULL AND location != ''
                    ) as compliant_records
                FROM `{self.project_id}.{self.dataset}.sensor_data`
                WHERE timestamp BETWEEN '{self.start_time.isoformat()}' AND '{self.end_time.isoformat()}'
            """

            query_job = self.bq_client.query(query)
            result = query_job.result()

            for row in result:
                if row.total_records > 0:
                    return row.compliant_records / row.total_records

            return 0.0

        except Exception as e:
            logger.error(f"Error calculating schema compliance: {str(e)}")
            return 0.0
