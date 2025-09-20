"""
Data transformation functions for the ingestion pipeline.

This module contains all the Apache Beam transforms used in the
real-time OT data ingestion pipeline.
"""

import json
import logging
from datetime import datetime
from typing import Dict, Any, Iterator, Optional

import apache_beam as beam
from apache_beam import DoFn
from google.cloud import bigquery


logger = logging.getLogger(__name__)


class ParseJsonMessage(DoFn):
    """Parse JSON messages from Pub/Sub."""

    def process(self, element: bytes, **kwargs) -> Iterator[Dict[str, Any]]:
        """
        Parse JSON message from Pub/Sub.

        Args:
            element: Raw message bytes from Pub/Sub

        Yields:
            Parsed message dictionary
        """
        try:
            # Decode message
            message_str = element.decode('utf-8')

            # Parse JSON
            message_data = json.loads(message_str)

            # Add processing metadata
            result = {
                'original_message': message_str,
                'parsed_data': message_data,
                'processing_timestamp': datetime.utcnow().isoformat(),
                'is_valid': True,
                'error': None
            }

            yield result

        except json.JSONDecodeError as e:
            logger.warning(f"Failed to parse JSON: {str(e)}")
            yield {
                'original_message': element.decode('utf-8'),
                'parsed_data': None,
                'processing_timestamp': datetime.utcnow().isoformat(),
                'is_valid': False,
                'error': f'JSON parse error: {str(e)}'
            }

        except Exception as e:
            logger.error(f"Unexpected error parsing message: {str(e)}")
            yield {
                'original_message': element.decode('utf-8'),
                'parsed_data': None,
                'processing_timestamp': datetime.utcnow().isoformat(),
                'is_valid': False,
                'error': f'Unexpected error: {str(e)}'
            }


class ValidateMessage(DoFn):
    """Validate message against schema."""

    def __init__(self, schema: Dict[str, Any]):
        """
        Initialize validator with schema.

        Args:
            schema: Validation schema definition
        """
        self.schema = schema

    def process(self, element: Dict[str, Any], **kwargs) -> Iterator[Dict[str, Any]]:
        """
        Validate message against schema.

        Args:
            element: Parsed message to validate

        Yields:
            Message with validation results
        """
        if not element['is_valid']:
            # Already failed parsing, pass through
            yield element
            return

        try:
            data = element['parsed_data']
            errors = []

            # Check required fields
            for field, field_schema in self.schema['required_fields'].items():
                if field not in data:
                    errors.append(f"Missing required field: {field}")
                    continue

                if not self._validate_field_type(data[field], field_schema['type']):
                    errors.append(f"Invalid type for field {field}: expected {field_schema['type']}")

                if 'min_value' in field_schema and data[field] < field_schema['min_value']:
                    errors.append(f"Value too small for field {field}: {data[field]}")

                if 'max_value' in field_schema and data[field] > field_schema['max_value']:
                    errors.append(f"Value too large for field {field}: {data[field]}")

            # Validate optional fields if present
            for field, field_schema in self.schema.get('optional_fields', {}).items():
                if field in data:
                    if not self._validate_field_type(data[field], field_schema['type']):
                        errors.append(f"Invalid type for optional field {field}: expected {field_schema['type']}")

            if errors:
                element['is_valid'] = False
                element['error'] = '; '.join(errors)
            else:
                element['is_valid'] = True
                element['error'] = None

            yield element

        except Exception as e:
            logger.error(f"Error validating message: {str(e)}")
            element['is_valid'] = False
            element['error'] = f'Validation error: {str(e)}'
            yield element

    def _validate_field_type(self, value: Any, expected_type: str) -> bool:
        """Validate field type."""
        type_map = {
            'string': str,
            'integer': int,
            'float': float,
            'boolean': bool,
            'timestamp': str  # ISO format timestamps
        }

        if expected_type not in type_map:
            return False

        expected_python_type = type_map[expected_type]

        # Handle numeric types that might be strings
        if expected_type in ['integer', 'float'] and isinstance(value, str):
            try:
                if expected_type == 'integer':
                    int(value)
                else:
                    float(value)
                return True
            except ValueError:
                return False

        return isinstance(value, expected_python_type)


class TransformDataTypes(DoFn):
    """Transform data types according to schema."""

    def process(self, element: Dict[str, Any], **kwargs) -> Iterator[Dict[str, Any]]:
        """
        Transform data types to match BigQuery schema.

        Args:
            element: Validated message to transform

        Yields:
            Message with transformed data types
        """
        if not element['is_valid']:
            yield element
            return

        try:
            data = element['parsed_data']

            # Transform timestamp fields
            if 'timestamp' in data and isinstance(data['timestamp'], (int, float)):
                # Convert Unix timestamp to ISO format
                data['timestamp'] = datetime.fromtimestamp(data['timestamp']).isoformat()

            # Transform numeric fields
            for field in ['value', 'temperature', 'pressure', 'flow_rate']:
                if field in data and isinstance(data[field], str):
                    try:
                        if '.' in data[field]:
                            data[field] = float(data[field])
                        else:
                            data[field] = int(data[field])
                    except ValueError:
                        # Keep as string if conversion fails
                        pass

            # Add processing metadata
            data['processed_at'] = datetime.utcnow().isoformat()
            data['pipeline_version'] = '1.0.0'

            element['parsed_data'] = data
            yield element

        except Exception as e:
            logger.error(f"Error transforming data types: {str(e)}")
            element['is_valid'] = False
            element['error'] = f'Data transformation error: {str(e)}'
            yield element


class EnrichWithMetadata(DoFn):
    """Enrich data with static metadata."""

    def process(self, element: Dict[str, Any], **kwargs) -> Iterator[Dict[str, Any]]:
        """
        Enrich message with static metadata.

        Args:
            element: Transformed message to enrich

        Yields:
            Enriched message
        """
        if not element['is_valid']:
            yield element
            return

        try:
            data = element['parsed_data']

            # Add static metadata based on sensor type or location
            sensor_type = data.get('sensor_type', 'unknown')
            location = data.get('location', 'unknown')

            # Example enrichment logic
            metadata = {
                'site_name': self._get_site_name(location),
                'sensor_category': self._get_sensor_category(sensor_type),
                'data_quality_score': 1.0,  # Placeholder for quality scoring
                'enrichment_timestamp': datetime.utcnow().isoformat()
            }

            # Merge metadata into data
            data.update(metadata)
            element['parsed_data'] = data

            yield element

        except Exception as e:
            logger.error(f"Error enriching data: {str(e)}")
            element['is_valid'] = False
            element['error'] = f'Data enrichment error: {str(e)}'
            yield element

    def _get_site_name(self, location: str) -> str:
        """Get site name from location code."""
        location_map = {
            'plant_a': 'Cement Plant Alpha',
            'plant_b': 'Cement Plant Beta',
            'quarry_1': 'Main Quarry',
            'warehouse': 'Storage Facility'
        }
        return location_map.get(location, 'Unknown Site')

    def _get_sensor_category(self, sensor_type: str) -> str:
        """Get sensor category from sensor type."""
        category_map = {
            'temperature': 'Environmental',
            'pressure': 'Process',
            'vibration': 'Equipment Health',
            'flow': 'Process',
            'level': 'Inventory'
        }
        return category_map.get(sensor_type, 'General')


class WriteToBigQuery(DoFn):
    """Write processed data to BigQuery."""

    def __init__(self, table: str):
        """
        Initialize BigQuery writer.

        Args:
            table: BigQuery table reference
        """
        self.table = table
        self.bq_client = None

    def setup(self):
        """Set up BigQuery client."""
        self.bq_client = bigquery.Client()

    def process(self, element: Dict[str, Any], **kwargs) -> Iterator[Dict[str, Any]]:
        """
        Write data to BigQuery.

        Args:
            element: Processed message to write

        Yields:
            Message with write results
        """
        if not element['is_valid']:
            yield element
            return

        try:
            data = element['parsed_data']

            # Prepare row for BigQuery
            row = {
                'sensor_id': data.get('sensor_id'),
                'sensor_type': data.get('sensor_type'),
                'value': data.get('value'),
                'unit': data.get('unit'),
                'timestamp': data.get('timestamp'),
                'location': data.get('location'),
                'site_name': data.get('site_name'),
                'sensor_category': data.get('sensor_category'),
                'processed_at': data.get('processed_at'),
                'pipeline_version': data.get('pipeline_version'),
                'data_quality_score': data.get('data_quality_score')
            }

            # Insert row to BigQuery
            errors = self.bq_client.insert_rows_json(self.table, [row])

            if errors:
                logger.error(f"BigQuery insert errors: {errors}")
                element['is_valid'] = False
                element['error'] = f'BigQuery insert failed: {errors}'
            else:
                logger.info(f"Successfully wrote record to BigQuery: {row['sensor_id']}")

            yield element

        except Exception as e:
            logger.error(f"Error writing to BigQuery: {str(e)}")
            element['is_valid'] = False
            element['error'] = f'BigQuery write error: {str(e)}'
            yield element


class WriteToDeadLetterQueue(DoFn):
    """Write failed messages to dead letter queue."""

    def __init__(self, topic: str):
        """
        Initialize DLQ writer.

        Args:
            topic: Pub/Sub topic for dead letter queue
        """
        self.topic = topic

    def process(self, element: Dict[str, Any], **kwargs):
        """
        Write failed message to DLQ.

        Args:
            element: Failed message to write to DLQ
        """
        try:
            # Publish to dead letter topic
            # This would use Pub/Sub client to publish the message
            logger.info(f"Writing to dead letter queue: {element.get('error', 'Unknown error')}")

            # In a real implementation, you would:
            # from google.cloud import pubsub
            # publisher = pubsub.PublisherClient()
            # publisher.publish(self.topic, json.dumps(element).encode('utf-8'))

            yield element

        except Exception as e:
            logger.error(f"Error writing to dead letter queue: {str(e)}")
            # In production, you might want to handle this differently
            # as it indicates a critical failure
