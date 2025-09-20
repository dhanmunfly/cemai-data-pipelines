"""
Unit tests for data transformation functions.
"""

import unittest
from datetime import datetime
from unittest.mock import Mock, patch

from pipelines.ingestion.transforms import (
    ParseJsonMessage,
    ValidateMessage,
    TransformDataTypes,
    EnrichWithMetadata
)
from pipelines.ingestion.schemas import SENSOR_DATA_SCHEMA


class TestParseJsonMessage(unittest.TestCase):
    """Test JSON message parsing."""

    def setUp(self):
        self.transform = ParseJsonMessage()

    def test_valid_json_message(self):
        """Test parsing of valid JSON message."""
        test_message = b'{"sensor_id": "S001", "value": 23.5, "unit": "Celsius"}'

        results = list(self.transform.process(test_message))

        self.assertEqual(len(results), 1)
        result = results[0]
        self.assertTrue(result['is_valid'])
        self.assertEqual(result['parsed_data']['sensor_id'], 'S001')
        self.assertEqual(result['parsed_data']['value'], 23.5)

    def test_invalid_json_message(self):
        """Test parsing of invalid JSON message."""
        test_message = b'{"invalid": json}'

        results = list(self.transform.process(test_message))

        self.assertEqual(len(results), 1)
        result = results[0]
        self.assertFalse(result['is_valid'])
        self.assertIn('JSON parse error', result['error'])


class TestValidateMessage(unittest.TestCase):
    """Test message validation."""

    def setUp(self):
        self.transform = ValidateMessage(SENSOR_DATA_SCHEMA)

    def test_valid_message(self):
        """Test validation of valid message."""
        test_element = {
            'original_message': '{"sensor_id": "S001", "sensor_type": "temperature", "value": 23.5, "unit": "Celsius", "timestamp": "2024-01-01T00:00:00Z", "location": "plant_a"}',
            'parsed_data': {
                'sensor_id': 'S001',
                'sensor_type': 'temperature',
                'value': 23.5,
                'unit': 'Celsius',
                'timestamp': '2024-01-01T00:00:00Z',
                'location': 'plant_a'
            },
            'processing_timestamp': datetime.utcnow().isoformat(),
            'is_valid': True,
            'error': None
        }

        results = list(self.transform.process(test_element))

        self.assertEqual(len(results), 1)
        result = results[0]
        self.assertTrue(result['is_valid'])

    def test_missing_required_field(self):
        """Test validation with missing required field."""
        test_element = {
            'original_message': '{"sensor_type": "temperature", "value": 23.5}',
            'parsed_data': {
                'sensor_type': 'temperature',
                'value': 23.5
            },
            'processing_timestamp': datetime.utcnow().isoformat(),
            'is_valid': True,
            'error': None
        }

        results = list(self.transform.process(test_element))

        self.assertEqual(len(results), 1)
        result = results[0]
        self.assertFalse(result['is_valid'])
        self.assertIn('Missing required field', result['error'])


class TestTransformDataTypes(unittest.TestCase):
    """Test data type transformation."""

    def setUp(self):
        self.transform = TransformDataTypes()

    def test_timestamp_transformation(self):
        """Test Unix timestamp to ISO format conversion."""
        test_element = {
            'is_valid': True,
            'parsed_data': {
                'timestamp': 1704067200,  # 2024-01-01 00:00:00 UTC
                'value': '23.5'
            }
        }

        results = list(self.transform.process(test_element))

        self.assertEqual(len(results), 1)
        result = results[0]
        self.assertTrue(result['is_valid'])
        # Check that timestamp was converted to ISO format
        self.assertIn('2024-01-01', result['parsed_data']['timestamp'])

    def test_numeric_conversion(self):
        """Test string to numeric conversion."""
        test_element = {
            'is_valid': True,
            'parsed_data': {
                'value': '23.5',
                'temperature': '25'
            }
        }

        results = list(self.transform.process(test_element))

        self.assertEqual(len(results), 1)
        result = results[0]
        self.assertTrue(result['is_valid'])
        # Check that string values were converted to numeric
        self.assertIsInstance(result['parsed_data']['value'], float)
        self.assertIsInstance(result['parsed_data']['temperature'], int)


class TestEnrichWithMetadata(unittest.TestCase):
    """Test data enrichment with metadata."""

    def setUp(self):
        self.transform = EnrichWithMetadata()

    def test_enrichment_with_valid_data(self):
        """Test metadata enrichment with valid data."""
        test_element = {
            'is_valid': True,
            'parsed_data': {
                'sensor_id': 'S001',
                'sensor_type': 'temperature',
                'location': 'plant_a',
                'value': 23.5
            }
        }

        results = list(self.transform.process(test_element))

        self.assertEqual(len(results), 1)
        result = results[0]
        self.assertTrue(result['is_valid'])
        # Check that metadata was added
        self.assertIn('site_name', result['parsed_data'])
        self.assertIn('sensor_category', result['parsed_data'])

    def test_enrichment_with_unknown_location(self):
        """Test metadata enrichment with unknown location."""
        test_element = {
            'is_valid': True,
            'parsed_data': {
                'sensor_id': 'S001',
                'sensor_type': 'temperature',
                'location': 'unknown_location',
                'value': 23.5
            }
        }

        results = list(self.transform.process(test_element))

        self.assertEqual(len(results), 1)
        result = results[0]
        self.assertTrue(result['is_valid'])
        # Check that default metadata was used
        self.assertEqual(result['parsed_data']['site_name'], 'Unknown Site')


if __name__ == '__main__':
    unittest.main()
