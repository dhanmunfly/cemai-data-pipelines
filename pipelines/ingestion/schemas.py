"""
Data schemas and validation rules for the ingestion pipeline.

This module defines the data structures and validation schemas used
in the real-time OT data ingestion pipeline.
"""

from typing import Dict, Any, List, Optional
from datetime import datetime

try:
    from google.cloud import bigquery
except ImportError:
    # For development without Google Cloud dependencies
    bigquery = None


# BigQuery table schema for sensor data
SENSOR_DATA_SCHEMA = {
    'required_fields': {
        'sensor_id': {
            'type': 'string',
            'description': 'Unique identifier for the sensor'
        },
        'sensor_type': {
            'type': 'string',
            'description': 'Type of sensor (temperature, pressure, etc.)'
        },
        'value': {
            'type': 'float',
            'description': 'Measured value from the sensor',
            'min_value': -999999.0,
            'max_value': 999999.0
        },
        'unit': {
            'type': 'string',
            'description': 'Unit of measurement'
        },
        'timestamp': {
            'type': 'timestamp',
            'description': 'Timestamp when the measurement was taken'
        },
        'location': {
            'type': 'string',
            'description': 'Physical location of the sensor'
        }
    },
    'optional_fields': {
        'quality_indicator': {
            'type': 'string',
            'description': 'Data quality indicator'
        },
        'alarm_status': {
            'type': 'boolean',
            'description': 'Whether the sensor is in alarm state'
        },
        'maintenance_flag': {
            'type': 'boolean',
            'description': 'Whether the sensor is under maintenance'
        },
        'batch_id': {
            'type': 'string',
            'description': 'Batch or production run identifier'
        },
        'operator_notes': {
            'type': 'string',
            'description': 'Notes from plant operators'
        }
    }
}

# BigQuery table schema definition for BigQuery API
BIGQUERY_TABLE_SCHEMA = [
    bigquery.SchemaField('sensor_id', 'STRING', mode='REQUIRED'),
    bigquery.SchemaField('sensor_type', 'STRING', mode='REQUIRED'),
    bigquery.SchemaField('value', 'FLOAT64', mode='REQUIRED'),
    bigquery.SchemaField('unit', 'STRING', mode='REQUIRED'),
    bigquery.SchemaField('timestamp', 'TIMESTAMP', mode='REQUIRED'),
    bigquery.SchemaField('location', 'STRING', mode='REQUIRED'),
    bigquery.SchemaField('site_name', 'STRING', mode='NULLABLE'),
    bigquery.SchemaField('sensor_category', 'STRING', mode='NULLABLE'),
    bigquery.SchemaField('processed_at', 'TIMESTAMP', mode='NULLABLE'),
    bigquery.SchemaField('pipeline_version', 'STRING', mode='NULLABLE'),
    bigquery.SchemaField('data_quality_score', 'FLOAT64', mode='NULLABLE'),
    bigquery.SchemaField('quality_indicator', 'STRING', mode='NULLABLE'),
    bigquery.SchemaField('alarm_status', 'BOOL', mode='NULLABLE'),
    bigquery.SchemaField('maintenance_flag', 'BOOL', mode='NULLABLE'),
    bigquery.SchemaField('batch_id', 'STRING', mode='NULLABLE'),
    bigquery.SchemaField('operator_notes', 'STRING', mode='NULLABLE'),
]

# Validation rules for different sensor types
SENSOR_TYPE_VALIDATION = {
    'temperature': {
        'unit': ['Celsius', 'Fahrenheit', 'Kelvin'],
        'min_value': -273.15,  # Absolute zero
        'max_value': 1000.0
    },
    'pressure': {
        'unit': ['Pa', 'kPa', 'MPa', 'bar', 'psi'],
        'min_value': 0.0,
        'max_value': 1000000.0  # 1 GPa
    },
    'flow_rate': {
        'unit': ['m3/h', 'L/min', 'gal/min', 'kg/h'],
        'min_value': 0.0,
        'max_value': 100000.0
    },
    'vibration': {
        'unit': ['mm/s', 'g', 'm/s2'],
        'min_value': 0.0,
        'max_value': 1000.0
    },
    'level': {
        'unit': ['%', 'm', 'ft', 'L', 'gal'],
        'min_value': 0.0,
        'max_value': 100.0
    }
}

# Data quality thresholds
DATA_QUALITY_THRESHOLDS = {
    'min_quality_score': 0.8,
    'max_error_rate': 0.001,  # 0.1%
    'max_latency_seconds': 30,
    'min_uptime_percentage': 99.9
}

# Dead letter queue schema
DLQ_SCHEMA = {
    'original_message': 'string',
    'error': 'string',
    'timestamp': 'timestamp',
    'pipeline_stage': 'string',
    'retry_count': 'integer',
    'next_retry_at': 'timestamp'
}

# Monitoring metrics schema
MONITORING_METRICS = {
    'pipeline_name': 'string',
    'timestamp': 'timestamp',
    'records_processed': 'integer',
    'records_failed': 'integer',
    'processing_latency_ms': 'integer',
    'data_quality_score': 'float',
    'error_rate': 'float'
}

def validate_sensor_type(sensor_type: str, unit: str, value: float) -> Dict[str, Any]:
    """
    Validate sensor data against type-specific rules.

    Args:
        sensor_type: Type of sensor
        unit: Unit of measurement
        value: Measured value

    Returns:
        Dictionary with validation results
    """
    if sensor_type not in SENSOR_TYPE_VALIDATION:
        return {
            'valid': False,
            'error': f'Unknown sensor type: {sensor_type}'
        }

    rules = SENSOR_TYPE_VALIDATION[sensor_type]

    if unit not in rules['unit']:
        return {
            'valid': False,
            'error': f'Invalid unit {unit} for sensor type {sensor_type}'
        }

    if not (rules['min_value'] <= value <= rules['max_value']):
        return {
            'valid': False,
            'error': f'Value {value} out of range [{rules["min_value"]}, {rules["max_value"]}] for {sensor_type}'
        }

    return {'valid': True, 'error': None}

def get_sensor_metadata(sensor_id: str) -> Dict[str, Any]:
    """
    Get static metadata for a sensor.

    Args:
        sensor_id: Sensor identifier

    Returns:
        Dictionary with sensor metadata
    """
    # This would typically come from a database or configuration
    sensor_metadata = {
        'sensor_001': {
            'site_name': 'Cement Plant Alpha',
            'category': 'Environmental',
            'installation_date': '2023-01-15',
            'calibration_date': '2024-01-15',
            'maintenance_interval_days': 90
        },
        'sensor_002': {
            'site_name': 'Cement Plant Alpha',
            'category': 'Process',
            'installation_date': '2023-02-01',
            'calibration_date': '2024-02-01',
            'maintenance_interval_days': 60
        }
    }

    return sensor_metadata.get(sensor_id, {
        'site_name': 'Unknown',
        'category': 'General',
        'installation_date': None,
        'calibration_date': None,
        'maintenance_interval_days': 365
    })

def calculate_data_quality_score(data: Dict[str, Any]) -> float:
    """
    Calculate data quality score for a record.

    Args:
        data: Sensor data record

    Returns:
        Quality score between 0.0 and 1.0
    """
    score = 1.0

    # Check for missing required fields
    for field in SENSOR_DATA_SCHEMA['required_fields']:
        if field not in data or data[field] is None:
            score -= 0.2
            break

    # Check timestamp validity
    if 'timestamp' in data:
        try:
            timestamp = data['timestamp']
            if isinstance(timestamp, str):
                # Parse ISO timestamp
                datetime.fromisoformat(timestamp.replace('Z', '+00:00'))
            elif isinstance(timestamp, (int, float)):
                # Unix timestamp
                datetime.fromtimestamp(timestamp)
        except (ValueError, OSError):
            score -= 0.3

    # Check value range for numeric fields
    if 'value' in data and isinstance(data['value'], (int, float)):
        sensor_type = data.get('sensor_type')
        if sensor_type in SENSOR_TYPE_VALIDATION:
            rules = SENSOR_TYPE_VALIDATION[sensor_type]
            if not (rules['min_value'] <= data['value'] <= rules['max_value']):
                score -= 0.2

    # Check for reasonable timestamp (not too far in future/past)
    if 'timestamp' in data and isinstance(data['timestamp'], str):
        try:
            ts = datetime.fromisoformat(data['timestamp'].replace('Z', '+00:00'))
            now = datetime.utcnow()
            if abs((now - ts).total_seconds()) > 24 * 3600:  # More than 24 hours
                score -= 0.1
        except ValueError:
            score -= 0.1

    return max(0.0, score)
