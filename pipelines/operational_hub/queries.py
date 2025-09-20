"""
SQL queries for KPI calculations in the operational hub pipeline.

This module contains all the SQL queries used to calculate KPIs
from the BigQuery data warehouse for the operational dashboard.
"""

# KPI Queries for Operational Dashboard
KPI_QUERIES = {
    'overall_equipment_effectiveness': {
        'query': """
            SELECT
                'global' as location,
                AVG(availability * performance * quality) as value,
                'percentage' as unit,
                TIMESTAMP('{start_time}') as calculation_time,
                TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(timestamp), MINUTE) as data_freshness_minutes
            FROM (
                SELECT
                    timestamp,
                    -- Availability: actual production time / planned production time
                    CASE WHEN planned_downtime = 0 THEN 1.0
                         ELSE 1.0 - (planned_downtime / (planned_downtime + actual_runtime)) END as availability,

                    -- Performance: actual output / theoretical maximum output
                    CASE WHEN theoretical_max_output = 0 THEN 1.0
                         ELSE actual_output / theoretical_max_output END as performance,

                    -- Quality: good products / total products
                    CASE WHEN total_products = 0 THEN 1.0
                         ELSE good_products / total_products END as quality

                FROM `{project}.{dataset}.sensor_data`
                WHERE timestamp BETWEEN '{start_time}' AND '{end_time}'
                AND sensor_type IN ('production_rate', 'quality_metric', 'downtime')
            )
        """,
        'schema': {
            'category': 'efficiency',
            'fields': {
                'value': {'type': 'float', 'transform': 'percentage'},
                'unit': {'type': 'string'},
                'calculation_time': {'type': 'timestamp'},
                'data_freshness_minutes': {'type': 'integer'}
            }
        }
    },

    'production_throughput': {
        'query': """
            SELECT
                location,
                AVG(production_rate) as value,
                'tons/hour' as unit,
                TIMESTAMP('{start_time}') as calculation_time,
                TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(timestamp), MINUTE) as data_freshness_minutes
            FROM `{project}.{dataset}.sensor_data`
            WHERE timestamp BETWEEN '{start_time}' AND '{end_time}'
            AND sensor_type = 'production_rate'
            GROUP BY location
        """,
        'schema': {
            'category': 'production',
            'fields': {
                'location': {'type': 'string'},
                'value': {'type': 'float'},
                'unit': {'type': 'string'},
                'calculation_time': {'type': 'timestamp'},
                'data_freshness_minutes': {'type': 'integer'}
            }
        }
    },

    'energy_consumption': {
        'query': """
            SELECT
                'global' as location,
                SUM(energy_kwh) / COUNT(DISTINCT timestamp) as value,
                'kWh/hour' as unit,
                TIMESTAMP('{start_time}') as calculation_time,
                TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(timestamp), MINUTE) as data_freshness_minutes
            FROM `{project}.{dataset}.sensor_data`
            WHERE timestamp BETWEEN '{start_time}' AND '{end_time}'
            AND sensor_type = 'energy_consumption'
        """,
        'schema': {
            'category': 'sustainability',
            'fields': {
                'value': {'type': 'float'},
                'unit': {'type': 'string'},
                'calculation_time': {'type': 'timestamp'},
                'data_freshness_minutes': {'type': 'integer'}
            }
        }
    },

    'equipment_health_score': {
        'query': """
            SELECT
                location,
                AVG(CASE
                    WHEN vibration_level > 10 THEN 0.5
                    WHEN vibration_level > 5 THEN 0.8
                    WHEN temperature > 80 THEN 0.7
                    ELSE 1.0
                END) as value,
                'health_score' as unit,
                TIMESTAMP('{start_time}') as calculation_time,
                TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(timestamp), MINUTE) as data_freshness_minutes
            FROM `{project}.{dataset}.sensor_data`
            WHERE timestamp BETWEEN '{start_time}' AND '{end_time}'
            AND sensor_type IN ('vibration', 'temperature')
            GROUP BY location
        """,
        'schema': {
            'category': 'maintenance',
            'fields': {
                'location': {'type': 'string'},
                'value': {'type': 'float', 'transform': 'percentage'},
                'unit': {'type': 'string'},
                'calculation_time': {'type': 'timestamp'},
                'data_freshness_minutes': {'type': 'integer'}
            }
        }
    },

    'quality_yield_rate': {
        'query': """
            SELECT
                'global' as location,
                AVG(CASE WHEN total_batches = 0 THEN 0
                        ELSE good_batches / total_batches END) as value,
                'percentage' as unit,
                TIMESTAMP('{start_time}') as calculation_time,
                TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(timestamp), MINUTE) as data_freshness_minutes
            FROM (
                SELECT
                    COUNT(*) as total_batches,
                    COUNTIF(quality_score >= 0.95) as good_batches
                FROM `{project}.{dataset}.sensor_data`
                WHERE timestamp BETWEEN '{start_time}' AND '{end_time}'
                AND sensor_type = 'quality_score'
                GROUP BY EXTRACT(HOUR FROM timestamp)
            )
        """,
        'schema': {
            'category': 'quality',
            'fields': {
                'value': {'type': 'float', 'transform': 'percentage'},
                'unit': {'type': 'string'},
                'calculation_time': {'type': 'timestamp'},
                'data_freshness_minutes': {'type': 'integer'}
            }
        }
    },

    'inventory_levels': {
        'query': """
            SELECT
                location,
                AVG(current_level) as value,
                'percentage' as unit,
                TIMESTAMP('{start_time}') as calculation_time,
                TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(timestamp), MINUTE) as data_freshness_minutes
            FROM `{project}.{dataset}.sensor_data`
            WHERE timestamp BETWEEN '{start_time}' AND '{end_time}'
            AND sensor_type = 'inventory_level'
            GROUP BY location
        """,
        'schema': {
            'category': 'inventory',
            'fields': {
                'location': {'type': 'string'},
                'value': {'type': 'float'},
                'unit': {'type': 'string'},
                'calculation_time': {'type': 'timestamp'},
                'data_freshness_minutes': {'type': 'integer'}
            }
        }
    },

    'safety_incidents': {
        'query': """
            SELECT
                'global' as location,
                COUNT(*) as value,
                'incidents' as unit,
                TIMESTAMP('{start_time}') as calculation_time,
                TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(timestamp), MINUTE) as data_freshness_minutes
            FROM `{project}.{dataset}.sensor_data`
            WHERE timestamp BETWEEN '{start_time}' AND '{end_time}'
            AND sensor_type = 'safety_incident'
            AND incident_severity > 0
        """,
        'schema': {
            'category': 'safety',
            'fields': {
                'value': {'type': 'integer'},
                'unit': {'type': 'string'},
                'calculation_time': {'type': 'timestamp'},
                'data_freshness_minutes': {'type': 'integer'}
            }
        }
    },

    'environmental_emissions': {
        'query': """
            SELECT
                'global' as location,
                AVG(co2_level) as value,
                'ppm' as unit,
                TIMESTAMP('{start_time}') as calculation_time,
                TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(timestamp), MINUTE) as data_freshness_minutes
            FROM `{project}.{dataset}.sensor_data`
            WHERE timestamp BETWEEN '{start_time}' AND '{end_time}'
            AND sensor_type = 'environmental_monitor'
            AND parameter_type = 'CO2'
        """,
        'schema': {
            'category': 'environmental',
            'fields': {
                'value': {'type': 'float'},
                'unit': {'type': 'string'},
                'calculation_time': {'type': 'timestamp'},
                'data_freshness_minutes': {'type': 'integer'}
            }
        }
    },

    'maintenance_backlog': {
        'query': """
            SELECT
                location,
                COUNT(*) as value,
                'work_orders' as unit,
                TIMESTAMP('{start_time}') as calculation_time,
                TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(timestamp), MINUTE) as data_freshness_minutes
            FROM `{project}.{dataset}.sensor_data`
            WHERE timestamp BETWEEN '{start_time}' AND '{end_time}'
            AND sensor_type = 'maintenance_status'
            AND status = 'pending'
            GROUP BY location
        """,
        'schema': {
            'category': 'maintenance',
            'fields': {
                'location': {'type': 'string'},
                'value': {'type': 'integer'},
                'unit': {'type': 'string'},
                'calculation_time': {'type': 'timestamp'},
                'data_freshness_minutes': {'type': 'integer'}
            }
        }
    },

    'cost_per_ton': {
        'query': """
            SELECT
                'global' as location,
                AVG(total_cost / production_volume) as value,
                'USD/ton' as unit,
                TIMESTAMP('{start_time}') as calculation_time,
                TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(timestamp), MINUTE) as data_freshness_minutes
            FROM `{project}.{dataset}.sensor_data`
            WHERE timestamp BETWEEN '{start_time}' AND '{end_time}'
            AND sensor_type IN ('cost_tracking', 'production_rate')
            AND production_volume > 0
        """,
        'schema': {
            'category': 'cost',
            'fields': {
                'value': {'type': 'float', 'transform': 'round', 'precision': 2},
                'unit': {'type': 'string'},
                'calculation_time': {'type': 'timestamp'},
                'data_freshness_minutes': {'type': 'integer'}
            }
        }
    }
}

# Additional utility queries
UTILITY_QUERIES = {
    'data_health_check': """
        SELECT
            COUNT(*) as total_records,
            COUNTIF(timestamp IS NULL) as null_timestamps,
            COUNTIF(value IS NULL) as null_values,
            AVG(TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), timestamp, MINUTE)) as avg_data_age_minutes
        FROM `{project}.{dataset}.sensor_data`
        WHERE timestamp > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
    """,

    'pipeline_performance': """
        SELECT
            sensor_type,
            COUNT(*) as record_count,
            AVG(value) as avg_value,
            MIN(value) as min_value,
            MAX(value) as max_value
        FROM `{project}.{dataset}.sensor_data`
        WHERE timestamp > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
        GROUP BY sensor_type
        ORDER BY record_count DESC
    """
}

# Query templates for dynamic KPI creation
KPI_TEMPLATES = {
    'average_sensor_value': """
        SELECT
            '{location}' as location,
            AVG(value) as value,
            '{unit}' as unit,
            TIMESTAMP('{start_time}') as calculation_time,
            TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(timestamp), MINUTE) as data_freshness_minutes
        FROM `{project}.{dataset}.sensor_data`
        WHERE timestamp BETWEEN '{start_time}' AND '{end_time}'
        AND sensor_type = '{sensor_type}'
        {location_filter}
    """,

    'threshold_exceedance': """
        SELECT
            '{location}' as location,
            COUNT(*) as value,
            'exceedances' as unit,
            TIMESTAMP('{start_time}') as calculation_time,
            TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(timestamp), MINUTE) as data_freshness_minutes
        FROM `{project}.{dataset}.sensor_data`
        WHERE timestamp BETWEEN '{start_time}' AND '{end_time}'
        AND sensor_type = '{sensor_type}'
        AND value > {threshold}
        {location_filter}
    """
}

def get_kpi_query(kpi_name: str, start_time: str, end_time: str,
                  project: str, dataset: str, **kwargs) -> str:
    """
    Generate a KPI query with parameters.

    Args:
        kpi_name: Name of the KPI to generate query for
        start_time: Start time for the query window
        end_time: End time for the query window
        project: BigQuery project ID
        dataset: BigQuery dataset name
        **kwargs: Additional parameters for query generation

    Returns:
        Formatted SQL query string
    """
    if kpi_name not in KPI_QUERIES:
        raise ValueError(f"Unknown KPI: {kpi_name}")

    query_info = KPI_QUERIES[kpi_name]

    # Format the query with parameters
    query = query_info['query'].format(
        start_time=start_time,
        end_time=end_time,
        project=project,
        dataset=dataset,
        **kwargs
    )

    return query

def validate_kpi_data(kpi_data: dict) -> dict:
    """
    Validate KPI data for consistency and quality.

    Args:
        kpi_data: Raw KPI data from BigQuery

    Returns:
        Validation results and metadata
    """
    validation_result = {
        'is_valid': True,
        'warnings': [],
        'errors': []
    }

    # Check for required fields
    required_fields = ['kpi_name', 'value', 'calculation_time']
    for field in required_fields:
        if field not in kpi_data or kpi_data[field] is None:
            validation_result['errors'].append(f"Missing required field: {field}")
            validation_result['is_valid'] = False

    # Check data types
    if 'value' in kpi_data:
        try:
            float(kpi_data['value'])
        except (ValueError, TypeError):
            validation_result['errors'].append("Invalid value type")
            validation_result['is_valid'] = False

    # Check timestamp format
    if 'calculation_time' in kpi_data:
        try:
            from datetime import datetime
            datetime.fromisoformat(kpi_data['calculation_time'].replace('Z', '+00:00'))
        except ValueError:
            validation_result['errors'].append("Invalid timestamp format")
            validation_result['is_valid'] = False

    # Check for reasonable values
    if 'value' in kpi_data and isinstance(kpi_data['value'], (int, float)):
        value = float(kpi_data['value'])
        kpi_name = kpi_data.get('kpi_name', '')

        # KPI-specific validation
        if 'percentage' in kpi_data.get('unit', '') and not (0 <= value <= 100):
            validation_result['warnings'].append("Percentage value outside normal range")
        elif 'temperature' in kpi_name.lower() and (value < -50 or value > 200):
            validation_result['warnings'].append("Temperature value outside normal range")
        elif 'pressure' in kpi_name.lower() and value < 0:
            validation_result['warnings'].append("Pressure value is negative")

    return validation_result
