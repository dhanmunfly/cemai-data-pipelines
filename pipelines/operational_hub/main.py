#!/usr/bin/env python3
"""
Operational Data Hub Pipeline
BigQuery-to-AlloyDB Pipeline Implementation

This module implements the scheduled pipeline for populating the operational
database with real-time KPI data for the Control Tower dashboard.
"""

import argparse
import logging
import sys
from datetime import datetime, timedelta
from typing import Dict, Any, Optional, List

import apache_beam as beam
from apache_beam import Pipeline, DoFn, ParDo, Map
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions

from .queries import KPI_QUERIES


class OperationalHubOptions(PipelineOptions):
    """Pipeline options for the operational hub pipeline."""

    @classmethod
    def _add_argparse_args(cls, parser):
        parser.add_argument(
            '--source_project',
            required=True,
            help='BigQuery source project ID'
        )
        parser.add_argument(
            '--source_dataset',
            required=True,
            help='BigQuery source dataset'
        )
        parser.add_argument(
            '--alloydb_instance',
            required=True,
            help='AlloyDB instance connection string'
        )
        parser.add_argument(
            '--alloydb_database',
            required=True,
            help='AlloyDB database name'
        )
        parser.add_argument(
            '--alloydb_table',
            required=True,
            help='AlloyDB table name'
        )
        parser.add_argument(
            '--lookback_minutes',
            type=int,
            default=5,
            help='Lookback window in minutes for KPI calculation'
        )
        parser.add_argument(
            '--schedule_interval',
            type=int,
            default=1,
            help='Schedule interval in minutes'
        )


def create_kpi_pipeline(options: OperationalHubOptions) -> Pipeline:
    """
    Create and configure the operational data hub pipeline.

    Args:
        options: Pipeline configuration options

    Returns:
        Configured Apache Beam pipeline
    """

    pipeline = beam.Pipeline(options=options)

    # Calculate time window
    end_time = datetime.utcnow()
    start_time = end_time - timedelta(minutes=options.lookback_minutes)

    # Process each KPI type
    kpi_results = []

    for kpi_name, query_info in KPI_QUERIES.items():
        kpi_data = (pipeline
            | f'Read_{kpi_name}' >> beam.io.ReadFromBigQuery(
                query=query_info['query'].format(
                    start_time=start_time.isoformat(),
                    end_time=end_time.isoformat()
                ),
                project=options.source_project,
                use_standard_sql=True
            )
            | f'Process_{kpi_name}' >> ParDo(
                ProcessKPI(kpi_name, query_info['schema'])
            )
        )
        kpi_results.append(kpi_data)

    # Merge all KPI data
    merged_kpis = (kpi_results
        | 'FlattenKPIs' >> beam.Flatten()
        | 'WindowByKey' >> beam.WindowInto(beam.window.GlobalWindows())
        | 'GroupByKey' >> beam.GroupByKey()
        | 'FormatForAlloyDB' >> ParDo(FormatAlloyDBInserts())
    )

    # Write to AlloyDB
    (merged_kpis
        | 'WriteToAlloyDB' >> ParDo(
            WriteToAlloyDB(
                options.alloydb_instance,
                options.alloydb_database,
                options.alloydb_table
            )
        )
    )

    return pipeline


class ProcessKPI(DoFn):
    """Process KPI data from BigQuery."""

    def __init__(self, kpi_name: str, schema: Dict[str, Any]):
        """
        Initialize KPI processor.

        Args:
            kpi_name: Name of the KPI
            schema: Schema definition for the KPI
        """
        self.kpi_name = kpi_name
        self.schema = schema

    def process(self, element: Dict[str, Any], **kwargs) -> List[Dict[str, Any]]:
        """
        Process KPI record.

        Args:
            element: Raw KPI data from BigQuery

        Yields:
            Processed KPI records
        """
        try:
            # Add KPI metadata
            processed_record = {
                'kpi_name': self.kpi_name,
                'kpi_category': self.schema.get('category', 'general'),
                'calculation_time': datetime.utcnow().isoformat(),
                'lookback_minutes': element.get('lookback_minutes', 5),
                'data_freshness_minutes': element.get('data_freshness', 0)
            }

            # Process each field according to schema
            for field_name, field_info in self.schema['fields'].items():
                if field_name in element:
                    value = element[field_name]

                    # Apply transformations if specified
                    if 'transform' in field_info:
                        if field_info['transform'] == 'round':
                            value = round(float(value), field_info.get('precision', 2))
                        elif field_info['transform'] == 'percentage':
                            value = float(value) * 100

                    processed_record[field_name] = value

            yield processed_record

        except Exception as e:
            logging.error(f"Error processing KPI {self.kpi_name}: {str(e)}")
            yield {
                'kpi_name': self.kpi_name,
                'error': str(e),
                'error_timestamp': datetime.utcnow().isoformat(),
                'is_error': True
            }


class FormatAlloyDBInserts(DoFn):
    """Format data for AlloyDB upsert operations."""

    def process(self, element: tuple, **kwargs) -> List[Dict[str, Any]]:
        """
        Format KPI data for AlloyDB operations.

        Args:
            element: Grouped KPI data (key, [values])

        Yields:
            Formatted records for AlloyDB
        """
        try:
            kpi_name, records = element

            # Take the most recent record for each KPI
            valid_records = [r for r in records if not r.get('is_error', False)]

            if not valid_records:
                logging.warning(f"No valid records for KPI: {kpi_name}")
                return

            latest_record = max(valid_records, key=lambda x: x.get('calculation_time', ''))

            # Format for AlloyDB upsert
            alloydb_record = {
                'kpi_id': f"{kpi_name}_{latest_record.get('location', 'global')}",
                'kpi_name': kpi_name,
                'kpi_value': latest_record.get('value'),
                'kpi_unit': latest_record.get('unit', ''),
                'kpi_category': latest_record.get('kpi_category', 'general'),
                'location': latest_record.get('location', 'global'),
                'calculation_time': latest_record.get('calculation_time'),
                'data_freshness_minutes': latest_record.get('data_freshness_minutes', 0),
                'last_updated': datetime.utcnow().isoformat(),
                'pipeline_version': '1.0.0'
            }

            yield alloydb_record

        except Exception as e:
            logging.error(f"Error formatting AlloyDB record for {kpi_name}: {str(e)}")
            yield {
                'kpi_name': kpi_name,
                'error': str(e),
                'error_timestamp': datetime.utcnow().isoformat(),
                'is_error': True
            }


class WriteToAlloyDB(DoFn):
    """Write KPI data to AlloyDB."""

    def __init__(self, instance: str, database: str, table: str):
        """
        Initialize AlloyDB writer.

        Args:
            instance: AlloyDB instance connection string
            database: Database name
            table: Table name
        """
        self.instance = instance
        self.database = database
        self.table = table

    def setup(self):
        """Set up database connection."""
        try:
            import psycopg2
            self.connection = psycopg2.connect(
                host=self.instance,
                database=self.database,
                user='postgres',  # In production, use IAM authentication
                sslmode='require'
            )
            self.connection.autocommit = False
        except ImportError:
            logging.error("psycopg2 not available. Install with: pip install psycopg2-binary")
            self.connection = None
        except Exception as e:
            logging.error(f"Failed to connect to AlloyDB: {str(e)}")
            self.connection = None

    def process(self, element: Dict[str, Any], **kwargs):
        """
        Write record to AlloyDB.

        Args:
            element: Formatted record to write
        """
        if not self.connection:
            logging.error("No database connection available")
            return

        if element.get('is_error', False):
            logging.warning(f"Skipping error record: {element.get('error', 'Unknown error')}")
            return

        try:
            with self.connection.cursor() as cursor:
                # Perform upsert operation
                upsert_query = f"""
                    INSERT INTO {self.table} (
                        kpi_id, kpi_name, kpi_value, kpi_unit, kpi_category,
                        location, calculation_time, data_freshness_minutes,
                        last_updated, pipeline_version
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (kpi_id)
                    DO UPDATE SET
                        kpi_value = EXCLUDED.kpi_value,
                        kpi_unit = EXCLUDED.kpi_unit,
                        calculation_time = EXCLUDED.calculation_time,
                        data_freshness_minutes = EXCLUDED.data_freshness_minutes,
                        last_updated = EXCLUDED.last_updated,
                        pipeline_version = EXCLUDED.pipeline_version
                """

                cursor.execute(upsert_query, (
                    element['kpi_id'],
                    element['kpi_name'],
                    element['kpi_value'],
                    element['kpi_unit'],
                    element['kpi_category'],
                    element['location'],
                    element['calculation_time'],
                    element['data_freshness_minutes'],
                    element['last_updated'],
                    element['pipeline_version']
                ))

            self.connection.commit()
            logging.info(f"Successfully wrote KPI to AlloyDB: {element['kpi_name']}")

        except Exception as e:
            logging.error(f"Error writing to AlloyDB: {str(e)}")
            if self.connection:
                self.connection.rollback()


def run_pipeline(argv: Optional[list] = None) -> int:
    """
    Main entry point for running the operational hub pipeline.

    Args:
        argv: Command line arguments

    Returns:
        Exit code (0 for success, non-zero for failure)
    """
    if argv is None:
        argv = sys.argv[1:]

    parser = argparse.ArgumentParser(
        description='CemAI Operational Data Hub Pipeline'
    )

    # Add pipeline options
    args, pipeline_args = parser.parse_known_args(argv)

    # Parse pipeline options
    options = OperationalHubOptions(pipeline_args)

    # Configure logging
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )

    logger = logging.getLogger(__name__)
    logger.info("Starting CemAI Operational Data Hub Pipeline")
    logger.info(f"Source dataset: {options.source_dataset}")
    logger.info(f"AlloyDB instance: {options.alloydb_instance}")
    logger.info(f"Schedule interval: {options.schedule_interval} minutes")

    try:
        # Create and run pipeline
        pipeline = create_kpi_pipeline(options)
        result = pipeline.run()
        result.wait_until_finish()

        logger.info("Pipeline completed successfully")
        return 0

    except Exception as e:
        logger.error(f"Pipeline failed with error: {str(e)}")
        logger.exception("Full exception details:")
        return 1


if __name__ == '__main__':
    sys.exit(run_pipeline())
