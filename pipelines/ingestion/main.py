#!/usr/bin/env python3
"""
Real-time OT Data Ingestion Pipeline
Historian-to-BigQuery Pipeline Implementation

This module implements the main streaming pipeline for ingesting real-time
operational technology data from on-premise systems to Google Cloud BigQuery.
"""

import argparse
import logging
import sys
from datetime import datetime
from typing import Dict, Any, Optional

import apache_beam as beam
from apache_beam import Pipeline, DoFn, ParDo, WindowInto, window
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.transforms.util import BatchElements

from .transforms import (
    ParseJsonMessage,
    ValidateMessage,
    TransformDataTypes,
    EnrichWithMetadata,
    WriteToBigQuery,
    WriteToDeadLetterQueue
)
from .schemas import SENSOR_DATA_SCHEMA


class IngestionPipelineOptions(PipelineOptions):
    """Pipeline options for the ingestion pipeline."""

    @classmethod
    def _add_argparse_args(cls, parser):
        parser.add_argument(
            '--input_topic',
            required=True,
            help='Pub/Sub topic to read messages from'
        )
        parser.add_argument(
            '--output_table',
            required=True,
            help='BigQuery table to write processed data to'
        )
        parser.add_argument(
            '--dead_letter_topic',
            required=True,
            help='Pub/Sub topic for failed messages'
        )
        parser.add_argument(
            '--window_size',
            type=int,
            default=60,
            help='Window size in seconds for batching'
        )
        parser.add_argument(
            '--allowed_lateness',
            type=int,
            default=300,
            help='Allowed lateness in seconds for late data'
        )


def create_pipeline(options: IngestionPipelineOptions) -> Pipeline:
    """
    Create and configure the data ingestion pipeline.

    Args:
        options: Pipeline configuration options

    Returns:
        Configured Apache Beam pipeline
    """

    pipeline = beam.Pipeline(options=options)

    # Read from Pub/Sub
    messages = pipeline | 'ReadFromPubSub' >> beam.io.ReadFromPubSub(
        topic=options.input_topic,
        with_attributes=True
    )

    # Process messages
    processed_data = (messages
        | 'ParseJson' >> ParDo(ParseJsonMessage())
        | 'ValidateSchema' >> ParDo(ValidateMessage(SENSOR_DATA_SCHEMA))
        | 'Window' >> WindowInto(
            window.FixedWindows(options.window_size),
            allowed_lateness=options.allowed_lateness
        )
    )

    # Handle successful processing
    valid_data = (processed_data
        | 'FilterValid' >> beam.Filter(lambda x: x['is_valid'])
        | 'TransformData' >> ParDo(TransformDataTypes())
        | 'EnrichData' >> ParDo(EnrichWithMetadata())
        | 'WriteToBigQuery' >> ParDo(WriteToBigQuery(options.output_table))
    )

    # Handle failed processing (dead letter queue)
    failed_data = (processed_data
        | 'FilterInvalid' >> beam.Filter(lambda x: not x['is_valid'])
        | 'PrepareForDLQ' >> ParDo(lambda x: {
            'original_message': x['original_message'],
            'error': x['error'],
            'timestamp': datetime.utcnow().isoformat(),
            'pipeline_stage': 'validation'
        })
        | 'WriteToDLQ' >> ParDo(WriteToDeadLetterQueue(options.dead_letter_topic))
    )

    return pipeline


def run_pipeline(argv: Optional[list] = None) -> int:
    """
    Main entry point for running the ingestion pipeline.

    Args:
        argv: Command line arguments

    Returns:
        Exit code (0 for success, non-zero for failure)
    """
    if argv is None:
        argv = sys.argv[1:]

    parser = argparse.ArgumentParser(
        description='CemAI Real-time OT Data Ingestion Pipeline'
    )

    # Add pipeline options
    args, pipeline_args = parser.parse_known_args(argv)

    # Parse pipeline options
    options = IngestionPipelineOptions(pipeline_args)

    # Configure logging
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )

    logger = logging.getLogger(__name__)
    logger.info("Starting CemAI Data Ingestion Pipeline")
    logger.info(f"Input topic: {options.input_topic}")
    logger.info(f"Output table: {options.output_table}")
    logger.info(f"Dead letter topic: {options.dead_letter_topic}")

    try:
        # Create and run pipeline
        pipeline = create_pipeline(options)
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
