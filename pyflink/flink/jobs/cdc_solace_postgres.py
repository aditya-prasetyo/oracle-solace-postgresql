#!/usr/bin/env python3
"""
CDC Pipeline: Solace -> PyFlink -> PostgreSQL

Consumes CDC events from Solace queue and writes to PostgreSQL.
"""

import os
import json
import logging
from datetime import datetime
from typing import Dict, Any, Optional

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.jdbc import JdbcSink, JdbcConnectionOptions, JdbcExecutionOptions
from pyflink.common import Types, Row
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream.functions import MapFunction, FilterFunction
from pyflink.common.watermark_strategy import WatermarkStrategy

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class CDCEvent:
    """Represents a parsed CDC event."""

    def __init__(self, raw_event: str):
        self.raw = raw_event
        self.data = json.loads(raw_event)
        self.operation = self._get_operation()
        self.table = self._get_table()
        self.before = self.data.get('before')
        self.after = self.data.get('after')
        self.timestamp = self._get_timestamp()

    def _get_operation(self) -> str:
        op = self.data.get('op', 'u')
        op_map = {'c': 'INSERT', 'u': 'UPDATE', 'd': 'DELETE', 'r': 'SNAPSHOT'}
        return op_map.get(op, 'UNKNOWN')

    def _get_table(self) -> str:
        source = self.data.get('source', {})
        schema = source.get('schema', 'unknown')
        table = source.get('table', 'unknown')
        return f"{schema}.{table}"

    def _get_timestamp(self) -> datetime:
        ts_ms = self.data.get('ts_ms', 0)
        return datetime.fromtimestamp(ts_ms / 1000)

    def get_payload(self) -> Optional[Dict[str, Any]]:
        """Get the relevant payload based on operation."""
        if self.operation == 'DELETE':
            return self.before
        return self.after


class ParseCDCEvent(MapFunction):
    """Parse raw JSON CDC events."""

    def map(self, value: str) -> Row:
        try:
            event = CDCEvent(value)
            payload = event.get_payload() or {}

            return Row(
                id=payload.get('ID'),
                event_type=payload.get('EVENT_TYPE'),
                payload=json.dumps(payload.get('PAYLOAD')) if payload.get('PAYLOAD') else None,
                status=payload.get('STATUS'),
                created_at=payload.get('CREATED_AT'),
                updated_at=payload.get('UPDATED_AT'),
                cdc_operation=event.operation,
                cdc_timestamp=event.timestamp.isoformat(),
                source_table=event.table
            )
        except Exception as e:
            logger.error(f"Failed to parse CDC event: {e}")
            return Row(
                id=None,
                event_type='PARSE_ERROR',
                payload=value[:1000],
                status='ERROR',
                created_at=None,
                updated_at=None,
                cdc_operation='ERROR',
                cdc_timestamp=datetime.now().isoformat(),
                source_table='unknown'
            )


class FilterValidEvents(FilterFunction):
    """Filter out invalid/error events."""

    def filter(self, value: Row) -> bool:
        return value.id is not None and value.cdc_operation != 'ERROR'


def create_solace_source(env: StreamExecutionEnvironment, config: Dict[str, str]):
    """
    Create Solace source using custom receiver.

    Note: PyFlink doesn't have native Solace connector.
    Options:
    1. Use JMS connector with Solace JMS
    2. Use custom source function
    3. Use file/socket for POC
    """
    # For POC: Using socket source (Solace events forwarded via netcat)
    # Production: Implement custom Solace source or use Kafka bridge

    socket_host = config.get('SOCKET_HOST', 'localhost')
    socket_port = int(config.get('SOCKET_PORT', '9999'))

    logger.info(f"Creating socket source: {socket_host}:{socket_port}")

    return env.socket_text_stream(socket_host, socket_port)


def create_jdbc_sink(config: Dict[str, str]):
    """Create PostgreSQL JDBC sink."""

    jdbc_url = f"jdbc:postgresql://{config['POSTGRES_HOST']}:{config['POSTGRES_PORT']}/{config['POSTGRES_DB']}"

    type_info = Types.ROW([
        Types.LONG(),        # id
        Types.STRING(),      # event_type
        Types.STRING(),      # payload
        Types.STRING(),      # status
        Types.STRING(),      # created_at
        Types.STRING(),      # updated_at
        Types.STRING(),      # cdc_operation
        Types.STRING(),      # cdc_timestamp
        Types.STRING()       # source_table (for logging, not inserted)
    ])

    # Upsert SQL
    sql = """
        INSERT INTO target.events (id, event_type, payload, status, created_at, updated_at, cdc_operation, cdc_timestamp)
        VALUES (?, ?, ?::jsonb, ?, ?::timestamp, ?::timestamp, ?, ?::timestamp)
        ON CONFLICT (id) DO UPDATE SET
            event_type = EXCLUDED.event_type,
            payload = EXCLUDED.payload,
            status = EXCLUDED.status,
            updated_at = EXCLUDED.updated_at,
            cdc_operation = EXCLUDED.cdc_operation,
            cdc_timestamp = EXCLUDED.cdc_timestamp,
            cdc_received_at = NOW()
    """

    return JdbcSink.sink(
        sql,
        type_info,
        JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
            .with_url(jdbc_url)
            .with_driver_name("org.postgresql.Driver")
            .with_user_name(config['POSTGRES_USER'])
            .with_password(config['POSTGRES_PASSWORD'])
            .build(),
        JdbcExecutionOptions.Builder()
            .with_batch_size(100)
            .with_batch_interval_ms(1000)
            .with_max_retries(3)
            .build()
    )


def main():
    """Main entry point for PyFlink CDC job."""

    logger.info("=" * 60)
    logger.info("Starting PyFlink CDC Pipeline")
    logger.info("=" * 60)

    # Load configuration from environment
    config = {
        'SOLACE_HOST': os.getenv('SOLACE_HOST', 'solace-broker'),
        'SOLACE_PORT': os.getenv('SOLACE_PORT', '55555'),
        'SOLACE_VPN': os.getenv('SOLACE_VPN', 'default'),
        'SOLACE_USERNAME': os.getenv('SOLACE_USERNAME', 'admin'),
        'SOLACE_PASSWORD': os.getenv('SOLACE_PASSWORD', 'admin'),
        'SOLACE_QUEUE': os.getenv('SOLACE_QUEUE', 'cdc/oracle/events'),
        'POSTGRES_HOST': os.getenv('POSTGRES_HOST', 'pgbouncer'),
        'POSTGRES_PORT': os.getenv('POSTGRES_PORT', '6432'),
        'POSTGRES_DB': os.getenv('POSTGRES_DB', 'cdc_target'),
        'POSTGRES_USER': os.getenv('POSTGRES_USER', 'cdc_user'),
        'POSTGRES_PASSWORD': os.getenv('POSTGRES_PASSWORD', ''),
        'SOCKET_HOST': os.getenv('SOCKET_HOST', 'solace-bridge'),
        'SOCKET_PORT': os.getenv('SOCKET_PORT', '9999'),
    }

    logger.info(f"Solace: {config['SOLACE_HOST']}:{config['SOLACE_PORT']}")
    logger.info(f"PostgreSQL: {config['POSTGRES_HOST']}:{config['POSTGRES_PORT']}/{config['POSTGRES_DB']}")

    # Create execution environment
    env = StreamExecutionEnvironment.get_execution_environment()

    # Configure checkpointing
    env.enable_checkpointing(60000)  # 60 seconds
    env.get_checkpoint_config().set_checkpoint_timeout(300000)
    env.get_checkpoint_config().set_min_pause_between_checkpoints(30000)
    env.get_checkpoint_config().set_max_concurrent_checkpoints(1)

    # Set parallelism
    parallelism = int(os.getenv('FLINK_PARALLELISM', '2'))
    env.set_parallelism(parallelism)
    logger.info(f"Parallelism: {parallelism}")

    # Create source stream
    source_stream = create_solace_source(env, config)

    # Process CDC events
    processed_stream = (
        source_stream
        .map(ParseCDCEvent(), output_type=Types.ROW([
            Types.LONG(),
            Types.STRING(),
            Types.STRING(),
            Types.STRING(),
            Types.STRING(),
            Types.STRING(),
            Types.STRING(),
            Types.STRING(),
            Types.STRING()
        ]))
        .filter(FilterValidEvents())
        .name("Parse and Filter CDC Events")
    )

    # Sink to PostgreSQL
    processed_stream.add_sink(
        create_jdbc_sink(config)
    ).name("PostgreSQL JDBC Sink")

    # Execute
    logger.info("Submitting Flink job...")
    env.execute("CDC-Solace-PostgreSQL-Pipeline")


if __name__ == "__main__":
    main()
