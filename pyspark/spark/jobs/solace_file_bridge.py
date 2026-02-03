#!/usr/bin/env python3
"""
Solace to File Bridge for PySpark Structured Streaming

Consumes messages from Solace queue and writes to JSON files
that Spark can consume via file streaming source.
"""

import os
import json
import signal
import logging
import time
from datetime import datetime
from pathlib import Path
from threading import Thread, Event
from typing import Optional

# Solace imports
try:
    from solace.messaging.messaging_service import MessagingService
    from solace.messaging.resources.queue import Queue as SolaceQueue
    from solace.messaging.receiver.inbound_message import InboundMessage
    SOLACE_AVAILABLE = True
except ImportError:
    SOLACE_AVAILABLE = False

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class SolaceFileBridge:
    """
    Bridge that consumes Solace messages and writes to files
    for Spark Structured Streaming consumption.
    """

    def __init__(self, config: dict):
        self.config = config
        self.output_dir = Path(config.get('OUTPUT_DIR', '/data/cdc/events'))
        self.batch_size = int(config.get('BATCH_SIZE', '100'))
        self.flush_interval = int(config.get('FLUSH_INTERVAL', '1'))  # seconds

        self.messaging_service: Optional[MessagingService] = None
        self.receiver = None
        self.stop_event = Event()
        self.message_buffer = []
        self.file_counter = 0
        self.total_messages = 0

        # Ensure output directory exists
        self.output_dir.mkdir(parents=True, exist_ok=True)

    def connect(self):
        """Connect to Solace broker."""
        if not SOLACE_AVAILABLE:
            raise RuntimeError("Solace Python API not installed. pip install solace-pubsubplus")

        broker_props = {
            "solace.messaging.transport.host": f"tcp://{self.config['SOLACE_HOST']}:{self.config['SOLACE_PORT']}",
            "solace.messaging.service.vpn-name": self.config['SOLACE_VPN'],
            "solace.messaging.authentication.scheme.basic.username": self.config['SOLACE_USERNAME'],
            "solace.messaging.authentication.scheme.basic.password": self.config['SOLACE_PASSWORD']
        }

        self.messaging_service = MessagingService.builder() \
            .from_properties(broker_props) \
            .build()

        self.messaging_service.connect()
        logger.info(f"Connected to Solace: {self.config['SOLACE_HOST']}:{self.config['SOLACE_PORT']}")

        # Create persistent receiver
        queue = SolaceQueue.durable_non_exclusive_queue(self.config['SOLACE_QUEUE'])

        self.receiver = self.messaging_service.create_persistent_message_receiver_builder() \
            .with_message_auto_acknowledgement() \
            .build(queue)

        self.receiver.start()
        logger.info(f"Subscribed to queue: {self.config['SOLACE_QUEUE']}")

    def write_batch(self):
        """Write buffered messages to file."""
        if not self.message_buffer:
            return

        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S_%f')
        filename = f"cdc_events_{timestamp}_{self.file_counter:06d}.json"
        filepath = self.output_dir / filename

        try:
            with open(filepath, 'w') as f:
                for msg in self.message_buffer:
                    f.write(json.dumps(msg) + '\n')

            self.file_counter += 1
            self.total_messages += len(self.message_buffer)

            logger.info(f"Wrote {len(self.message_buffer)} messages to {filename} (total: {self.total_messages})")
            self.message_buffer = []

        except Exception as e:
            logger.error(f"Failed to write batch: {e}")

    def flush_worker(self):
        """Background worker that flushes buffer periodically."""
        while not self.stop_event.is_set():
            time.sleep(self.flush_interval)
            if self.message_buffer:
                self.write_batch()

    def consume(self):
        """Main consume loop."""
        logger.info("Starting message consumption...")

        # Start flush worker
        flush_thread = Thread(target=self.flush_worker, daemon=True)
        flush_thread.start()

        while not self.stop_event.is_set():
            try:
                message: InboundMessage = self.receiver.receive_message(timeout=1000)

                if message:
                    payload = message.get_payload_as_string()
                    if payload:
                        try:
                            # Parse and enrich the message
                            event = json.loads(payload)
                            event['_bridge_timestamp'] = datetime.now().isoformat()
                            self.message_buffer.append(event)
                        except json.JSONDecodeError:
                            # Store raw if not valid JSON
                            self.message_buffer.append({
                                'raw': payload,
                                '_bridge_timestamp': datetime.now().isoformat()
                            })

                        # Write batch if size reached
                        if len(self.message_buffer) >= self.batch_size:
                            self.write_batch()

            except Exception as e:
                if not self.stop_event.is_set():
                    logger.error(f"Consume error: {e}")
                    time.sleep(1)

        # Final flush
        self.write_batch()

    def stop(self):
        """Stop the bridge gracefully."""
        logger.info("Stopping bridge...")
        self.stop_event.set()

        # Final flush
        if self.message_buffer:
            self.write_batch()

        # Disconnect
        if self.receiver:
            try:
                self.receiver.terminate(1000)
            except:
                pass

        if self.messaging_service and self.messaging_service.is_connected:
            self.messaging_service.disconnect()

        logger.info(f"Bridge stopped. Total messages processed: {self.total_messages}")

    def run(self):
        """Main entry point."""
        try:
            self.connect()
            self.consume()
        except KeyboardInterrupt:
            pass
        finally:
            self.stop()


def main():
    logger.info("=" * 60)
    logger.info("Solace File Bridge for PySpark")
    logger.info("=" * 60)

    config = {
        'SOLACE_HOST': os.getenv('SOLACE_HOST', 'solace-broker'),
        'SOLACE_PORT': os.getenv('SOLACE_PORT', '55555'),
        'SOLACE_VPN': os.getenv('SOLACE_VPN', 'default'),
        'SOLACE_USERNAME': os.getenv('SOLACE_USERNAME', 'admin'),
        'SOLACE_PASSWORD': os.getenv('SOLACE_PASSWORD', 'admin'),
        'SOLACE_QUEUE': os.getenv('SOLACE_QUEUE', 'cdc/oracle/events'),
        'OUTPUT_DIR': os.getenv('OUTPUT_DIR', '/data/cdc/events'),
        'BATCH_SIZE': os.getenv('BATCH_SIZE', '100'),
        'FLUSH_INTERVAL': os.getenv('FLUSH_INTERVAL', '1'),
    }

    logger.info(f"Solace: {config['SOLACE_HOST']}:{config['SOLACE_PORT']}")
    logger.info(f"Queue: {config['SOLACE_QUEUE']}")
    logger.info(f"Output: {config['OUTPUT_DIR']}")

    bridge = SolaceFileBridge(config)

    # Handle signals
    def signal_handler(sig, frame):
        bridge.stop()

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    bridge.run()


if __name__ == "__main__":
    main()
