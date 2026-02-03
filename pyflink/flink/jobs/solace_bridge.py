#!/usr/bin/env python3
"""
Solace to Socket Bridge for PyFlink

Bridges Solace messages to a socket that PyFlink can consume.
This is a workaround for PyFlink's lack of native Solace connector.

For production, consider:
1. Implementing a custom Flink SourceFunction in Java
2. Using Kafka as intermediate (Solace -> Kafka -> Flink)
3. Using Flink's JMS connector with Solace JMS
"""

import os
import socket
import signal
import threading
import logging
from queue import Queue
from typing import Optional

# Solace Python API
try:
    from solace.messaging.messaging_service import MessagingService
    from solace.messaging.resources.queue import Queue as SolaceQueue
    from solace.messaging.receiver.message_receiver import MessageHandler
    from solace.messaging.receiver.inbound_message import InboundMessage
    SOLACE_AVAILABLE = True
except ImportError:
    SOLACE_AVAILABLE = False
    logging.warning("Solace Python API not available. Install: pip install solace-pubsubplus")

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class SolaceBridge:
    """Bridge Solace messages to socket for PyFlink consumption."""

    def __init__(self, config: dict):
        self.config = config
        self.message_queue: Queue = Queue(maxsize=10000)
        self.running = False
        self.messaging_service: Optional[MessagingService] = None
        self.receiver = None
        self.server_socket: Optional[socket.socket] = None
        self.clients: list = []

    def connect_solace(self):
        """Connect to Solace broker."""
        if not SOLACE_AVAILABLE:
            raise RuntimeError("Solace Python API not installed")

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

        # Create receiver
        queue = SolaceQueue.durable_non_exclusive_queue(self.config['SOLACE_QUEUE'])

        self.receiver = self.messaging_service.create_persistent_message_receiver_builder() \
            .build(queue)

        self.receiver.start()
        logger.info(f"Subscribed to queue: {self.config['SOLACE_QUEUE']}")

    def start_socket_server(self):
        """Start socket server for PyFlink."""
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_socket.bind(('0.0.0.0', int(self.config['SOCKET_PORT'])))
        self.server_socket.listen(5)
        self.server_socket.settimeout(1.0)

        logger.info(f"Socket server listening on port {self.config['SOCKET_PORT']}")

        # Accept connections in thread
        def accept_connections():
            while self.running:
                try:
                    client, addr = self.server_socket.accept()
                    logger.info(f"Client connected: {addr}")
                    self.clients.append(client)
                except socket.timeout:
                    continue
                except Exception as e:
                    if self.running:
                        logger.error(f"Accept error: {e}")

        threading.Thread(target=accept_connections, daemon=True).start()

    def receive_messages(self):
        """Receive messages from Solace and queue them."""
        while self.running:
            try:
                message: InboundMessage = self.receiver.receive_message(timeout=1000)
                if message:
                    payload = message.get_payload_as_string()
                    if payload:
                        self.message_queue.put(payload)
                        self.receiver.ack(message)
            except Exception as e:
                if self.running:
                    logger.error(f"Receive error: {e}")

    def broadcast_messages(self):
        """Broadcast queued messages to socket clients."""
        while self.running:
            try:
                message = self.message_queue.get(timeout=1.0)

                # Broadcast to all connected clients
                dead_clients = []
                for client in self.clients:
                    try:
                        client.sendall((message + '\n').encode('utf-8'))
                    except Exception:
                        dead_clients.append(client)

                # Remove dead clients
                for client in dead_clients:
                    self.clients.remove(client)
                    try:
                        client.close()
                    except:
                        pass

            except Exception:
                continue

    def start(self):
        """Start the bridge."""
        logger.info("Starting Solace Bridge...")
        self.running = True

        self.connect_solace()
        self.start_socket_server()

        # Start worker threads
        receive_thread = threading.Thread(target=self.receive_messages, daemon=True)
        broadcast_thread = threading.Thread(target=self.broadcast_messages, daemon=True)

        receive_thread.start()
        broadcast_thread.start()

        logger.info("Solace Bridge started successfully")

        # Wait for threads
        try:
            while self.running:
                receive_thread.join(timeout=1.0)
                broadcast_thread.join(timeout=1.0)
        except KeyboardInterrupt:
            pass

    def stop(self):
        """Stop the bridge."""
        logger.info("Stopping Solace Bridge...")
        self.running = False

        # Close clients
        for client in self.clients:
            try:
                client.close()
            except:
                pass

        # Close server
        if self.server_socket:
            self.server_socket.close()

        # Disconnect from Solace
        if self.receiver:
            self.receiver.terminate(1000)

        if self.messaging_service and self.messaging_service.is_connected:
            self.messaging_service.disconnect()

        logger.info("Solace Bridge stopped")


def main():
    config = {
        'SOLACE_HOST': os.getenv('SOLACE_HOST', 'solace-broker'),
        'SOLACE_PORT': os.getenv('SOLACE_PORT', '55555'),
        'SOLACE_VPN': os.getenv('SOLACE_VPN', 'default'),
        'SOLACE_USERNAME': os.getenv('SOLACE_USERNAME', 'admin'),
        'SOLACE_PASSWORD': os.getenv('SOLACE_PASSWORD', 'admin'),
        'SOLACE_QUEUE': os.getenv('SOLACE_QUEUE', 'cdc/oracle/events'),
        'SOCKET_PORT': os.getenv('SOCKET_PORT', '9999'),
    }

    bridge = SolaceBridge(config)

    # Handle signals
    def signal_handler(sig, frame):
        bridge.stop()

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    bridge.start()


if __name__ == "__main__":
    main()
