package com.cdc.pipeline;

import com.cdc.pipeline.config.EngineConfig;
import com.cdc.pipeline.health.HealthServer;
import com.cdc.pipeline.publisher.SolacePublisher;
import io.debezium.engine.ChangeEvent;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.format.Json;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Main entry point for Debezium Embedded Engine with Solace Publisher.
 * Captures CDC events from Oracle and publishes to Solace PubSub+.
 */
public class DebeziumSolaceEngine {

    private static final Logger logger = LoggerFactory.getLogger(DebeziumSolaceEngine.class);

    private final EngineConfig config;
    private final SolacePublisher solacePublisher;
    private final HealthServer healthServer;
    private final ExecutorService executor;
    private final CountDownLatch shutdownLatch;

    private DebeziumEngine<ChangeEvent<String, String>> engine;
    private volatile boolean running = false;

    public DebeziumSolaceEngine(EngineConfig config) {
        this.config = config;
        this.solacePublisher = new SolacePublisher(config.getSolaceConfig());
        this.healthServer = new HealthServer(config.getHealthPort());
        this.executor = Executors.newSingleThreadExecutor();
        this.shutdownLatch = new CountDownLatch(1);
    }

    /**
     * Start the CDC engine.
     */
    public void start() {
        logger.info("Starting Debezium Solace Engine...");

        try {
            // Connect to Solace
            solacePublisher.connect();
            logger.info("Connected to Solace broker");

            // Build Debezium engine
            Properties props = config.getDebeziumProperties();
            engine = DebeziumEngine.create(Json.class)
                    .using(props)
                    .notifying(this::handleChangeEvent)
                    .using(this::handleConnectorCallback)
                    .build();

            // Start health server
            healthServer.start();
            logger.info("Health server started on port {}", config.getHealthPort());

            // Start engine in executor
            running = true;
            executor.execute(engine);

            logger.info("Debezium engine started successfully");
            logger.info("Capturing changes from: {}", config.getTableIncludeList());

            // Register shutdown hook
            Runtime.getRuntime().addShutdownHook(new Thread(this::stop));

            // Wait for shutdown
            shutdownLatch.await();

        } catch (Exception e) {
            logger.error("Failed to start engine", e);
            stop();
            throw new RuntimeException("Engine startup failed", e);
        }
    }

    /**
     * Handle incoming CDC events.
     */
    private void handleChangeEvent(ChangeEvent<String, String> event) {
        try {
            String key = event.key();
            String value = event.value();
            String destination = event.destination();

            if (value == null) {
                // Tombstone event (delete marker)
                logger.debug("Received tombstone for key: {}", key);
                return;
            }

            // Build topic name from destination (table name)
            String topic = buildTopicName(destination, value);

            // Publish to Solace
            solacePublisher.publish(topic, key, value);

            logger.debug("Published event to topic: {}", topic);

        } catch (Exception e) {
            logger.error("Error handling change event", e);
            // Depending on requirements, you may want to:
            // 1. Retry the publish
            // 2. Send to dead letter queue
            // 3. Throw exception to stop processing
        }
    }

    /**
     * Build Solace topic name from Debezium destination.
     */
    private String buildTopicName(String destination, String value) {
        // Destination format: server.schema.table
        // Topic format: cdc/oracle/schema/table/operation

        String operation = extractOperation(value);
        String[] parts = destination.split("\\.");

        if (parts.length >= 3) {
            return String.format("cdc/oracle/%s/%s/%s",
                    parts[1].toLowerCase(),  // schema
                    parts[2].toLowerCase(),  // table
                    operation);
        }

        return "cdc/oracle/unknown/" + operation;
    }

    /**
     * Extract operation type from CDC event value.
     */
    private String extractOperation(String value) {
        // Quick extraction without full JSON parsing
        if (value.contains("\"op\":\"c\"")) return "insert";
        if (value.contains("\"op\":\"u\"")) return "update";
        if (value.contains("\"op\":\"d\"")) return "delete";
        if (value.contains("\"op\":\"r\"")) return "snapshot";
        return "unknown";
    }

    /**
     * Handle Debezium connector callbacks.
     */
    private void handleConnectorCallback(boolean success, String message, Throwable error) {
        if (success) {
            logger.info("Connector callback: {}", message);
        } else {
            logger.error("Connector error: {}", message, error);
            healthServer.setUnhealthy("Connector error: " + message);
        }
    }

    /**
     * Stop the CDC engine gracefully.
     */
    public void stop() {
        if (!running) {
            return;
        }

        logger.info("Stopping Debezium Solace Engine...");
        running = false;

        try {
            // Stop engine
            if (engine != null) {
                engine.close();
                logger.info("Debezium engine stopped");
            }

            // Shutdown executor
            executor.shutdown();
            if (!executor.awaitTermination(30, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }

            // Disconnect from Solace
            solacePublisher.disconnect();
            logger.info("Disconnected from Solace");

            // Stop health server
            healthServer.stop();

            logger.info("Debezium Solace Engine stopped");

        } catch (Exception e) {
            logger.error("Error during shutdown", e);
        } finally {
            shutdownLatch.countDown();
        }
    }

    /**
     * Main entry point.
     */
    public static void main(String[] args) {
        logger.info("=================================================");
        logger.info("Debezium Embedded Engine with Solace Publisher");
        logger.info("=================================================");

        try {
            // Load configuration
            EngineConfig config = EngineConfig.load();
            config.validate();

            // Create and start engine
            DebeziumSolaceEngine engine = new DebeziumSolaceEngine(config);
            engine.start();

        } catch (Exception e) {
            logger.error("Fatal error", e);
            System.exit(1);
        }
    }
}
