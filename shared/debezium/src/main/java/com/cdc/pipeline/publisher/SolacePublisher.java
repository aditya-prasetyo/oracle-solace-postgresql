package com.cdc.pipeline.publisher;

import com.cdc.pipeline.config.SolaceConfig;
import com.solace.messaging.MessagingService;
import com.solace.messaging.config.SolaceProperties;
import com.solace.messaging.publisher.OutboundMessage;
import com.solace.messaging.publisher.OutboundMessageBuilder;
import com.solace.messaging.publisher.PersistentMessagePublisher;
import com.solace.messaging.resources.Topic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Solace PubSub+ message publisher for CDC events.
 */
public class SolacePublisher {

    private static final Logger logger = LoggerFactory.getLogger(SolacePublisher.class);

    private final SolaceConfig config;
    private MessagingService messagingService;
    private PersistentMessagePublisher publisher;
    private OutboundMessageBuilder messageBuilder;

    // Metrics
    private final AtomicLong publishedCount = new AtomicLong(0);
    private final AtomicLong failedCount = new AtomicLong(0);

    public SolacePublisher(SolaceConfig config) {
        this.config = config;
    }

    /**
     * Connect to Solace broker.
     */
    public void connect() {
        logger.info("Connecting to Solace broker: {}", config.getConnectionUrl());

        Properties properties = new Properties();
        properties.setProperty(SolaceProperties.TransportLayerProperties.HOST, config.getConnectionUrl());
        properties.setProperty(SolaceProperties.ServiceProperties.VPN_NAME, config.getVpn());
        properties.setProperty(SolaceProperties.AuthenticationProperties.SCHEME_BASIC_USER_NAME, config.getUsername());
        properties.setProperty(SolaceProperties.AuthenticationProperties.SCHEME_BASIC_PASSWORD, config.getPassword());

        // Reconnection settings
        properties.setProperty(SolaceProperties.TransportLayerProperties.RECONNECTION_ATTEMPTS,
                String.valueOf(config.getReconnectRetries()));
        properties.setProperty(SolaceProperties.TransportLayerProperties.RECONNECTION_ATTEMPTS_WAIT_INTERVAL,
                String.valueOf(config.getReconnectRetryWaitMs()));

        // Build and connect messaging service
        messagingService = MessagingService.builder(MessagingService.ConfigurationProfile.V1)
                .fromProperties(properties)
                .build();

        messagingService.connect();

        // Create persistent publisher
        publisher = messagingService.createPersistentMessagePublisherBuilder()
                .onBackPressureWait(1)
                .build();

        publisher.setMessagePublishReceiptListener(receipt -> {
            if (receipt.getException() != null) {
                logger.error("Publish failed: {}", receipt.getException().getMessage());
                failedCount.incrementAndGet();
            }
        });

        publisher.start();

        // Create message builder
        messageBuilder = messagingService.messageBuilder();

        logger.info("Connected to Solace broker successfully");
    }

    /**
     * Publish a CDC event to Solace.
     *
     * @param topicName The topic to publish to
     * @param key       The message key (optional)
     * @param payload   The message payload (JSON)
     */
    public void publish(String topicName, String key, String payload) {
        if (publisher == null || !messagingService.isConnected()) {
            throw new IllegalStateException("Not connected to Solace");
        }

        try {
            Topic topic = Topic.of(topicName);

            OutboundMessage message = messageBuilder
                    .withProperty("cdc-key", key != null ? key : "")
                    .withProperty("cdc-timestamp", String.valueOf(System.currentTimeMillis()))
                    .build(payload.getBytes(StandardCharsets.UTF_8));

            publisher.publish(message, topic);
            publishedCount.incrementAndGet();

            if (publishedCount.get() % 1000 == 0) {
                logger.info("Published {} events (failed: {})", publishedCount.get(), failedCount.get());
            }

        } catch (Exception e) {
            failedCount.incrementAndGet();
            logger.error("Failed to publish to topic {}: {}", topicName, e.getMessage());
            throw new RuntimeException("Publish failed", e);
        }
    }

    /**
     * Publish with correlation ID for request-reply pattern.
     */
    public void publishWithCorrelationId(String topicName, String key, String payload, String correlationId) {
        if (publisher == null || !messagingService.isConnected()) {
            throw new IllegalStateException("Not connected to Solace");
        }

        try {
            Topic topic = Topic.of(topicName);

            OutboundMessage message = messageBuilder
                    .withProperty("cdc-key", key != null ? key : "")
                    .withProperty("cdc-timestamp", String.valueOf(System.currentTimeMillis()))
                    .withCorrelationId(correlationId)
                    .build(payload.getBytes(StandardCharsets.UTF_8));

            publisher.publish(message, topic);
            publishedCount.incrementAndGet();

        } catch (Exception e) {
            failedCount.incrementAndGet();
            throw new RuntimeException("Publish failed", e);
        }
    }

    /**
     * Disconnect from Solace broker.
     */
    public void disconnect() {
        logger.info("Disconnecting from Solace broker...");

        try {
            if (publisher != null) {
                publisher.terminate(5000);
            }

            if (messagingService != null && messagingService.isConnected()) {
                messagingService.disconnect();
            }

            logger.info("Disconnected from Solace. Total published: {}, failed: {}",
                    publishedCount.get(), failedCount.get());

        } catch (Exception e) {
            logger.error("Error during disconnect", e);
        }
    }

    /**
     * Check if connected to Solace.
     */
    public boolean isConnected() {
        return messagingService != null && messagingService.isConnected();
    }

    /**
     * Get count of published messages.
     */
    public long getPublishedCount() {
        return publishedCount.get();
    }

    /**
     * Get count of failed messages.
     */
    public long getFailedCount() {
        return failedCount.get();
    }
}
