package com.cdc.pipeline.health;

import io.undertow.Undertow;
import io.undertow.server.HttpHandler;
import io.undertow.server.HttpServerExchange;
import io.undertow.util.Headers;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * HTTP server for health checks and metrics.
 */
public class HealthServer {

    private static final Logger logger = LoggerFactory.getLogger(HealthServer.class);

    private final int port;
    private Undertow server;

    private final AtomicBoolean healthy = new AtomicBoolean(true);
    private final AtomicReference<String> healthMessage = new AtomicReference<>("OK");
    private final Instant startTime = Instant.now();

    public HealthServer(int port) {
        this.port = port;
    }

    /**
     * Start the health server.
     */
    public void start() {
        server = Undertow.builder()
                .addHttpListener(port, "0.0.0.0")
                .setHandler(this::handleRequest)
                .build();

        server.start();
        logger.info("Health server started on port {}", port);
    }

    /**
     * Stop the health server.
     */
    public void stop() {
        if (server != null) {
            server.stop();
            logger.info("Health server stopped");
        }
    }

    /**
     * Handle incoming HTTP requests.
     */
    private void handleRequest(HttpServerExchange exchange) {
        String path = exchange.getRequestPath();

        switch (path) {
            case "/health":
            case "/healthz":
                handleHealthCheck(exchange);
                break;
            case "/ready":
            case "/readyz":
                handleReadinessCheck(exchange);
                break;
            case "/metrics":
                handleMetrics(exchange);
                break;
            default:
                exchange.setStatusCode(404);
                exchange.getResponseSender().send("Not Found");
        }
    }

    /**
     * Handle health check request.
     */
    private void handleHealthCheck(HttpServerExchange exchange) {
        exchange.getResponseHeaders().put(Headers.CONTENT_TYPE, "application/json");

        if (healthy.get()) {
            exchange.setStatusCode(200);
            exchange.getResponseSender().send(String.format(
                    "{\"status\":\"UP\",\"message\":\"%s\",\"uptime\":\"%s\"}",
                    healthMessage.get(),
                    getUptime()
            ));
        } else {
            exchange.setStatusCode(503);
            exchange.getResponseSender().send(String.format(
                    "{\"status\":\"DOWN\",\"message\":\"%s\"}",
                    healthMessage.get()
            ));
        }
    }

    /**
     * Handle readiness check request.
     */
    private void handleReadinessCheck(HttpServerExchange exchange) {
        exchange.getResponseHeaders().put(Headers.CONTENT_TYPE, "application/json");

        // Ready if healthy
        if (healthy.get()) {
            exchange.setStatusCode(200);
            exchange.getResponseSender().send("{\"status\":\"READY\"}");
        } else {
            exchange.setStatusCode(503);
            exchange.getResponseSender().send("{\"status\":\"NOT_READY\"}");
        }
    }

    /**
     * Handle metrics request (Prometheus format).
     */
    private void handleMetrics(HttpServerExchange exchange) {
        exchange.getResponseHeaders().put(Headers.CONTENT_TYPE, "text/plain; version=0.0.4");

        StringBuilder metrics = new StringBuilder();
        metrics.append("# HELP debezium_up Debezium engine status\n");
        metrics.append("# TYPE debezium_up gauge\n");
        metrics.append(String.format("debezium_up %d\n", healthy.get() ? 1 : 0));

        metrics.append("# HELP debezium_uptime_seconds Debezium engine uptime in seconds\n");
        metrics.append("# TYPE debezium_uptime_seconds counter\n");
        metrics.append(String.format("debezium_uptime_seconds %d\n", getUptimeSeconds()));

        exchange.setStatusCode(200);
        exchange.getResponseSender().send(metrics.toString());
    }

    /**
     * Set health status to unhealthy with message.
     */
    public void setUnhealthy(String message) {
        healthy.set(false);
        healthMessage.set(message);
        logger.warn("Health status set to UNHEALTHY: {}", message);
    }

    /**
     * Set health status to healthy.
     */
    public void setHealthy() {
        healthy.set(true);
        healthMessage.set("OK");
        logger.info("Health status set to HEALTHY");
    }

    /**
     * Get uptime as human-readable string.
     */
    private String getUptime() {
        long seconds = getUptimeSeconds();
        long hours = seconds / 3600;
        long minutes = (seconds % 3600) / 60;
        long secs = seconds % 60;
        return String.format("%dh %dm %ds", hours, minutes, secs);
    }

    /**
     * Get uptime in seconds.
     */
    private long getUptimeSeconds() {
        return Instant.now().getEpochSecond() - startTime.getEpochSecond();
    }
}
