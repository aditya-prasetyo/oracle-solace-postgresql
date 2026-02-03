# ============================================================================
# Debezium Embedded Engine with Solace Publisher
# ============================================================================

FROM eclipse-temurin:17-jdk-alpine AS builder

WORKDIR /build

# Install build tools
RUN apk add --no-cache maven curl

# Copy Maven project files
COPY pom.xml .
COPY src ./src

# Build the application
RUN mvn clean package -DskipTests

# ============================================================================
# Runtime Stage
# ============================================================================

FROM eclipse-temurin:17-jre-alpine

LABEL maintainer="CDC Pipeline"
LABEL description="Debezium Embedded Engine with Solace Publisher"

WORKDIR /app

# Install required packages
RUN apk add --no-cache \
    curl \
    bash \
    tini \
    && rm -rf /var/cache/apk/*

# Create directories
RUN mkdir -p /app/offsets /app/logs /app/config

# Copy application from builder
COPY --from=builder /build/target/debezium-solace-*.jar /app/debezium-solace.jar

# Copy configuration files
COPY config/ /app/config/
COPY entrypoint.sh /app/

# Make entrypoint executable
RUN chmod +x /app/entrypoint.sh

# Non-root user
RUN addgroup -g 1000 debezium && \
    adduser -u 1000 -G debezium -h /app -D debezium && \
    chown -R debezium:debezium /app

USER debezium

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=60s --retries=3 \
    CMD curl -f http://localhost:8083/health || exit 1

# JVM options
ENV JAVA_OPTS="-Xms512m -Xmx1536m -XX:+UseG1GC -XX:MaxGCPauseMillis=200"

EXPOSE 8083

ENTRYPOINT ["/sbin/tini", "--"]
CMD ["/app/entrypoint.sh"]
