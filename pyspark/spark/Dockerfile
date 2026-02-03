# ============================================================================
# PySpark Docker Image with Solace and PostgreSQL support
# ============================================================================

FROM bitnami/spark:3.5

LABEL maintainer="CDC Pipeline"
LABEL description="PySpark with Solace and PostgreSQL JDBC support"

USER root

# Install additional dependencies
RUN apt-get update && apt-get install -y \
    curl \
    netcat-openbsd \
    && rm -rf /var/lib/apt/lists/*

# Install Python packages
RUN pip install --no-cache-dir \
    psycopg2-binary \
    solace-pubsubplus \
    python-json-logger \
    prometheus-client \
    watchdog

# Download JDBC drivers
WORKDIR /opt/bitnami/spark/jars

# PostgreSQL JDBC Driver
RUN curl -fsSL -o postgresql-42.6.0.jar \
    https://jdbc.postgresql.org/download/postgresql-42.6.0.jar

# Solace JMS (for potential JMS streaming)
RUN curl -fsSL -o sol-jms-10.21.0.jar \
    https://repo1.maven.org/maven2/com/solace/sol-jms/10.21.0/sol-jms-10.21.0.jar

RUN curl -fsSL -o sol-jcsmp-10.21.0.jar \
    https://repo1.maven.org/maven2/com/solace/sol-jcsmp/10.21.0/sol-jcsmp-10.21.0.jar

# Create directories
RUN mkdir -p /opt/spark/checkpoints /opt/spark/jobs /data/cdc/events

# Copy Spark jobs
COPY jobs/ /opt/spark/jobs/

# Copy configuration
COPY conf/ /opt/bitnami/spark/conf/custom/

# Set permissions
RUN chown -R 1001:1001 /opt/spark /data/cdc

USER 1001

WORKDIR /opt/bitnami/spark
