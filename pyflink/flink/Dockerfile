# ============================================================================
# PyFlink Docker Image with Solace and PostgreSQL connectors
# ============================================================================

FROM flink:1.18-java11

LABEL maintainer="CDC Pipeline"
LABEL description="PyFlink with Solace JMS and PostgreSQL JDBC connectors"

USER root

# Install Python and dependencies
RUN apt-get update && apt-get install -y \
    python3 \
    python3-pip \
    python3-dev \
    curl \
    netcat-openbsd \
    && rm -rf /var/lib/apt/lists/*

# Create symlink for python
RUN ln -sf /usr/bin/python3 /usr/bin/python

# Install PyFlink
RUN pip3 install --no-cache-dir \
    apache-flink==1.18.0 \
    apache-flink-libraries==1.18.0 \
    psycopg2-binary \
    python-json-logger \
    prometheus-client

# Download required connectors
WORKDIR /opt/flink/lib

# PostgreSQL JDBC Driver
RUN curl -fsSL -o postgresql-42.6.0.jar \
    https://jdbc.postgresql.org/download/postgresql-42.6.0.jar

# Flink JDBC Connector
RUN curl -fsSL -o flink-connector-jdbc-3.1.1-1.18.jar \
    https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc/3.1.1-1.18/flink-connector-jdbc-3.1.1-1.18.jar

# Flink JSON format
RUN curl -fsSL -o flink-json-1.18.0.jar \
    https://repo1.maven.org/maven2/org/apache/flink/flink-json/1.18.0/flink-json-1.18.0.jar

# Solace JMS API (for JMS connector)
RUN curl -fsSL -o sol-jms-10.21.0.jar \
    https://repo1.maven.org/maven2/com/solace/sol-jms/10.21.0/sol-jms-10.21.0.jar

RUN curl -fsSL -o sol-jcsmp-10.21.0.jar \
    https://repo1.maven.org/maven2/com/solace/sol-jcsmp/10.21.0/sol-jcsmp-10.21.0.jar

# Create directories
RUN mkdir -p /opt/flink/jobs /opt/flink/checkpoints /opt/flink/savepoints /opt/flink/lib/custom

# Copy custom PyFlink jobs
COPY jobs/ /opt/flink/jobs/

# Set permissions
RUN chown -R flink:flink /opt/flink/jobs /opt/flink/checkpoints /opt/flink/savepoints /opt/flink/lib

USER flink

WORKDIR /opt/flink
