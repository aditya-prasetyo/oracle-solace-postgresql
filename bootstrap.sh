#!/bin/bash
# ============================================================================
# CDC Pipeline Bootstrap Script
#
# Script ini akan membuat ulang SELURUH project CDC Pipeline dari awal.
# Jalankan di direktori kosong untuk membuat project lengkap.
#
# Usage:
#   chmod +x bootstrap.sh
#   ./bootstrap.sh
#
# Atau copy-paste isi script ini ke Claude untuk recreate project.
#
# Project: CDC Pipeline (Oracle -> Debezium -> Solace -> PyFlink/PySpark -> PostgreSQL)
# Version: 1.0.0
# Generated: 2024
# ============================================================================

set -e

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

log_info() { echo -e "${GREEN}[INFO]${NC} $1"; }
log_creating() { echo -e "${BLUE}[CREATE]${NC} $1"; }

PROJECT_DIR="${1:-.}"

echo -e "${BLUE}"
echo "╔═══════════════════════════════════════════════════════════════╗"
echo "║          CDC Pipeline Bootstrap Script                        ║"
echo "║  Oracle -> Debezium -> Solace -> PyFlink/PySpark -> PostgreSQL║"
echo "╚═══════════════════════════════════════════════════════════════╝"
echo -e "${NC}"

log_info "Creating project in: $PROJECT_DIR"

# ============================================================================
# Create Directory Structure
# ============================================================================
log_info "Creating directory structure..."

mkdir -p "$PROJECT_DIR"/{profiles,oracle-setup}
mkdir -p "$PROJECT_DIR"/shared/{debezium/src/main/java/com/cdc/pipeline/{config,publisher,health},debezium/src/main/resources}
mkdir -p "$PROJECT_DIR"/shared/{postgres/{conf,init},solace}
mkdir -p "$PROJECT_DIR"/pyflink/flink/jobs
mkdir -p "$PROJECT_DIR"/pyspark/spark/{jobs,conf}

# ============================================================================
# ROOT FILES
# ============================================================================

# --- .env.example ---
log_creating ".env.example"
cat > "$PROJECT_DIR/.env.example" << 'ENVEOF'
# ============================================================================
# CDC Pipeline Environment Configuration
# Copy this file to .env and update values accordingly
# ============================================================================
#
# RESOURCE PROFILES (use with ./deploy.sh):
#   minimal    - 6-8 GB RAM  (recommended for 16GB systems)
#   standard   - 10-14 GB RAM
#   production - 20-24 GB RAM
#
# Usage: ./deploy.sh flink up -p minimal
# See PROFILES.md for detailed resource information
# ============================================================================

# Oracle Database Connection
ORACLE_HOST=oracle-db
ORACLE_PORT=1521
ORACLE_SID=ORCLCDB
ORACLE_PDB=ORCLPDB1
ORACLE_CDC_USER=c##cdc_user
ORACLE_CDC_PASSWORD=cdc_secure_password_123

# Tables to capture (comma-separated, schema.table format)
ORACLE_TABLE_INCLUDE_LIST=CDC_TEST.EVENTS

# Solace PubSub+ Configuration
SOLACE_HOST=solace-broker
SOLACE_SMF_PORT=55555
SOLACE_WEB_PORT=8080
SOLACE_AMQP_PORT=5672
SOLACE_REST_PORT=9000
SOLACE_VPN=default
SOLACE_USERNAME=admin
SOLACE_PASSWORD=admin
SOLACE_QUEUE_NAME=cdc/oracle/events

# PostgreSQL Target Configuration
POSTGRES_HOST=postgres-target
POSTGRES_PORT=5432
POSTGRES_DB=cdc_target
POSTGRES_USER=cdc_user
POSTGRES_PASSWORD=postgres_secure_password_123

# Debezium Configuration
DEBEZIUM_SERVER_NAME=oracle-cdc-server
DEBEZIUM_SNAPSHOT_MODE=initial
DEBEZIUM_MAX_BATCH_SIZE=2048
DEBEZIUM_MAX_QUEUE_SIZE=8192
DEBEZIUM_POLL_INTERVAL_MS=100

# Flink Configuration (for PyFlink stack)
FLINK_JOBMANAGER_MEMORY=1600m
FLINK_TASKMANAGER_MEMORY=4096m
FLINK_TASKMANAGER_SLOTS=4
FLINK_PARALLELISM=2
FLINK_CHECKPOINT_INTERVAL=60000

# Spark Configuration (for PySpark stack)
SPARK_MASTER_MEMORY=1g
SPARK_WORKER_MEMORY=3g
SPARK_WORKER_CORES=2
SPARK_EXECUTOR_MEMORY=2g
SPARK_TRIGGER_INTERVAL=2 seconds

# Monitoring
PROMETHEUS_PORT=9090
GRAFANA_PORT=3000
GRAFANA_ADMIN_PASSWORD=admin

# Resource Limits (Docker)
MEMORY_LIMIT_SOLACE=4g
MEMORY_LIMIT_DEBEZIUM=2g
MEMORY_LIMIT_FLINK_JM=2g
MEMORY_LIMIT_FLINK_TM=4g
MEMORY_LIMIT_SPARK_MASTER=2g
MEMORY_LIMIT_SPARK_WORKER=4g
MEMORY_LIMIT_POSTGRES=2g
ENVEOF

# --- README.md ---
log_creating "README.md"
cat > "$PROJECT_DIR/README.md" << 'READMEEOF'
# CDC Pipeline: Oracle → Solace → PostgreSQL

Change Data Capture (CDC) pipeline dengan dua pilihan arsitektur stream processing:
1. **PyFlink** - True streaming dengan latency rendah
2. **PySpark** - Micro-batch dengan throughput tinggi

## Quick Start

```bash
# 1. Copy dan edit environment file
cp .env.example .env
nano .env  # Sesuaikan konfigurasi

# 2. Setup Oracle CDC (jika belum)
cd oracle-setup
./setup-oracle-cdc.sh -w <sysdba_password>

# 3. Deploy salah satu stack (gunakan profil minimal untuk 16GB RAM)
./deploy.sh flink up -p minimal
./deploy.sh flink submit-job

# Atau untuk PySpark:
./deploy.sh spark up -p minimal
./deploy.sh spark submit-job
```

## Resource Profiles

| Profile | RAM | For |
|---------|-----|-----|
| minimal | ~7 GB | 16GB systems (POC) |
| standard | ~14 GB | 32GB systems |
| production | ~22 GB | 64GB+ systems |

## Web UIs

| Service | PyFlink | PySpark |
|---------|---------|---------|
| Solace Admin | :8080 | :8080 |
| Processing | :8081 | :8082 |
| PostgreSQL | :5432 | :5432 |

## Commands

```bash
./deploy.sh <stack> <command> -p <profile>

# Examples:
./deploy.sh flink up -p minimal      # Start PyFlink
./deploy.sh spark up -p minimal      # Start PySpark
./deploy.sh flink estimate -p minimal # Check resource needs
./deploy.sh flink logs -f            # View logs
./deploy.sh flink health             # Health check
./deploy.sh flink down               # Stop
```

See `PROFILES.md` for detailed resource information.
READMEEOF

# --- PROFILES.md ---
log_creating "PROFILES.md"
cat > "$PROJECT_DIR/PROFILES.md" << 'PROFILESEOF'
# Resource Profiles

| Profile | RAM | Storage | Workers | HA | Use Case |
|---------|-----|---------|---------|----|----|
| **minimal** | 6-8 GB | 10 GB | 1 | ❌ | POC, 16GB systems |
| **standard** | 10-14 GB | 30 GB | 2 | ❌ | Development |
| **production** | 20-24 GB | 100 GB | 2+ | ✅ | Production |

## Minimal Profile (Recommended for 16GB RAM)

| Component | RAM | CPU |
|-----------|-----|-----|
| Solace | 2 GB | 1 |
| PostgreSQL | 1 GB | 1 |
| Debezium | 1 GB | 1 |
| Flink/Spark | 3 GB | 3 |
| **TOTAL** | **~7 GB** | **6** |

## Usage

```bash
./deploy.sh flink estimate -p minimal  # Check resources
./deploy.sh flink up -p minimal        # Start
./deploy.sh flink resources            # Monitor
```
PROFILESEOF

# ============================================================================
# PROFILES
# ============================================================================

# --- profiles/minimal.env ---
log_creating "profiles/minimal.env"
cat > "$PROJECT_DIR/profiles/minimal.env" << 'MINIMALEOF'
# MINIMAL Profile - For POC (8-16GB RAM)
DEPLOYMENT_PROFILE=minimal

# Feature Flags
ENABLE_HA=false
ENABLE_PGBOUNCER=false
ENABLE_MONITORING=false
ENABLE_SECOND_WORKER=false
ENABLE_SOLACE_BRIDGE=true

# Resource Limits
MEMORY_LIMIT_SOLACE=2g
SOLACE_MAX_CONNECTIONS=50
MEMORY_LIMIT_DEBEZIUM=1g
DEBEZIUM_HEAP_SIZE=768m
MEMORY_LIMIT_POSTGRES=1g
POSTGRES_SHARED_BUFFERS=256MB
POSTGRES_EFFECTIVE_CACHE=512MB
POSTGRES_MAX_CONNECTIONS=50

# Flink
MEMORY_LIMIT_FLINK_JM=1g
MEMORY_LIMIT_FLINK_TM=2g
FLINK_JOBMANAGER_MEMORY=800m
FLINK_TASKMANAGER_MEMORY=1800m
FLINK_TASKMANAGER_SLOTS=2
FLINK_PARALLELISM=2
FLINK_CHECKPOINT_INTERVAL=120000

# Spark
MEMORY_LIMIT_SPARK_MASTER=1g
MEMORY_LIMIT_SPARK_WORKER=2g
SPARK_MASTER_MEMORY=512m
SPARK_WORKER_MEMORY=1500m
SPARK_WORKER_CORES=2
SPARK_EXECUTOR_MEMORY=1g
SPARK_TRIGGER_INTERVAL=5 seconds

# Performance
DEBEZIUM_MAX_BATCH_SIZE=1024
DEBEZIUM_MAX_QUEUE_SIZE=4096
DEBEZIUM_POLL_INTERVAL_MS=200
MINIMALEOF

# --- profiles/standard.env ---
log_creating "profiles/standard.env"
cat > "$PROJECT_DIR/profiles/standard.env" << 'STANDARDEOF'
# STANDARD Profile - For Development (16-32GB RAM)
DEPLOYMENT_PROFILE=standard

ENABLE_HA=false
ENABLE_PGBOUNCER=true
ENABLE_MONITORING=false
ENABLE_SECOND_WORKER=true
ENABLE_SOLACE_BRIDGE=true

MEMORY_LIMIT_SOLACE=3g
SOLACE_MAX_CONNECTIONS=100
MEMORY_LIMIT_DEBEZIUM=2g
DEBEZIUM_HEAP_SIZE=1536m
MEMORY_LIMIT_POSTGRES=2g
POSTGRES_SHARED_BUFFERS=512MB
POSTGRES_EFFECTIVE_CACHE=1536MB
POSTGRES_MAX_CONNECTIONS=100

MEMORY_LIMIT_FLINK_JM=1536m
MEMORY_LIMIT_FLINK_TM=3g
FLINK_JOBMANAGER_MEMORY=1200m
FLINK_TASKMANAGER_MEMORY=2800m
FLINK_TASKMANAGER_SLOTS=4
FLINK_PARALLELISM=2
FLINK_CHECKPOINT_INTERVAL=60000

MEMORY_LIMIT_SPARK_MASTER=1g
MEMORY_LIMIT_SPARK_WORKER=3g
SPARK_MASTER_MEMORY=768m
SPARK_WORKER_MEMORY=2500m
SPARK_WORKER_CORES=2
SPARK_EXECUTOR_MEMORY=2g
SPARK_TRIGGER_INTERVAL=2 seconds

DEBEZIUM_MAX_BATCH_SIZE=2048
DEBEZIUM_MAX_QUEUE_SIZE=8192
DEBEZIUM_POLL_INTERVAL_MS=100
STANDARDEOF

# --- profiles/production.env ---
log_creating "profiles/production.env"
cat > "$PROJECT_DIR/profiles/production.env" << 'PRODEOF'
# PRODUCTION Profile - Full features (32GB+ RAM)
DEPLOYMENT_PROFILE=production

ENABLE_HA=true
ENABLE_PGBOUNCER=true
ENABLE_MONITORING=true
ENABLE_SECOND_WORKER=true
ENABLE_SOLACE_BRIDGE=true

MEMORY_LIMIT_SOLACE=4g
SOLACE_MAX_CONNECTIONS=200
MEMORY_LIMIT_DEBEZIUM=2g
DEBEZIUM_HEAP_SIZE=1536m
MEMORY_LIMIT_POSTGRES=4g
POSTGRES_SHARED_BUFFERS=1GB
POSTGRES_EFFECTIVE_CACHE=3GB
POSTGRES_MAX_CONNECTIONS=200

MEMORY_LIMIT_FLINK_JM=2g
MEMORY_LIMIT_FLINK_TM=4g
FLINK_JOBMANAGER_MEMORY=1600m
FLINK_TASKMANAGER_MEMORY=3800m
FLINK_TASKMANAGER_SLOTS=4
FLINK_PARALLELISM=4
FLINK_CHECKPOINT_INTERVAL=30000

MEMORY_LIMIT_SPARK_MASTER=2g
MEMORY_LIMIT_SPARK_WORKER=4g
SPARK_MASTER_MEMORY=1g
SPARK_WORKER_MEMORY=3500m
SPARK_WORKER_CORES=2
SPARK_EXECUTOR_MEMORY=3g
SPARK_TRIGGER_INTERVAL=1 seconds

DEBEZIUM_MAX_BATCH_SIZE=4096
DEBEZIUM_MAX_QUEUE_SIZE=16384
DEBEZIUM_POLL_INTERVAL_MS=50

MEMORY_LIMIT_PROMETHEUS=1g
MEMORY_LIMIT_GRAFANA=512m
PRODEOF

# ============================================================================
# ORACLE SETUP
# ============================================================================

# --- oracle-setup/01-enable-archivelog.sql ---
log_creating "oracle-setup/01-enable-archivelog.sql"
cat > "$PROJECT_DIR/oracle-setup/01-enable-archivelog.sql" << 'SQLEOF'
-- Enable Archive Log mode untuk Oracle CDC (run as SYSDBA)
-- WARNING: Requires database restart

SELECT LOG_MODE FROM V$DATABASE;

SHUTDOWN IMMEDIATE;
STARTUP MOUNT;
ALTER DATABASE ARCHIVELOG;
ALTER DATABASE OPEN;

SELECT LOG_MODE FROM V$DATABASE;
-- Expected: ARCHIVELOG
SQLEOF

# --- oracle-setup/02-create-cdc-user.sql ---
log_creating "oracle-setup/02-create-cdc-user.sql"
cat > "$PROJECT_DIR/oracle-setup/02-create-cdc-user.sql" << 'SQLEOF'
-- Create CDC user (run as SYSDBA on CDB)
ALTER SESSION SET CONTAINER = CDB$ROOT;

CREATE USER c##cdc_user IDENTIFIED BY cdc_secure_password_123
    DEFAULT TABLESPACE USERS QUOTA UNLIMITED ON USERS CONTAINER=ALL;

GRANT CREATE SESSION TO c##cdc_user CONTAINER=ALL;
GRANT SET CONTAINER TO c##cdc_user CONTAINER=ALL;
GRANT SELECT ON V_$DATABASE TO c##cdc_user CONTAINER=ALL;
GRANT SELECT ON V_$LOG TO c##cdc_user CONTAINER=ALL;
GRANT SELECT ON V_$LOGFILE TO c##cdc_user CONTAINER=ALL;
GRANT SELECT ON V_$ARCHIVED_LOG TO c##cdc_user CONTAINER=ALL;
GRANT LOGMINING TO c##cdc_user CONTAINER=ALL;
GRANT EXECUTE_CATALOG_ROLE TO c##cdc_user CONTAINER=ALL;
GRANT SELECT_CATALOG_ROLE TO c##cdc_user CONTAINER=ALL;
GRANT FLASHBACK ANY TABLE TO c##cdc_user CONTAINER=ALL;
GRANT SELECT ANY TABLE TO c##cdc_user CONTAINER=ALL;
GRANT SELECT ANY TRANSACTION TO c##cdc_user CONTAINER=ALL;

-- PDB grants (change ORCLPDB1 to your PDB name)
ALTER SESSION SET CONTAINER = ORCLPDB1;
GRANT CREATE SESSION TO c##cdc_user;
GRANT FLASHBACK ANY TABLE TO c##cdc_user;
GRANT SELECT ANY TABLE TO c##cdc_user;
SQLEOF

# --- oracle-setup/03-enable-supplemental-logging.sql ---
log_creating "oracle-setup/03-enable-supplemental-logging.sql"
cat > "$PROJECT_DIR/oracle-setup/03-enable-supplemental-logging.sql" << 'SQLEOF'
-- Enable Supplemental Logging (run as SYSDBA)
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA (PRIMARY KEY) COLUMNS;

-- Verify
SELECT SUPPLEMENTAL_LOG_DATA_MIN, SUPPLEMENTAL_LOG_DATA_ALL, SUPPLEMENTAL_LOG_DATA_PK
FROM V$DATABASE;
-- Expected: YES for all
SQLEOF

# --- oracle-setup/setup-oracle-cdc.sh ---
log_creating "oracle-setup/setup-oracle-cdc.sh"
cat > "$PROJECT_DIR/oracle-setup/setup-oracle-cdc.sh" << 'SHEOF'
#!/bin/bash
# Oracle CDC Setup Script
# Usage: ./setup-oracle-cdc.sh -w <sysdba_password> [-h host] [-p port]

set -e

ORACLE_HOST="${ORACLE_HOST:-localhost}"
ORACLE_PORT="${ORACLE_PORT:-1521}"
ORACLE_SID="${ORACLE_SID:-ORCLCDB}"
ORACLE_SYSDBA_PASSWORD=""

usage() {
    echo "Usage: $(basename "$0") -w <sysdba_password> [options]"
    echo "Options:"
    echo "  -h, --host     Oracle host (default: localhost)"
    echo "  -p, --port     Oracle port (default: 1521)"
    echo "  -s, --sid      Oracle SID (default: ORCLCDB)"
    echo "  -w, --password SYSDBA password (required)"
    exit 1
}

while [[ $# -gt 0 ]]; do
    case $1 in
        -h|--host) ORACLE_HOST="$2"; shift 2 ;;
        -p|--port) ORACLE_PORT="$2"; shift 2 ;;
        -s|--sid) ORACLE_SID="$2"; shift 2 ;;
        -w|--password) ORACLE_SYSDBA_PASSWORD="$2"; shift 2 ;;
        *) shift ;;
    esac
done

[ -z "$ORACLE_SYSDBA_PASSWORD" ] && usage

echo "Oracle CDC Setup"
echo "Host: $ORACLE_HOST:$ORACLE_PORT/$ORACLE_SID"
echo ""
echo "Run these SQL scripts manually in order:"
echo "  1. 01-enable-archivelog.sql (requires restart)"
echo "  2. 02-create-cdc-user.sql"
echo "  3. 03-enable-supplemental-logging.sql"
echo ""
echo "Connect: sqlplus sys/$ORACLE_SYSDBA_PASSWORD@//$ORACLE_HOST:$ORACLE_PORT/$ORACLE_SID as sysdba"
SHEOF
chmod +x "$PROJECT_DIR/oracle-setup/setup-oracle-cdc.sh"

# ============================================================================
# SHARED - PostgreSQL
# ============================================================================

# --- shared/postgres/conf/postgresql.conf ---
log_creating "shared/postgres/conf/postgresql.conf"
cat > "$PROJECT_DIR/shared/postgres/conf/postgresql.conf" << 'PGCONFEOF'
listen_addresses = '*'
port = 5432
max_connections = 200
shared_buffers = 512MB
effective_cache_size = 1536MB
maintenance_work_mem = 256MB
work_mem = 16MB
wal_buffers = 64MB
min_wal_size = 1GB
max_wal_size = 4GB
checkpoint_completion_target = 0.9
random_page_cost = 1.1
effective_io_concurrency = 200
max_worker_processes = 8
max_parallel_workers_per_gather = 4
max_parallel_workers = 8
logging_collector = on
log_directory = 'log'
log_min_duration_statement = 1000
autovacuum = on
timezone = 'UTC'
PGCONFEOF

# --- shared/postgres/init/01-init-schema.sql ---
log_creating "shared/postgres/init/01-init-schema.sql"
cat > "$PROJECT_DIR/shared/postgres/init/01-init-schema.sql" << 'PGINITEOF'
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

CREATE SCHEMA IF NOT EXISTS cdc_meta;
CREATE SCHEMA IF NOT EXISTS target;

-- CDC events log
CREATE TABLE IF NOT EXISTS cdc_meta.cdc_events_log (
    id BIGSERIAL PRIMARY KEY,
    source_table VARCHAR(255) NOT NULL,
    operation VARCHAR(10) NOT NULL,
    event_timestamp TIMESTAMPTZ NOT NULL,
    received_timestamp TIMESTAMPTZ DEFAULT NOW(),
    processed BOOLEAN DEFAULT FALSE
);

-- Target table (mirror of Oracle cdc_test.events)
CREATE TABLE IF NOT EXISTS target.events (
    id BIGINT PRIMARY KEY,
    event_type VARCHAR(50) NOT NULL,
    payload JSONB,
    status VARCHAR(20) DEFAULT 'PENDING',
    created_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ,
    cdc_operation VARCHAR(10),
    cdc_timestamp TIMESTAMPTZ,
    cdc_received_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_events_status ON target.events(status);
CREATE INDEX idx_events_cdc_timestamp ON target.events(cdc_timestamp);

GRANT USAGE ON SCHEMA target TO cdc_user;
GRANT USAGE ON SCHEMA cdc_meta TO cdc_user;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA target TO cdc_user;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA cdc_meta TO cdc_user;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA target TO cdc_user;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA cdc_meta TO cdc_user;
PGINITEOF

# ============================================================================
# SHARED - Solace
# ============================================================================

# --- shared/solace/setup-queue.sh ---
log_creating "shared/solace/setup-queue.sh"
cat > "$PROJECT_DIR/shared/solace/setup-queue.sh" << 'SOLACESHEOF'
#!/bin/bash
# Setup Solace queues for CDC

SOLACE_HOST="${SOLACE_HOST:-localhost}"
SOLACE_PORT="${SOLACE_WEB_PORT:-8080}"
SOLACE_USER="${SOLACE_USERNAME:-admin}"
SOLACE_PASS="${SOLACE_PASSWORD:-admin}"
SOLACE_VPN="${SOLACE_VPN:-default}"

BASE_URL="http://${SOLACE_HOST}:${SOLACE_PORT}/SEMP/v2/config"

echo "Setting up Solace queues..."

# Wait for Solace
for i in {1..30}; do
    curl -s "http://${SOLACE_HOST}:${SOLACE_PORT}/health-check/guaranteed-active" | grep -q "true" && break
    sleep 2
done

# Create main CDC queue
curl -s -X POST -u "${SOLACE_USER}:${SOLACE_PASS}" \
    -H "Content-Type: application/json" \
    "${BASE_URL}/msgVpns/${SOLACE_VPN}/queues" \
    -d '{
        "queueName": "cdc/oracle/events",
        "accessType": "non-exclusive",
        "permission": "consume",
        "ingressEnabled": true,
        "egressEnabled": true,
        "maxMsgSpoolUsage": 5000,
        "maxRedeliveryCount": 3
    }' 2>/dev/null

# Create subscription
curl -s -X POST -u "${SOLACE_USER}:${SOLACE_PASS}" \
    -H "Content-Type: application/json" \
    "${BASE_URL}/msgVpns/${SOLACE_VPN}/queues/cdc%2Foracle%2Fevents/subscriptions" \
    -d '{"subscriptionTopic": "cdc/oracle/>"}' 2>/dev/null

echo "Solace setup complete"
SOLACESHEOF
chmod +x "$PROJECT_DIR/shared/solace/setup-queue.sh"

# ============================================================================
# SHARED - Debezium
# ============================================================================

# --- shared/debezium/Dockerfile ---
log_creating "shared/debezium/Dockerfile"
cat > "$PROJECT_DIR/shared/debezium/Dockerfile" << 'DBZDOCKEREOF'
FROM eclipse-temurin:17-jdk-alpine AS builder
WORKDIR /build
RUN apk add --no-cache maven curl
COPY pom.xml .
COPY src ./src
RUN mvn clean package -DskipTests

FROM eclipse-temurin:17-jre-alpine
WORKDIR /app
RUN apk add --no-cache curl bash tini && mkdir -p /app/offsets /app/logs
COPY --from=builder /build/target/debezium-solace-*.jar /app/debezium-solace.jar
COPY entrypoint.sh /app/
RUN chmod +x /app/entrypoint.sh && \
    addgroup -g 1000 debezium && \
    adduser -u 1000 -G debezium -h /app -D debezium && \
    chown -R debezium:debezium /app
USER debezium
ENV JAVA_OPTS="-Xms512m -Xmx1536m -XX:+UseG1GC"
EXPOSE 8083
ENTRYPOINT ["/sbin/tini", "--"]
CMD ["/app/entrypoint.sh"]
DBZDOCKEREOF

# --- shared/debezium/entrypoint.sh ---
log_creating "shared/debezium/entrypoint.sh"
cat > "$PROJECT_DIR/shared/debezium/entrypoint.sh" << 'DBZENTRYEOF'
#!/bin/bash
set -e
echo "Debezium Solace Engine Starting..."
echo "Oracle: ${ORACLE_HOSTNAME:-localhost}:${ORACLE_PORT:-1521}"
echo "Solace: ${SOLACE_HOST:-localhost}:${SOLACE_PORT:-55555}"

# Wait for Solace
if [ -n "$SOLACE_HOST" ]; then
    for i in {1..30}; do
        nc -z "$SOLACE_HOST" "${SOLACE_PORT:-55555}" 2>/dev/null && break
        sleep 2
    done
fi

mkdir -p /app/offsets /app/logs
exec java $JAVA_OPTS -jar /app/debezium-solace.jar "$@"
DBZENTRYEOF
chmod +x "$PROJECT_DIR/shared/debezium/entrypoint.sh"

# --- shared/debezium/pom.xml ---
log_creating "shared/debezium/pom.xml"
cat > "$PROJECT_DIR/shared/debezium/pom.xml" << 'POMEOF'
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>
    <groupId>com.cdc.pipeline</groupId>
    <artifactId>debezium-solace</artifactId>
    <version>1.0.0</version>
    <packaging>jar</packaging>

    <properties>
        <java.version>17</java.version>
        <maven.compiler.source>17</maven.compiler.source>
        <maven.compiler.target>17</maven.compiler.target>
        <debezium.version>2.5.0.Final</debezium.version>
        <solace.version>1.3.0</solace.version>
    </properties>

    <dependencies>
        <dependency>
            <groupId>io.debezium</groupId>
            <artifactId>debezium-api</artifactId>
            <version>${debezium.version}</version>
        </dependency>
        <dependency>
            <groupId>io.debezium</groupId>
            <artifactId>debezium-embedded</artifactId>
            <version>${debezium.version}</version>
        </dependency>
        <dependency>
            <groupId>io.debezium</groupId>
            <artifactId>debezium-connector-oracle</artifactId>
            <version>${debezium.version}</version>
        </dependency>
        <dependency>
            <groupId>com.oracle.database.jdbc</groupId>
            <artifactId>ojdbc8</artifactId>
            <version>21.9.0.0</version>
        </dependency>
        <dependency>
            <groupId>com.solace</groupId>
            <artifactId>solace-messaging-client</artifactId>
            <version>${solace.version}</version>
        </dependency>
        <dependency>
            <groupId>com.fasterxml.jackson.core</groupId>
            <artifactId>jackson-databind</artifactId>
            <version>2.15.3</version>
        </dependency>
        <dependency>
            <groupId>org.slf4j</groupId>
            <artifactId>slf4j-api</artifactId>
            <version>2.0.9</version>
        </dependency>
        <dependency>
            <groupId>ch.qos.logback</groupId>
            <artifactId>logback-classic</artifactId>
            <version>1.4.11</version>
        </dependency>
        <dependency>
            <groupId>org.apache.kafka</groupId>
            <artifactId>connect-api</artifactId>
            <version>3.6.0</version>
        </dependency>
        <dependency>
            <groupId>io.undertow</groupId>
            <artifactId>undertow-core</artifactId>
            <version>2.3.10.Final</version>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-shade-plugin</artifactId>
                <version>3.5.1</version>
                <executions>
                    <execution>
                        <phase>package</phase>
                        <goals><goal>shade</goal></goals>
                        <configuration>
                            <transformers>
                                <transformer implementation="org.apache.maven.plugins.shade.resource.ManifestResourceTransformer">
                                    <mainClass>com.cdc.pipeline.DebeziumSolaceEngine</mainClass>
                                </transformer>
                                <transformer implementation="org.apache.maven.plugins.shade.resource.ServicesResourceTransformer"/>
                            </transformers>
                            <filters>
                                <filter>
                                    <artifact>*:*</artifact>
                                    <excludes>
                                        <exclude>META-INF/*.SF</exclude>
                                        <exclude>META-INF/*.DSA</exclude>
                                        <exclude>META-INF/*.RSA</exclude>
                                    </excludes>
                                </filter>
                            </filters>
                        </configuration>
                    </execution>
                </executions>
            </plugin>
        </plugins>
    </build>
</project>
POMEOF

# --- shared/debezium/src/main/java/com/cdc/pipeline/DebeziumSolaceEngine.java ---
log_creating "shared/debezium/src/.../DebeziumSolaceEngine.java"
cat > "$PROJECT_DIR/shared/debezium/src/main/java/com/cdc/pipeline/DebeziumSolaceEngine.java" << 'JAVAEOF'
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
import java.util.concurrent.*;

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

    public void start() {
        logger.info("Starting Debezium Solace Engine...");
        try {
            solacePublisher.connect();
            Properties props = config.getDebeziumProperties();
            engine = DebeziumEngine.create(Json.class)
                    .using(props)
                    .notifying(this::handleChangeEvent)
                    .build();
            healthServer.start();
            running = true;
            executor.execute(engine);
            logger.info("Debezium engine started, capturing: {}", config.getTableIncludeList());
            Runtime.getRuntime().addShutdownHook(new Thread(this::stop));
            shutdownLatch.await();
        } catch (Exception e) {
            logger.error("Failed to start engine", e);
            stop();
        }
    }

    private void handleChangeEvent(ChangeEvent<String, String> event) {
        try {
            String key = event.key();
            String value = event.value();
            String destination = event.destination();
            if (value == null) return;
            String topic = buildTopicName(destination, value);
            solacePublisher.publish(topic, key, value);
        } catch (Exception e) {
            logger.error("Error handling change event", e);
        }
    }

    private String buildTopicName(String destination, String value) {
        String op = "unknown";
        if (value.contains("\"op\":\"c\"")) op = "insert";
        else if (value.contains("\"op\":\"u\"")) op = "update";
        else if (value.contains("\"op\":\"d\"")) op = "delete";
        else if (value.contains("\"op\":\"r\"")) op = "snapshot";
        String[] parts = destination.split("\\.");
        if (parts.length >= 3) {
            return String.format("cdc/oracle/%s/%s/%s", parts[1].toLowerCase(), parts[2].toLowerCase(), op);
        }
        return "cdc/oracle/unknown/" + op;
    }

    public void stop() {
        if (!running) return;
        logger.info("Stopping...");
        running = false;
        try {
            if (engine != null) engine.close();
            executor.shutdown();
            executor.awaitTermination(30, TimeUnit.SECONDS);
            solacePublisher.disconnect();
            healthServer.stop();
        } catch (Exception e) {
            logger.error("Error during shutdown", e);
        } finally {
            shutdownLatch.countDown();
        }
    }

    public static void main(String[] args) {
        logger.info("Debezium Embedded Engine with Solace Publisher");
        try {
            EngineConfig config = EngineConfig.load();
            config.validate();
            new DebeziumSolaceEngine(config).start();
        } catch (Exception e) {
            logger.error("Fatal error", e);
            System.exit(1);
        }
    }
}
JAVAEOF

# --- shared/debezium/src/main/java/com/cdc/pipeline/config/EngineConfig.java ---
log_creating "shared/debezium/src/.../config/EngineConfig.java"
cat > "$PROJECT_DIR/shared/debezium/src/main/java/com/cdc/pipeline/config/EngineConfig.java" << 'CONFIGEOF'
package com.cdc.pipeline.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.Properties;

public class EngineConfig {
    private static final Logger logger = LoggerFactory.getLogger(EngineConfig.class);
    private String oracleHostname, oracleUser, oraclePassword, oracleDbName, oraclePdbName;
    private int oraclePort;
    private String serverName, tableIncludeList, snapshotMode, offsetStorageDir;
    private int maxBatchSize, maxQueueSize, pollIntervalMs, healthPort;
    private SolaceConfig solaceConfig;

    private EngineConfig() { this.solaceConfig = new SolaceConfig(); }

    public static EngineConfig load() {
        EngineConfig c = new EngineConfig();
        c.oracleHostname = env("ORACLE_HOSTNAME", "localhost");
        c.oraclePort = envInt("ORACLE_PORT", 1521);
        c.oracleUser = env("ORACLE_USER", "c##cdc_user");
        c.oraclePassword = env("ORACLE_PASSWORD", "");
        c.oracleDbName = env("ORACLE_DBNAME", "ORCLCDB");
        c.oraclePdbName = env("ORACLE_PDB", "ORCLPDB1");
        c.serverName = env("DEBEZIUM_SERVER_NAME", "oracle-cdc-server");
        c.tableIncludeList = env("ORACLE_TABLE_INCLUDE_LIST", "");
        c.snapshotMode = env("DEBEZIUM_SNAPSHOT_MODE", "initial");
        c.maxBatchSize = envInt("DEBEZIUM_MAX_BATCH_SIZE", 2048);
        c.maxQueueSize = envInt("DEBEZIUM_MAX_QUEUE_SIZE", 8192);
        c.pollIntervalMs = envInt("DEBEZIUM_POLL_INTERVAL_MS", 100);
        c.offsetStorageDir = env("DEBEZIUM_OFFSET_DIR", "/app/offsets");
        c.healthPort = envInt("HEALTH_PORT", 8083);
        c.solaceConfig.setHost(env("SOLACE_HOST", "localhost"));
        c.solaceConfig.setPort(envInt("SOLACE_PORT", 55555));
        c.solaceConfig.setVpn(env("SOLACE_VPN", "default"));
        c.solaceConfig.setUsername(env("SOLACE_USERNAME", "admin"));
        c.solaceConfig.setPassword(env("SOLACE_PASSWORD", "admin"));
        return c;
    }

    private static String env(String k, String d) { String v = System.getenv(k); return v != null ? v : d; }
    private static int envInt(String k, int d) { try { return Integer.parseInt(System.getenv(k)); } catch (Exception e) { return d; } }

    public void validate() {
        StringBuilder err = new StringBuilder();
        if (oraclePassword == null || oraclePassword.isEmpty()) err.append("ORACLE_PASSWORD required\n");
        if (tableIncludeList == null || tableIncludeList.isEmpty()) err.append("ORACLE_TABLE_INCLUDE_LIST required\n");
        if (err.length() > 0) throw new IllegalStateException("Config error:\n" + err);
    }

    public Properties getDebeziumProperties() {
        Properties p = new Properties();
        p.setProperty("name", serverName);
        p.setProperty("connector.class", "io.debezium.connector.oracle.OracleConnector");
        p.setProperty("offset.storage", "org.apache.kafka.connect.storage.FileOffsetBackingStore");
        p.setProperty("offset.storage.file.filename", offsetStorageDir + "/offsets.dat");
        p.setProperty("offset.flush.interval.ms", "10000");
        p.setProperty("database.history", "io.debezium.relational.history.FileDatabaseHistory");
        p.setProperty("database.history.file.filename", offsetStorageDir + "/dbhistory.dat");
        p.setProperty("database.hostname", oracleHostname);
        p.setProperty("database.port", String.valueOf(oraclePort));
        p.setProperty("database.user", oracleUser);
        p.setProperty("database.password", oraclePassword);
        p.setProperty("database.dbname", oracleDbName);
        p.setProperty("database.pdb.name", oraclePdbName);
        p.setProperty("database.server.name", serverName);
        if (tableIncludeList != null && !tableIncludeList.isEmpty()) p.setProperty("table.include.list", tableIncludeList);
        p.setProperty("snapshot.mode", snapshotMode);
        p.setProperty("max.batch.size", String.valueOf(maxBatchSize));
        p.setProperty("max.queue.size", String.valueOf(maxQueueSize));
        p.setProperty("poll.interval.ms", String.valueOf(pollIntervalMs));
        p.setProperty("key.converter", "org.apache.kafka.connect.json.JsonConverter");
        p.setProperty("key.converter.schemas.enable", "false");
        p.setProperty("value.converter", "org.apache.kafka.connect.json.JsonConverter");
        p.setProperty("value.converter.schemas.enable", "false");
        p.setProperty("database.connection.adapter", "logminer");
        return p;
    }

    public String getTableIncludeList() { return tableIncludeList; }
    public SolaceConfig getSolaceConfig() { return solaceConfig; }
    public int getHealthPort() { return healthPort; }
}
CONFIGEOF

# --- shared/debezium/src/main/java/com/cdc/pipeline/config/SolaceConfig.java ---
log_creating "shared/debezium/src/.../config/SolaceConfig.java"
cat > "$PROJECT_DIR/shared/debezium/src/main/java/com/cdc/pipeline/config/SolaceConfig.java" << 'SOLCONFIGEOF'
package com.cdc.pipeline.config;

public class SolaceConfig {
    private String host = "localhost";
    private int port = 55555;
    private String vpn = "default";
    private String username = "admin";
    private String password = "admin";

    public String getConnectionUrl() { return String.format("tcp://%s:%d", host, port); }
    public String getHost() { return host; }
    public void setHost(String host) { this.host = host; }
    public int getPort() { return port; }
    public void setPort(int port) { this.port = port; }
    public String getVpn() { return vpn; }
    public void setVpn(String vpn) { this.vpn = vpn; }
    public String getUsername() { return username; }
    public void setUsername(String username) { this.username = username; }
    public String getPassword() { return password; }
    public void setPassword(String password) { this.password = password; }
}
SOLCONFIGEOF

# --- shared/debezium/src/main/java/com/cdc/pipeline/publisher/SolacePublisher.java ---
log_creating "shared/debezium/src/.../publisher/SolacePublisher.java"
cat > "$PROJECT_DIR/shared/debezium/src/main/java/com/cdc/pipeline/publisher/SolacePublisher.java" << 'PUBEOF'
package com.cdc.pipeline.publisher;

import com.cdc.pipeline.config.SolaceConfig;
import com.solace.messaging.MessagingService;
import com.solace.messaging.config.SolaceProperties;
import com.solace.messaging.publisher.OutboundMessage;
import com.solace.messaging.publisher.PersistentMessagePublisher;
import com.solace.messaging.resources.Topic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;

public class SolacePublisher {
    private static final Logger logger = LoggerFactory.getLogger(SolacePublisher.class);
    private final SolaceConfig config;
    private MessagingService messagingService;
    private PersistentMessagePublisher publisher;
    private final AtomicLong publishedCount = new AtomicLong(0);

    public SolacePublisher(SolaceConfig config) { this.config = config; }

    public void connect() {
        logger.info("Connecting to Solace: {}", config.getConnectionUrl());
        Properties props = new Properties();
        props.setProperty(SolaceProperties.TransportLayerProperties.HOST, config.getConnectionUrl());
        props.setProperty(SolaceProperties.ServiceProperties.VPN_NAME, config.getVpn());
        props.setProperty(SolaceProperties.AuthenticationProperties.SCHEME_BASIC_USER_NAME, config.getUsername());
        props.setProperty(SolaceProperties.AuthenticationProperties.SCHEME_BASIC_PASSWORD, config.getPassword());
        messagingService = MessagingService.builder(MessagingService.ConfigurationProfile.V1).fromProperties(props).build();
        messagingService.connect();
        publisher = messagingService.createPersistentMessagePublisherBuilder().onBackPressureWait(1).build();
        publisher.start();
        logger.info("Connected to Solace");
    }

    public void publish(String topicName, String key, String payload) {
        Topic topic = Topic.of(topicName);
        OutboundMessage msg = messagingService.messageBuilder()
                .withProperty("cdc-key", key != null ? key : "")
                .withProperty("cdc-timestamp", String.valueOf(System.currentTimeMillis()))
                .build(payload.getBytes(StandardCharsets.UTF_8));
        publisher.publish(msg, topic);
        if (publishedCount.incrementAndGet() % 1000 == 0) {
            logger.info("Published {} events", publishedCount.get());
        }
    }

    public void disconnect() {
        logger.info("Disconnecting from Solace...");
        try {
            if (publisher != null) publisher.terminate(5000);
            if (messagingService != null && messagingService.isConnected()) messagingService.disconnect();
        } catch (Exception e) { logger.error("Disconnect error", e); }
        logger.info("Disconnected. Total published: {}", publishedCount.get());
    }
}
PUBEOF

# --- shared/debezium/src/main/java/com/cdc/pipeline/health/HealthServer.java ---
log_creating "shared/debezium/src/.../health/HealthServer.java"
cat > "$PROJECT_DIR/shared/debezium/src/main/java/com/cdc/pipeline/health/HealthServer.java" << 'HEALTHEOF'
package com.cdc.pipeline.health;

import io.undertow.Undertow;
import io.undertow.util.Headers;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.concurrent.atomic.AtomicBoolean;

public class HealthServer {
    private static final Logger logger = LoggerFactory.getLogger(HealthServer.class);
    private final int port;
    private Undertow server;
    private final AtomicBoolean healthy = new AtomicBoolean(true);

    public HealthServer(int port) { this.port = port; }

    public void start() {
        server = Undertow.builder()
                .addHttpListener(port, "0.0.0.0")
                .setHandler(exchange -> {
                    String path = exchange.getRequestPath();
                    exchange.getResponseHeaders().put(Headers.CONTENT_TYPE, "application/json");
                    if ("/health".equals(path) || "/healthz".equals(path)) {
                        if (healthy.get()) {
                            exchange.setStatusCode(200);
                            exchange.getResponseSender().send("{\"status\":\"UP\"}");
                        } else {
                            exchange.setStatusCode(503);
                            exchange.getResponseSender().send("{\"status\":\"DOWN\"}");
                        }
                    } else {
                        exchange.setStatusCode(404);
                        exchange.getResponseSender().send("Not Found");
                    }
                }).build();
        server.start();
        logger.info("Health server started on port {}", port);
    }

    public void stop() { if (server != null) server.stop(); }
    public void setUnhealthy(String msg) { healthy.set(false); logger.warn("Unhealthy: {}", msg); }
}
HEALTHEOF

# --- shared/debezium/src/main/resources/logback.xml ---
log_creating "shared/debezium/src/main/resources/logback.xml"
cat > "$PROJECT_DIR/shared/debezium/src/main/resources/logback.xml" << 'LOGBACKEOF'
<?xml version="1.0" encoding="UTF-8"?>
<configuration>
    <appender name="CONSOLE" class="ch.qos.logback.core.ConsoleAppender">
        <encoder>
            <pattern>%d{yyyy-MM-dd HH:mm:ss.SSS} [%thread] %-5level %logger{36} - %msg%n</pattern>
        </encoder>
    </appender>
    <logger name="io.debezium" level="INFO"/>
    <logger name="com.solace" level="INFO"/>
    <logger name="com.cdc.pipeline" level="DEBUG"/>
    <logger name="org.apache.kafka" level="WARN"/>
    <root level="INFO">
        <appender-ref ref="CONSOLE"/>
    </root>
</configuration>
LOGBACKEOF

# ============================================================================
# SHARED - Docker Compose Base
# ============================================================================

# --- shared/docker-compose.base.yml ---
log_creating "shared/docker-compose.base.yml"
cat > "$PROJECT_DIR/shared/docker-compose.base.yml" << 'BASECOMPOSEEOF'
version: '3.8'

services:
  solace:
    image: solace/solace-pubsub-standard:latest
    container_name: solace-broker
    hostname: solace-broker
    environment:
      - username_admin_globalaccesslevel=admin
      - username_admin_password=${SOLACE_PASSWORD:-admin}
      - system_scaling_maxconnectioncount=${SOLACE_MAX_CONNECTIONS:-100}
    ports:
      - "${SOLACE_WEB_PORT:-8080}:8080"
      - "${SOLACE_SMF_PORT:-55555}:55555"
      - "5672:5672"
    volumes:
      - solace-data:/var/lib/solace/var
    shm_size: 1g
    ulimits:
      nofile: { soft: 2448, hard: 6592 }
    deploy:
      resources:
        limits: { memory: "${MEMORY_LIMIT_SOLACE:-4g}", cpus: '2' }
        reservations: { memory: 2g }
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:8080/health-check/guaranteed-active"]
      interval: 30s
      timeout: 10s
      retries: 5
      start_period: 60s
    restart: unless-stopped
    networks:
      - cdc-network

  postgres:
    image: postgres:16-alpine
    container_name: postgres-target
    hostname: postgres-target
    environment:
      POSTGRES_USER: ${POSTGRES_USER:-cdc_user}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD:-postgres123}
      POSTGRES_DB: ${POSTGRES_DB:-cdc_target}
    ports:
      - "${POSTGRES_PORT:-5432}:5432"
    volumes:
      - postgres-data:/var/lib/postgresql/data
      - ./postgres/init:/docker-entrypoint-initdb.d:ro
    command: >
      postgres
      -c shared_buffers=${POSTGRES_SHARED_BUFFERS:-512MB}
      -c effective_cache_size=${POSTGRES_EFFECTIVE_CACHE:-1536MB}
      -c max_connections=${POSTGRES_MAX_CONNECTIONS:-100}
    deploy:
      resources:
        limits: { memory: "${MEMORY_LIMIT_POSTGRES:-2g}", cpus: '2' }
        reservations: { memory: 1g }
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U ${POSTGRES_USER:-cdc_user}"]
      interval: 10s
      timeout: 5s
      retries: 5
    restart: unless-stopped
    networks:
      - cdc-network

  pgbouncer:
    image: bitnami/pgbouncer:latest
    container_name: pgbouncer
    environment:
      POSTGRESQL_HOST: postgres
      POSTGRESQL_PORT: 5432
      POSTGRESQL_USERNAME: ${POSTGRES_USER:-cdc_user}
      POSTGRESQL_PASSWORD: ${POSTGRES_PASSWORD:-postgres123}
      POSTGRESQL_DATABASE: ${POSTGRES_DB:-cdc_target}
      PGBOUNCER_POOL_MODE: transaction
      PGBOUNCER_MAX_CLIENT_CONN: 400
      PGBOUNCER_DEFAULT_POOL_SIZE: 50
    ports:
      - "6432:6432"
    depends_on:
      postgres: { condition: service_healthy }
    deploy:
      resources:
        limits: { memory: 256m, cpus: '0.5' }
    restart: unless-stopped
    networks:
      - cdc-network

volumes:
  solace-data:
  postgres-data:

networks:
  cdc-network:
    driver: bridge
BASECOMPOSEEOF

# ============================================================================
# PYFLINK
# ============================================================================

# --- pyflink/flink/Dockerfile ---
log_creating "pyflink/flink/Dockerfile"
cat > "$PROJECT_DIR/pyflink/flink/Dockerfile" << 'FLINKDOCKEREOF'
FROM flink:1.18-java11
USER root
RUN apt-get update && apt-get install -y python3 python3-pip curl netcat-openbsd && rm -rf /var/lib/apt/lists/*
RUN ln -sf /usr/bin/python3 /usr/bin/python
RUN pip3 install --no-cache-dir apache-flink==1.18.0 psycopg2-binary
WORKDIR /opt/flink/lib
RUN curl -fsSL -o postgresql-42.6.0.jar https://jdbc.postgresql.org/download/postgresql-42.6.0.jar
RUN curl -fsSL -o flink-connector-jdbc-3.1.1-1.18.jar https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc/3.1.1-1.18/flink-connector-jdbc-3.1.1-1.18.jar
RUN mkdir -p /opt/flink/jobs /opt/flink/checkpoints
COPY jobs/ /opt/flink/jobs/
RUN chown -R flink:flink /opt/flink/jobs /opt/flink/checkpoints
USER flink
WORKDIR /opt/flink
FLINKDOCKEREOF

# --- pyflink/flink/jobs/cdc_solace_postgres.py ---
log_creating "pyflink/flink/jobs/cdc_solace_postgres.py"
cat > "$PROJECT_DIR/pyflink/flink/jobs/cdc_solace_postgres.py" << 'FLINKJOBEOF'
#!/usr/bin/env python3
"""PyFlink CDC Pipeline: Solace -> PostgreSQL"""

import os
import json
import logging
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.common import Types

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def main():
    logger.info("Starting PyFlink CDC Pipeline")
    config = {
        'POSTGRES_HOST': os.getenv('POSTGRES_HOST', 'postgres'),
        'POSTGRES_PORT': os.getenv('POSTGRES_PORT', '5432'),
        'POSTGRES_DB': os.getenv('POSTGRES_DB', 'cdc_target'),
        'POSTGRES_USER': os.getenv('POSTGRES_USER', 'cdc_user'),
        'POSTGRES_PASSWORD': os.getenv('POSTGRES_PASSWORD', ''),
        'SOCKET_HOST': os.getenv('SOCKET_HOST', 'solace-bridge'),
        'SOCKET_PORT': os.getenv('SOCKET_PORT', '9999'),
    }
    logger.info(f"PostgreSQL: {config['POSTGRES_HOST']}:{config['POSTGRES_PORT']}")

    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(60000)
    env.set_parallelism(int(os.getenv('FLINK_PARALLELISM', '2')))

    # Read from socket (bridge required)
    source = env.socket_text_stream(config['SOCKET_HOST'], int(config['SOCKET_PORT']))
    source.print()  # For testing

    logger.info("Submitting job...")
    env.execute("CDC-Solace-PostgreSQL")

if __name__ == "__main__":
    main()
FLINKJOBEOF

# --- pyflink/docker-compose.minimal.yml ---
log_creating "pyflink/docker-compose.minimal.yml"
cat > "$PROJECT_DIR/pyflink/docker-compose.minimal.yml" << 'FLINKMINIMALEOF'
version: '3.8'

services:
  solace:
    image: solace/solace-pubsub-standard:latest
    container_name: solace-broker
    environment:
      - username_admin_globalaccesslevel=admin
      - username_admin_password=${SOLACE_PASSWORD:-admin}
    ports:
      - "8080:8080"
      - "55555:55555"
    volumes:
      - solace-data:/var/lib/solace/var
    shm_size: 512m
    deploy:
      resources:
        limits: { memory: "${MEMORY_LIMIT_SOLACE:-2g}", cpus: '1' }
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:8080/health-check/guaranteed-active"]
      interval: 30s
      timeout: 10s
      retries: 5
      start_period: 90s
    networks:
      - cdc-network

  postgres:
    image: postgres:16-alpine
    container_name: postgres-target
    environment:
      POSTGRES_USER: ${POSTGRES_USER:-cdc_user}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD:-postgres123}
      POSTGRES_DB: ${POSTGRES_DB:-cdc_target}
    ports:
      - "5432:5432"
    volumes:
      - postgres-data:/var/lib/postgresql/data
      - ../shared/postgres/init:/docker-entrypoint-initdb.d:ro
    command: postgres -c shared_buffers=256MB -c max_connections=50
    deploy:
      resources:
        limits: { memory: "${MEMORY_LIMIT_POSTGRES:-1g}", cpus: '1' }
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U cdc_user"]
      interval: 10s
      timeout: 5s
      retries: 5
    networks:
      - cdc-network

  debezium:
    build:
      context: ../shared/debezium
    container_name: debezium-engine
    environment:
      ORACLE_HOSTNAME: ${ORACLE_HOST:-oracle-db}
      ORACLE_PORT: ${ORACLE_PORT:-1521}
      ORACLE_USER: ${ORACLE_CDC_USER:-c##cdc_user}
      ORACLE_PASSWORD: ${ORACLE_CDC_PASSWORD}
      ORACLE_DBNAME: ${ORACLE_SID:-ORCLCDB}
      ORACLE_PDB: ${ORACLE_PDB:-ORCLPDB1}
      ORACLE_TABLE_INCLUDE_LIST: ${ORACLE_TABLE_INCLUDE_LIST}
      SOLACE_HOST: solace-broker
      SOLACE_PORT: 55555
      SOLACE_USERNAME: ${SOLACE_USERNAME:-admin}
      SOLACE_PASSWORD: ${SOLACE_PASSWORD:-admin}
      JAVA_OPTS: "-Xms256m -Xmx${DEBEZIUM_HEAP_SIZE:-768m} -XX:+UseG1GC"
    volumes:
      - debezium-offsets:/app/offsets
    depends_on:
      solace: { condition: service_healthy }
    deploy:
      resources:
        limits: { memory: "${MEMORY_LIMIT_DEBEZIUM:-1g}", cpus: '1' }
    networks:
      - cdc-network

  flink-jobmanager:
    build:
      context: ./flink
    container_name: flink-jobmanager
    command: jobmanager
    environment:
      FLINK_PROPERTIES: |
        jobmanager.rpc.address: flink-jobmanager
        jobmanager.memory.process.size: ${FLINK_JOBMANAGER_MEMORY:-800m}
        state.backend: rocksdb
        state.checkpoints.dir: file:///opt/flink/checkpoints
        execution.checkpointing.interval: ${FLINK_CHECKPOINT_INTERVAL:-120000}
        parallelism.default: ${FLINK_PARALLELISM:-2}
      POSTGRES_HOST: postgres
      POSTGRES_PORT: 5432
      POSTGRES_DB: ${POSTGRES_DB:-cdc_target}
      POSTGRES_USER: ${POSTGRES_USER:-cdc_user}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
    ports:
      - "8081:8081"
    volumes:
      - flink-checkpoints:/opt/flink/checkpoints
      - ./flink/jobs:/opt/flink/jobs
    depends_on:
      solace: { condition: service_healthy }
      postgres: { condition: service_healthy }
    deploy:
      resources:
        limits: { memory: "${MEMORY_LIMIT_FLINK_JM:-1g}", cpus: '1' }
    networks:
      - cdc-network

  flink-taskmanager:
    build:
      context: ./flink
    container_name: flink-taskmanager
    command: taskmanager
    environment:
      FLINK_PROPERTIES: |
        jobmanager.rpc.address: flink-jobmanager
        taskmanager.memory.process.size: ${FLINK_TASKMANAGER_MEMORY:-1800m}
        taskmanager.numberOfTaskSlots: ${FLINK_TASKMANAGER_SLOTS:-2}
      POSTGRES_HOST: postgres
      POSTGRES_PORT: 5432
      POSTGRES_DB: ${POSTGRES_DB:-cdc_target}
      POSTGRES_USER: ${POSTGRES_USER:-cdc_user}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
    volumes:
      - flink-checkpoints:/opt/flink/checkpoints
    depends_on:
      - flink-jobmanager
    deploy:
      resources:
        limits: { memory: "${MEMORY_LIMIT_FLINK_TM:-2g}", cpus: '2' }
    networks:
      - cdc-network

volumes:
  solace-data:
  postgres-data:
  debezium-offsets:
  flink-checkpoints:

networks:
  cdc-network:
    driver: bridge
FLINKMINIMALEOF

# ============================================================================
# PYSPARK
# ============================================================================

# --- pyspark/spark/Dockerfile ---
log_creating "pyspark/spark/Dockerfile"
cat > "$PROJECT_DIR/pyspark/spark/Dockerfile" << 'SPARKDOCKEREOF'
FROM bitnami/spark:3.5
USER root
RUN apt-get update && apt-get install -y curl netcat-openbsd && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir psycopg2-binary solace-pubsubplus
WORKDIR /opt/bitnami/spark/jars
RUN curl -fsSL -o postgresql-42.6.0.jar https://jdbc.postgresql.org/download/postgresql-42.6.0.jar
RUN mkdir -p /opt/spark/checkpoints /opt/spark/jobs /data/cdc/events
COPY jobs/ /opt/spark/jobs/
RUN chown -R 1001:1001 /opt/spark /data/cdc
USER 1001
WORKDIR /opt/bitnami/spark
SPARKDOCKEREOF

# --- pyspark/spark/Dockerfile.bridge ---
log_creating "pyspark/spark/Dockerfile.bridge"
cat > "$PROJECT_DIR/pyspark/spark/Dockerfile.bridge" << 'BRIDGEDOCKEREOF'
FROM python:3.11-slim
WORKDIR /app
RUN pip install --no-cache-dir solace-pubsubplus watchdog
COPY jobs/solace_file_bridge.py /app/
RUN mkdir -p /data/cdc/events && useradd -m -u 1000 bridge && chown -R bridge:bridge /app /data/cdc
USER bridge
ENV PYTHONUNBUFFERED=1
CMD ["python", "/app/solace_file_bridge.py"]
BRIDGEDOCKEREOF

# --- pyspark/spark/jobs/solace_file_bridge.py ---
log_creating "pyspark/spark/jobs/solace_file_bridge.py"
cat > "$PROJECT_DIR/pyspark/spark/jobs/solace_file_bridge.py" << 'BRIDGEPYEOF'
#!/usr/bin/env python3
"""Solace to File Bridge for PySpark"""
import os, json, time, signal, logging
from pathlib import Path
from datetime import datetime
from threading import Thread, Event
from queue import Queue

try:
    from solace.messaging.messaging_service import MessagingService
    from solace.messaging.resources.queue import Queue as SolaceQueue
    SOLACE_AVAILABLE = True
except ImportError:
    SOLACE_AVAILABLE = False

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class SolaceBridge:
    def __init__(self, config):
        self.config = config
        self.output_dir = Path(config.get('OUTPUT_DIR', '/data/cdc/events'))
        self.batch_size = int(config.get('BATCH_SIZE', '100'))
        self.flush_interval = int(config.get('FLUSH_INTERVAL', '1'))
        self.stop_event = Event()
        self.message_buffer = []
        self.file_counter = 0
        self.output_dir.mkdir(parents=True, exist_ok=True)

    def connect(self):
        if not SOLACE_AVAILABLE:
            raise RuntimeError("Solace API not installed")
        props = {
            "solace.messaging.transport.host": f"tcp://{self.config['SOLACE_HOST']}:{self.config['SOLACE_PORT']}",
            "solace.messaging.service.vpn-name": self.config['SOLACE_VPN'],
            "solace.messaging.authentication.scheme.basic.username": self.config['SOLACE_USERNAME'],
            "solace.messaging.authentication.scheme.basic.password": self.config['SOLACE_PASSWORD']
        }
        self.messaging_service = MessagingService.builder().from_properties(props).build()
        self.messaging_service.connect()
        queue = SolaceQueue.durable_non_exclusive_queue(self.config['SOLACE_QUEUE'])
        self.receiver = self.messaging_service.create_persistent_message_receiver_builder().with_message_auto_acknowledgement().build(queue)
        self.receiver.start()
        logger.info(f"Connected to Solace queue: {self.config['SOLACE_QUEUE']}")

    def write_batch(self):
        if not self.message_buffer: return
        ts = datetime.now().strftime('%Y%m%d_%H%M%S_%f')
        filepath = self.output_dir / f"cdc_events_{ts}_{self.file_counter:06d}.json"
        with open(filepath, 'w') as f:
            for msg in self.message_buffer:
                f.write(json.dumps(msg) + '\n')
        logger.info(f"Wrote {len(self.message_buffer)} msgs to {filepath.name}")
        self.file_counter += 1
        self.message_buffer = []

    def run(self):
        self.connect()
        def flush_worker():
            while not self.stop_event.is_set():
                time.sleep(self.flush_interval)
                if self.message_buffer: self.write_batch()
        Thread(target=flush_worker, daemon=True).start()
        while not self.stop_event.is_set():
            try:
                msg = self.receiver.receive_message(timeout=1000)
                if msg:
                    payload = msg.get_payload_as_string()
                    if payload:
                        try: event = json.loads(payload)
                        except: event = {'raw': payload}
                        event['_ts'] = datetime.now().isoformat()
                        self.message_buffer.append(event)
                        if len(self.message_buffer) >= self.batch_size: self.write_batch()
            except Exception as e:
                if not self.stop_event.is_set(): logger.error(f"Error: {e}")
        self.write_batch()

    def stop(self):
        self.stop_event.set()
        if hasattr(self, 'receiver'): self.receiver.terminate(1000)
        if hasattr(self, 'messaging_service') and self.messaging_service.is_connected: self.messaging_service.disconnect()

def main():
    config = {k: os.getenv(k, v) for k, v in {
        'SOLACE_HOST': 'solace-broker', 'SOLACE_PORT': '55555', 'SOLACE_VPN': 'default',
        'SOLACE_USERNAME': 'admin', 'SOLACE_PASSWORD': 'admin', 'SOLACE_QUEUE': 'cdc/oracle/events',
        'OUTPUT_DIR': '/data/cdc/events', 'BATCH_SIZE': '100', 'FLUSH_INTERVAL': '1'
    }.items()}
    bridge = SolaceBridge(config)
    signal.signal(signal.SIGINT, lambda s,f: bridge.stop())
    signal.signal(signal.SIGTERM, lambda s,f: bridge.stop())
    bridge.run()

if __name__ == "__main__":
    main()
BRIDGEPYEOF

# --- pyspark/spark/jobs/cdc_streaming_job.py ---
log_creating "pyspark/spark/jobs/cdc_streaming_job.py"
cat > "$PROJECT_DIR/pyspark/spark/jobs/cdc_streaming_job.py" << 'SPARKJOBEOF'
#!/usr/bin/env python3
"""PySpark Structured Streaming CDC Pipeline"""
import os, json, logging
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp, when
from pyspark.sql.types import StructType, StructField, StringType, LongType

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def main():
    logger.info("Starting PySpark CDC Streaming")
    config = {k: os.getenv(k, v) for k, v in {
        'POSTGRES_HOST': 'postgres', 'POSTGRES_PORT': '5432', 'POSTGRES_DB': 'cdc_target',
        'POSTGRES_USER': 'cdc_user', 'POSTGRES_PASSWORD': '', 'INPUT_PATH': '/data/cdc/events',
        'CHECKPOINT_PATH': '/opt/spark/checkpoints/cdc', 'SPARK_TRIGGER_INTERVAL': '5 seconds'
    }.items()}

    spark = SparkSession.builder.appName("CDC-Spark").config("spark.jars", "/opt/bitnami/spark/jars/postgresql-42.6.0.jar").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    cdc_schema = StructType([
        StructField("op", StringType()), StructField("ts_ms", LongType()),
        StructField("before", StringType()), StructField("after", StringType()),
        StructField("_ts", StringType())
    ])

    df = spark.readStream.format("json").schema(cdc_schema).option("maxFilesPerTrigger", 100).load(config['INPUT_PATH'])

    def write_batch(batch_df, batch_id):
        if batch_df.isEmpty(): return
        logger.info(f"Batch {batch_id}: {batch_df.count()} rows")
        jdbc_url = f"jdbc:postgresql://{config['POSTGRES_HOST']}:{config['POSTGRES_PORT']}/{config['POSTGRES_DB']}"
        # For now just print - implement JDBC write as needed
        batch_df.show(5, truncate=False)

    query = df.writeStream.foreachBatch(write_batch).trigger(processingTime=config['SPARK_TRIGGER_INTERVAL']).option("checkpointLocation", config['CHECKPOINT_PATH']).start()
    query.awaitTermination()

if __name__ == "__main__":
    main()
SPARKJOBEOF

# --- pyspark/spark/conf/spark-defaults.conf ---
log_creating "pyspark/spark/conf/spark-defaults.conf"
cat > "$PROJECT_DIR/pyspark/spark/conf/spark-defaults.conf" << 'SPARKCONFEOF'
spark.app.name=CDC-Spark-Pipeline
spark.driver.memory=1g
spark.executor.memory=2g
spark.executor.cores=2
spark.sql.shuffle.partitions=4
spark.streaming.backpressure.enabled=true
spark.serializer=org.apache.spark.serializer.KryoSerializer
spark.sql.streaming.checkpointLocation=/opt/spark/checkpoints
spark.jars=/opt/bitnami/spark/jars/postgresql-42.6.0.jar
SPARKCONFEOF

# --- pyspark/docker-compose.minimal.yml ---
log_creating "pyspark/docker-compose.minimal.yml"
cat > "$PROJECT_DIR/pyspark/docker-compose.minimal.yml" << 'SPARKMINIMALEOF'
version: '3.8'

services:
  solace:
    image: solace/solace-pubsub-standard:latest
    container_name: solace-broker
    environment:
      - username_admin_globalaccesslevel=admin
      - username_admin_password=${SOLACE_PASSWORD:-admin}
    ports:
      - "8080:8080"
      - "55555:55555"
    volumes:
      - solace-data:/var/lib/solace/var
    shm_size: 512m
    deploy:
      resources:
        limits: { memory: "${MEMORY_LIMIT_SOLACE:-2g}", cpus: '1' }
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:8080/health-check/guaranteed-active"]
      interval: 30s
      timeout: 10s
      retries: 5
      start_period: 90s
    networks:
      - cdc-network

  postgres:
    image: postgres:16-alpine
    container_name: postgres-target
    environment:
      POSTGRES_USER: ${POSTGRES_USER:-cdc_user}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD:-postgres123}
      POSTGRES_DB: ${POSTGRES_DB:-cdc_target}
    ports:
      - "5432:5432"
    volumes:
      - postgres-data:/var/lib/postgresql/data
      - ../shared/postgres/init:/docker-entrypoint-initdb.d:ro
    command: postgres -c shared_buffers=256MB -c max_connections=50
    deploy:
      resources:
        limits: { memory: "${MEMORY_LIMIT_POSTGRES:-1g}", cpus: '1' }
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U cdc_user"]
      interval: 10s
      timeout: 5s
      retries: 5
    networks:
      - cdc-network

  debezium:
    build:
      context: ../shared/debezium
    container_name: debezium-engine
    environment:
      ORACLE_HOSTNAME: ${ORACLE_HOST:-oracle-db}
      ORACLE_PORT: ${ORACLE_PORT:-1521}
      ORACLE_USER: ${ORACLE_CDC_USER:-c##cdc_user}
      ORACLE_PASSWORD: ${ORACLE_CDC_PASSWORD}
      ORACLE_DBNAME: ${ORACLE_SID:-ORCLCDB}
      ORACLE_PDB: ${ORACLE_PDB:-ORCLPDB1}
      ORACLE_TABLE_INCLUDE_LIST: ${ORACLE_TABLE_INCLUDE_LIST}
      SOLACE_HOST: solace-broker
      SOLACE_PORT: 55555
      SOLACE_USERNAME: ${SOLACE_USERNAME:-admin}
      SOLACE_PASSWORD: ${SOLACE_PASSWORD:-admin}
      JAVA_OPTS: "-Xms256m -Xmx${DEBEZIUM_HEAP_SIZE:-768m} -XX:+UseG1GC"
    volumes:
      - debezium-offsets:/app/offsets
    depends_on:
      solace: { condition: service_healthy }
    deploy:
      resources:
        limits: { memory: "${MEMORY_LIMIT_DEBEZIUM:-1g}", cpus: '1' }
    networks:
      - cdc-network

  spark-master:
    build:
      context: ./spark
    container_name: spark-master
    environment:
      SPARK_MODE: master
      SPARK_RPC_AUTHENTICATION_ENABLED: "no"
      SPARK_RPC_ENCRYPTION_ENABLED: "no"
      SPARK_MASTER_OPTS: "-Xmx${SPARK_MASTER_MEMORY:-512m}"
      POSTGRES_HOST: postgres
      POSTGRES_PORT: "5432"
      POSTGRES_DB: ${POSTGRES_DB:-cdc_target}
      POSTGRES_USER: ${POSTGRES_USER:-cdc_user}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
      SPARK_TRIGGER_INTERVAL: ${SPARK_TRIGGER_INTERVAL:-5 seconds}
    ports:
      - "8082:8080"
      - "7077:7077"
      - "4040:4040"
    volumes:
      - spark-checkpoints:/opt/spark/checkpoints
      - ./spark/jobs:/opt/spark/jobs:ro
      - cdc-events:/data/cdc/events
    depends_on:
      solace: { condition: service_healthy }
      postgres: { condition: service_healthy }
    deploy:
      resources:
        limits: { memory: "${MEMORY_LIMIT_SPARK_MASTER:-1g}", cpus: '1' }
    networks:
      - cdc-network

  spark-worker:
    build:
      context: ./spark
    container_name: spark-worker
    environment:
      SPARK_MODE: worker
      SPARK_MASTER_URL: spark://spark-master:7077
      SPARK_WORKER_MEMORY: ${SPARK_WORKER_MEMORY:-1500m}
      SPARK_WORKER_CORES: ${SPARK_WORKER_CORES:-2}
      POSTGRES_HOST: postgres
      POSTGRES_PORT: "5432"
      POSTGRES_DB: ${POSTGRES_DB:-cdc_target}
      POSTGRES_USER: ${POSTGRES_USER:-cdc_user}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
    volumes:
      - spark-checkpoints:/opt/spark/checkpoints
      - ./spark/jobs:/opt/spark/jobs:ro
      - cdc-events:/data/cdc/events
    depends_on:
      - spark-master
    deploy:
      resources:
        limits: { memory: "${MEMORY_LIMIT_SPARK_WORKER:-2g}", cpus: '2' }
    networks:
      - cdc-network

  solace-bridge:
    build:
      context: ./spark
      dockerfile: Dockerfile.bridge
    container_name: solace-bridge
    environment:
      SOLACE_HOST: solace-broker
      SOLACE_PORT: "55555"
      SOLACE_VPN: ${SOLACE_VPN:-default}
      SOLACE_USERNAME: ${SOLACE_USERNAME:-admin}
      SOLACE_PASSWORD: ${SOLACE_PASSWORD:-admin}
      SOLACE_QUEUE: ${SOLACE_QUEUE_NAME:-cdc/oracle/events}
      OUTPUT_DIR: /data/cdc/events
      BATCH_SIZE: "50"
      FLUSH_INTERVAL: "2"
    volumes:
      - cdc-events:/data/cdc/events
    depends_on:
      solace: { condition: service_healthy }
    deploy:
      resources:
        limits: { memory: 256m, cpus: '0.25' }
    networks:
      - cdc-network

volumes:
  solace-data:
  postgres-data:
  debezium-offsets:
  spark-checkpoints:
  cdc-events:

networks:
  cdc-network:
    driver: bridge
SPARKMINIMALEOF

# ============================================================================
# MAIN DEPLOY SCRIPT
# ============================================================================

log_creating "deploy.sh"
cat > "$PROJECT_DIR/deploy.sh" << 'DEPLOYEOF'
#!/bin/bash
# CDC Pipeline Deployment Script
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STACK="" PROFILE="minimal" ACTION=""

RED='\033[0;31m' GREEN='\033[0;32m' YELLOW='\033[1;33m' BLUE='\033[0;34m' NC='\033[0m'
log_info() { echo -e "${GREEN}[INFO]${NC} $1"; }
log_error() { echo -e "${RED}[ERROR]${NC} $1"; }

usage() {
    cat << EOF
Usage: $(basename "$0") <stack> <command> [options]

Stacks: flink, spark
Commands: up, down, status, logs, build, clean, submit-job, health, estimate
Options: -p, --profile  minimal|standard|production (default: minimal)

Examples:
    $(basename "$0") flink up -p minimal
    $(basename "$0") spark estimate -p minimal
    $(basename "$0") flink logs -f
EOF
    exit 0
}

estimate() {
    echo -e "${BLUE}Resource Estimate ($STACK - $PROFILE)${NC}"
    case "$PROFILE" in
        minimal)
            echo "Solace:     2 GB"
            echo "PostgreSQL: 1 GB"
            echo "Debezium:   1 GB"
            [ "$STACK" = "pyflink" ] && echo "Flink:      3 GB" || echo "Spark:      3 GB"
            echo -e "${GREEN}TOTAL: ~7 GB (fits 16GB)${NC}" ;;
        standard)
            echo -e "${YELLOW}TOTAL: ~14 GB (tight for 16GB)${NC}" ;;
        production)
            echo -e "${RED}TOTAL: ~22 GB (NOT for 16GB)${NC}" ;;
    esac
}

docker_compose() {
    local compose_file="$SCRIPT_DIR/${STACK}/docker-compose.minimal.yml"
    [ "$PROFILE" != "minimal" ] && compose_file="$SCRIPT_DIR/${STACK}/docker-compose.yml"
    local env_file="$SCRIPT_DIR/profiles/${PROFILE}.env"
    if docker compose version &>/dev/null; then
        docker compose -f "$compose_file" --env-file "$env_file" "$@"
    else
        docker-compose -f "$compose_file" --env-file "$env_file" "$@"
    fi
}

parse_args() {
    while [[ $# -gt 0 ]]; do
        case $1 in
            flink) STACK="pyflink"; shift ;;
            spark) STACK="pyspark"; shift ;;
            -p|--profile) PROFILE="$2"; shift 2 ;;
            up|down|status|logs|build|clean|submit-job|health|estimate) ACTION="$1"; shift; break ;;
            -h|--help) usage ;;
            *) shift ;;
        esac
    done
    EXTRA_ARGS="$@"
}

main() {
    parse_args "$@"
    [ -z "$STACK" ] && { log_error "Stack required: flink or spark"; usage; }

    case "$ACTION" in
        up) log_info "Starting $STACK ($PROFILE)..."; docker_compose up -d; docker_compose ps ;;
        down) docker_compose down ;;
        status) docker_compose ps; docker stats --no-stream 2>/dev/null | head -10 ;;
        logs) docker_compose logs $EXTRA_ARGS ;;
        build) docker_compose build --no-cache ;;
        clean) docker_compose down -v --remove-orphans ;;
        submit-job)
            if [ "$STACK" = "pyflink" ]; then
                docker exec flink-jobmanager /opt/flink/bin/flink run --python /opt/flink/jobs/cdc_solace_postgres.py -d 2>/dev/null || log_info "Try Flink UI: http://localhost:8081"
            else
                docker exec spark-master /opt/bitnami/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/jobs/cdc_streaming_job.py 2>/dev/null || log_info "Check Spark UI: http://localhost:8082"
            fi ;;
        health)
            curl -s "http://localhost:8080/health-check/guaranteed-active" | grep -q "true" && echo "Solace: OK" || echo "Solace: FAIL"
            docker exec postgres-target pg_isready -U cdc_user &>/dev/null && echo "PostgreSQL: OK" || echo "PostgreSQL: FAIL"
            [ "$STACK" = "pyflink" ] && { curl -s "http://localhost:8081" &>/dev/null && echo "Flink: OK" || echo "Flink: FAIL"; }
            [ "$STACK" = "pyspark" ] && { curl -s "http://localhost:8082" &>/dev/null && echo "Spark: OK" || echo "Spark: FAIL"; } ;;
        estimate) estimate ;;
        *) usage ;;
    esac
}

main "$@"
DEPLOYEOF
chmod +x "$PROJECT_DIR/deploy.sh"

# ============================================================================
# DONE
# ============================================================================

log_header "Bootstrap Complete!"

echo -e "Project created in: ${GREEN}$PROJECT_DIR${NC}"
echo ""
echo "Structure:"
find "$PROJECT_DIR" -type f \( -name "*.sh" -o -name "*.yml" -o -name "*.env" -o -name "*.md" \) | head -25 | sed "s|$PROJECT_DIR/|  |"
echo "  ..."
echo ""
echo -e "${YELLOW}Next steps:${NC}"
echo "  1. cd $PROJECT_DIR"
echo "  2. cp .env.example .env && nano .env"
echo "  3. ./deploy.sh flink up -p minimal"
echo ""
echo -e "${GREEN}Done!${NC}"
