# Blueprint Arsitektur CDC: Oracle → Debezium → Solace → PySpark → PostgreSQL

## 1. Executive Summary

Dokumen ini menjelaskan arsitektur Change Data Capture (CDC) menggunakan stack teknologi:
- **Source**: Oracle Database
- **CDC Engine**: Debezium Embedded Engine
- **Message Broker**: Solace PubSub+
- **Stream Processing**: Apache Spark Structured Streaming (PySpark)
- **Target**: PostgreSQL

**Target Throughput**: 2,000 - 3,000 events/menit (~33-50 events/detik)

---

## 2. Architecture Overview

```
┌─────────────┐     ┌─────────────────┐     ┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│   Oracle    │────▶│ Debezium Engine │────▶│   Solace    │────▶│   PySpark   │────▶│ PostgreSQL  │
│  (Source)   │     │   (Embedded)    │     │  PubSub+    │     │ Structured  │     │  (Target)   │
└─────────────┘     └─────────────────┘     └─────────────┘     │  Streaming  │     └─────────────┘
     │                      │                      │            └─────────────┘            │
     │                      │                      │                    │                   │
   LogMiner            Capture &              Queue &              Transform &          Sink &
   Archive             Serialize              Buffer             Micro-batch           Persist
```

### 2.1 Data Flow

1. **Capture**: Debezium membaca Oracle LogMiner/Archive Logs
2. **Serialize**: Event di-serialize ke format JSON/Avro
3. **Publish**: Event dikirim ke Solace queue/topic
4. **Consume**: PySpark Structured Streaming consume via micro-batch
5. **Transform**: Data ditransformasi menggunakan Spark DataFrame API
6. **Sink**: Data di-persist ke PostgreSQL via JDBC

### 2.2 Key Difference vs PyFlink

| Aspect | PySpark | PyFlink |
|--------|---------|---------|
| Processing Model | Micro-batch (default) | True streaming |
| Latency | 100ms - 10s (configurable) | Sub-second |
| Throughput | Higher batch throughput | Lower per-event overhead |
| Ecosystem | Mature, rich ML libraries | Growing |
| State Management | Watermark-based | Checkpoint-based |
| Use Case Fit | Batch-heavy, ML pipelines | Low-latency streaming |

---

## 3. Component Specification

### 3.1 Oracle Database (Source)

| Parameter | Value | Notes |
|-----------|-------|-------|
| Version | 19c / 21c | Enterprise Edition untuk LogMiner |
| Supplemental Logging | ENABLED | Wajib untuk CDC |
| Archive Log Mode | ENABLED | Wajib untuk CDC |
| Retention | 24-72 jam | Sesuaikan dengan recovery window |

**Konfigurasi Oracle untuk CDC:**
```sql
-- Enable supplemental logging
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;

-- Create CDC user
CREATE USER cdc_user IDENTIFIED BY <password>;
GRANT CREATE SESSION TO cdc_user;
GRANT SELECT ON V_$DATABASE TO cdc_user;
GRANT FLASHBACK ANY TABLE TO cdc_user;
GRANT SELECT ANY TABLE TO cdc_user;
GRANT SELECT_CATALOG_ROLE TO cdc_user;
GRANT EXECUTE_CATALOG_ROLE TO cdc_user;
GRANT SELECT ANY TRANSACTION TO cdc_user;
GRANT LOGMINING TO cdc_user;
```

### 3.2 Debezium Embedded Engine

| Parameter | Value | Notes |
|-----------|-------|-------|
| Version | 2.5.x / 2.6.x | Latest stable |
| Connector | Oracle Connector | LogMiner based |
| Offset Storage | File / Redis | Untuk track posisi |
| Mode | Embedded (Non-Kafka) | Standalone application |

**Docker Resource Allocation:**
```yaml
resources:
  limits:
    memory: 2Gi
    cpu: "2"
  requests:
    memory: 1Gi
    cpu: "1"
```

**Konfigurasi Debezium:**
```properties
# Connector config
connector.class=io.debezium.connector.oracle.OracleConnector
database.hostname=oracle-host
database.port=1521
database.user=cdc_user
database.password=${CDC_PASSWORD}
database.dbname=ORCLCDB
database.pdb.name=ORCLPDB1

# Performance tuning untuk 2-3k events/min
max.batch.size=2048
max.queue.size=8192
poll.interval.ms=100

# Snapshot mode
snapshot.mode=initial

# Serialization
key.converter=org.apache.kafka.connect.json.JsonConverter
value.converter=org.apache.kafka.connect.json.JsonConverter
```

### 3.3 Solace PubSub+ Event Broker

| Parameter | Value | Notes |
|-----------|-------|-------|
| Edition | Standard (Free) / Enterprise | Standard cukup untuk POC |
| Message VPN | cdc-vpn | Isolated namespace |
| Queue Type | Guaranteed | At-least-once delivery |
| Max Spool | 10 GB | Buffer untuk spike |

**Docker Resource Allocation:**
```yaml
resources:
  limits:
    memory: 4Gi
    cpu: "2"
  requests:
    memory: 2Gi
    cpu: "1"
```

**Queue Configuration:**
```
Queue Name: cdc/oracle/changes
Access Type: Non-Exclusive (untuk parallel consumption)
Max Message Size: 10 MB
Max Spool Usage: 10 GB
Max Redelivery: 3
DMQ: cdc/oracle/dmq
```

### 3.4 Apache Spark (PySpark Structured Streaming)

| Parameter | Value | Notes |
|-----------|-------|-------|
| Version | 3.5.x | Latest stable |
| Mode | Standalone Cluster | 1 Master + 2 Workers |
| Trigger | ProcessingTime (1-5s) | Micro-batch interval |
| Output Mode | Append / Update | Sesuai use case |

**Docker Resource Allocation (Master):**
```yaml
resources:
  limits:
    memory: 2Gi
    cpu: "1"
  requests:
    memory: 1Gi
    cpu: "0.5"
```

**Docker Resource Allocation (Worker):**
```yaml
resources:
  limits:
    memory: 4Gi
    cpu: "2"
  requests:
    memory: 2Gi
    cpu: "1"
```

**Spark Configuration:**
```properties
# spark-defaults.conf
spark.master=spark://spark-master:7077
spark.executor.memory=2g
spark.executor.cores=2
spark.driver.memory=1g
spark.sql.streaming.checkpointLocation=/opt/spark/checkpoints
spark.sql.shuffle.partitions=4

# Streaming specific
spark.streaming.backpressure.enabled=true
spark.streaming.kafka.maxRatePerPartition=1000

# Serialization
spark.serializer=org.apache.spark.serializer.KryoSerializer
```

**PySpark Streaming Code Example:**
```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StringType, TimestampType

spark = SparkSession.builder \
    .appName("CDC-Solace-PostgreSQL") \
    .config("spark.jars", "/opt/spark/jars/postgresql-42.6.0.jar") \
    .getOrCreate()

# Define CDC event schema
cdc_schema = StructType() \
    .add("op", StringType()) \
    .add("ts_ms", TimestampType()) \
    .add("before", StringType()) \
    .add("after", StringType())

# Read from Solace (via custom receiver or Kafka-compatible interface)
df = spark.readStream \
    .format("solace") \
    .option("host", "solace-broker:55555") \
    .option("vpn", "default") \
    .option("queue", "cdc/oracle/changes") \
    .load()

# Parse JSON payload
parsed_df = df.select(
    from_json(col("value").cast("string"), cdc_schema).alias("cdc")
).select("cdc.*")

# Transform and filter
transformed_df = parsed_df \
    .filter(col("op").isin("c", "u", "r")) \
    .select(
        from_json(col("after"), target_schema).alias("data")
    ).select("data.*")

# Write to PostgreSQL
query = transformed_df.writeStream \
    .foreachBatch(write_to_postgres) \
    .trigger(processingTime="2 seconds") \
    .option("checkpointLocation", "/opt/spark/checkpoints/cdc") \
    .start()

def write_to_postgres(batch_df, batch_id):
    batch_df.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://postgres:5432/cdc_target") \
        .option("dbtable", "target_table") \
        .option("user", "cdc_user") \
        .option("password", "${POSTGRES_PASSWORD}") \
        .option("driver", "org.postgresql.Driver") \
        .mode("append") \
        .save()
```

### 3.5 PostgreSQL (Target)

| Parameter | Value | Notes |
|-----------|-------|-------|
| Version | 15.x / 16.x | Latest stable |
| Connection Pool | PgBouncer | Recommended untuk Spark JDBC |
| Max Connections | 200 | Higher untuk batch writes |

**Docker Resource Allocation:**
```yaml
resources:
  limits:
    memory: 2Gi
    cpu: "2"
  requests:
    memory: 1Gi
    cpu: "1"
```

**PostgreSQL Tuning untuk Batch Inserts:**
```ini
# postgresql.conf
shared_buffers = 512MB
effective_cache_size = 1536MB
maintenance_work_mem = 256MB
checkpoint_completion_target = 0.9
wal_buffers = 64MB
default_statistics_target = 100
random_page_cost = 1.1
effective_io_concurrency = 200
work_mem = 16MB
min_wal_size = 2GB
max_wal_size = 8GB
max_worker_processes = 8
max_parallel_workers_per_gather = 4
max_parallel_workers = 8
max_connections = 200

# Untuk batch performance
synchronous_commit = off  # Only untuk non-critical POC
commit_delay = 10000
commit_siblings = 5
```

---

## 4. Performance Analysis

### 4.1 Throughput Calculation

**Target**: 2,000 - 3,000 events/menit = **33 - 50 events/detik**

| Component | Max Throughput | Bottleneck Risk |
|-----------|---------------|-----------------|
| Oracle LogMiner | 10,000+ events/s | Low |
| Debezium Engine | 5,000+ events/s | Low |
| Solace Standard | 10,000+ msg/s | Low |
| PySpark (2 Workers) | 10,000+ events/s | Low |
| PostgreSQL Batch | 50,000+ inserts/s | Low |

**Conclusion**: Arsitektur ini memiliki headroom sangat besar untuk target throughput. PySpark unggul dalam batch processing.

### 4.2 Latency Estimation

| Stage | Latency (P95) | Notes |
|-------|---------------|-------|
| Oracle → Debezium | 100-500ms | LogMiner polling |
| Debezium → Solace | 10-50ms | Network + serialization |
| Solace Queue | 1-5ms | In-memory |
| Solace → PySpark | 50-200ms | Batch accumulation |
| PySpark Processing | 500ms-2s | Micro-batch trigger |
| PySpark → PostgreSQL | 50-200ms | JDBC batch insert |
| **End-to-End** | **1s - 3s** | Typical |

**Note**: Latency lebih tinggi dibanding PyFlink karena micro-batch model. Untuk use case dengan target 2-3k events/min, latency 1-3s masih acceptable.

### 4.3 Micro-batch Tuning

| Trigger Interval | Latency | Throughput | Use Case |
|------------------|---------|------------|----------|
| 100ms | ~200ms | Lower | Near real-time |
| 1s | ~1.5s | Medium | Balanced |
| 5s | ~6s | Higher | Batch-heavy |
| 10s | ~12s | Highest | High throughput |

**Recommendation untuk 2-3k events/min**: Trigger interval **2-5 seconds**

### 4.4 Scalability

| Scaling Type | Method | Impact |
|--------------|--------|--------|
| Horizontal | Add Spark Workers | Linear throughput increase |
| Vertical | Increase executor memory/cores | Better batch processing |
| Partitioning | Increase shuffle partitions | Better parallelism |
| Batch Size | Tune trigger interval | Throughput vs latency |

---

## 5. Cost Analysis

### 5.1 Infrastructure Cost (Cloud - AWS Estimate)

| Component | Instance Type | Monthly Cost (USD) |
|-----------|--------------|-------------------|
| Oracle RDS | db.r5.large | $300-400 |
| Debezium (EC2) | t3.medium | $30-40 |
| Solace (EC2) | t3.large | $60-80 |
| Spark Cluster (EC2) | 3x t3.xlarge | $300-400 |
| PostgreSQL RDS | db.t3.medium | $50-70 |
| EBS Storage | 500GB gp3 | $40-50 |
| Network | Data transfer | $20-50 |
| **Total** | | **$800-1,090/month** |

### 5.2 Infrastructure Cost (On-Premise/Docker Estimate)

| Component | Resource | Monthly Cost (USD) |
|-----------|----------|-------------------|
| Server Hardware | Amortized | $150-250 |
| Oracle License | SE2 or existing | $0-500 (existing) |
| Solace | Standard (Free) | $0 |
| Electricity | ~600W | $40-60 |
| **Total** | | **$190-810/month** |

### 5.3 Cost Comparison: PySpark vs PyFlink

| Aspect | PySpark | PyFlink |
|--------|---------|---------|
| Compute Cost | ~15% higher | Baseline |
| Memory Usage | Higher (JVM overhead) | Lower |
| Operational Cost | Lower (mature tooling) | Higher (newer stack) |
| Training Cost | Lower (familiar to data engineers) | Higher |
| **Total TCO** | **Similar** | **Similar** |

### 5.4 License Cost

| Software | License | Cost |
|----------|---------|------|
| Oracle | Existing / SE2 | Varies |
| Debezium | Apache 2.0 | Free |
| Solace Standard | Free tier | Free |
| Apache Spark | Apache 2.0 | Free |
| PostgreSQL | PostgreSQL License | Free |

---

## 6. Docker Compose Configuration

```yaml
version: '3.8'

services:
  # Solace PubSub+ Event Broker
  solace:
    image: solace/solace-pubsub-standard:latest
    container_name: solace-broker
    hostname: solace-broker
    environment:
      - username_admin_globalaccesslevel=admin
      - username_admin_password=admin
      - system_scaling_maxconnectioncount=100
    ports:
      - "8080:8080"   # Web Admin
      - "55555:55555" # SMF
      - "5672:5672"   # AMQP
      - "1883:1883"   # MQTT
      - "9000:9000"   # REST
    volumes:
      - solace-data:/var/lib/solace/var
    shm_size: 1g
    ulimits:
      nofile:
        soft: 2448
        hard: 6592
    deploy:
      resources:
        limits:
          memory: 4G
          cpus: '2'
        reservations:
          memory: 2G
          cpus: '1'
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost:8080/health-check/guaranteed-active"]
      interval: 30s
      timeout: 10s
      retries: 3
    networks:
      - cdc-network

  # Debezium Embedded Engine
  debezium-engine:
    build:
      context: ./debezium
      dockerfile: Dockerfile
    container_name: debezium-engine
    environment:
      - ORACLE_HOSTNAME=oracle
      - ORACLE_PORT=1521
      - ORACLE_USER=cdc_user
      - ORACLE_PASSWORD=${ORACLE_CDC_PASSWORD}
      - ORACLE_DBNAME=ORCLCDB
      - ORACLE_PDB=ORCLPDB1
      - SOLACE_HOST=solace-broker
      - SOLACE_PORT=55555
      - SOLACE_VPN=default
      - SOLACE_USERNAME=admin
      - SOLACE_PASSWORD=admin
    volumes:
      - debezium-offsets:/app/offsets
      - debezium-logs:/app/logs
    depends_on:
      solace:
        condition: service_healthy
    deploy:
      resources:
        limits:
          memory: 2G
          cpus: '2'
        reservations:
          memory: 1G
          cpus: '1'
    networks:
      - cdc-network

  # Spark Master
  spark-master:
    image: bitnami/spark:3.5
    container_name: spark-master
    environment:
      - SPARK_MODE=master
      - SPARK_RPC_AUTHENTICATION_ENABLED=no
      - SPARK_RPC_ENCRYPTION_ENABLED=no
      - SPARK_LOCAL_STORAGE_ENCRYPTION_ENABLED=no
      - SPARK_SSL_ENABLED=no
    ports:
      - "8082:8080"  # Web UI
      - "7077:7077"  # Spark Master
    volumes:
      - spark-checkpoints:/opt/spark/checkpoints
      - ./spark/jobs:/opt/spark/jobs
      - ./spark/jars:/opt/spark/extra-jars
    deploy:
      resources:
        limits:
          memory: 2G
          cpus: '1'
        reservations:
          memory: 1G
          cpus: '0.5'
    networks:
      - cdc-network

  # Spark Worker 1
  spark-worker-1:
    image: bitnami/spark:3.5
    container_name: spark-worker-1
    environment:
      - SPARK_MODE=worker
      - SPARK_MASTER_URL=spark://spark-master:7077
      - SPARK_WORKER_MEMORY=3G
      - SPARK_WORKER_CORES=2
      - SPARK_RPC_AUTHENTICATION_ENABLED=no
      - SPARK_RPC_ENCRYPTION_ENABLED=no
      - SPARK_LOCAL_STORAGE_ENCRYPTION_ENABLED=no
      - SPARK_SSL_ENABLED=no
    depends_on:
      - spark-master
    volumes:
      - spark-checkpoints:/opt/spark/checkpoints
      - ./spark/jars:/opt/spark/extra-jars
    deploy:
      resources:
        limits:
          memory: 4G
          cpus: '2'
        reservations:
          memory: 2G
          cpus: '1'
    networks:
      - cdc-network

  # Spark Worker 2
  spark-worker-2:
    image: bitnami/spark:3.5
    container_name: spark-worker-2
    environment:
      - SPARK_MODE=worker
      - SPARK_MASTER_URL=spark://spark-master:7077
      - SPARK_WORKER_MEMORY=3G
      - SPARK_WORKER_CORES=2
      - SPARK_RPC_AUTHENTICATION_ENABLED=no
      - SPARK_RPC_ENCRYPTION_ENABLED=no
      - SPARK_LOCAL_STORAGE_ENCRYPTION_ENABLED=no
      - SPARK_SSL_ENABLED=no
    depends_on:
      - spark-master
    volumes:
      - spark-checkpoints:/opt/spark/checkpoints
      - ./spark/jars:/opt/spark/extra-jars
    deploy:
      resources:
        limits:
          memory: 4G
          cpus: '2'
        reservations:
          memory: 2G
          cpus: '1'
    networks:
      - cdc-network

  # PostgreSQL Target
  postgres:
    image: postgres:16-alpine
    container_name: postgres-target
    environment:
      - POSTGRES_USER=cdc_user
      - POSTGRES_PASSWORD=${POSTGRES_PASSWORD}
      - POSTGRES_DB=cdc_target
    ports:
      - "5432:5432"
    volumes:
      - postgres-data:/var/lib/postgresql/data
      - ./postgres/init:/docker-entrypoint-initdb.d
    command: >
      postgres
      -c shared_buffers=512MB
      -c effective_cache_size=1536MB
      -c maintenance_work_mem=256MB
      -c checkpoint_completion_target=0.9
      -c wal_buffers=64MB
      -c max_connections=200
      -c synchronous_commit=off
    deploy:
      resources:
        limits:
          memory: 2G
          cpus: '2'
        reservations:
          memory: 1G
          cpus: '1'
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U cdc_user -d cdc_target"]
      interval: 10s
      timeout: 5s
      retries: 5
    networks:
      - cdc-network

  # PgBouncer Connection Pooler (Optional but recommended)
  pgbouncer:
    image: bitnami/pgbouncer:latest
    container_name: pgbouncer
    environment:
      - POSTGRESQL_HOST=postgres
      - POSTGRESQL_PORT=5432
      - POSTGRESQL_USERNAME=cdc_user
      - POSTGRESQL_PASSWORD=${POSTGRES_PASSWORD}
      - POSTGRESQL_DATABASE=cdc_target
      - PGBOUNCER_POOL_MODE=transaction
      - PGBOUNCER_MAX_CLIENT_CONN=400
      - PGBOUNCER_DEFAULT_POOL_SIZE=50
    ports:
      - "6432:6432"
    depends_on:
      postgres:
        condition: service_healthy
    networks:
      - cdc-network

volumes:
  solace-data:
  debezium-offsets:
  debezium-logs:
  spark-checkpoints:
  postgres-data:

networks:
  cdc-network:
    driver: bridge
```

---

## 7. Solace-Spark Integration

### 7.1 Integration Options

| Method | Complexity | Performance | Recommendation |
|--------|------------|-------------|----------------|
| Custom Receiver | High | Best | Production |
| AMQP/JMS Connector | Medium | Good | POC |
| REST API Polling | Low | Fair | Quick test |
| Kafka Bridge | Medium | Good | If Kafka experience |

### 7.2 AMQP-based Integration (Recommended for POC)

```python
# spark_solace_consumer.py
from pyspark.sql import SparkSession
from pyspark.sql.types import *
import json

# Karena Spark tidak memiliki native Solace connector,
# gunakan intermediary approach dengan custom source

class SolaceSource:
    """Custom Solace source using solace-pubsubplus library"""

    def __init__(self, config):
        from solace.messaging.messaging_service import MessagingService

        self.broker_props = {
            "solace.messaging.transport.host": config["host"],
            "solace.messaging.service.vpn-name": config["vpn"],
            "solace.messaging.authentication.scheme.basic.username": config["username"],
            "solace.messaging.authentication.scheme.basic.password": config["password"]
        }

        self.messaging_service = MessagingService.builder() \
            .from_properties(self.broker_props) \
            .build()
        self.messaging_service.connect()

    def create_receiver(self, queue_name):
        from solace.messaging.resources.queue import Queue

        queue = Queue.durable_exclusive_queue(queue_name)
        return self.messaging_service.create_persistent_message_receiver_builder() \
            .build(queue)

# Alternative: Write messages to file/Kafka for Spark to consume
# This is simpler for POC
```

### 7.3 File-based Integration (Simplest for POC)

```python
# Option: Debezium writes to file, Spark reads from file
# debezium → file → spark (for simplest POC)

spark = SparkSession.builder.appName("CDC-FileStream").getOrCreate()

# Read CDC events from file stream
df = spark.readStream \
    .format("json") \
    .schema(cdc_schema) \
    .option("maxFilesPerTrigger", 100) \
    .load("/data/cdc/events/")

# Process and write to PostgreSQL
query = df.writeStream \
    .foreachBatch(write_to_postgres) \
    .trigger(processingTime="2 seconds") \
    .start()
```

---

## 8. Monitoring & Observability

### 8.1 Metrics to Monitor

| Component | Metric | Alert Threshold |
|-----------|--------|-----------------|
| Debezium | `debezium_streaming_queue_remaining_capacity` | < 1000 |
| Debezium | `debezium_streaming_milliseconds_behind_source` | > 60000 |
| Solace | Queue Depth | > 100,000 messages |
| Solace | Message Spool Usage | > 80% |
| Spark | `streaming.lastProgress.numInputRows` | < 30/batch |
| Spark | `streaming.lastProgress.batchDuration` | > 10s |
| PostgreSQL | Active Connections | > 150 |
| PostgreSQL | Transaction Rate | < 1000/s |

### 8.2 Spark UI Metrics

```
http://spark-master:8080  # Spark Master UI
http://spark-master:4040  # Spark Application UI (when job running)
```

Key metrics di Spark UI:
- Streaming tab: Input Rate, Processing Time, Batch Duration
- Executors tab: Memory usage, Task time
- SQL tab: Query execution plans

### 8.3 Monitoring Stack

```yaml
# Tambahkan ke docker-compose.yml
  prometheus:
    image: prom/prometheus:latest
    volumes:
      - ./monitoring/prometheus.yml:/etc/prometheus/prometheus.yml
    ports:
      - "9090:9090"
    networks:
      - cdc-network

  grafana:
    image: grafana/grafana:latest
    ports:
      - "3000:3000"
    environment:
      - GF_SECURITY_ADMIN_PASSWORD=admin
    networks:
      - cdc-network

  # Spark metrics exporter
  spark-exporter:
    image: prom/pushgateway:latest
    ports:
      - "9091:9091"
    networks:
      - cdc-network
```

---

## 9. High Availability & Disaster Recovery

### 9.1 HA Configuration

| Component | HA Strategy | RTO | RPO |
|-----------|-------------|-----|-----|
| Debezium | Active-Passive dengan shared offset | 1-5 min | 0 |
| Solace | HA Pair (Enterprise) | < 1 min | 0 |
| Spark | Driver restart + checkpoint recovery | 2-5 min | Batch interval |
| PostgreSQL | Streaming Replication | 1-5 min | 0 |

### 9.2 Spark Checkpoint Recovery

```python
# Checkpoint configuration untuk fault tolerance
spark.conf.set("spark.sql.streaming.checkpointLocation",
               "/opt/spark/checkpoints/cdc-job")

# Restart dari checkpoint
query = df.writeStream \
    .foreachBatch(write_to_postgres) \
    .option("checkpointLocation", "/opt/spark/checkpoints/cdc-job") \
    .start()

# Spark akan otomatis resume dari checkpoint saat restart
```

### 9.3 Backup Strategy

| Component | Backup Method | Frequency |
|-----------|---------------|-----------|
| Debezium Offsets | File backup | Every 5 min |
| Spark Checkpoints | HDFS/S3 | Per batch |
| PostgreSQL | pg_dump / WAL archive | Daily / Continuous |

---

## 10. Security Considerations

### 10.1 Network Security

- Semua komunikasi internal via private network
- TLS 1.3 untuk koneksi external
- Firewall rules untuk port yang diperlukan saja

### 10.2 Authentication & Authorization

| Component | Auth Method |
|-----------|-------------|
| Oracle | Username/Password + Wallet |
| Solace | Username/Password + Client Certificate |
| Spark | Spark Auth (optional) |
| PostgreSQL | Username/Password + SSL |

### 10.3 Spark Security (Production)

```properties
# spark-defaults.conf untuk production
spark.authenticate=true
spark.authenticate.secret=<secret>
spark.ssl.enabled=true
spark.ssl.keyStore=/path/to/keystore
spark.ssl.keyStorePassword=<password>
```

---

## 11. POC Success Criteria

### 11.1 Functional Requirements

| ID | Requirement | Acceptance Criteria |
|----|-------------|---------------------|
| F1 | Capture INSERT | Data baru ter-capture dalam batch window |
| F2 | Capture UPDATE | Perubahan ter-capture dengan before/after state |
| F3 | Capture DELETE | Soft delete ter-capture dengan tombstone |
| F4 | Schema Evolution | Kolom baru otomatis ter-propagate |
| F5 | Data Integrity | 100% data consistency source vs target |

### 11.2 Non-Functional Requirements

| ID | Requirement | Target | Measurement |
|----|-------------|--------|-------------|
| NF1 | Throughput | 2,000-3,000 events/min | Spark metrics |
| NF2 | Latency E2E | < 5 seconds (P95) | Timestamp diff |
| NF3 | Availability | 99.5% | Uptime monitoring |
| NF4 | Recovery Time | < 5 minutes | Chaos testing |
| NF5 | Data Loss | 0% | Reconciliation |

### 11.3 Test Scenarios

```bash
# Load Test Script
#!/bin/bash
# Generate 3000 events/minute for 10 minutes

for i in {1..30000}; do
  sqlplus cdc_user/password@oracle <<EOF
    INSERT INTO test_table VALUES ($i, 'test_$i', SYSDATE);
    COMMIT;
EOF
  sleep 0.02  # 50 events/second
done
```

---

## 12. Comparison Summary: PySpark vs PyFlink

| Criteria | PySpark | PyFlink | Winner |
|----------|---------|---------|--------|
| Latency | 1-5s | 200ms-1s | PyFlink |
| Throughput | Higher batch | Lower streaming | PySpark |
| Learning Curve | Lower | Higher | PySpark |
| Ecosystem | Mature | Growing | PySpark |
| ML Integration | Excellent | Good | PySpark |
| Resource Usage | Higher | Lower | PyFlink |
| Community | Larger | Smaller | PySpark |
| For 2-3k events/min | Adequate | Adequate | **Tie** |

**Recommendation**:
- Pilih **PySpark** jika: Tim sudah familiar dengan Spark, ada kebutuhan ML/analytics downstream, latency 1-5s acceptable
- Pilih **PyFlink** jika: Butuh latency sub-second, resource lebih terbatas, pure streaming use case

---

## 13. Troubleshooting Guide

### 13.1 Common Issues

| Issue | Symptom | Solution |
|-------|---------|----------|
| OOM on executor | Executor lost | Increase executor memory |
| Long GC pauses | Slow batches | Tune G1GC parameters |
| Connection exhausted | JDBC errors | Use PgBouncer |
| Checkpoint corruption | Job fails to restart | Clear checkpoint, reprocess |
| Skewed partitions | Some tasks slow | Repartition data |

### 13.2 Health Check Commands

```bash
# Check Debezium status
curl http://debezium:8083/connectors/oracle-cdc/status

# Check Solace queue depth
curl -u admin:admin http://solace:8080/SEMP/v2/monitor/msgVpns/default/queues

# Check Spark streaming
curl http://spark-master:4040/api/v1/applications/<app-id>/streaming/statistics

# Check PostgreSQL connections
psql -c "SELECT count(*) FROM pg_stat_activity;"
```

### 13.3 Performance Tuning Checklist

- [ ] Executor memory sized correctly
- [ ] Shuffle partitions match parallelism
- [ ] Trigger interval optimized
- [ ] PostgreSQL connection pool configured
- [ ] Batch size matches throughput
- [ ] Checkpointing not blocking writes

---

## 14. Appendix

### A. Glossary

| Term | Definition |
|------|------------|
| CDC | Change Data Capture |
| Micro-batch | Spark streaming processing model |
| Checkpoint | State snapshot untuk recovery |
| Trigger | Interval untuk memproses data |
| Executor | Spark worker process |

### B. References

- [Debezium Documentation](https://debezium.io/documentation/)
- [Solace Documentation](https://docs.solace.com/)
- [Apache Spark Documentation](https://spark.apache.org/docs/latest/)
- [Spark Structured Streaming](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html)
- [PostgreSQL Documentation](https://www.postgresql.org/docs/)

### C. Version History

| Version | Date | Author | Changes |
|---------|------|--------|---------|
| 1.0 | 2024-XX-XX | - | Initial draft |

---

**Document Status**: Draft
**Last Updated**: 2024
**Review Cycle**: Quarterly
