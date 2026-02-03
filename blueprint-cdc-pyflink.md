# Blueprint Arsitektur CDC: Oracle → Debezium → Solace → PyFlink → PostgreSQL

## 1. Executive Summary

Dokumen ini menjelaskan arsitektur Change Data Capture (CDC) menggunakan stack teknologi:
- **Source**: Oracle Database
- **CDC Engine**: Debezium Embedded Engine
- **Message Broker**: Solace PubSub+
- **Stream Processing**: Apache Flink (PyFlink)
- **Target**: PostgreSQL

**Target Throughput**: 2,000 - 3,000 events/menit (~33-50 events/detik)

---

## 2. Architecture Overview

```
┌─────────────┐     ┌─────────────────┐     ┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│   Oracle    │────▶│ Debezium Engine │────▶│   Solace    │────▶│   PyFlink   │────▶│ PostgreSQL  │
│  (Source)   │     │   (Embedded)    │     │  PubSub+    │     │  (Stream)   │     │  (Target)   │
└─────────────┘     └─────────────────┘     └─────────────┘     └─────────────┘     └─────────────┘
     │                      │                      │                    │                   │
     │                      │                      │                    │                   │
   LogMiner            Capture &              Queue &              Transform &          Sink &
   Archive             Serialize              Buffer               Process              Persist
```

### 2.1 Data Flow

1. **Capture**: Debezium membaca Oracle LogMiner/Archive Logs
2. **Serialize**: Event di-serialize ke format JSON/Avro
3. **Publish**: Event dikirim ke Solace queue/topic
4. **Consume**: PyFlink consume event dari Solace
5. **Transform**: Data ditransformasi sesuai schema target
6. **Sink**: Data di-persist ke PostgreSQL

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
Access Type: Exclusive
Max Message Size: 10 MB
Max Spool Usage: 10 GB
Max Redelivery: 3
DMQ: cdc/oracle/dmq
```

### 3.4 Apache Flink (PyFlink)

| Parameter | Value | Notes |
|-----------|-------|-------|
| Version | 1.18.x / 1.19.x | Latest stable |
| Mode | Standalone Cluster | 1 JM + 2 TM untuk POC |
| Parallelism | 2-4 | Sesuai throughput |
| Checkpointing | 60 detik | Exactly-once semantics |

**Docker Resource Allocation (JobManager):**
```yaml
resources:
  limits:
    memory: 2Gi
    cpu: "1"
  requests:
    memory: 1Gi
    cpu: "0.5"
```

**Docker Resource Allocation (TaskManager):**
```yaml
resources:
  limits:
    memory: 4Gi
    cpu: "2"
  requests:
    memory: 2Gi
    cpu: "1"
```

**Flink Configuration:**
```yaml
# flink-conf.yaml
jobmanager.memory.process.size: 1600m
taskmanager.memory.process.size: 4096m
taskmanager.numberOfTaskSlots: 4
parallelism.default: 2

# Checkpointing
execution.checkpointing.interval: 60000
execution.checkpointing.mode: EXACTLY_ONCE
state.backend: rocksdb
state.checkpoints.dir: file:///opt/flink/checkpoints
```

### 3.5 PostgreSQL (Target)

| Parameter | Value | Notes |
|-----------|-------|-------|
| Version | 15.x / 16.x | Latest stable |
| Connection Pool | PgBouncer | Optional untuk scaling |
| Max Connections | 100 | Sesuaikan dengan load |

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

**PostgreSQL Tuning:**
```ini
# postgresql.conf
shared_buffers = 512MB
effective_cache_size = 1536MB
maintenance_work_mem = 128MB
checkpoint_completion_target = 0.9
wal_buffers = 16MB
default_statistics_target = 100
random_page_cost = 1.1
effective_io_concurrency = 200
work_mem = 10MB
min_wal_size = 1GB
max_wal_size = 4GB
max_worker_processes = 4
max_parallel_workers_per_gather = 2
max_parallel_workers = 4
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
| PyFlink (2 TM) | 1,000+ events/s | Low |
| PostgreSQL | 5,000+ inserts/s | Low |

**Conclusion**: Arsitektur ini memiliki headroom yang cukup untuk target throughput.

### 4.2 Latency Estimation

| Stage | Latency (P95) | Notes |
|-------|---------------|-------|
| Oracle → Debezium | 100-500ms | LogMiner polling |
| Debezium → Solace | 10-50ms | Network + serialization |
| Solace Queue | 1-5ms | In-memory |
| Solace → PyFlink | 10-50ms | Consumer poll |
| PyFlink Processing | 50-200ms | Transform + batch |
| PyFlink → PostgreSQL | 20-100ms | JDBC batch insert |
| **End-to-End** | **200ms - 1s** | Typical |

### 4.3 Scalability

| Scaling Type | Method | Limit |
|--------------|--------|-------|
| Horizontal | Add TaskManagers | Linear scaling |
| Vertical | Increase resources | Up to VM limits |
| Partitioning | Table-based partitioning | Parallelism = partitions |

---

## 5. Cost Analysis

### 5.1 Infrastructure Cost (Cloud - AWS Estimate)

| Component | Instance Type | Monthly Cost (USD) |
|-----------|--------------|-------------------|
| Oracle RDS | db.r5.large | $300-400 |
| Debezium (EC2) | t3.medium | $30-40 |
| Solace (EC2) | t3.large | $60-80 |
| Flink Cluster (EC2) | 3x t3.large | $180-240 |
| PostgreSQL RDS | db.t3.medium | $50-70 |
| EBS Storage | 500GB gp3 | $40-50 |
| Network | Data transfer | $20-50 |
| **Total** | | **$680-930/month** |

### 5.2 Infrastructure Cost (On-Premise/Docker Estimate)

| Component | Resource | Monthly Cost (USD) |
|-----------|----------|-------------------|
| Server Hardware | Amortized | $100-200 |
| Oracle License | SE2 or existing | $0-500 (existing) |
| Solace | Standard (Free) | $0 |
| Electricity | ~500W | $30-50 |
| **Total** | | **$130-750/month** |

### 5.3 License Cost

| Software | License | Cost |
|----------|---------|------|
| Oracle | Existing / SE2 | Varies |
| Debezium | Apache 2.0 | Free |
| Solace Standard | Free tier | Free |
| Apache Flink | Apache 2.0 | Free |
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

  # Flink JobManager
  flink-jobmanager:
    image: flink:1.18-java11
    container_name: flink-jobmanager
    command: jobmanager
    environment:
      - |
        FLINK_PROPERTIES=
        jobmanager.rpc.address: flink-jobmanager
        jobmanager.memory.process.size: 1600m
        state.backend: rocksdb
        state.checkpoints.dir: file:///opt/flink/checkpoints
        execution.checkpointing.interval: 60000
    ports:
      - "8081:8081"
    volumes:
      - flink-checkpoints:/opt/flink/checkpoints
      - ./flink/jobs:/opt/flink/jobs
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

  # Flink TaskManager 1
  flink-taskmanager-1:
    image: flink:1.18-java11
    container_name: flink-taskmanager-1
    command: taskmanager
    environment:
      - |
        FLINK_PROPERTIES=
        jobmanager.rpc.address: flink-jobmanager
        taskmanager.memory.process.size: 4096m
        taskmanager.numberOfTaskSlots: 4
    depends_on:
      - flink-jobmanager
    volumes:
      - flink-checkpoints:/opt/flink/checkpoints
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

  # Flink TaskManager 2
  flink-taskmanager-2:
    image: flink:1.18-java11
    container_name: flink-taskmanager-2
    command: taskmanager
    environment:
      - |
        FLINK_PROPERTIES=
        jobmanager.rpc.address: flink-jobmanager
        taskmanager.memory.process.size: 4096m
        taskmanager.numberOfTaskSlots: 4
    depends_on:
      - flink-jobmanager
    volumes:
      - flink-checkpoints:/opt/flink/checkpoints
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
      -c maintenance_work_mem=128MB
      -c checkpoint_completion_target=0.9
      -c wal_buffers=16MB
      -c max_connections=100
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

volumes:
  solace-data:
  debezium-offsets:
  debezium-logs:
  flink-checkpoints:
  postgres-data:

networks:
  cdc-network:
    driver: bridge
```

---

## 7. Monitoring & Observability

### 7.1 Metrics to Monitor

| Component | Metric | Alert Threshold |
|-----------|--------|-----------------|
| Debezium | `debezium_streaming_queue_remaining_capacity` | < 1000 |
| Debezium | `debezium_streaming_milliseconds_behind_source` | > 60000 |
| Solace | Queue Depth | > 100,000 messages |
| Solace | Message Spool Usage | > 80% |
| Flink | `numRecordsInPerSecond` | < 30 (below target) |
| Flink | Checkpoint Duration | > 30s |
| PostgreSQL | Active Connections | > 80 |
| PostgreSQL | Replication Lag | > 10s |

### 7.2 Monitoring Stack

```yaml
# Tambahkan ke docker-compose.yml
  prometheus:
    image: prom/prometheus:latest
    volumes:
      - ./monitoring/prometheus.yml:/etc/prometheus/prometheus.yml
    ports:
      - "9090:9090"

  grafana:
    image: grafana/grafana:latest
    ports:
      - "3000:3000"
    environment:
      - GF_SECURITY_ADMIN_PASSWORD=admin
```

---

## 8. High Availability & Disaster Recovery

### 8.1 HA Configuration

| Component | HA Strategy | RTO | RPO |
|-----------|-------------|-----|-----|
| Debezium | Active-Passive dengan shared offset | 1-5 min | 0 |
| Solace | HA Pair (Enterprise) | < 1 min | 0 |
| Flink | Checkpoint recovery | 1-2 min | 60s |
| PostgreSQL | Streaming Replication | 1-5 min | 0 |

### 8.2 Backup Strategy

| Component | Backup Method | Frequency |
|-----------|---------------|-----------|
| Debezium Offsets | File backup | Every 5 min |
| Flink Checkpoints | Incremental | Every 60s |
| PostgreSQL | pg_dump / WAL archive | Daily / Continuous |

---

## 9. Security Considerations

### 9.1 Network Security

- Semua komunikasi internal via private network
- TLS 1.3 untuk koneksi external
- Firewall rules untuk port yang diperlukan saja

### 9.2 Authentication & Authorization

| Component | Auth Method |
|-----------|-------------|
| Oracle | Username/Password + Wallet |
| Solace | Username/Password + Client Certificate |
| Flink | REST API Token |
| PostgreSQL | Username/Password + SSL |

### 9.3 Secrets Management

```yaml
# Gunakan Docker secrets atau external vault
secrets:
  oracle_password:
    external: true
  postgres_password:
    external: true
  solace_password:
    external: true
```

---

## 10. POC Success Criteria

### 10.1 Functional Requirements

| ID | Requirement | Acceptance Criteria |
|----|-------------|---------------------|
| F1 | Capture INSERT | Data baru ter-capture dalam < 2s |
| F2 | Capture UPDATE | Perubahan ter-capture dengan before/after state |
| F3 | Capture DELETE | Soft delete ter-capture dengan tombstone |
| F4 | Schema Evolution | Kolom baru otomatis ter-propagate |
| F5 | Data Integrity | 100% data consistency source vs target |

### 10.2 Non-Functional Requirements

| ID | Requirement | Target | Measurement |
|----|-------------|--------|-------------|
| NF1 | Throughput | 2,000-3,000 events/min | Flink metrics |
| NF2 | Latency E2E | < 2 seconds (P95) | Timestamp diff |
| NF3 | Availability | 99.5% | Uptime monitoring |
| NF4 | Recovery Time | < 5 minutes | Chaos testing |
| NF5 | Data Loss | 0% | Reconciliation |

### 10.3 Test Scenarios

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

## 11. Troubleshooting Guide

### 11.1 Common Issues

| Issue | Symptom | Solution |
|-------|---------|----------|
| LogMiner lag | High latency | Increase mining session |
| Queue buildup | Solace spool full | Scale consumers / increase spool |
| Checkpoint failure | Flink restarts | Increase checkpoint timeout |
| Connection pool exhausted | PostgreSQL errors | Increase max_connections |

### 11.2 Health Check Commands

```bash
# Check Debezium status
curl http://debezium:8083/connectors/oracle-cdc/status

# Check Solace queue depth
curl -u admin:admin http://solace:8080/SEMP/v2/monitor/msgVpns/default/queues

# Check Flink jobs
curl http://flink-jobmanager:8081/jobs/overview

# Check PostgreSQL replication
psql -c "SELECT * FROM pg_stat_replication;"
```

---

## 12. Appendix

### A. Glossary

| Term | Definition |
|------|------------|
| CDC | Change Data Capture |
| LogMiner | Oracle feature untuk membaca redo logs |
| Checkpoint | Flink snapshot state untuk recovery |
| Exactly-once | Semantic yang menjamin tidak ada duplikasi |

### B. References

- [Debezium Documentation](https://debezium.io/documentation/)
- [Solace Documentation](https://docs.solace.com/)
- [Apache Flink Documentation](https://flink.apache.org/docs/)
- [PostgreSQL Documentation](https://www.postgresql.org/docs/)

### C. Version History

| Version | Date | Author | Changes |
|---------|------|--------|---------|
| 1.0 | 2024-XX-XX | - | Initial draft |

---

**Document Status**: Draft
**Last Updated**: 2024
**Review Cycle**: Quarterly
