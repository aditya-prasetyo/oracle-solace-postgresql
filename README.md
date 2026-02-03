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

# 3. Deploy salah satu stack

# Option A: PyFlink Stack
cd pyflink
./deploy.sh up
./deploy.sh submit-job

# Option B: PySpark Stack
cd pyspark
./deploy.sh up
./deploy.sh submit-job
```

## Struktur Project

```
cdc_solace/
├── .env.example                 # Template konfigurasi
├── README.md                    # Dokumentasi ini
├── blueprint-cdc-pyflink.md     # Blueprint arsitektur PyFlink
├── blueprint-cdc-pyspark.md     # Blueprint arsitektur PySpark
│
├── oracle-setup/                # Oracle CDC preparation
│   ├── 01-enable-archivelog.sql
│   ├── 02-create-cdc-user.sql
│   ├── 03-enable-supplemental-logging.sql
│   ├── 04-verify-cdc-setup.sql
│   └── setup-oracle-cdc.sh      # Automated setup script
│
├── shared/                      # Komponen yang digunakan bersama
│   ├── docker-compose.base.yml  # Solace + PostgreSQL
│   ├── debezium/                # Debezium Embedded Engine
│   │   ├── Dockerfile
│   │   ├── pom.xml
│   │   ├── src/
│   │   └── entrypoint.sh
│   ├── postgres/                # PostgreSQL target
│   │   ├── conf/postgresql.conf
│   │   └── init/01-init-schema.sql
│   └── solace/                  # Solace queue setup
│       └── setup-queue.sh
│
├── pyflink/                     # PyFlink deployment
│   ├── docker-compose.yml
│   ├── deploy.sh
│   └── flink/
│       ├── Dockerfile
│       └── jobs/
│           ├── cdc_solace_postgres.py
│           └── solace_bridge.py
│
└── pyspark/                     # PySpark deployment
    ├── docker-compose.yml
    ├── deploy.sh
    └── spark/
        ├── Dockerfile
        ├── Dockerfile.bridge
        ├── conf/spark-defaults.conf
        └── jobs/
            ├── cdc_streaming_job.py
            └── solace_file_bridge.py
```

## Arsitektur

### Data Flow

```
┌──────────┐     ┌──────────┐     ┌──────────┐     ┌───────────┐     ┌──────────┐
│  Oracle  │────▶│ Debezium │────▶│  Solace  │────▶│ PyFlink/  │────▶│PostgreSQL│
│  Source  │     │  Engine  │     │ PubSub+  │     │ PySpark   │     │  Target  │
└──────────┘     └──────────┘     └──────────┘     └───────────┘     └──────────┘
     │                │                 │                │                │
  LogMiner       Capture &          Queue &         Transform &       Upsert &
  Archive        Serialize          Buffer          Process           Persist
```

### Perbandingan Stack

| Aspect | PyFlink | PySpark |
|--------|---------|---------|
| **Processing** | True streaming | Micro-batch |
| **Latency E2E** | 200ms - 1s | 1s - 5s |
| **Throughput** | Good | Higher batch throughput |
| **Memory** | Lower | Higher |
| **Complexity** | Higher | Lower |
| **ML Integration** | Good | Excellent |

## Konfigurasi

### Environment Variables (.env)

```bash
# Oracle
ORACLE_HOST=oracle-db
ORACLE_PORT=1521
ORACLE_SID=ORCLCDB
ORACLE_PDB=ORCLPDB1
ORACLE_CDC_USER=c##cdc_user
ORACLE_CDC_PASSWORD=<password>
ORACLE_TABLE_INCLUDE_LIST=SCHEMA.TABLE1,SCHEMA.TABLE2

# Solace
SOLACE_USERNAME=admin
SOLACE_PASSWORD=admin

# PostgreSQL
POSTGRES_USER=cdc_user
POSTGRES_PASSWORD=<password>
POSTGRES_DB=cdc_target
```

## Deployment Commands

### PyFlink Stack

```bash
cd pyflink

# Start all services
./deploy.sh up

# Check status
./deploy.sh status

# Submit CDC job
./deploy.sh submit-job

# View logs
./deploy.sh logs -f

# Stop
./deploy.sh down

# Clean up (remove volumes)
./deploy.sh clean
```

### PySpark Stack

```bash
cd pyspark

# Start all services
./deploy.sh up

# Check status
./deploy.sh status

# Submit CDC job
./deploy.sh submit-job

# Open PySpark shell
./deploy.sh spark-shell

# View logs
./deploy.sh logs -f spark-master

# Stop
./deploy.sh down
```

## Web UIs

| Service | PyFlink Stack | PySpark Stack |
|---------|---------------|---------------|
| Solace Admin | http://localhost:8080 | http://localhost:8080 |
| Stream Processing | http://localhost:8081 (Flink) | http://localhost:8082 (Spark Master) |
| Job UI | - | http://localhost:4040 |
| PostgreSQL | localhost:5432 | localhost:5432 |

## Oracle CDC Setup

### Prerequisites

1. Oracle Database 19c+ dengan Enterprise Edition
2. Archive Log Mode enabled
3. Supplemental Logging enabled

### Automated Setup

```bash
cd oracle-setup
./setup-oracle-cdc.sh -h oracle-host -w sysdba_password
```

### Manual Setup

```sql
-- 1. Enable Archive Log (requires restart)
ALTER DATABASE ARCHIVELOG;

-- 2. Create CDC user
CREATE USER c##cdc_user IDENTIFIED BY password;
GRANT LOGMINING TO c##cdc_user;
-- ... (lihat 02-create-cdc-user.sql)

-- 3. Enable Supplemental Logging
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;

-- 4. Verify
SELECT LOG_MODE, SUPPLEMENTAL_LOG_DATA_ALL FROM V$DATABASE;
```

## Monitoring

### Metrics

| Component | Metric | Alert Threshold |
|-----------|--------|-----------------|
| Debezium | ms_behind_source | > 60,000 |
| Solace | Queue Depth | > 100,000 |
| Flink | numRecordsInPerSecond | < 30 |
| Spark | Batch Duration | > 10s |
| PostgreSQL | Active Connections | > 80% |

### Health Checks

```bash
# Check all services
./deploy.sh health

# Check Debezium
curl http://localhost:8083/health

# Check Solace
curl http://localhost:8080/health-check/guaranteed-active

# Check Flink
curl http://localhost:8081/overview

# Check Spark
curl http://localhost:8082/json/
```

## Troubleshooting

### Debezium tidak capture changes

1. Verifikasi Oracle Archive Log: `SELECT LOG_MODE FROM V$DATABASE;`
2. Verifikasi Supplemental Logging: `SELECT SUPPLEMENTAL_LOG_DATA_ALL FROM V$DATABASE;`
3. Check Debezium logs: `docker logs debezium-engine`

### Solace queue penuh

1. Scale consumers (tambah TaskManager/Worker)
2. Increase spool size di Solace admin
3. Check consumer lag

### Job gagal checkpoint

1. Increase checkpoint timeout
2. Check disk space untuk checkpoint directory
3. Review memory allocation

## Performance Tuning

### Untuk 2k-3k events/menit

Konfigurasi default sudah optimal untuk throughput ini.

### Untuk > 10k events/menit

```bash
# PyFlink: Tambah TaskManager
docker-compose up -d --scale flink-taskmanager=4

# PySpark: Tambah Worker
docker-compose up -d --scale spark-worker=4
```

## License

Apache 2.0

## Support

- Issues: [GitHub Issues](https://github.com/aditya-prasetyo/oracle-solace-postgresql/issues)
- Documentation: Lihat `blueprint-cdc-pyflink.md` dan `blueprint-cdc-pyspark.md`
