# Resource Profiles

Dokumentasi profil resource untuk CDC Pipeline dengan berbagai ukuran sistem.

## Quick Reference

| Profile | RAM Required | Storage | Workers | HA | Monitoring | Use Case |
|---------|-------------|---------|---------|----|-----------|---------|
| **minimal** | 6-8 GB | 10 GB | 1 | ❌ | ❌ | POC, Testing |
| **standard** | 10-14 GB | 30 GB | 2 | ❌ | Optional | Development |
| **production** | 20-24 GB | 100 GB | 2+ | ✅ | ✅ | Production |

---

## Sistem Anda: 16GB RAM, 100GB Storage

### Rekomendasi: **minimal** atau **standard**

```bash
# RECOMMENDED untuk 16GB RAM
./deploy.sh flink up -p minimal
./deploy.sh spark up -p minimal

# Alternative jika butuh lebih banyak parallelism
./deploy.sh flink up -p standard
```

---

## Profile: MINIMAL

**Target**: POC & Testing dengan resource terbatas

### Resource Allocation

| Component | RAM | CPU | Notes |
|-----------|-----|-----|-------|
| Solace | 2 GB | 1 core | Reduced spool |
| PostgreSQL | 1 GB | 1 core | No PgBouncer |
| Debezium | 1 GB | 1 core | Reduced batch size |
| Flink JM | 1 GB | 1 core | Single instance |
| Flink TM | 2 GB | 2 cores | Single instance |
| **TOTAL** | **~7 GB** | **6 cores** | |

### Features

- ✅ Basic CDC capture
- ✅ Single stream processor
- ❌ No High Availability
- ❌ No PgBouncer
- ❌ No Monitoring (Prometheus/Grafana)
- ❌ Single worker only

### Performance Expectations

| Metric | Value |
|--------|-------|
| Throughput | 1,000-2,000 events/min |
| Latency (E2E) | 2-5 seconds |
| Recovery Time | 2-5 minutes |

### Configuration

```bash
# profiles/minimal.env
MEMORY_LIMIT_SOLACE=2g
MEMORY_LIMIT_DEBEZIUM=1g
MEMORY_LIMIT_POSTGRES=1g
MEMORY_LIMIT_FLINK_JM=1g
MEMORY_LIMIT_FLINK_TM=2g

FLINK_TASKMANAGER_SLOTS=2
FLINK_PARALLELISM=2
FLINK_CHECKPOINT_INTERVAL=120000  # 2 minutes

DEBEZIUM_MAX_BATCH_SIZE=1024
DEBEZIUM_MAX_QUEUE_SIZE=4096
```

---

## Profile: STANDARD

**Target**: Development dengan resource moderate

### Resource Allocation

| Component | RAM | CPU | Notes |
|-----------|-----|-----|-------|
| Solace | 3 GB | 2 cores | Standard spool |
| PostgreSQL | 2 GB | 2 cores | With PgBouncer |
| PgBouncer | 256 MB | 0.5 core | Connection pooling |
| Debezium | 2 GB | 2 cores | Normal settings |
| Flink JM | 1.5 GB | 1 core | |
| Flink TM x2 | 6 GB | 4 cores | Two instances |
| **TOTAL** | **~14.75 GB** | **11.5 cores** | |

### Features

- ✅ Full CDC capture
- ✅ Two stream processors (parallelism)
- ✅ PgBouncer connection pooling
- ❌ No High Availability
- ❌ No Monitoring (optional)

### Performance Expectations

| Metric | Value |
|--------|-------|
| Throughput | 2,000-4,000 events/min |
| Latency (E2E) | 1-3 seconds |
| Recovery Time | 1-3 minutes |

### Configuration

```bash
# profiles/standard.env
MEMORY_LIMIT_SOLACE=3g
MEMORY_LIMIT_DEBEZIUM=2g
MEMORY_LIMIT_POSTGRES=2g
MEMORY_LIMIT_FLINK_JM=1536m
MEMORY_LIMIT_FLINK_TM=3g

ENABLE_PGBOUNCER=true
ENABLE_SECOND_WORKER=true

FLINK_TASKMANAGER_SLOTS=4
FLINK_PARALLELISM=2
FLINK_CHECKPOINT_INTERVAL=60000  # 1 minute
```

---

## Profile: PRODUCTION

**Target**: Production dengan full features

⚠️ **WARNING**: Membutuhkan 24GB+ RAM

### Resource Allocation

| Component | RAM | CPU | Notes |
|-----------|-----|-----|-------|
| Solace | 4 GB | 2 cores | Full spool |
| PostgreSQL | 4 GB | 2 cores | Optimized |
| PgBouncer | 256 MB | 0.5 core | |
| Debezium | 2 GB | 2 cores | HA ready |
| Prometheus | 1 GB | 1 core | Metrics |
| Grafana | 512 MB | 0.5 core | Dashboards |
| Flink JM | 2 GB | 1 core | |
| Flink TM x2 | 8 GB | 4 cores | |
| **TOTAL** | **~22 GB** | **13 cores** | |

### Features

- ✅ Full CDC capture
- ✅ Multiple stream processors
- ✅ PgBouncer connection pooling
- ✅ Monitoring (Prometheus + Grafana)
- ✅ HA-ready configuration
- ✅ Extended logging & retention

### Performance Expectations

| Metric | Value |
|--------|-------|
| Throughput | 5,000-10,000 events/min |
| Latency (E2E) | 500ms - 2s |
| Recovery Time | < 1 minute |

---

## Switching Profiles

```bash
# Stop current deployment
./deploy.sh flink down

# Start with different profile
./deploy.sh flink up -p standard

# Check resource usage
./deploy.sh flink resources

# Estimate before starting
./deploy.sh flink estimate -p standard
```

---

## Custom Profile

Buat custom profile dengan meng-copy dan memodifikasi:

```bash
cp profiles/minimal.env profiles/custom.env
nano profiles/custom.env

# Edit values sesuai kebutuhan
# ...

# Use custom profile
./deploy.sh flink up -p custom
```

---

## Troubleshooting

### OOM (Out of Memory)

```bash
# Check which container using most memory
docker stats --no-stream

# Switch to minimal profile
./deploy.sh flink down
./deploy.sh flink up -p minimal
```

### Slow Performance

```bash
# Check if using minimal profile
# Consider upgrading to standard if RAM allows

# Monitor resource usage
./deploy.sh flink resources
```

### Disk Full

```bash
# Clean up old volumes
docker volume prune

# Check volume usage
docker system df -v

# Reduce checkpoint retention
# Edit profiles/minimal.env:
# CHECKPOINT_RETENTION_MB=2000
```

---

## Comparison Table

| Feature | Minimal | Standard | Production |
|---------|---------|----------|------------|
| **RAM** | 7 GB | 14 GB | 22 GB |
| **Workers** | 1 | 2 | 2+ |
| **PgBouncer** | ❌ | ✅ | ✅ |
| **Monitoring** | ❌ | Optional | ✅ |
| **HA** | ❌ | ❌ | ✅ |
| **Throughput** | 1-2k/min | 2-4k/min | 5-10k/min |
| **Latency** | 2-5s | 1-3s | 0.5-2s |
| **16GB OK?** | ✅ Yes | ⚠️ Tight | ❌ No |
