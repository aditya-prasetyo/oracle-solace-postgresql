#!/bin/bash
# ============================================================================
# Debezium Solace Engine Entrypoint
# ============================================================================

set -e

echo "============================================"
echo "Debezium Solace Engine Starting..."
echo "============================================"

# Print configuration (mask password)
echo "Oracle Host: ${ORACLE_HOSTNAME:-localhost}"
echo "Oracle Port: ${ORACLE_PORT:-1521}"
echo "Oracle DB: ${ORACLE_DBNAME:-ORCLCDB}"
echo "Oracle PDB: ${ORACLE_PDB:-ORCLPDB1}"
echo "Solace Host: ${SOLACE_HOST:-localhost}"
echo "Solace Port: ${SOLACE_PORT:-55555}"
echo "Tables: ${ORACLE_TABLE_INCLUDE_LIST:-not set}"
echo "============================================"

# Wait for dependencies
wait_for_service() {
    local host=$1
    local port=$2
    local service=$3
    local max_attempts=${4:-30}
    local attempt=0

    echo "Waiting for ${service} at ${host}:${port}..."

    while [ $attempt -lt $max_attempts ]; do
        if nc -z "$host" "$port" 2>/dev/null; then
            echo "${service} is available"
            return 0
        fi
        attempt=$((attempt + 1))
        echo "  Attempt ${attempt}/${max_attempts}..."
        sleep 2
    done

    echo "ERROR: ${service} not available after ${max_attempts} attempts"
    return 1
}

# Install netcat if not available
if ! command -v nc &> /dev/null; then
    apk add --no-cache netcat-openbsd 2>/dev/null || true
fi

# Wait for Oracle (optional - may be external)
if [ -n "$ORACLE_HOSTNAME" ] && [ "$WAIT_FOR_ORACLE" != "false" ]; then
    wait_for_service "$ORACLE_HOSTNAME" "${ORACLE_PORT:-1521}" "Oracle" 60 || true
fi

# Wait for Solace
if [ -n "$SOLACE_HOST" ]; then
    wait_for_service "$SOLACE_HOST" "${SOLACE_PORT:-55555}" "Solace" 60
fi

# Create offset directory if not exists
mkdir -p /app/offsets /app/logs

# Check if config file exists
if [ -f "/app/config/application.properties" ]; then
    export CONFIG_FILE="/app/config/application.properties"
    echo "Using config file: ${CONFIG_FILE}"
fi

# Run the application
echo "Starting Debezium engine..."
exec java $JAVA_OPTS -jar /app/debezium-solace.jar "$@"
