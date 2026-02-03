#!/bin/bash
# ============================================================================
# Generate Test Events for CDC Testing
# Usage: ./generate-test-events.sh [count] [interval_ms]
# ============================================================================

set -e

COUNT=${1:-10}
INTERVAL_MS=${2:-1000}
INTERVAL_SEC=$(echo "scale=3; $INTERVAL_MS / 1000" | bc)

ORACLE_HOST=${ORACLE_HOST:-localhost}
ORACLE_PORT=${ORACLE_PORT:-1521}
ORACLE_PDB=${ORACLE_PDB:-XEPDB1}
ORACLE_USER=${ORACLE_USER:-cdc_test}
ORACLE_PASS=${ORACLE_PASS:-cdc_test_password}

echo "========================================"
echo "CDC Test Event Generator"
echo "========================================"
echo "Target: ${ORACLE_HOST}:${ORACLE_PORT}/${ORACLE_PDB}"
echo "Events to generate: ${COUNT}"
echo "Interval: ${INTERVAL_MS}ms"
echo "========================================"
echo ""

# Check if sqlplus is available
if ! command -v sqlplus &> /dev/null; then
    echo "Error: sqlplus not found. Using docker exec instead..."
    USE_DOCKER=true
else
    USE_DOCKER=false
fi

generate_event() {
    local i=$1
    local event_type=""
    local event_data=""

    # Rotate between different event types
    case $((i % 5)) in
        0) event_type="ORDER_CREATED"
           event_data="{\"order_id\": $((1000 + i)), \"customer\": \"Customer_$i\", \"amount\": $((RANDOM % 1000)).00}"
           ;;
        1) event_type="ORDER_UPDATED"
           event_data="{\"order_id\": $((1000 + i - 1)), \"status\": \"PROCESSING\", \"updated_by\": \"system\"}"
           ;;
        2) event_type="PAYMENT_RECEIVED"
           event_data="{\"payment_id\": $((5000 + i)), \"order_id\": $((1000 + i - 2)), \"method\": \"CREDIT_CARD\"}"
           ;;
        3) event_type="SHIPMENT_CREATED"
           event_data="{\"shipment_id\": $((3000 + i)), \"order_id\": $((1000 + i - 3)), \"carrier\": \"DHL\"}"
           ;;
        4) event_type="ORDER_COMPLETED"
           event_data="{\"order_id\": $((1000 + i - 4)), \"completed_at\": \"$(date -Iseconds)\"}"
           ;;
    esac

    local sql="INSERT INTO cdc_test.events (event_type, event_data, status, correlation_id) VALUES ('${event_type}', '${event_data}', 'PENDING', 'test-$(date +%s)-$i'); COMMIT;"

    if [ "$USE_DOCKER" = true ]; then
        docker exec oracle-db bash -c "echo \"${sql}\" | sqlplus -s ${ORACLE_USER}/${ORACLE_PASS}@//localhost:1521/${ORACLE_PDB}"
    else
        echo "${sql}" | sqlplus -s "${ORACLE_USER}/${ORACLE_PASS}@//${ORACLE_HOST}:${ORACLE_PORT}/${ORACLE_PDB}"
    fi

    echo "[$(date +%H:%M:%S)] Event $i: ${event_type}"
}

echo "Starting event generation..."
echo ""

for ((i=1; i<=COUNT; i++)); do
    generate_event $i

    if [ $i -lt $COUNT ]; then
        sleep "$INTERVAL_SEC"
    fi
done

echo ""
echo "========================================"
echo "Generated ${COUNT} events successfully"
echo "========================================"

# Show current count
if [ "$USE_DOCKER" = true ]; then
    docker exec oracle-db bash -c "echo 'SELECT COUNT(*) as total_events FROM cdc_test.events;' | sqlplus -s ${ORACLE_USER}/${ORACLE_PASS}@//localhost:1521/${ORACLE_PDB}"
else
    echo "SELECT COUNT(*) as total_events FROM cdc_test.events;" | sqlplus -s "${ORACLE_USER}/${ORACLE_PASS}@//${ORACLE_HOST}:${ORACLE_PORT}/${ORACLE_PDB}"
fi
