#!/bin/bash
# ============================================================================
# Solace Queue Setup Script
# Creates queues and subscriptions for CDC pipeline
# ============================================================================

set -e

SOLACE_HOST="${SOLACE_HOST:-localhost}"
SOLACE_PORT="${SOLACE_WEB_PORT:-8080}"
SOLACE_USER="${SOLACE_USERNAME:-admin}"
SOLACE_PASS="${SOLACE_PASSWORD:-admin}"
SOLACE_VPN="${SOLACE_VPN:-default}"

BASE_URL="http://${SOLACE_HOST}:${SOLACE_PORT}/SEMP/v2/config"

# Colors
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m'

log_info() { echo -e "${GREEN}[INFO]${NC} $1"; }
log_warn() { echo -e "${YELLOW}[WARN]${NC} $1"; }
log_error() { echo -e "${RED}[ERROR]${NC} $1"; }

# Wait for Solace to be ready
wait_for_solace() {
    log_info "Waiting for Solace broker to be ready..."
    local max_attempts=60
    local attempt=0

    while [ $attempt -lt $max_attempts ]; do
        if curl -s -u "${SOLACE_USER}:${SOLACE_PASS}" \
            "http://${SOLACE_HOST}:${SOLACE_PORT}/health-check/guaranteed-active" | grep -q "true"; then
            log_info "Solace broker is ready"
            return 0
        fi
        attempt=$((attempt + 1))
        echo -n "."
        sleep 2
    done

    log_error "Solace broker not ready after ${max_attempts} attempts"
    return 1
}

# Create a queue
create_queue() {
    local queue_name=$1
    local max_spool=${2:-10000}  # MB
    local max_msg_size=${3:-10000000}  # bytes (10MB)
    local access_type=${4:-exclusive}

    log_info "Creating queue: ${queue_name}"

    local response=$(curl -s -w "\n%{http_code}" -X POST \
        -u "${SOLACE_USER}:${SOLACE_PASS}" \
        -H "Content-Type: application/json" \
        "${BASE_URL}/msgVpns/${SOLACE_VPN}/queues" \
        -d "{
            \"queueName\": \"${queue_name}\",
            \"accessType\": \"${access_type}\",
            \"permission\": \"consume\",
            \"ingressEnabled\": true,
            \"egressEnabled\": true,
            \"maxMsgSpoolUsage\": ${max_spool},
            \"maxMsgSize\": ${max_msg_size},
            \"maxRedeliveryCount\": 3,
            \"rejectMsgToSenderOnDiscardBehavior\": \"when-queue-enabled\",
            \"respectTtlEnabled\": true
        }")

    local http_code=$(echo "$response" | tail -n1)
    local body=$(echo "$response" | sed '$d')

    if [ "$http_code" = "200" ] || [ "$http_code" = "201" ]; then
        log_info "Queue created successfully: ${queue_name}"
    elif echo "$body" | grep -q "ALREADY_EXISTS"; then
        log_warn "Queue already exists: ${queue_name}"
    else
        log_error "Failed to create queue: ${queue_name}"
        echo "$body"
        return 1
    fi
}

# Create a topic subscription on a queue
create_subscription() {
    local queue_name=$1
    local topic=$2

    log_info "Creating subscription: ${queue_name} -> ${topic}"

    local encoded_topic=$(echo -n "$topic" | python3 -c "import sys, urllib.parse; print(urllib.parse.quote(sys.stdin.read(), safe=''))")

    local response=$(curl -s -w "\n%{http_code}" -X POST \
        -u "${SOLACE_USER}:${SOLACE_PASS}" \
        -H "Content-Type: application/json" \
        "${BASE_URL}/msgVpns/${SOLACE_VPN}/queues/${queue_name}/subscriptions" \
        -d "{
            \"subscriptionTopic\": \"${topic}\"
        }")

    local http_code=$(echo "$response" | tail -n1)
    local body=$(echo "$response" | sed '$d')

    if [ "$http_code" = "200" ] || [ "$http_code" = "201" ]; then
        log_info "Subscription created: ${topic}"
    elif echo "$body" | grep -q "ALREADY_EXISTS"; then
        log_warn "Subscription already exists: ${topic}"
    else
        log_error "Failed to create subscription"
        echo "$body"
    fi
}

# Create Dead Message Queue
create_dmq() {
    local queue_name=$1
    local dmq_name="${queue_name}/dmq"

    log_info "Creating DMQ: ${dmq_name}"
    create_queue "${dmq_name}" 5000 10000000 "exclusive"

    # Set DMQ on main queue
    curl -s -X PATCH \
        -u "${SOLACE_USER}:${SOLACE_PASS}" \
        -H "Content-Type: application/json" \
        "${BASE_URL}/msgVpns/${SOLACE_VPN}/queues/${queue_name}" \
        -d "{
            \"deadMsgQueue\": \"${dmq_name}\"
        }" > /dev/null

    log_info "DMQ configured for: ${queue_name}"
}

# Create client username
create_client_user() {
    local username=$1
    local password=$2

    log_info "Creating client user: ${username}"

    local response=$(curl -s -w "\n%{http_code}" -X POST \
        -u "${SOLACE_USER}:${SOLACE_PASS}" \
        -H "Content-Type: application/json" \
        "${BASE_URL}/msgVpns/${SOLACE_VPN}/clientUsernames" \
        -d "{
            \"clientUsername\": \"${username}\",
            \"password\": \"${password}\",
            \"enabled\": true
        }")

    local http_code=$(echo "$response" | tail -n1)

    if [ "$http_code" = "200" ] || [ "$http_code" = "201" ]; then
        log_info "Client user created: ${username}"
    else
        log_warn "Client user may already exist: ${username}"
    fi
}

# Main setup
main() {
    echo "============================================"
    echo "Solace CDC Queue Setup"
    echo "============================================"
    echo "Host: ${SOLACE_HOST}:${SOLACE_PORT}"
    echo "VPN: ${SOLACE_VPN}"
    echo "============================================"

    wait_for_solace

    # Create CDC event queues
    log_info "Setting up CDC queues..."

    # Main CDC events queue (non-exclusive for parallel consumption)
    create_queue "cdc/oracle/events" 10000 10000000 "non-exclusive"
    create_subscription "cdc/oracle/events" "cdc/oracle/>"

    # Create table-specific queues (optional, for routing)
    create_queue "cdc/oracle/events/inserts" 5000 10000000 "non-exclusive"
    create_subscription "cdc/oracle/events/inserts" "cdc/oracle/*/insert"

    create_queue "cdc/oracle/events/updates" 5000 10000000 "non-exclusive"
    create_subscription "cdc/oracle/events/updates" "cdc/oracle/*/update"

    create_queue "cdc/oracle/events/deletes" 2000 10000000 "exclusive"
    create_subscription "cdc/oracle/events/deletes" "cdc/oracle/*/delete"

    # Create DMQ for main queue
    create_dmq "cdc/oracle/events"

    # Create client users for applications
    create_client_user "debezium" "debezium_password"
    create_client_user "flink" "flink_password"
    create_client_user "spark" "spark_password"

    echo ""
    log_info "============================================"
    log_info "Solace setup completed!"
    log_info "============================================"
    log_info "Queues created:"
    log_info "  - cdc/oracle/events (main)"
    log_info "  - cdc/oracle/events/inserts"
    log_info "  - cdc/oracle/events/updates"
    log_info "  - cdc/oracle/events/deletes"
    log_info "  - cdc/oracle/events/dmq"
    log_info "============================================"
}

main "$@"
