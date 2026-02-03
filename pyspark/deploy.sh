#!/bin/bash
# ============================================================================
# PySpark CDC Pipeline Deployment Script
# ============================================================================

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

log_info() { echo -e "${GREEN}[INFO]${NC} $1"; }
log_warn() { echo -e "${YELLOW}[WARN]${NC} $1"; }
log_error() { echo -e "${RED}[ERROR]${NC} $1"; }
log_header() { echo -e "\n${BLUE}========================================${NC}\n${BLUE}$1${NC}\n${BLUE}========================================${NC}"; }

# Default values
COMPOSE_FILE="${SCRIPT_DIR}/docker-compose.yml"
ENV_FILE="${PROJECT_ROOT}/.env"
ACTION="${1:-help}"

usage() {
    cat << EOF
PySpark CDC Pipeline Deployment Script

Usage: $(basename "$0") <command> [options]

Commands:
    up              Start the CDC pipeline
    down            Stop the CDC pipeline
    restart         Restart the CDC pipeline
    status          Show status of all services
    logs            Show logs (use -f to follow)
    build           Build Docker images
    clean           Remove volumes and clean up
    setup-solace    Setup Solace queues
    submit-job      Submit PySpark streaming job
    health          Check health of all services
    spark-shell     Open PySpark shell

Options:
    -f, --follow    Follow logs
    -v, --verbose   Verbose output
    --no-debezium   Start without Debezium (for testing)

Examples:
    $(basename "$0") up
    $(basename "$0") logs -f spark-master
    $(basename "$0") submit-job
    $(basename "$0") spark-shell
    $(basename "$0") down

EOF
    exit 0
}

check_prerequisites() {
    log_header "Checking Prerequisites"

    # Check Docker
    if ! command -v docker &> /dev/null; then
        log_error "Docker is not installed"
        exit 1
    fi
    log_info "Docker: $(docker --version)"

    # Check Docker Compose
    if ! command -v docker-compose &> /dev/null && ! docker compose version &> /dev/null; then
        log_error "Docker Compose is not installed"
        exit 1
    fi
    log_info "Docker Compose: OK"

    # Check env file
    if [ ! -f "$ENV_FILE" ]; then
        log_warn "Environment file not found: $ENV_FILE"
        log_info "Creating from template..."
        cp "${PROJECT_ROOT}/.env.example" "$ENV_FILE"
        log_warn "Please edit $ENV_FILE with your configuration"
    fi
    log_info "Environment file: $ENV_FILE"
}

load_env() {
    if [ -f "$ENV_FILE" ]; then
        set -a
        source "$ENV_FILE"
        set +a
    fi
}

docker_compose() {
    if docker compose version &> /dev/null; then
        docker compose -f "$COMPOSE_FILE" --env-file "$ENV_FILE" "$@"
    else
        docker-compose -f "$COMPOSE_FILE" --env-file "$ENV_FILE" "$@"
    fi
}

start_pipeline() {
    log_header "Starting PySpark CDC Pipeline"

    check_prerequisites
    load_env

    log_info "Building images..."
    docker_compose build

    log_info "Starting services..."
    docker_compose up -d

    log_info "Waiting for services to be healthy..."
    sleep 15

    # Check service health
    check_health

    log_info "Setting up Solace queues..."
    setup_solace_queues

    log_header "Pipeline Started Successfully"
    echo ""
    log_info "Services:"
    log_info "  - Solace Admin:     http://localhost:${SOLACE_WEB_PORT:-8080}"
    log_info "  - Spark Master UI:  http://localhost:8082"
    log_info "  - Spark App UI:     http://localhost:4040 (when job running)"
    log_info "  - PostgreSQL:       localhost:${POSTGRES_PORT:-5432}"
    echo ""
    log_info "Next steps:"
    log_info "  1. Verify Oracle CDC setup"
    log_info "  2. Submit Spark job: ./deploy.sh submit-job"
    log_info "  3. Monitor logs: ./deploy.sh logs -f"
}

stop_pipeline() {
    log_header "Stopping PySpark CDC Pipeline"

    docker_compose down

    log_info "Pipeline stopped"
}

restart_pipeline() {
    log_header "Restarting PySpark CDC Pipeline"

    docker_compose restart

    log_info "Pipeline restarted"
}

show_status() {
    log_header "Pipeline Status"

    docker_compose ps

    echo ""
    log_info "Container Health:"
    docker ps --filter "name=cdc-pyspark" --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}" 2>/dev/null || \
    docker ps --filter "name=spark" --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"

    echo ""
    log_info "Spark Workers:"
    curl -s "http://localhost:8082/json/" 2>/dev/null | python3 -c "
import sys, json
try:
    data = json.load(sys.stdin)
    print(f\"  Active Workers: {len(data.get('workers', []))}\" )
    print(f\"  Running Apps: {len(data.get('activeapps', []))}\" )
    print(f\"  Completed Apps: {len(data.get('completedapps', []))}\" )
except:
    print('  Unable to fetch Spark status')
" || log_warn "Unable to fetch Spark status"
}

show_logs() {
    local follow=""
    local service=""

    shift  # Remove 'logs' from args
    while [[ $# -gt 0 ]]; do
        case $1 in
            -f|--follow)
                follow="-f"
                shift
                ;;
            *)
                service="$1"
                shift
                ;;
        esac
    done

    if [ -n "$service" ]; then
        docker_compose logs $follow "$service"
    else
        docker_compose logs $follow
    fi
}

build_images() {
    log_header "Building Docker Images"

    docker_compose build --no-cache

    log_info "Images built successfully"
}

clean_up() {
    log_header "Cleaning Up"

    log_warn "This will remove all containers and volumes!"
    read -p "Continue? (y/N): " confirm
    if [[ ! "$confirm" =~ ^[Yy]$ ]]; then
        log_info "Cancelled"
        exit 0
    fi

    docker_compose down -v --remove-orphans

    log_info "Cleanup complete"
}

setup_solace_queues() {
    log_info "Setting up Solace queues..."

    local solace_host="${SOLACE_HOST:-localhost}"
    local solace_port="${SOLACE_WEB_PORT:-8080}"

    # Wait for Solace to be ready
    local max_attempts=30
    local attempt=0

    while [ $attempt -lt $max_attempts ]; do
        if curl -s "http://${solace_host}:${solace_port}/health-check/guaranteed-active" | grep -q "true"; then
            break
        fi
        attempt=$((attempt + 1))
        sleep 2
    done

    if [ $attempt -eq $max_attempts ]; then
        log_warn "Solace not ready, skipping queue setup"
        return
    fi

    # Run setup script
    if [ -f "${PROJECT_ROOT}/shared/solace/setup-queue.sh" ]; then
        bash "${PROJECT_ROOT}/shared/solace/setup-queue.sh"
    fi
}

submit_spark_job() {
    log_header "Submitting PySpark Streaming Job"

    # Check if Spark Master is ready
    if ! curl -s "http://localhost:8082/json/" > /dev/null; then
        log_error "Spark Master not ready"
        exit 1
    fi

    log_info "Submitting job: cdc_streaming_job.py"

    # Submit via spark-submit in container
    docker exec spark-master /opt/bitnami/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        --deploy-mode client \
        --driver-memory 1g \
        --executor-memory 2g \
        --executor-cores 2 \
        --conf spark.sql.streaming.checkpointLocation=/opt/spark/checkpoints/cdc \
        --conf spark.jars=/opt/bitnami/spark/jars/postgresql-42.6.0.jar \
        /opt/spark/jobs/cdc_streaming_job.py

    log_info "Job submitted"
    log_info "Monitor at: http://localhost:8082 and http://localhost:4040"
}

open_spark_shell() {
    log_header "Opening PySpark Shell"

    docker exec -it spark-master /opt/bitnami/spark/bin/pyspark \
        --master spark://spark-master:7077 \
        --conf spark.jars=/opt/bitnami/spark/jars/postgresql-42.6.0.jar
}

check_health() {
    log_header "Health Check"

    local services=("solace-broker" "postgres-target" "spark-master")
    local all_healthy=true

    for service in "${services[@]}"; do
        local status=$(docker inspect --format='{{.State.Health.Status}}' "$service" 2>/dev/null || echo "not found")

        if [ "$status" = "healthy" ]; then
            log_info "$service: ${GREEN}healthy${NC}"
        elif [ "$status" = "starting" ]; then
            log_warn "$service: starting"
            all_healthy=false
        else
            log_error "$service: $status"
            all_healthy=false
        fi
    done

    # Check Spark workers
    local worker_count=$(curl -s "http://localhost:8082/json/" 2>/dev/null | python3 -c "import sys,json; print(len(json.load(sys.stdin).get('workers',[])))" 2>/dev/null || echo "0")
    if [ "$worker_count" -gt 0 ]; then
        log_info "Spark Workers: ${GREEN}${worker_count} active${NC}"
    else
        log_warn "Spark Workers: none registered yet"
    fi

    if $all_healthy; then
        log_info "All services healthy"
        return 0
    else
        log_warn "Some services not healthy"
        return 1
    fi
}

# Main
case "$ACTION" in
    up|start)
        start_pipeline
        ;;
    down|stop)
        stop_pipeline
        ;;
    restart)
        restart_pipeline
        ;;
    status|ps)
        show_status
        ;;
    logs)
        show_logs "$@"
        ;;
    build)
        build_images
        ;;
    clean)
        clean_up
        ;;
    setup-solace)
        setup_solace_queues
        ;;
    submit-job)
        submit_spark_job
        ;;
    spark-shell)
        open_spark_shell
        ;;
    health)
        check_health
        ;;
    help|--help|-h)
        usage
        ;;
    *)
        log_error "Unknown command: $ACTION"
        usage
        ;;
esac
