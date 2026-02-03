#!/bin/bash
# ============================================================================
# CDC Pipeline - Universal Deployment Script
# Supports both PyFlink and PySpark with multiple resource profiles
# ============================================================================

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
CYAN='\033[0;36m'
BOLD='\033[1m'
NC='\033[0m'

# Logging functions
log_info() { echo -e "${GREEN}[INFO]${NC} $1"; }
log_warn() { echo -e "${YELLOW}[WARN]${NC} $1"; }
log_error() { echo -e "${RED}[ERROR]${NC} $1"; }
log_header() {
    echo ""
    echo -e "${BLUE}╔════════════════════════════════════════════════════════════╗${NC}"
    echo -e "${BLUE}║${NC} ${BOLD}$1${NC}"
    echo -e "${BLUE}╚════════════════════════════════════════════════════════════╝${NC}"
    echo ""
}

# Default values
STACK=""
PROFILE="minimal"
ACTION=""
ENV_FILE="${SCRIPT_DIR}/.env"
INCLUDE_ORACLE=false

# ============================================================================
# Usage
# ============================================================================
usage() {
    cat << EOF
${BOLD}CDC Pipeline Deployment Script${NC}

${CYAN}Usage:${NC}
    $(basename "$0") <stack> <command> [options]

${CYAN}Stacks:${NC}
    flink           PyFlink streaming stack
    spark           PySpark streaming stack

${CYAN}Commands:${NC}
    up              Start the CDC pipeline
    down            Stop the CDC pipeline
    restart         Restart the pipeline
    status          Show status of all services
    logs            Show logs (-f to follow)
    build           Build Docker images
    clean           Remove all volumes
    submit-job      Submit streaming job
    health          Health check all services
    resources       Show resource usage
    estimate        Estimate RAM/storage usage

${CYAN}Options:${NC}
    -p, --profile   Resource profile: minimal, standard, production
                    (default: minimal)
    --with-oracle   Include Oracle Docker in estimate/deployment
    -f, --follow    Follow logs
    -h, --help      Show this help

${CYAN}Profiles:${NC}
    ${GREEN}minimal${NC}     ~6-8GB RAM   - Single worker, no HA, no monitoring
    ${YELLOW}standard${NC}    ~10-12GB RAM - Two workers, PgBouncer, optional monitoring
    ${RED}production${NC}  ~20-24GB RAM - Full HA, monitoring, multiple workers

${CYAN}Examples:${NC}
    # Start PyFlink with minimal resources (recommended for your 16GB)
    $(basename "$0") flink up -p minimal

    # Start with Oracle Docker included
    $(basename "$0") flink up -p minimal --with-oracle

    # Start PySpark standard profile
    $(basename "$0") spark up -p standard

    # Check resource estimate (with Oracle)
    $(basename "$0") flink estimate -p minimal --with-oracle

    # View logs
    $(basename "$0") flink logs -f

    # Submit job
    $(basename "$0") spark submit-job

EOF
    exit 0
}

# ============================================================================
# Resource Estimation
# ============================================================================
estimate_resources() {
    local oracle_label=""
    if [ "$INCLUDE_ORACLE" = true ]; then
        oracle_label=" + Oracle Docker"
    fi

    log_header "Resource Estimation for $STACK ($PROFILE profile)$oracle_label"

    case "$PROFILE" in
        minimal)
            echo -e "${CYAN}Profile: MINIMAL${NC}"
            if [ "$INCLUDE_ORACLE" = true ]; then
                echo -e "${YELLOW}(with Oracle Docker)${NC}"
            fi
            echo ""
            echo "┌─────────────────────┬──────────┬──────────┐"
            echo "│ Component           │ RAM      │ CPU      │"
            echo "├─────────────────────┼──────────┼──────────┤"
            if [ "$INCLUDE_ORACLE" = true ]; then
                echo "│ Oracle XE           │ 2.0 GB   │ 1 core   │"
            fi
            echo "│ Solace              │ 2.0 GB   │ 1 core   │"
            echo "│ PostgreSQL          │ 1.0 GB   │ 1 core   │"
            echo "│ Debezium            │ 1.0 GB   │ 1 core   │"
            if [ "$STACK" = "pyflink" ]; then
                echo "│ Flink JobManager    │ 1.0 GB   │ 1 core   │"
                echo "│ Flink TaskManager   │ 2.0 GB   │ 2 cores  │"
            else
                echo "│ Spark Master        │ 1.0 GB   │ 1 core   │"
                echo "│ Spark Worker        │ 2.0 GB   │ 2 cores  │"
                echo "│ Solace Bridge       │ 0.25 GB  │ 0.25 core│"
            fi
            echo "├─────────────────────┼──────────┼──────────┤"
            if [ "$INCLUDE_ORACLE" = true ]; then
                if [ "$STACK" = "pyflink" ]; then
                    echo -e "│ ${BOLD}TOTAL${NC}               │ ${YELLOW}~9 GB${NC}   │ ${YELLOW}7 cores${NC}  │"
                else
                    echo -e "│ ${BOLD}TOTAL${NC}               │ ${YELLOW}~9.25 GB${NC}│ ${YELLOW}7.25 cores${NC}│"
                fi
            else
                if [ "$STACK" = "pyflink" ]; then
                    echo -e "│ ${BOLD}TOTAL${NC}               │ ${GREEN}~7 GB${NC}   │ ${GREEN}6 cores${NC}  │"
                else
                    echo -e "│ ${BOLD}TOTAL${NC}               │ ${GREEN}~7.25 GB${NC}│ ${GREEN}6.25 cores${NC}│"
                fi
            fi
            echo "└─────────────────────┴──────────┴──────────┘"
            echo ""
            if [ "$INCLUDE_ORACLE" = true ]; then
                echo -e "${YELLOW}⚠ With Oracle: Fits in 16GB RAM with ~7GB headroom${NC}"
                echo -e "${YELLOW}✓ Storage: ~20GB estimated (Oracle images ~8GB)${NC}"
            else
                echo -e "${GREEN}✓ Fits in 16GB RAM with ~9GB headroom${NC}"
                echo -e "${GREEN}✓ Storage: ~10GB estimated usage${NC}"
            fi
            ;;

        standard)
            echo -e "${CYAN}Profile: STANDARD${NC}"
            if [ "$INCLUDE_ORACLE" = true ]; then
                echo -e "${YELLOW}(with Oracle Docker)${NC}"
            fi
            echo ""
            echo "┌─────────────────────┬──────────┬──────────┐"
            echo "│ Component           │ RAM      │ CPU      │"
            echo "├─────────────────────┼──────────┼──────────┤"
            if [ "$INCLUDE_ORACLE" = true ]; then
                echo "│ Oracle XE           │ 3.0 GB   │ 2 cores  │"
            fi
            echo "│ Solace              │ 3.0 GB   │ 2 cores  │"
            echo "│ PostgreSQL          │ 2.0 GB   │ 2 cores  │"
            echo "│ PgBouncer           │ 0.25 GB  │ 0.5 core │"
            echo "│ Debezium            │ 2.0 GB   │ 2 cores  │"
            if [ "$STACK" = "pyflink" ]; then
                echo "│ Flink JobManager    │ 1.5 GB   │ 1 core   │"
                echo "│ Flink TaskManager x2│ 6.0 GB   │ 4 cores  │"
            else
                echo "│ Spark Master        │ 1.0 GB   │ 1 core   │"
                echo "│ Spark Worker x2     │ 6.0 GB   │ 4 cores  │"
                echo "│ Solace Bridge       │ 0.5 GB   │ 0.5 core │"
            fi
            echo "├─────────────────────┼──────────┼──────────┤"
            if [ "$INCLUDE_ORACLE" = true ]; then
                if [ "$STACK" = "pyflink" ]; then
                    echo -e "│ ${BOLD}TOTAL${NC}               │ ${RED}~17.75 GB${NC}│ ${RED}13.5 cores${NC}│"
                else
                    echo -e "│ ${BOLD}TOTAL${NC}               │ ${RED}~17.75 GB${NC}│ ${RED}14 cores${NC} │"
                fi
            else
                if [ "$STACK" = "pyflink" ]; then
                    echo -e "│ ${BOLD}TOTAL${NC}               │ ${YELLOW}~14.75 GB${NC}│ ${YELLOW}11.5 cores${NC}│"
                else
                    echo -e "│ ${BOLD}TOTAL${NC}               │ ${YELLOW}~14.75 GB${NC}│ ${YELLOW}12 cores${NC} │"
                fi
            fi
            echo "└─────────────────────┴──────────┴──────────┘"
            echo ""
            if [ "$INCLUDE_ORACLE" = true ]; then
                echo -e "${RED}✗ With Oracle: Exceeds 16GB RAM - NOT recommended${NC}"
                echo -e "${YELLOW}⚠ Storage: ~40GB estimated (Oracle images ~8GB)${NC}"
            else
                echo -e "${YELLOW}⚠ Tight fit for 16GB RAM (~1GB headroom)${NC}"
                echo -e "${GREEN}✓ Storage: ~30GB estimated usage${NC}"
            fi
            ;;

        production)
            echo -e "${CYAN}Profile: PRODUCTION${NC}"
            if [ "$INCLUDE_ORACLE" = true ]; then
                echo -e "${YELLOW}(with Oracle Docker)${NC}"
            fi
            echo ""
            echo "┌─────────────────────┬──────────┬──────────┐"
            echo "│ Component           │ RAM      │ CPU      │"
            echo "├─────────────────────┼──────────┼──────────┤"
            if [ "$INCLUDE_ORACLE" = true ]; then
                echo "│ Oracle XE           │ 4.0 GB   │ 2 cores  │"
            fi
            echo "│ Solace              │ 4.0 GB   │ 2 cores  │"
            echo "│ PostgreSQL          │ 4.0 GB   │ 2 cores  │"
            echo "│ PgBouncer           │ 0.25 GB  │ 0.5 core │"
            echo "│ Debezium            │ 2.0 GB   │ 2 cores  │"
            echo "│ Prometheus          │ 1.0 GB   │ 1 core   │"
            echo "│ Grafana             │ 0.5 GB   │ 0.5 core │"
            if [ "$STACK" = "pyflink" ]; then
                echo "│ Flink JobManager    │ 2.0 GB   │ 1 core   │"
                echo "│ Flink TaskManager x2│ 8.0 GB   │ 4 cores  │"
            else
                echo "│ Spark Master        │ 2.0 GB   │ 1 core   │"
                echo "│ Spark Worker x2     │ 8.0 GB   │ 4 cores  │"
                echo "│ Solace Bridge       │ 0.5 GB   │ 0.5 core │"
            fi
            echo "├─────────────────────┼──────────┼──────────┤"
            if [ "$INCLUDE_ORACLE" = true ]; then
                echo -e "│ ${BOLD}TOTAL${NC}               │ ${RED}~26 GB${NC}  │ ${RED}15 cores${NC} │"
            else
                echo -e "│ ${BOLD}TOTAL${NC}               │ ${RED}~22 GB${NC}  │ ${RED}13 cores${NC} │"
            fi
            echo "└─────────────────────┴──────────┴──────────┘"
            echo ""
            if [ "$INCLUDE_ORACLE" = true ]; then
                echo -e "${RED}✗ With Oracle: Needs 32GB+ RAM${NC}"
                echo -e "${YELLOW}⚠ Storage: ~110GB estimated (Oracle images ~8GB)${NC}"
            else
                echo -e "${RED}✗ Exceeds 16GB RAM - NOT recommended${NC}"
                echo -e "${YELLOW}⚠ Storage: ~100GB estimated usage${NC}"
            fi
            ;;
    esac

    echo ""
    # Get actual system resources
    local total_ram_gb=$(free -g | awk '/^Mem:/{print $2}')
    local avail_ram_gb=$(free -g | awk '/^Mem:/{print $7}')
    local total_disk_gb=$(df -BG "${SCRIPT_DIR}" 2>/dev/null | awk 'NR==2 {gsub("G",""); print $2}')
    local avail_disk_gb=$(df -BG "${SCRIPT_DIR}" 2>/dev/null | awk 'NR==2 {gsub("G",""); print $4}')

    echo -e "${CYAN}Your System:${NC}"
    echo "  RAM:     ${total_ram_gb}GB total, ${avail_ram_gb}GB available"
    echo "  Storage: ${total_disk_gb}GB total, ${avail_disk_gb}GB available"
    echo ""

    # Recommendations based on actual RAM
    if [ "$PROFILE" = "production" ]; then
        if [ "$total_ram_gb" -lt 24 ]; then
            echo -e "${RED}⚠ Warning: 'production' profile needs 24GB+ RAM. You have ${total_ram_gb}GB${NC}"
            echo -e "${YELLOW}  Recommendation: Use 'minimal' or 'standard' profile${NC}"
        else
            echo -e "${GREEN}✓ Profile 'production' is suitable for your ${total_ram_gb}GB RAM${NC}"
        fi
    elif [ "$PROFILE" = "standard" ]; then
        if [ "$total_ram_gb" -lt 16 ]; then
            echo -e "${YELLOW}⚠ Warning: 'standard' profile needs 16GB+ RAM. You have ${total_ram_gb}GB${NC}"
            echo -e "${YELLOW}  Recommendation: Use 'minimal' profile${NC}"
        else
            echo -e "${GREEN}✓ Profile 'standard' is suitable for your ${total_ram_gb}GB RAM${NC}"
        fi
    elif [ "$PROFILE" = "minimal" ]; then
        if [ "$total_ram_gb" -lt 8 ]; then
            echo -e "${YELLOW}⚠ Warning: 'minimal' profile needs 8GB+ RAM. You have ${total_ram_gb}GB${NC}"
        else
            echo -e "${GREEN}✓ Profile 'minimal' is suitable for your ${total_ram_gb}GB RAM${NC}"
        fi
    fi
}

# ============================================================================
# Docker Compose Helper
# ============================================================================
get_compose_file() {
    local stack=$1
    local profile=$2

    if [ "$profile" = "minimal" ]; then
        echo "${SCRIPT_DIR}/${stack}/docker-compose.minimal.yml"
    else
        echo "${SCRIPT_DIR}/${stack}/docker-compose.yml"
    fi
}

get_oracle_compose_file() {
    local profile=$1

    if [ "$profile" = "minimal" ]; then
        echo "${SCRIPT_DIR}/shared/oracle/docker-compose.oracle.minimal.yml"
    else
        echo "${SCRIPT_DIR}/shared/oracle/docker-compose.oracle.standard.yml"
    fi
}

load_profile() {
    local profile_file="${SCRIPT_DIR}/profiles/${PROFILE}.env"

    if [ -f "$profile_file" ]; then
        log_info "Loading profile: $PROFILE"
        set -a
        source "$profile_file"
        set +a
    else
        log_warn "Profile file not found: $profile_file"
    fi

    # Also load user env if exists
    if [ -f "$ENV_FILE" ]; then
        set -a
        source "$ENV_FILE"
        set +a
    fi
}

docker_compose() {
    local compose_file=$(get_compose_file "$STACK" "$PROFILE")
    local compose_args="-f $compose_file"

    if [ ! -f "$compose_file" ]; then
        log_error "Compose file not found: $compose_file"
        exit 1
    fi

    # Add Oracle compose if requested
    if [ "$INCLUDE_ORACLE" = true ]; then
        local oracle_compose=$(get_oracle_compose_file "$PROFILE")
        if [ -f "$oracle_compose" ]; then
            compose_args="$compose_args -f $oracle_compose"
            log_info "Including Oracle Docker..."
        else
            log_warn "Oracle compose file not found: $oracle_compose"
        fi
    fi

    if docker compose version &> /dev/null; then
        docker compose $compose_args --env-file "${SCRIPT_DIR}/profiles/${PROFILE}.env" "$@"
    else
        docker-compose $compose_args --env-file "${SCRIPT_DIR}/profiles/${PROFILE}.env" "$@"
    fi
}

# ============================================================================
# Commands
# ============================================================================
check_prerequisites() {
    log_header "Checking Prerequisites"

    # Docker
    if ! command -v docker &> /dev/null; then
        log_error "Docker is not installed"
        exit 1
    fi
    log_info "Docker: $(docker --version | head -1)"

    # Memory check
    local total_mem=$(free -g | awk '/^Mem:/{print $2}')
    log_info "System RAM: ${total_mem}GB"

    if [ "$total_mem" -lt 8 ]; then
        log_error "Insufficient RAM. Minimum 8GB required."
        exit 1
    fi

    if [ "$PROFILE" = "standard" ] && [ "$total_mem" -lt 16 ]; then
        log_warn "Standard profile recommended for 16GB+ RAM"
    fi

    if [ "$PROFILE" = "production" ] && [ "$total_mem" -lt 24 ]; then
        log_warn "Production profile recommended for 24GB+ RAM"
    fi

    # Disk check
    local avail_disk=$(df -BG "${SCRIPT_DIR}" | awk 'NR==2 {print $4}' | tr -d 'G')
    log_info "Available disk: ${avail_disk}GB"

    if [ "$avail_disk" -lt 20 ]; then
        log_warn "Low disk space. Recommended: 20GB+"
    fi

    # Env file
    if [ ! -f "$ENV_FILE" ]; then
        log_warn "No .env file found"
        log_info "Creating from template..."
        cp "${SCRIPT_DIR}/.env.example" "$ENV_FILE" 2>/dev/null || true
    fi

    log_info "Prerequisites OK"
}

start_pipeline() {
    log_header "Starting CDC Pipeline (${STACK^^} - ${PROFILE})"

    check_prerequisites
    load_profile

    log_info "Building images..."
    docker_compose build

    log_info "Starting services..."
    docker_compose up -d

    log_info "Waiting for services to initialize..."
    sleep 10

    # Setup Solace queues
    if [ -f "${SCRIPT_DIR}/shared/solace/setup-queue.sh" ]; then
        log_info "Setting up Solace queues..."
        bash "${SCRIPT_DIR}/shared/solace/setup-queue.sh" 2>/dev/null || true
    fi

    log_header "Pipeline Started Successfully!"

    show_endpoints
}

stop_pipeline() {
    log_header "Stopping CDC Pipeline"

    load_profile
    docker_compose down

    log_info "Pipeline stopped"
}

show_status() {
    log_header "Pipeline Status (${STACK^^} - ${PROFILE})"

    load_profile
    docker_compose ps

    echo ""
    log_info "Resource Usage:"
    docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}" 2>/dev/null | head -10 || true
}

show_logs() {
    load_profile

    local follow=""
    local service=""

    for arg in "$@"; do
        case $arg in
            -f|--follow) follow="-f" ;;
            -*) ;;
            *) service="$arg" ;;
        esac
    done

    if [ -n "$service" ]; then
        docker_compose logs $follow "$service"
    else
        docker_compose logs $follow
    fi
}

build_images() {
    log_header "Building Images"

    load_profile
    docker_compose build --no-cache

    log_info "Build complete"
}

clean_up() {
    log_header "Cleanup"

    log_warn "This will remove ALL containers and volumes!"
    read -p "Continue? (y/N): " confirm
    if [[ ! "$confirm" =~ ^[Yy]$ ]]; then
        log_info "Cancelled"
        return
    fi

    load_profile
    docker_compose down -v --remove-orphans

    log_info "Cleanup complete"
}

submit_job() {
    log_header "Submitting Streaming Job"

    load_profile

    if [ "$STACK" = "flink" ]; then
        log_info "Submitting PyFlink job..."
        docker exec flink-jobmanager /opt/flink/bin/flink run \
            --python /opt/flink/jobs/cdc_solace_postgres.py \
            -d 2>/dev/null || {
            log_warn "Job submission via CLI failed, try web UI at http://localhost:8081"
        }
    else
        log_info "Submitting PySpark job..."
        docker exec spark-master /opt/bitnami/spark/bin/spark-submit \
            --master spark://spark-master:7077 \
            --deploy-mode client \
            --driver-memory ${SPARK_EXECUTOR_MEMORY:-1g} \
            --executor-memory ${SPARK_EXECUTOR_MEMORY:-1g} \
            --executor-cores ${SPARK_WORKER_CORES:-2} \
            /opt/spark/jobs/cdc_streaming_job.py 2>/dev/null || {
            log_warn "Job submission failed"
        }
    fi
}

health_check() {
    log_header "Health Check"

    local all_healthy=true

    # Oracle (if included)
    if [ "$INCLUDE_ORACLE" = true ]; then
        if docker exec oracle-db healthcheck.sh &>/dev/null; then
            echo -e "Oracle:     ${GREEN}✓ healthy${NC}"
        else
            echo -e "Oracle:     ${YELLOW}○ starting (may take 3-5 min)${NC}"
        fi
    fi

    # Solace
    if curl -s "http://localhost:8080/health-check/guaranteed-active" 2>/dev/null | grep -q "true"; then
        echo -e "Solace:     ${GREEN}✓ healthy${NC}"
    else
        echo -e "Solace:     ${RED}✗ unhealthy${NC}"
        all_healthy=false
    fi

    # PostgreSQL
    if docker exec postgres-target pg_isready -U cdc_user &>/dev/null; then
        echo -e "PostgreSQL: ${GREEN}✓ healthy${NC}"
    else
        echo -e "PostgreSQL: ${RED}✗ unhealthy${NC}"
        all_healthy=false
    fi

    # Debezium
    if curl -s "http://localhost:8083/health" 2>/dev/null | grep -q "UP"; then
        echo -e "Debezium:   ${GREEN}✓ healthy${NC}"
    else
        echo -e "Debezium:   ${YELLOW}○ starting${NC}"
    fi

    # Stack specific
    if [ "$STACK" = "pyflink" ]; then
        if curl -s "http://localhost:8081/overview" &>/dev/null; then
            echo -e "Flink:      ${GREEN}✓ healthy${NC}"
        else
            echo -e "Flink:      ${RED}✗ unhealthy${NC}"
            all_healthy=false
        fi
    else
        if curl -s "http://localhost:8082" &>/dev/null; then
            echo -e "Spark:      ${GREEN}✓ healthy${NC}"
        else
            echo -e "Spark:      ${RED}✗ unhealthy${NC}"
            all_healthy=false
        fi
    fi

    echo ""
    if $all_healthy; then
        log_info "All core services healthy"
    else
        log_warn "Some services unhealthy"
    fi
}

show_endpoints() {
    echo ""
    echo -e "${CYAN}═══════════════════════════════════════${NC}"
    echo -e "${CYAN} Service Endpoints${NC}"
    echo -e "${CYAN}═══════════════════════════════════════${NC}"
    echo ""
    if [ "$INCLUDE_ORACLE" = true ]; then
        echo -e "  Oracle DB:        ${GREEN}localhost:1521${NC}"
        echo -e "                    SID: XE, PDB: XEPDB1"
        echo -e "                    CDC user: c##cdc_user"
        echo ""
    fi
    echo -e "  Solace Admin:     ${GREEN}http://localhost:8080${NC}"
    echo -e "                    user: admin / admin"
    echo ""
    if [ "$STACK" = "pyflink" ]; then
        echo -e "  Flink Dashboard:  ${GREEN}http://localhost:8081${NC}"
    else
        echo -e "  Spark Master UI:  ${GREEN}http://localhost:8082${NC}"
        echo -e "  Spark App UI:     ${GREEN}http://localhost:4040${NC} (when job running)"
    fi
    echo ""
    echo -e "  PostgreSQL:       ${GREEN}localhost:5432${NC}"
    echo -e "                    user: \$POSTGRES_USER"
    echo ""
    echo -e "${CYAN}═══════════════════════════════════════${NC}"
    echo ""
    echo -e "Next steps:"
    if [ "$INCLUDE_ORACLE" = true ]; then
        echo -e "  1. Wait for Oracle init:  ${YELLOW}docker logs -f oracle-db${NC}"
        echo -e "  2. Verify CDC setup:      ${YELLOW}docker exec oracle-db sqlplus sys/SysPassword123@//localhost:1521/XE as sysdba @/opt/oracle/scripts/verify-cdc-setup.sql${NC}"
        echo -e "  3. Generate test events:  ${YELLOW}bash shared/oracle/scripts/generate-test-events.sh 10${NC}"
        echo -e "  4. Submit job:            ${YELLOW}./deploy.sh $STACK submit-job -p $PROFILE --with-oracle${NC}"
    else
        echo -e "  1. Setup Oracle CDC: ${YELLOW}cd oracle-setup && ./setup-oracle-cdc.sh${NC}"
        echo -e "  2. Submit job:       ${YELLOW}./deploy.sh $STACK submit-job -p $PROFILE${NC}"
        echo -e "  3. View logs:        ${YELLOW}./deploy.sh $STACK logs -f${NC}"
    fi
}

show_resources() {
    log_header "Resource Usage"

    echo "Container resource usage:"
    docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}\t{{.NetIO}}" 2>/dev/null || {
        log_warn "Could not fetch stats"
    }

    echo ""
    echo "Volume usage:"
    docker system df -v 2>/dev/null | grep -A 100 "VOLUME NAME" | head -20 || true
}

# ============================================================================
# Parse Arguments
# ============================================================================
parse_args() {
    while [[ $# -gt 0 ]]; do
        case $1 in
            flink|spark)
                STACK="$1"
                [ "$STACK" = "spark" ] && STACK="pyspark"
                [ "$STACK" = "flink" ] && STACK="pyflink"
                shift
                ;;
            -p|--profile)
                PROFILE="$2"
                shift 2
                ;;
            --with-oracle)
                INCLUDE_ORACLE=true
                shift
                ;;
            -h|--help)
                usage
                ;;
            -f|--follow)
                EXTRA_ARGS="$EXTRA_ARGS -f"
                shift
                ;;
            up|down|restart|status|logs|build|clean|submit-job|health|resources|estimate)
                ACTION="$1"
                shift
                ;;
            *)
                # Collect remaining args
                EXTRA_ARGS="$EXTRA_ARGS $1"
                shift
                ;;
        esac
    done
}

# ============================================================================
# Main
# ============================================================================
main() {
    parse_args "$@"

    # Validate stack
    if [ -z "$STACK" ]; then
        log_error "Stack not specified. Use: flink or spark"
        echo ""
        usage
    fi

    # Validate profile
    if [[ ! "$PROFILE" =~ ^(minimal|standard|production)$ ]]; then
        log_error "Invalid profile: $PROFILE"
        echo "Valid profiles: minimal, standard, production"
        exit 1
    fi

    # Execute action
    case "$ACTION" in
        up|start)
            start_pipeline
            ;;
        down|stop)
            stop_pipeline
            ;;
        restart)
            stop_pipeline
            start_pipeline
            ;;
        status|ps)
            show_status
            ;;
        logs)
            show_logs $EXTRA_ARGS
            ;;
        build)
            build_images
            ;;
        clean)
            clean_up
            ;;
        submit-job)
            submit_job
            ;;
        health)
            health_check
            ;;
        resources)
            show_resources
            ;;
        estimate)
            estimate_resources
            ;;
        *)
            log_error "Unknown command: $ACTION"
            usage
            ;;
    esac
}

main "$@"
