#!/bin/bash
# ============================================================================
# Script: setup-oracle-cdc.sh
# Purpose: Automated Oracle CDC setup script
# Usage: ./setup-oracle-cdc.sh [options]
# ============================================================================

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Default values
ORACLE_HOST="${ORACLE_HOST:-localhost}"
ORACLE_PORT="${ORACLE_PORT:-1521}"
ORACLE_SID="${ORACLE_SID:-ORCLCDB}"
ORACLE_PDB="${ORACLE_PDB:-ORCLPDB1}"
ORACLE_SYSDBA_USER="${ORACLE_SYSDBA_USER:-sys}"
ORACLE_SYSDBA_PASSWORD="${ORACLE_SYSDBA_PASSWORD:-}"
CDC_USER="${CDC_USER:-c##cdc_user}"
CDC_PASSWORD="${CDC_PASSWORD:-cdc_secure_password_123}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DRY_RUN=false
SKIP_ARCHIVELOG=false

# Functions
print_header() {
    echo -e "\n${BLUE}============================================${NC}"
    echo -e "${BLUE}$1${NC}"
    echo -e "${BLUE}============================================${NC}\n"
}

print_success() {
    echo -e "${GREEN}✓ $1${NC}"
}

print_warning() {
    echo -e "${YELLOW}⚠ $1${NC}"
}

print_error() {
    echo -e "${RED}✗ $1${NC}"
}

print_info() {
    echo -e "${BLUE}ℹ $1${NC}"
}

usage() {
    cat << EOF
Usage: $(basename "$0") [OPTIONS]

Oracle CDC Setup Script - Prepares Oracle database for Change Data Capture

Options:
    -h, --host          Oracle hostname (default: localhost)
    -p, --port          Oracle port (default: 1521)
    -s, --sid           Oracle SID/Service name (default: ORCLCDB)
    -d, --pdb           Pluggable Database name (default: ORCLPDB1)
    -u, --sysdba-user   SYSDBA username (default: sys)
    -w, --sysdba-pass   SYSDBA password (required)
    -c, --cdc-user      CDC username to create (default: c##cdc_user)
    -x, --cdc-pass      CDC user password (default: cdc_secure_password_123)
    --skip-archivelog   Skip archive log setup (if already enabled)
    --dry-run           Show what would be executed without running
    --help              Show this help message

Environment Variables:
    ORACLE_HOST, ORACLE_PORT, ORACLE_SID, ORACLE_PDB
    ORACLE_SYSDBA_USER, ORACLE_SYSDBA_PASSWORD
    CDC_USER, CDC_PASSWORD

Examples:
    # Basic usage with password
    ./setup-oracle-cdc.sh -w mysyspassword

    # Full options
    ./setup-oracle-cdc.sh -h oracle-server -p 1521 -s ORCL -d PDB1 -w syspass -c cdc_user -x cdcpass

    # Using environment variables
    export ORACLE_SYSDBA_PASSWORD=mysyspassword
    ./setup-oracle-cdc.sh

EOF
    exit 0
}

check_prerequisites() {
    print_header "Checking Prerequisites"

    # Check for sqlplus
    if command -v sqlplus &> /dev/null; then
        print_success "sqlplus found: $(which sqlplus)"
    else
        print_error "sqlplus not found. Please install Oracle Instant Client."
        echo "  Install guide: https://www.oracle.com/database/technologies/instant-client.html"
        exit 1
    fi

    # Check for required password
    if [ -z "$ORACLE_SYSDBA_PASSWORD" ]; then
        print_error "SYSDBA password is required. Use -w option or set ORACLE_SYSDBA_PASSWORD"
        exit 1
    fi

    # Check SQL script files exist
    local scripts=("01-enable-archivelog.sql" "02-create-cdc-user.sql" "03-enable-supplemental-logging.sql" "04-verify-cdc-setup.sql")
    for script in "${scripts[@]}"; do
        if [ -f "${SCRIPT_DIR}/${script}" ]; then
            print_success "Found: ${script}"
        else
            print_warning "Missing: ${script} (will generate inline)"
        fi
    done
}

test_connection() {
    print_header "Testing Oracle Connection"

    local conn_string="${ORACLE_SYSDBA_USER}/${ORACLE_SYSDBA_PASSWORD}@//${ORACLE_HOST}:${ORACLE_PORT}/${ORACLE_SID} as sysdba"

    print_info "Connecting to: ${ORACLE_HOST}:${ORACLE_PORT}/${ORACLE_SID}"

    if $DRY_RUN; then
        print_info "[DRY RUN] Would test connection"
        return 0
    fi

    local result=$(sqlplus -S /nolog << EOF
SET HEADING OFF FEEDBACK OFF PAGESIZE 0
CONNECT ${conn_string}
SELECT 'CONNECTION_OK' FROM DUAL;
EXIT;
EOF
)

    if echo "$result" | grep -q "CONNECTION_OK"; then
        print_success "Connection successful"
    else
        print_error "Connection failed"
        echo "$result"
        exit 1
    fi
}

check_current_state() {
    print_header "Checking Current Database State"

    if $DRY_RUN; then
        print_info "[DRY RUN] Would check database state"
        return 0
    fi

    local conn_string="${ORACLE_SYSDBA_USER}/${ORACLE_SYSDBA_PASSWORD}@//${ORACLE_HOST}:${ORACLE_PORT}/${ORACLE_SID} as sysdba"

    # Check archive log mode
    local log_mode=$(sqlplus -S /nolog << EOF
SET HEADING OFF FEEDBACK OFF PAGESIZE 0
CONNECT ${conn_string}
SELECT LOG_MODE FROM V\$DATABASE;
EXIT;
EOF
)
    log_mode=$(echo "$log_mode" | tr -d '[:space:]')

    if [ "$log_mode" = "ARCHIVELOG" ]; then
        print_success "Archive Log Mode: ENABLED"
        SKIP_ARCHIVELOG=true
    else
        print_warning "Archive Log Mode: NOARCHIVELOG (will be enabled)"
    fi

    # Check supplemental logging
    local supp_log=$(sqlplus -S /nolog << EOF
SET HEADING OFF FEEDBACK OFF PAGESIZE 0
CONNECT ${conn_string}
SELECT SUPPLEMENTAL_LOG_DATA_MIN FROM V\$DATABASE;
EXIT;
EOF
)
    supp_log=$(echo "$supp_log" | tr -d '[:space:]')

    if [ "$supp_log" = "YES" ]; then
        print_success "Supplemental Logging: ENABLED"
    else
        print_warning "Supplemental Logging: DISABLED (will be enabled)"
    fi

    # Check if CDC user exists
    local user_exists=$(sqlplus -S /nolog << EOF
SET HEADING OFF FEEDBACK OFF PAGESIZE 0
CONNECT ${conn_string}
SELECT COUNT(*) FROM DBA_USERS WHERE USERNAME = UPPER('${CDC_USER}');
EXIT;
EOF
)
    user_exists=$(echo "$user_exists" | tr -d '[:space:]')

    if [ "$user_exists" -gt 0 ]; then
        print_warning "CDC User '${CDC_USER}' already exists (will update privileges)"
    else
        print_info "CDC User '${CDC_USER}' will be created"
    fi
}

enable_archivelog() {
    print_header "Step 1: Enable Archive Log Mode"

    if $SKIP_ARCHIVELOG; then
        print_info "Archive log already enabled, skipping..."
        return 0
    fi

    print_warning "This step requires database restart!"
    read -p "Continue? (y/N): " confirm
    if [[ ! "$confirm" =~ ^[Yy]$ ]]; then
        print_info "Skipping archive log setup"
        return 0
    fi

    if $DRY_RUN; then
        print_info "[DRY RUN] Would enable archive log mode"
        return 0
    fi

    local conn_string="${ORACLE_SYSDBA_USER}/${ORACLE_SYSDBA_PASSWORD}@//${ORACLE_HOST}:${ORACLE_PORT}/${ORACLE_SID} as sysdba"

    sqlplus -S /nolog << EOF
CONNECT ${conn_string}
SHUTDOWN IMMEDIATE;
STARTUP MOUNT;
ALTER DATABASE ARCHIVELOG;
ALTER DATABASE OPEN;
SELECT LOG_MODE FROM V\$DATABASE;
EXIT;
EOF

    print_success "Archive log mode enabled"
}

create_cdc_user() {
    print_header "Step 2: Create CDC User"

    if $DRY_RUN; then
        print_info "[DRY RUN] Would create CDC user: ${CDC_USER}"
        return 0
    fi

    local conn_string="${ORACLE_SYSDBA_USER}/${ORACLE_SYSDBA_PASSWORD}@//${ORACLE_HOST}:${ORACLE_PORT}/${ORACLE_SID} as sysdba"

    sqlplus -S /nolog << EOF
CONNECT ${conn_string}
SET SERVEROUTPUT ON

-- Drop user if exists (optional, comment out if you want to preserve)
-- DROP USER ${CDC_USER} CASCADE;

-- Create user
DECLARE
    v_count NUMBER;
BEGIN
    SELECT COUNT(*) INTO v_count FROM DBA_USERS WHERE USERNAME = UPPER('${CDC_USER}');
    IF v_count = 0 THEN
        EXECUTE IMMEDIATE 'CREATE USER ${CDC_USER} IDENTIFIED BY ${CDC_PASSWORD} DEFAULT TABLESPACE USERS TEMPORARY TABLESPACE TEMP QUOTA UNLIMITED ON USERS CONTAINER=ALL';
        DBMS_OUTPUT.PUT_LINE('User created: ${CDC_USER}');
    ELSE
        EXECUTE IMMEDIATE 'ALTER USER ${CDC_USER} IDENTIFIED BY ${CDC_PASSWORD}';
        DBMS_OUTPUT.PUT_LINE('User password updated: ${CDC_USER}');
    END IF;
END;
/

-- Grant privileges
GRANT CREATE SESSION TO ${CDC_USER} CONTAINER=ALL;
GRANT SET CONTAINER TO ${CDC_USER} CONTAINER=ALL;
GRANT SELECT ON V_\$DATABASE TO ${CDC_USER} CONTAINER=ALL;
GRANT SELECT ON V_\$LOG TO ${CDC_USER} CONTAINER=ALL;
GRANT SELECT ON V_\$LOGFILE TO ${CDC_USER} CONTAINER=ALL;
GRANT SELECT ON V_\$ARCHIVED_LOG TO ${CDC_USER} CONTAINER=ALL;
GRANT SELECT ON V_\$TRANSACTION TO ${CDC_USER} CONTAINER=ALL;
GRANT LOGMINING TO ${CDC_USER} CONTAINER=ALL;
GRANT EXECUTE_CATALOG_ROLE TO ${CDC_USER} CONTAINER=ALL;
GRANT SELECT_CATALOG_ROLE TO ${CDC_USER} CONTAINER=ALL;
GRANT FLASHBACK ANY TABLE TO ${CDC_USER} CONTAINER=ALL;
GRANT SELECT ANY TABLE TO ${CDC_USER} CONTAINER=ALL;
GRANT SELECT ANY TRANSACTION TO ${CDC_USER} CONTAINER=ALL;

-- PDB level grants
ALTER SESSION SET CONTAINER = ${ORACLE_PDB};
GRANT CREATE SESSION TO ${CDC_USER};
GRANT SELECT ON V_\$DATABASE TO ${CDC_USER};
GRANT FLASHBACK ANY TABLE TO ${CDC_USER};
GRANT SELECT ANY TABLE TO ${CDC_USER};
GRANT SELECT ANY TRANSACTION TO ${CDC_USER};

DBMS_OUTPUT.PUT_LINE('Privileges granted to ${CDC_USER}');

EXIT;
EOF

    print_success "CDC user created/updated: ${CDC_USER}"
}

enable_supplemental_logging() {
    print_header "Step 3: Enable Supplemental Logging"

    if $DRY_RUN; then
        print_info "[DRY RUN] Would enable supplemental logging"
        return 0
    fi

    local conn_string="${ORACLE_SYSDBA_USER}/${ORACLE_SYSDBA_PASSWORD}@//${ORACLE_HOST}:${ORACLE_PORT}/${ORACLE_SID} as sysdba"

    sqlplus -S /nolog << EOF
CONNECT ${conn_string}
SET SERVEROUTPUT ON

-- Enable minimal supplemental logging
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;

-- Enable ALL columns supplemental logging
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;

-- Enable primary key logging
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA (PRIMARY KEY) COLUMNS;

-- Verify
SELECT
    'MIN=' || SUPPLEMENTAL_LOG_DATA_MIN ||
    ', ALL=' || SUPPLEMENTAL_LOG_DATA_ALL ||
    ', PK=' || SUPPLEMENTAL_LOG_DATA_PK AS SUPP_LOG_STATUS
FROM V\$DATABASE;

EXIT;
EOF

    print_success "Supplemental logging enabled"
}

verify_setup() {
    print_header "Step 4: Verify CDC Setup"

    if $DRY_RUN; then
        print_info "[DRY RUN] Would verify setup"
        return 0
    fi

    local conn_string="${ORACLE_SYSDBA_USER}/${ORACLE_SYSDBA_PASSWORD}@//${ORACLE_HOST}:${ORACLE_PORT}/${ORACLE_SID} as sysdba"

    if [ -f "${SCRIPT_DIR}/04-verify-cdc-setup.sql" ]; then
        sqlplus -S /nolog << EOF
CONNECT ${conn_string}
@${SCRIPT_DIR}/04-verify-cdc-setup.sql
EXIT;
EOF
    else
        # Inline verification
        sqlplus -S /nolog << EOF
CONNECT ${conn_string}
SET LINESIZE 200

PROMPT === Database Info ===
SELECT NAME, LOG_MODE, SUPPLEMENTAL_LOG_DATA_MIN, SUPPLEMENTAL_LOG_DATA_ALL FROM V\$DATABASE;

PROMPT === CDC User ===
SELECT USERNAME, ACCOUNT_STATUS FROM DBA_USERS WHERE USERNAME LIKE '%CDC%';

PROMPT === User Privileges ===
SELECT PRIVILEGE FROM DBA_SYS_PRIVS WHERE GRANTEE = UPPER('${CDC_USER}');

EXIT;
EOF
    fi
}

create_test_table() {
    print_header "Step 5: Create Test Table (Optional)"

    read -p "Create test table for POC? (y/N): " confirm
    if [[ ! "$confirm" =~ ^[Yy]$ ]]; then
        print_info "Skipping test table creation"
        return 0
    fi

    if $DRY_RUN; then
        print_info "[DRY RUN] Would create test table"
        return 0
    fi

    local conn_string="${ORACLE_SYSDBA_USER}/${ORACLE_SYSDBA_PASSWORD}@//${ORACLE_HOST}:${ORACLE_PORT}/${ORACLE_SID} as sysdba"

    sqlplus -S /nolog << EOF
CONNECT ${conn_string}
ALTER SESSION SET CONTAINER = ${ORACLE_PDB};

-- Create test schema
DECLARE
    v_count NUMBER;
BEGIN
    SELECT COUNT(*) INTO v_count FROM DBA_USERS WHERE USERNAME = 'CDC_TEST';
    IF v_count = 0 THEN
        EXECUTE IMMEDIATE 'CREATE USER cdc_test IDENTIFIED BY test_password DEFAULT TABLESPACE USERS TEMPORARY TABLESPACE TEMP QUOTA UNLIMITED ON USERS';
        EXECUTE IMMEDIATE 'GRANT CREATE SESSION, CREATE TABLE, CREATE SEQUENCE TO cdc_test';
    END IF;
END;
/

-- Create test table
CREATE TABLE cdc_test.events (
    id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_type VARCHAR2(50) NOT NULL,
    payload CLOB,
    status VARCHAR2(20) DEFAULT 'PENDING',
    created_at TIMESTAMP DEFAULT SYSTIMESTAMP,
    updated_at TIMESTAMP
);

-- Enable supplemental logging
ALTER TABLE cdc_test.events ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;

-- Grant to CDC user
GRANT SELECT ON cdc_test.events TO ${CDC_USER};

-- Insert sample data
INSERT INTO cdc_test.events (event_type, payload, status) VALUES ('ORDER_CREATED', '{"order_id": 1, "amount": 100}', 'PENDING');
INSERT INTO cdc_test.events (event_type, payload, status) VALUES ('ORDER_UPDATED', '{"order_id": 1, "amount": 150}', 'PROCESSING');
COMMIT;

PROMPT Test table created: cdc_test.events
SELECT COUNT(*) AS ROW_COUNT FROM cdc_test.events;

EXIT;
EOF

    print_success "Test table created: cdc_test.events"
}

generate_config() {
    print_header "Step 6: Generate Debezium Configuration"

    local config_file="${SCRIPT_DIR}/../debezium-oracle.properties"

    cat > "$config_file" << EOF
# Debezium Oracle Connector Configuration
# Generated by setup-oracle-cdc.sh on $(date)

# Database connection
database.hostname=${ORACLE_HOST}
database.port=${ORACLE_PORT}
database.user=${CDC_USER}
database.password=${CDC_PASSWORD}
database.dbname=${ORACLE_SID}
database.pdb.name=${ORACLE_PDB}

# Connector settings
connector.class=io.debezium.connector.oracle.OracleConnector
database.server.name=oracle-cdc-server
database.history.file.filename=/app/offsets/dbhistory.dat

# Snapshot settings
snapshot.mode=initial

# Performance tuning
max.batch.size=2048
max.queue.size=8192
poll.interval.ms=100

# Table filter (adjust as needed)
# table.include.list=CDC_TEST.EVENTS

# Serialization
key.converter=org.apache.kafka.connect.json.JsonConverter
value.converter=org.apache.kafka.connect.json.JsonConverter
key.converter.schemas.enable=false
value.converter.schemas.enable=false
EOF

    print_success "Configuration generated: ${config_file}"
    print_info "Update table.include.list with your actual tables"
}

print_summary() {
    print_header "Setup Complete!"

    echo -e "${GREEN}Oracle CDC Setup Summary:${NC}"
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo -e "  Host:     ${ORACLE_HOST}:${ORACLE_PORT}"
    echo -e "  SID:      ${ORACLE_SID}"
    echo -e "  PDB:      ${ORACLE_PDB}"
    echo -e "  CDC User: ${CDC_USER}"
    echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
    echo ""
    echo -e "${YELLOW}Next Steps:${NC}"
    echo "  1. Review generated config: oracle-setup/debezium-oracle.properties"
    echo "  2. Update table.include.list with tables to capture"
    echo "  3. Deploy Debezium with PyFlink or PySpark stack"
    echo ""
    echo -e "${BLUE}Test CDC user connection:${NC}"
    echo "  sqlplus ${CDC_USER}/${CDC_PASSWORD}@//${ORACLE_HOST}:${ORACLE_PORT}/${ORACLE_PDB}"
    echo ""
}

# Parse arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        -h|--host)
            ORACLE_HOST="$2"
            shift 2
            ;;
        -p|--port)
            ORACLE_PORT="$2"
            shift 2
            ;;
        -s|--sid)
            ORACLE_SID="$2"
            shift 2
            ;;
        -d|--pdb)
            ORACLE_PDB="$2"
            shift 2
            ;;
        -u|--sysdba-user)
            ORACLE_SYSDBA_USER="$2"
            shift 2
            ;;
        -w|--sysdba-pass)
            ORACLE_SYSDBA_PASSWORD="$2"
            shift 2
            ;;
        -c|--cdc-user)
            CDC_USER="$2"
            shift 2
            ;;
        -x|--cdc-pass)
            CDC_PASSWORD="$2"
            shift 2
            ;;
        --skip-archivelog)
            SKIP_ARCHIVELOG=true
            shift
            ;;
        --dry-run)
            DRY_RUN=true
            shift
            ;;
        --help)
            usage
            ;;
        *)
            print_error "Unknown option: $1"
            usage
            ;;
    esac
done

# Main execution
main() {
    echo -e "${BLUE}"
    echo "╔═══════════════════════════════════════════╗"
    echo "║     Oracle CDC Setup Script               ║"
    echo "║     Debezium Compatible Configuration     ║"
    echo "╚═══════════════════════════════════════════╝"
    echo -e "${NC}"

    if $DRY_RUN; then
        print_warning "DRY RUN MODE - No changes will be made"
    fi

    check_prerequisites
    test_connection
    check_current_state
    enable_archivelog
    create_cdc_user
    enable_supplemental_logging
    verify_setup
    create_test_table
    generate_config
    print_summary
}

main
