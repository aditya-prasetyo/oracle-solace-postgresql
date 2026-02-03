-- ============================================================================
-- Enable Supplemental Logging for CDC
-- Required for Debezium to capture complete row data
-- ============================================================================

WHENEVER SQLERROR CONTINUE

-- Connect to CDB root first
ALTER SESSION SET CONTAINER = CDB$ROOT;

-- Enable minimal supplemental logging at database level
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;

-- Enable ALL columns supplemental logging (recommended for CDC)
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;

-- Verify supplemental logging is enabled
SELECT
    'Minimal Supplemental Logging: ' || SUPPLEMENTAL_LOG_DATA_MIN as minimal,
    'Primary Key Logging: ' || SUPPLEMENTAL_LOG_DATA_PK as pk_logging,
    'All Columns Logging: ' || SUPPLEMENTAL_LOG_DATA_ALL as all_columns
FROM V$DATABASE;

-- Also enable in PDB
ALTER SESSION SET CONTAINER = XEPDB1;

ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;

PROMPT Supplemental logging enabled successfully

EXIT;
