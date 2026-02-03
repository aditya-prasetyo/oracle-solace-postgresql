-- ============================================================================
-- Enable Archive Log Mode for CDC
-- This script runs as SYSDBA during container initialization
-- ============================================================================

-- Note: gvenzl/oracle-xe image already has archivelog enabled by default
-- This script verifies and ensures it's properly configured

WHENEVER SQLERROR EXIT SQL.SQLCODE

-- Check current status
SELECT 'Current Archive Log Mode: ' || LOG_MODE as status FROM V$DATABASE;

-- If not in archivelog mode, this would fail on XE (requires restart)
-- gvenzl/oracle-xe handles this automatically, so we just verify
DECLARE
    v_log_mode VARCHAR2(20);
BEGIN
    SELECT LOG_MODE INTO v_log_mode FROM V$DATABASE;

    IF v_log_mode != 'ARCHIVELOG' THEN
        DBMS_OUTPUT.PUT_LINE('WARNING: Database is not in ARCHIVELOG mode');
        DBMS_OUTPUT.PUT_LINE('CDC will not work properly without ARCHIVELOG');
    ELSE
        DBMS_OUTPUT.PUT_LINE('OK: Database is in ARCHIVELOG mode');
    END IF;
END;
/

-- Verify archive destination
SHOW PARAMETER db_recovery_file_dest;

EXIT;
