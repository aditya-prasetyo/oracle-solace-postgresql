-- ============================================================================
-- Verify CDC Setup
-- Run this script to verify all CDC prerequisites are properly configured
-- ============================================================================

SET SERVEROUTPUT ON
SET LINESIZE 200
SET PAGESIZE 100

PROMPT
PROMPT ========================================
PROMPT CDC Setup Verification Report
PROMPT ========================================
PROMPT

-- 1. Check Archive Log Mode
PROMPT [1] Archive Log Mode:
SELECT LOG_MODE FROM V$DATABASE;

-- 2. Check Supplemental Logging
PROMPT
PROMPT [2] Supplemental Logging:
SELECT
    SUPPLEMENTAL_LOG_DATA_MIN as "Minimal",
    SUPPLEMENTAL_LOG_DATA_PK as "Primary Key",
    SUPPLEMENTAL_LOG_DATA_ALL as "All Columns"
FROM V$DATABASE;

-- 3. Check CDC User exists and privileges
PROMPT
PROMPT [3] CDC User Status:
SELECT USERNAME, ACCOUNT_STATUS, COMMON
FROM DBA_USERS
WHERE USERNAME = 'C##CDC_USER';

PROMPT
PROMPT [4] CDC User Privileges:
SELECT PRIVILEGE
FROM DBA_SYS_PRIVS
WHERE GRANTEE = 'C##CDC_USER'
ORDER BY PRIVILEGE;

-- 4. Check Archive Log Destination
PROMPT
PROMPT [5] Archive Log Destination:
SELECT DEST_NAME, STATUS, DESTINATION
FROM V$ARCHIVE_DEST_STATUS
WHERE STATUS = 'VALID';

-- 5. Check test table exists
PROMPT
PROMPT [6] Test Table (CDC_TEST.EVENTS):
ALTER SESSION SET CONTAINER = XEPDB1;

SELECT TABLE_NAME, NUM_ROWS, LAST_ANALYZED
FROM ALL_TABLES
WHERE OWNER = 'CDC_TEST' AND TABLE_NAME = 'EVENTS';

-- 6. Check table supplemental logging
PROMPT
PROMPT [7] Table Supplemental Logging:
SELECT LOG_GROUP_NAME, LOG_GROUP_TYPE, ALWAYS
FROM ALL_LOG_GROUPS
WHERE OWNER = 'CDC_TEST' AND TABLE_NAME = 'EVENTS';

-- 7. Check LogMiner can access redo logs
PROMPT
PROMPT [8] Redo Log Files:
SELECT GROUP#, STATUS, TYPE, MEMBER FROM V$LOGFILE ORDER BY GROUP#;

-- Summary
PROMPT
PROMPT ========================================
PROMPT Verification Complete
PROMPT ========================================
PROMPT
PROMPT If all checks pass, CDC is ready to use.
PROMPT Connect Debezium with: c##cdc_user / cdc_secure_password_123
PROMPT

EXIT;
