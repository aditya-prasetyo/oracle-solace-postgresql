-- ============================================================================
-- Create CDC User for Debezium LogMiner
-- This script creates c##cdc_user with all required privileges
-- ============================================================================

WHENEVER SQLERROR CONTINUE

-- Connect as SYSDBA
ALTER SESSION SET CONTAINER = CDB$ROOT;

-- Create common user (c## prefix required for CDB)
CREATE USER c##cdc_user IDENTIFIED BY cdc_secure_password_123
    DEFAULT TABLESPACE USERS
    TEMPORARY TABLESPACE TEMP
    QUOTA UNLIMITED ON USERS
    CONTAINER=ALL;

-- Grant basic privileges
GRANT CREATE SESSION TO c##cdc_user CONTAINER=ALL;
GRANT SET CONTAINER TO c##cdc_user CONTAINER=ALL;

-- Grant LogMiner privileges (required for CDC)
GRANT SELECT ON V_$DATABASE TO c##cdc_user CONTAINER=ALL;
GRANT SELECT ON V_$LOG TO c##cdc_user CONTAINER=ALL;
GRANT SELECT ON V_$LOGFILE TO c##cdc_user CONTAINER=ALL;
GRANT SELECT ON V_$LOGMNR_CONTENTS TO c##cdc_user CONTAINER=ALL;
GRANT SELECT ON V_$LOGMNR_LOGS TO c##cdc_user CONTAINER=ALL;
GRANT SELECT ON V_$ARCHIVED_LOG TO c##cdc_user CONTAINER=ALL;
GRANT SELECT ON V_$ARCHIVE_DEST_STATUS TO c##cdc_user CONTAINER=ALL;
GRANT SELECT ON V_$TRANSACTION TO c##cdc_user CONTAINER=ALL;

-- Grant additional required privileges
GRANT SELECT ANY TABLE TO c##cdc_user CONTAINER=ALL;
GRANT SELECT ANY DICTIONARY TO c##cdc_user CONTAINER=ALL;
GRANT FLASHBACK ANY TABLE TO c##cdc_user CONTAINER=ALL;

-- LogMiner specific privileges
GRANT LOGMINING TO c##cdc_user CONTAINER=ALL;
GRANT EXECUTE ON DBMS_LOGMNR TO c##cdc_user CONTAINER=ALL;
GRANT EXECUTE ON DBMS_LOGMNR_D TO c##cdc_user CONTAINER=ALL;

-- For reading archive logs
GRANT SELECT ON V_$INSTANCE TO c##cdc_user CONTAINER=ALL;

-- Verify user creation
SELECT USERNAME, ACCOUNT_STATUS, COMMON FROM DBA_USERS WHERE USERNAME = 'C##CDC_USER';

PROMPT CDC User c##cdc_user created successfully with LogMiner privileges

EXIT;
