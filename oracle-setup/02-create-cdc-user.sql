-- ============================================================================
-- Script: 02-create-cdc-user.sql
-- Purpose: Create dedicated user untuk CDC dengan privileges yang diperlukan
-- Prerequisites: Archive Log mode sudah enabled
-- Note: Jalankan sebagai SYSDBA pada CDB level
-- ============================================================================

-- ============================================================================
-- BAGIAN 1: Untuk Container Database (CDB) Architecture - Oracle 12c+
-- ============================================================================

-- Connect ke CDB root
ALTER SESSION SET CONTAINER = CDB$ROOT;

-- Create common user untuk CDB (prefix c##)
CREATE USER c##cdc_user IDENTIFIED BY cdc_secure_password_123
    DEFAULT TABLESPACE USERS
    TEMPORARY TABLESPACE TEMP
    QUOTA UNLIMITED ON USERS
    CONTAINER=ALL;

-- Grant privileges di level CDB
GRANT CREATE SESSION TO c##cdc_user CONTAINER=ALL;
GRANT SET CONTAINER TO c##cdc_user CONTAINER=ALL;
GRANT SELECT ON V_$DATABASE TO c##cdc_user CONTAINER=ALL;
GRANT SELECT ON V_$LOG TO c##cdc_user CONTAINER=ALL;
GRANT SELECT ON V_$LOGFILE TO c##cdc_user CONTAINER=ALL;
GRANT SELECT ON V_$ARCHIVED_LOG TO c##cdc_user CONTAINER=ALL;
GRANT SELECT ON V_$TRANSACTION TO c##cdc_user CONTAINER=ALL;

-- LogMiner privileges
GRANT LOGMINING TO c##cdc_user CONTAINER=ALL;
GRANT EXECUTE_CATALOG_ROLE TO c##cdc_user CONTAINER=ALL;
GRANT SELECT_CATALOG_ROLE TO c##cdc_user CONTAINER=ALL;

-- Flashback untuk snapshot
GRANT FLASHBACK ANY TABLE TO c##cdc_user CONTAINER=ALL;
GRANT SELECT ANY TABLE TO c##cdc_user CONTAINER=ALL;
GRANT SELECT ANY TRANSACTION TO c##cdc_user CONTAINER=ALL;

-- ============================================================================
-- BAGIAN 2: Untuk Pluggable Database (PDB) - Sesuaikan nama PDB
-- ============================================================================

-- Connect ke PDB (ganti ORCLPDB1 dengan nama PDB Anda)
ALTER SESSION SET CONTAINER = ORCLPDB1;

-- Grant privileges di PDB level
GRANT CREATE SESSION TO c##cdc_user;
GRANT SELECT ON V_$DATABASE TO c##cdc_user;
GRANT FLASHBACK ANY TABLE TO c##cdc_user;
GRANT SELECT ANY TABLE TO c##cdc_user;
GRANT SELECT ANY TRANSACTION TO c##cdc_user;

-- ============================================================================
-- BAGIAN 3: Untuk Non-CDB (Oracle 11g atau non-container)
-- Uncomment jika menggunakan non-CDB architecture
-- ============================================================================

/*
CREATE USER cdc_user IDENTIFIED BY cdc_secure_password_123
    DEFAULT TABLESPACE USERS
    TEMPORARY TABLESPACE TEMP
    QUOTA UNLIMITED ON USERS;

GRANT CREATE SESSION TO cdc_user;
GRANT SELECT ON V_$DATABASE TO cdc_user;
GRANT SELECT ON V_$LOG TO cdc_user;
GRANT SELECT ON V_$LOGFILE TO cdc_user;
GRANT SELECT ON V_$ARCHIVED_LOG TO cdc_user;
GRANT SELECT ON V_$TRANSACTION TO cdc_user;
GRANT LOGMINING TO cdc_user;
GRANT EXECUTE_CATALOG_ROLE TO cdc_user;
GRANT SELECT_CATALOG_ROLE TO cdc_user;
GRANT FLASHBACK ANY TABLE TO cdc_user;
GRANT SELECT ANY TABLE TO cdc_user;
GRANT SELECT ANY TRANSACTION TO cdc_user;
*/

-- ============================================================================
-- Verifikasi privileges
-- ============================================================================

-- Check user exists
SELECT USERNAME, ACCOUNT_STATUS, CREATED FROM DBA_USERS WHERE USERNAME LIKE '%CDC_USER%';

-- Check privileges
SELECT GRANTEE, PRIVILEGE FROM DBA_SYS_PRIVS WHERE GRANTEE LIKE '%CDC_USER%';

-- Check roles
SELECT GRANTEE, GRANTED_ROLE FROM DBA_ROLE_PRIVS WHERE GRANTEE LIKE '%CDC_USER%';
