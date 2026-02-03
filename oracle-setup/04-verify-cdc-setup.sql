-- ============================================================================
-- Script: 04-verify-cdc-setup.sql
-- Purpose: Verifikasi lengkap Oracle CDC setup
-- Prerequisites: Script 01, 02, 03 sudah dijalankan
-- ============================================================================

SET LINESIZE 200
SET PAGESIZE 100
COLUMN PARAMETER FORMAT A40
COLUMN VALUE FORMAT A40

PROMPT ============================================
PROMPT 1. DATABASE INFO & ARCHIVE LOG STATUS
PROMPT ============================================

SELECT
    NAME AS DB_NAME,
    DBID,
    LOG_MODE,
    OPEN_MODE,
    DATABASE_ROLE
FROM V$DATABASE;

PROMPT ============================================
PROMPT 2. SUPPLEMENTAL LOGGING STATUS
PROMPT ============================================

SELECT
    SUPPLEMENTAL_LOG_DATA_MIN AS MIN_LOG,
    SUPPLEMENTAL_LOG_DATA_PK AS PK_LOG,
    SUPPLEMENTAL_LOG_DATA_UI AS UI_LOG,
    SUPPLEMENTAL_LOG_DATA_FK AS FK_LOG,
    SUPPLEMENTAL_LOG_DATA_ALL AS ALL_LOG
FROM V$DATABASE;

PROMPT ============================================
PROMPT 3. CDC USER STATUS
PROMPT ============================================

SELECT
    USERNAME,
    ACCOUNT_STATUS,
    LOCK_DATE,
    EXPIRY_DATE,
    CREATED,
    COMMON
FROM DBA_USERS
WHERE USERNAME LIKE '%CDC%'
ORDER BY USERNAME;

PROMPT ============================================
PROMPT 4. CDC USER PRIVILEGES
PROMPT ============================================

SELECT GRANTEE, PRIVILEGE, ADMIN_OPTION
FROM DBA_SYS_PRIVS
WHERE GRANTEE LIKE '%CDC_USER%'
ORDER BY PRIVILEGE;

PROMPT ============================================
PROMPT 5. CDC USER ROLES
PROMPT ============================================

SELECT GRANTEE, GRANTED_ROLE, ADMIN_OPTION
FROM DBA_ROLE_PRIVS
WHERE GRANTEE LIKE '%CDC_USER%'
ORDER BY GRANTED_ROLE;

PROMPT ============================================
PROMPT 6. ARCHIVE LOG FILES
PROMPT ============================================

SELECT
    SEQUENCE#,
    NAME,
    FIRST_TIME,
    NEXT_TIME,
    ARCHIVED,
    STATUS
FROM V$ARCHIVED_LOG
WHERE FIRST_TIME > SYSDATE - 1
ORDER BY SEQUENCE# DESC
FETCH FIRST 10 ROWS ONLY;

PROMPT ============================================
PROMPT 7. REDO LOG STATUS
PROMPT ============================================

SELECT
    GROUP#,
    THREAD#,
    SEQUENCE#,
    BYTES/1024/1024 AS SIZE_MB,
    MEMBERS,
    ARCHIVED,
    STATUS,
    FIRST_TIME
FROM V$LOG
ORDER BY GROUP#;

PROMPT ============================================
PROMPT 8. LOGMINER TEST
PROMPT ============================================

-- Test LogMiner dapat diakses
BEGIN
    DBMS_LOGMNR.START_LOGMNR(
        OPTIONS => DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG
    );
    DBMS_OUTPUT.PUT_LINE('LogMiner: OK - Can start mining session');
    DBMS_LOGMNR.END_LOGMNR;
EXCEPTION
    WHEN OTHERS THEN
        DBMS_OUTPUT.PUT_LINE('LogMiner: ERROR - ' || SQLERRM);
END;
/

PROMPT ============================================
PROMPT 9. TABLE SUPPLEMENTAL LOGGING (Non-System)
PROMPT ============================================

SELECT
    OWNER,
    TABLE_NAME,
    LOG_GROUP_NAME,
    LOG_GROUP_TYPE
FROM DBA_LOG_GROUPS
WHERE OWNER NOT IN ('SYS', 'SYSTEM', 'OUTLN', 'DBSNMP', 'APPQOSSYS')
ORDER BY OWNER, TABLE_NAME
FETCH FIRST 20 ROWS ONLY;

PROMPT ============================================
PROMPT 10. CONTAINER DATABASE INFO (12c+)
PROMPT ============================================

SELECT
    CON_ID,
    NAME,
    OPEN_MODE,
    RESTRICTED
FROM V$CONTAINERS
ORDER BY CON_ID;

PROMPT ============================================
PROMPT VERIFICATION SUMMARY
PROMPT ============================================
PROMPT
PROMPT Checklist untuk CDC Ready:
PROMPT [  ] LOG_MODE = ARCHIVELOG
PROMPT [  ] SUPPLEMENTAL_LOG_DATA_MIN = YES
PROMPT [  ] SUPPLEMENTAL_LOG_DATA_ALL = YES atau IMPLICIT
PROMPT [  ] CDC User exists dan OPEN
PROMPT [  ] CDC User memiliki LOGMINING privilege
PROMPT [  ] LogMiner test passed
PROMPT
PROMPT ============================================
