-- ============================================================================
-- Script: 03-enable-supplemental-logging.sql
-- Purpose: Enable Supplemental Logging untuk CDC capture
-- Prerequisites: CDC user sudah dibuat
-- Note: Supplemental logging wajib untuk Debezium Oracle Connector
-- ============================================================================

-- ============================================================================
-- BAGIAN 1: Enable Database-Level Supplemental Logging
-- ============================================================================

-- Enable minimal supplemental logging (WAJIB)
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;

-- Enable ALL columns supplemental logging (RECOMMENDED untuk CDC)
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;

-- Verifikasi database-level supplemental logging
SELECT SUPPLEMENTAL_LOG_DATA_MIN, SUPPLEMENTAL_LOG_DATA_ALL
FROM V$DATABASE;
-- Expected: MIN=YES, ALL=YES atau IMPLICIT

-- ============================================================================
-- BAGIAN 2: Table-Level Supplemental Logging (OPTIONAL)
-- Gunakan jika hanya ingin CDC pada table tertentu
-- ============================================================================

-- Contoh: Enable untuk specific tables
-- ALTER TABLE schema_name.table_name ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;

-- Contoh untuk beberapa tables:
/*
ALTER TABLE HR.EMPLOYEES ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
ALTER TABLE HR.DEPARTMENTS ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
ALTER TABLE SALES.ORDERS ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
*/

-- ============================================================================
-- BAGIAN 3: Primary Key Supplemental Logging
-- ============================================================================

-- Enable primary key logging (untuk tables dengan PK)
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA (PRIMARY KEY) COLUMNS;

-- Verifikasi
SELECT SUPPLEMENTAL_LOG_DATA_PK FROM V$DATABASE;

-- ============================================================================
-- BAGIAN 4: Unique Key Supplemental Logging
-- ============================================================================

-- Enable unique key logging
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA (UNIQUE) COLUMNS;

-- Verifikasi
SELECT SUPPLEMENTAL_LOG_DATA_UI FROM V$DATABASE;

-- ============================================================================
-- BAGIAN 5: Verifikasi Complete Setup
-- ============================================================================

-- Full verification query
SELECT
    NAME,
    LOG_MODE,
    SUPPLEMENTAL_LOG_DATA_MIN AS SUPP_MIN,
    SUPPLEMENTAL_LOG_DATA_PK AS SUPP_PK,
    SUPPLEMENTAL_LOG_DATA_UI AS SUPP_UI,
    SUPPLEMENTAL_LOG_DATA_FK AS SUPP_FK,
    SUPPLEMENTAL_LOG_DATA_ALL AS SUPP_ALL
FROM V$DATABASE;

-- Check table-level supplemental logging
SELECT
    OWNER,
    TABLE_NAME,
    LOG_GROUP_NAME,
    LOG_GROUP_TYPE,
    ALWAYS
FROM DBA_LOG_GROUPS
WHERE OWNER NOT IN ('SYS', 'SYSTEM')
ORDER BY OWNER, TABLE_NAME;

-- ============================================================================
-- BAGIAN 6: Setup Test Table (untuk POC)
-- ============================================================================

-- Create schema untuk testing
CREATE USER cdc_test IDENTIFIED BY test_password
    DEFAULT TABLESPACE USERS
    TEMPORARY TABLESPACE TEMP
    QUOTA UNLIMITED ON USERS;

GRANT CREATE SESSION, CREATE TABLE, CREATE SEQUENCE TO cdc_test;

-- Connect as cdc_test atau create table di schema tersebut
-- CREATE TABLE cdc_test.test_events (
--     id NUMBER PRIMARY KEY,
--     event_type VARCHAR2(50),
--     payload CLOB,
--     created_at TIMESTAMP DEFAULT SYSTIMESTAMP,
--     updated_at TIMESTAMP
-- );

-- Enable supplemental logging untuk test table
-- ALTER TABLE cdc_test.test_events ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;

-- Grant select ke CDC user
GRANT SELECT ON cdc_test.test_events TO c##cdc_user;

-- ============================================================================
-- OUTPUT EXPECTED:
-- LOG_MODE = ARCHIVELOG
-- SUPP_MIN = YES
-- SUPP_ALL = YES atau IMPLICIT
-- ============================================================================
