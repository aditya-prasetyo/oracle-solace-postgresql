-- ============================================================================
-- Script: 01-enable-archivelog.sql
-- Purpose: Enable Archive Log mode untuk Oracle CDC
-- Prerequisites: Harus dijalankan sebagai SYSDBA
-- Warning: Memerlukan restart database
-- ============================================================================

-- Cek status Archive Log saat ini
SELECT LOG_MODE FROM V$DATABASE;

-- Jika belum ARCHIVELOG, jalankan langkah berikut:

-- 1. Shutdown database
SHUTDOWN IMMEDIATE;

-- 2. Startup dalam mount mode
STARTUP MOUNT;

-- 3. Enable archive log
ALTER DATABASE ARCHIVELOG;

-- 4. Open database
ALTER DATABASE OPEN;

-- 5. Verifikasi
SELECT LOG_MODE FROM V$DATABASE;

-- 6. Set archive log destination (sesuaikan path)
ALTER SYSTEM SET LOG_ARCHIVE_DEST_1='LOCATION=/opt/oracle/archivelog' SCOPE=BOTH;

-- 7. Enable automatic archiving
ALTER SYSTEM SET LOG_ARCHIVE_START=TRUE SCOPE=SPFILE;

-- Output: LOG_MODE harus menunjukkan 'ARCHIVELOG'
