-- =============================================================================
-- Migration: external_record.verified_by + external_record.verified_at (v3.24)
-- =============================================================================
-- Publication Manager's "Manual entries" review queue (/authorships/manual-entries)
-- lists hand-entered records (source_type = 'MANUAL') that no curator has checked yet.
-- A curator's Verify stamps these two columns; editing the record afterwards (as anyone
-- but a reviewer) clears them, so the changed record comes back to the queue.
--   verified_by  VARCHAR(64) NULL  cwid of the curator who verified it
--   verified_at  DATETIME(3) NULL  when; NULL = not verified
--
-- BEHAVIOUR CHANGE: none. Only the PM review queue reads or writes these columns. PM
--   reads them with raw SQL (the ExternalRecord model does not list them), so a PM
--   build that ships before this file is applied breaks only the new queue page.
-- FRESH BUILDS: run after setup/table_external_record.sql. That file stays byte-identical
--   to the v3.6 migration (update/test_external_record_ddl.py), so the columns live here.
-- Idempotent: each ALTER runs only when its column is missing. Nothing is dropped.
--   external_record is ~50k rows; ADD COLUMN ... NULL is an instant ALTER on MariaDB 10.3+.
--
-- Apply to BOTH reciterdb instances (prod, and the dev instance behind reciter-pm-dev).
-- Merging the PR does NOT run DDL.
--   mysql -h "$DB_HOST" -u "$DB_USERNAME" -p "$DB_NAME" < setup/alter_external_record_verified_v3.24.sql
--
-- Rollback (after rolling PM back past the review queue):
--   ALTER TABLE external_record DROP COLUMN verified_by, DROP COLUMN verified_at;
-- =============================================================================

SET @db = DATABASE();

SET @sql = (SELECT IF(
    (SELECT COUNT(*) FROM information_schema.tables
      WHERE table_schema = @db AND table_name = 'external_record') = 1
    AND (SELECT COUNT(*) FROM information_schema.columns
          WHERE table_schema = @db AND table_name = 'external_record'
            AND column_name = 'verified_by') = 0,
    'ALTER TABLE external_record ADD COLUMN `verified_by` VARCHAR(64) NULL DEFAULT NULL AFTER `added_at`',
    'SELECT ''external_record already has verified_by (or the table is absent)'''));
PREPARE stmt FROM @sql; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @sql = (SELECT IF(
    (SELECT COUNT(*) FROM information_schema.tables
      WHERE table_schema = @db AND table_name = 'external_record') = 1
    AND (SELECT COUNT(*) FROM information_schema.columns
          WHERE table_schema = @db AND table_name = 'external_record'
            AND column_name = 'verified_at') = 0,
    'ALTER TABLE external_record ADD COLUMN `verified_at` DATETIME(3) NULL DEFAULT NULL AFTER `verified_by`',
    'SELECT ''external_record already has verified_at (or the table is absent)'''));
PREPARE stmt FROM @sql; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SELECT column_name, column_type, is_nullable
  FROM information_schema.columns
 WHERE table_schema = @db AND table_name = 'external_record'
   AND column_name IN ('verified_by', 'verified_at')
 ORDER BY ordinal_position;
