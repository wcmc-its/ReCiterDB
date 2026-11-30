-- =============================================================================
-- Migration: job_run, one row per cluster job run (v3.22)
-- =============================================================================
-- update/job_run.py writes a row when a job starts and closes it when the job ends:
-- one whole-run row (step IS NULL) per run of reciterdb, reciterdb-identity,
-- reciterdb-web-seeds, reciterdb-cornell-sync and reciter-inst-client, plus one row per
-- run_all.py step. Scholars copies the finished whole-run rows onto its ETL status page.
--
-- WRITERS: job_run.py (and the institutional client, for its own job).
-- READERS: the Scholars ETL; people asking why a night was slow.
-- Not in updateReciterDB.py's truncate/swap list and must never be added.
--
-- started_at / completed_at are UTC, set with UTC_TIMESTAMP(3) by the writer.
--
-- ORDERING: apply before or after merging; the writer is best-effort, so until the table
--   exists every write logs a warning and the jobs run as before. Idempotent. Merging the
--   PR does NOT run DDL; apply by hand.
--   mysql -h "$DB_HOST" -u "$DB_USERNAME" -p "$DB_NAME" < setup/table_job_run_v3.22.sql
-- Rollback: DROP TABLE job_run; (the writer goes back to logging a warning).
-- =============================================================================
CREATE TABLE IF NOT EXISTS `job_run` (
  `id`             BIGINT       NOT NULL AUTO_INCREMENT,
  `job`            VARCHAR(64)  NOT NULL,   -- reciterdb | reciterdb-identity | reciterdb-web-seeds | reciterdb-cornell-sync | reciter-inst-client
  `step`           VARCHAR(64)  NULL,       -- NULL = whole run; else the run_all.py step name
  `started_at`     DATETIME(3)  NOT NULL,   -- UTC
  `completed_at`   DATETIME(3)  NULL,       -- UTC; NULL while running
  `status`         VARCHAR(16)  NOT NULL,   -- running | success | failed | partial | skipped
  `rows_processed` INT          NULL,
  `detail`         TEXT         NULL,       -- error message, or the failed step names
  `pod`            VARCHAR(128) NULL,       -- HOSTNAME, ties a row to kubectl logs
  `image`          VARCHAR(256) NULL,       -- IMAGE_TAG when the image sets it
  PRIMARY KEY (`id`),
  KEY `ix_job_started` (`job`, `started_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
