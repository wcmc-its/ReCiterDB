-- =============================================================================
-- Migration: external_record_flag (v3.25)
-- =============================================================================
-- Likely-duplicate flags on ACCEPTED external records, for Publication Manager's
-- "Manually added publications" report (/authorships/manual-entries/all, PM #1213).
-- Computing them live takes ~20 s on prod (the title match walks every accepted PubMed
-- paper of every person with an external record), so the nightly stores them here.
--
--   flag  DOI_PUBMED    same DOI as a PubMed paper the person accepted (ref = that pmid)
--         TITLE_PUBMED  same normalized title + year as an accepted PubMed paper, different
--                       or missing DOI (ref = that pmid)
--         TITLE_RECORD  same title_year_key as another ACCEPTED record of the person,
--                       different or missing DOI (ref = '<source_type> <doi_norm|no DOI>')
--   computed_at  when the nightly built the row (UTC); every row of a run shares it.
--
--   WRITER:  update/computeExternalRecordFlags.py, nightly after the reporting rebuild and
--            the supersede sweep: DELETE + INSERT ... SELECT in one transaction, so readers
--            see last night's set or tonight's, never a half-built one.
--   READER:  PM GET /api/db/external/manual-review/all (view=flagged).
--
-- NOT in update/updateReciterDB.py's `all_tables` truncate/swap list: the script above
-- rebuilds it on its own.
--
-- ORDERING: apply before the ReCiterDB image that runs the script (until then the step
--   logs "table absent" and skips) and before the PM build that reads it.
--   Merging the PR does NOT run DDL; apply by hand, prod and dev. Idempotent.
--   mysql -h "$DB_HOST" -u "$DB_USERNAME" -p "$DB_NAME" < setup/table_external_record_flag_v3.25.sql
-- Rollback (after rolling PM back past the stored read): DROP TABLE external_record_flag;
-- =============================================================================

CREATE TABLE IF NOT EXISTS `external_record_flag` (
  `external_record_id` BIGINT       NOT NULL,   -- external_record.id
  `uid`                VARCHAR(64)  NOT NULL,
  `flag`               VARCHAR(16)  NOT NULL,   -- DOI_PUBMED | TITLE_PUBMED | TITLE_RECORD
  `ref`                VARCHAR(300) NOT NULL,   -- pmid, or '<source_type> <doi_norm|no DOI>'
  `computed_at`        DATETIME     NOT NULL,   -- UTC
  PRIMARY KEY (`external_record_id`, `flag`, `ref`),
  KEY `ix_erf_uid` (`uid`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
