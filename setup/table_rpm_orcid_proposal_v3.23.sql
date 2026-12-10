-- =============================================================================
-- Migration: rpm_orcid_proposal + scholars_person_orcid (v3.23)
-- =============================================================================
-- Lets a Publication Manager (RPM) curator send a byline ORCID iD for a person who is
-- not a live scholar to Scholars' "Not in Scholars" list, and lets Scholars hand its
-- decisions back. RPM proposes; Scholars decides; RPM never confirms an iD itself.
-- Plan: Projects/Roadmap/rpm-orcid-to-scholars-not-in-scholars-plan.md (steps 1-5).
--
-- rpm_orcid_proposal: one open proposal per (cwid, orcid), and one per iD
--   (uq_rpm_orcid_proposal_orcid). subject_* is a snapshot of the person RPM assigned,
--   taken when the curator clicks Send, so Scholars can name someone who is not in
--   identity. Sending the same pair again overwrites pmid, proposed_by and proposed_at.
--   orcid is the hyphenated form 0000-0000-0000-000X with an uppercase X.
--   proposed_at is UTC.
--   WRITERS: RPM's POST/DELETE /api/db/authorships/orcid-proposal (flag ORCID_PROPOSAL).
--   READERS: the Scholars ETL (etl/orcid-candidates, source rpm_proposal, flag
--            ORCID_RPM_PROPOSAL); RPM's ORCID panel.
--
-- scholars_person_orcid: every Not in Scholars decision (person_orcid confirmations and
--   person_orcid_dismissal rows), not only the ones that came from RPM. status is
--   'confirmed' | 'dismissed'. decided_at is UTC.
--   WRITERS: the Scholars task that writes scholar_active, prod only, full replace
--            (DELETE + INSERT in one transaction) behind a shrink guard.
--   READERS: RPM's ORCID panel; update/identity_index.py (status = 'confirmed' rows as
--            source 'scholars', switch AAR_BYLINE_ORCID_PERSON).
--
-- NOT in update/updateReciterDB.py's `all_tables` truncate/swap list, and must never be
-- added: RPM and Scholars are the only writers and nothing here can rebuild either table.
--
-- GRANTS: none needed today. Scholars (SCHOLARS_RECITERDB_USERNAME in
--   scholars/{prod,staging}/etl/reciter) and Publication Manager both connect to reciterdb
--   as `admin`, which already holds every privilege on the schema (checked 2026-12-10:
--   every live application connection in information_schema.processlist is admin). If
--   either moves to a narrower account, grant exactly:
--     Scholars reader:  GRANT SELECT ON <db>.rpm_orcid_proposal TO '<sps user>'@'%';
--     Scholars writer:  GRANT SELECT, INSERT, DELETE ON <db>.scholars_person_orcid TO '<sps user>'@'%';
--     RPM:              GRANT SELECT, INSERT, UPDATE, DELETE ON <db>.rpm_orcid_proposal TO '<rpm user>'@'%';
--                       GRANT SELECT ON <db>.scholars_person_orcid TO '<rpm user>'@'%';
--
-- ORDERING: apply before turning on ORCID_PROPOSAL (RPM), ORCID_RPM_PROPOSAL (Scholars)
--   or AAR_BYLINE_ORCID_PERSON (ReCiterDB matcher). With the tables absent, RPM and
--   Scholars must stay flagged off; the matcher logs the missing table and carries on.
--   Merging the PR does NOT run DDL; apply by hand, prod and dev. Idempotent
--   (CREATE TABLE IF NOT EXISTS).
--   mysql -h "$DB_HOST" -u "$DB_USERNAME" -p "$DB_NAME" < setup/table_rpm_orcid_proposal_v3.23.sql
-- Rollback: turn the three flags off first, then
--   DROP TABLE rpm_orcid_proposal; DROP TABLE scholars_person_orcid;
-- =============================================================================

CREATE TABLE IF NOT EXISTS `rpm_orcid_proposal` (
  `cwid`               VARCHAR(32)  NOT NULL,
  `orcid`              CHAR(19)     NOT NULL,   -- 0000-0000-0000-000X, hyphenated, uppercase X
  `pmid`               BIGINT       NULL,       -- the paper the curator sent it from (latest wins)
  `subject_name`       VARCHAR(255) NULL,       -- snapshot at send time
  `subject_title`      VARCHAR(255) NULL,
  `subject_department` VARCHAR(255) NULL,
  `proposed_by`        VARCHAR(64)  NOT NULL,   -- curator uid
  `proposed_at`        DATETIME     NOT NULL,   -- UTC
  PRIMARY KEY (`cwid`, `orcid`),
  UNIQUE KEY `uq_rpm_orcid_proposal_orcid` (`orcid`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS `scholars_person_orcid` (
  `cwid`       VARCHAR(32) NOT NULL,
  `orcid`      CHAR(19)    NOT NULL,   -- 0000-0000-0000-000X, hyphenated, uppercase X
  `status`     VARCHAR(16) NOT NULL,   -- confirmed | dismissed
  `decided_at` DATETIME    NOT NULL,   -- UTC
  `decided_by` VARCHAR(64) NULL,
  PRIMARY KEY (`cwid`, `orcid`),
  KEY `idx_scholars_person_orcid_orcid` (`orcid`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Verification: 8 columns for rpm_orcid_proposal, 5 for scholars_person_orcid.
SELECT table_name, column_name, column_type, is_nullable
FROM information_schema.columns
WHERE table_schema = DATABASE()
  AND table_name IN ('rpm_orcid_proposal', 'scholars_person_orcid')
ORDER BY table_name, ordinal_position;
