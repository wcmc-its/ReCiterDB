-- =============================================================================
-- Migration: orcid_auto_accept ledger + the system curator row (v3.21)
-- =============================================================================
-- update/orcidAutoAccept.py accepts a pending PubMed suggestion when the byline carries
-- the person's Scholars-confirmed ORCID iD and ReCiter scores it 90 or above. This table
-- is its ledger: one row per (run, person, paper), written in dry runs too. It is what
-- --rollback-run reads, so it must outlive the nightly rebuild.
--
-- WRITERS: orcidAutoAccept.py only. READERS: people checking a run.
-- Not in updateReciterDB.py's truncate/swap list and must never be added: nothing can
-- rebuild it.
--
-- The admin_users row is the curator the acceptances are logged under
-- (admin_feedback_log.userID has a foreign key to admin_users). status = 0: it is not an
-- account and nobody signs in as it. Its userID is looked up by personIdentifier at run
-- time; --apply refuses to run without it.
--
-- ORDERING: apply before setting ORCID_AUTO_ACCEPT on the cronjob. Merging the PR first
--   is harmless: the step is off unless that env is set. Idempotent. Merging the PR does
--   NOT run DDL; apply by hand.
--   mysql -h "$DB_HOST" -u "$DB_USERNAME" -p "$DB_NAME" < setup/table_orcid_auto_accept_v3.21.sql
-- Rollback: unset ORCID_AUTO_ACCEPT, then DROP TABLE orcid_auto_accept; leave the
--   admin_users row while any admin_feedback_log row still points at it.
-- =============================================================================
CREATE TABLE IF NOT EXISTS `orcid_auto_accept` (
  `id`         BIGINT       NOT NULL AUTO_INCREMENT,
  `run_id`     VARCHAR(20)  NOT NULL,              -- UTC start of the run, 20261130T143000Z
  `cwid`       VARCHAR(128) NOT NULL,
  `pmid`       INT          NOT NULL,
  `orcid`      VARCHAR(50)  NOT NULL,              -- the confirmed iD the decision rested on
  `score`      FLOAT        NOT NULL,              -- authorshipLikelihoodScore at decision time
  `status`     VARCHAR(32)  NOT NULL,              -- would_accept | accepted | failed | rolled_back | skipped_*
  `note`       VARCHAR(255) NULL,
  `created_at` DATETIME     NOT NULL,              -- UTC
  PRIMARY KEY (`id`),
  UNIQUE KEY `uq_run_pair` (`run_id`, `cwid`, `pmid`),
  KEY `idx_pair` (`cwid`, `pmid`),
  KEY `idx_status` (`status`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT INTO `admin_users` (`personIdentifier`, `nameFirst`, `nameLast`, `status`, `createTimestamp`)
SELECT 'orcid-auto-accept', 'ORCID', 'auto-accept', 0, NOW()
FROM DUAL
WHERE NOT EXISTS (SELECT 1 FROM `admin_users` WHERE `personIdentifier` = 'orcid-auto-accept');
