-- =============================================================================
-- Migration: authorship_review_event + trigger ar_log_event (v3.26)
-- =============================================================================
-- Append-only history of authorship_review: one row each time a row's `status` or
-- assigned person (`resolution_cwid`) changes, whoever changed it: a curator in
-- Publication Manager, the nightly job, or the v2.9 feedback-log trigger. Until now a
-- Scopus/OpenAlex reject, a dismiss, a snooze, a reopen and every automatic dismissal
-- left only the row's latest state. A trigger needs no change in any writer.
--
--   review_id   authorship_review.id
--   old_/new_status, old_/new_person   before and after (person = resolution_cwid; a
--               reject or dismiss assigns nobody, so its new_person is NULL)
--   proposed_person   the person the row named (top_cwid) just before the change: for a
--               reject, who was rejected. The row itself can name somebody else later.
--               NULL = the row named nobody. On a PubMed row with several candidates,
--               "None of these" rejects all of them; this is only the first
--               (admin_feedback_log has one row for each)
--   reviewer    who made THIS change; NULL = an automatic writer
--   note        the row's full note, only when this change wrote it; NULL = the change
--               left the note alone (the row may still carry an older one)
--   at          UTC, whatever the session time zone
--
-- REVIEWER: only Publication Manager sets authorship_review.reviewer. Every automatic
--   writer changes status and leaves the column holding whoever touched the row last
--   (a reopen sets it), so copying it blindly would credit a curator with the nightly
--   job's dismissal. Automatic writers all write a note whose last ' | ' segment starts
--   'auto', and PM never does. So reviewer is stored as NULL when it did not change AND
--     (a) this change wrote a note ending in an 'auto...' segment, or
--     (b) the row was dismissed under one of the two notes update/aar_universe_openalex.py
--         REPLACES rather than appends: re-dismissing a reopened row rewrites the same
--         text, so (a) cannot see it.
--   Known limits: under (b), a curator who reopens such a row and then dismisses it
--   herself is stored as automatic. A hand-run script that writes neither reviewer nor an
--   'auto' note (scripts/cwid_remediation_2026_11) keeps the last reviewer. New automatic
--   writers must append an 'auto: ...' note. PM records the "View as" person, not the
--   admin behind it. For a v2.9 close, the person who accepted is in admin_feedback_log.
--
-- NOT RECORDED: inserts and deletes. A row v2.9's ar_born_closed inserts as 'accepted'
--   has no event; if it is reopened later, that event carries old_status='accepted'.
--   Nothing deletes, truncates or swaps authorship_review. History starts at install.
--
-- QUIET ON REFRESH: the producer's INSERT ... ON DUPLICATE KEY UPDATE (aar_db.upsert)
--   fires the trigger per refreshed row but never sets status or resolution_cwid, so it
--   costs two comparisons and writes nothing.
--
-- NEVER BLOCK A CURATOR: an error here fails the UPDATE that fired it. Hence no foreign
--   key, status as VARCHAR (a new ENUM value in the parent must not fail), and no column
--   narrower than its source. Widening reviewer, note, resolution_cwid or
--   top_cwid in authorship_review means widening it here first (update/test_authorship_review_event_ddl.py).
--
-- TRIGGERS: v2.9's afl_close_open_authorship (AFTER INSERT ON admin_feedback_log) updates
--   authorship_review, which fires this one: one event per row it closes. ar_born_closed is
--   BEFORE INSERT, so there is no ordering between them. This trigger touches only
--   authorship_review_event. Like v2.9 it has no DEFINER clause, so it runs as the account
--   that installs it: use the same account as v2.9 (SHOW TRIGGERS LIKE 'admin_feedback_log'),
--   which needs TRIGGER and INSERT. Dropping that account later blocks every status change.
--
-- DURABLE: never truncate; NOT in update/updateReciterDB.py's `all_tables`.
--
-- ORDERING: independent of any image or PM build. Apply by hand, prod and dev; merging the
--   PR does NOT run DDL. Idempotent. CREATE TRIGGER needs a brief exclusive metadata lock on
--   authorship_review: apply while no nightly job or sweep is writing it. It gives up after
--   10 s instead of queueing curators behind a long transaction; if so, just run it again.
--   mysql -h "$DB_HOST" -u "$DB_USERNAME" -p "$DB_NAME" < setup/table_authorship_review_event_v3.26.sql
-- Rollback, trigger FIRST (with the table gone the trigger fails every status change):
--   DROP TRIGGER IF EXISTS ar_log_event;
--   DROP TABLE IF EXISTS authorship_review_event;   -- optional; loses the history
-- =============================================================================

SET SESSION lock_wait_timeout = 10;

CREATE TABLE IF NOT EXISTS `authorship_review_event` (
  `id`          BIGINT       NOT NULL AUTO_INCREMENT,
  `review_id`   BIGINT       NOT NULL,   -- authorship_review.id
  `old_status`  VARCHAR(32)  NULL,
  `new_status`  VARCHAR(32)  NULL,
  `old_person`  VARCHAR(64)  NULL,       -- resolution_cwid
  `new_person`  VARCHAR(64)  NULL,
  `proposed_person` VARCHAR(64) NULL,    -- top_cwid before the change
  `reviewer`    VARCHAR(64)  NULL,       -- NULL = automatic
  `note`        TEXT         NULL,       -- only if this change wrote it
  `at`          DATETIME(3)  NOT NULL,   -- UTC
  PRIMARY KEY (`id`),
  KEY `ix_are_review` (`review_id`, `id`),
  KEY `ix_are_at` (`at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

DELIMITER $$

CREATE OR REPLACE TRIGGER ar_log_event
AFTER UPDATE ON authorship_review FOR EACH ROW
BEGIN
  DECLARE wrote_note, automatic BOOLEAN DEFAULT FALSE;
  IF NOT (NEW.status <=> OLD.status AND NEW.resolution_cwid <=> OLD.resolution_cwid) THEN
    SET wrote_note = NOT (NEW.note <=> OLD.note)
                     OR (NEW.status = 'dismissed'
                         AND NEW.reviewer <=> OLD.reviewer
                         AND (NEW.note LIKE 'auto: Scopus lane holds DOI %'
                              OR NEW.note LIKE 'auto: published version %'));
    SET automatic = wrote_note
                    AND NEW.reviewer <=> OLD.reviewer
                    AND SUBSTRING_INDEX(NEW.note, ' | ', -1) LIKE 'auto%';
    INSERT INTO authorship_review_event
      (review_id, old_status, new_status, old_person, new_person,
       proposed_person, reviewer, note, `at`)
    VALUES
      (NEW.id, OLD.status, NEW.status, OLD.resolution_cwid, NEW.resolution_cwid,
       OLD.top_cwid, IF(automatic, NULL, NEW.reviewer), IF(wrote_note, NEW.note, NULL), UTC_TIMESTAMP(3));
  END IF;
END$$

DELIMITER ;
