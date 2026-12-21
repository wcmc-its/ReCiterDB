-- =============================================================================
-- Migration: authorship_review.held_candidates_json (v3.27)
-- =============================================================================
-- With AAR_NAME_SCORE=on the matcher no longer suggests a person who shares a surname and
-- first initial with a byline whose spelled-out first name (or middle name) is not theirs
-- (update/name_score.py). This column keeps the best five of the people held back, for
-- Publication Manager's "Find more people" button:
--   held_candidates_json   LONGTEXT NULL. JSON array, best first, each entry in the shape of
--                          candidate_cwids_json plus "name_score" and "held_reason":
--                          middle_differs | middle_unknown | prefix | spelling | nickname |
--                          first_differs. NULL = nobody was held back.
-- They are kept apart from candidate_cwids_json because "None of these" rejects everyone in
-- that list, and nobody has shown a curator these people.
-- Producer-owned (aar_db._REFRESH_COLS). It says nothing about the row's status.
--
-- BEHAVIOUR CHANGE: none by itself. Nothing fills the column until the CronJob env sets
--   AAR_NAME_SCORE=on.
-- ORDERING: apply BEFORE setting AAR_NAME_SCORE. Merging the code first is harmless:
--   aar_db.upsert leaves out a column the table does not have (aar_db._OPTIONAL_COLS).
-- Idempotent. Apply by hand to prod and dev, outside the nightly window (14:30 UTC);
--   merging the PR does NOT run DDL. INSTANT, so the table is not rebuilt; it gives up after
--   10 s rather than queue curators behind a long transaction: if so, run it again.
--   mysql -h "$DB_HOST" -u "$DB_USERNAME" -p "$DB_NAME" < setup/alter_authorship_review_add_held_candidates_v3.27.sql
-- Rollback (set AAR_NAME_SCORE off first):
--   ALTER TABLE authorship_review DROP COLUMN held_candidates_json;
-- =============================================================================

SET SESSION lock_wait_timeout = 10;

ALTER TABLE authorship_review
  ADD COLUMN IF NOT EXISTS `held_candidates_json` LONGTEXT NULL DEFAULT NULL,
  ALGORITHM=INSTANT;
