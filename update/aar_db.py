#!/usr/bin/env python3
"""
Authorship Review — reciterdb sink (Phase A of AUTHORSHIP_REVIEW_PM_PLAN.md).

Creates and writes the `authorship_review` table in the reciterdb that Publication
Manager reads (env DB_*). PM gets a Curator_All `/authorships` tab that reads this
table; the AAR pipeline (gate/matcher/scorer) is the producer.

The table is the durable, curator-facing store: the producer owns the scoring/
classification columns (refreshed each run via UPSERT) and NEVER overwrites a
curator-set `status` (assigned/accepted/rejected/dismissed/snoozed) or its
resolution/reviewer/note. New authorships are inserted `status='open'`.

NOTE (persistence): this is a PM-app-side table like `admin_users`, NOT a nightly
reporting export — it must be excluded from the reciterdb nightly-rebuild drop scope
so curator decisions survive. `create_table()` is CREATE TABLE IF NOT EXISTS, so a
re-run is a no-op if it already exists.

NOTE (v2.7, #951 Layer 1): the `DDL` string and `_INSERT_COLS` below carry
matched_pmid/matched_pmid_source/matched_pmid_at, which prod does not have until
setup/alter_authorship_review_add_matched_pmid_v2.7.sql is applied BY HAND. That
migration must run BEFORE this branch is merged — a ReCiterDB merge auto-deploys the
image, and an INSERT naming a column the live table lacks fails outright.

Usage:
  python aar_db.py --create        # create the table + indexes (idempotent)
  python aar_db.py --describe      # show columns + row count
"""
import argparse, json, os

from sqlalchemy import bindparam, create_engine, text

TABLE = "authorship_review"

# producer-owned columns refreshed on every UPSERT (curator columns are preserved)
_REFRESH_COLS = [
    "source", "external_id", "pub_type", "container_id",
    "author_position", "author_position_label", "wcm_author", "author_affiliation",
    "byline_orcid", "byline_scopus_authid",
    "entrez_date", "title", "journal", "issn", "isbn", "doi", "authors_json", "classification",
    "top_cwid", "top_name", "top_person_type", "top_dept",
    "top_fg_score", "top_io_score", "top_confidence", "top_years_after_wcm",
    "top_venue_fit", "top_orcid_match", "top_cohort_size",
    "top_given_match", "top_affil_match", "n_candidates", "single_candidate",
    "candidate_cwids_json", "held_candidates_json", "dup_flag", "dup_reason", "last_refreshed",
]
# matched_pmid / matched_pmid_source / matched_pmid_at (v2.7, #951 Layer 1): the Scopus
# lane's DOI/title PubMed-match candidate. In _INSERT_COLS only -- NEVER _REFRESH_COLS.
# Set on first insert by aar_universe_scopus._build_row (title-heuristic hits only --
# DOI hits are dropped before a row exists) and maintained afterwards ONLY by
# recheck_open_scopus's own targeted UPDATE. A rolling window overlaps run to run, so
# the SAME document is re-upserted roughly 11x over its lifetime in the queue -- if
# these were in _REFRESH_COLS, that routine re-upsert would clobber a flag/PMID the
# producer (or a curator, via matched_pmid_verdict) already set. matched_pmid_verdict
# is curator-owned like `status` and appears in NEITHER list -- Publication Manager
# writes it directly, never this module.
_INSERT_COLS = ["pmid", "author_key"] + _REFRESH_COLS + [
    "matched_pmid", "matched_pmid_source", "matched_pmid_at",
    "status", "first_seen", "last_checked"]
# top_venue_fit (v3.14) and the byline columns (v3.15) are the columns here the live
# table may not have yet. The v2.7 note at the top of this file is what that costs: an
# INSERT naming a column the table lacks fails outright, and a ReCiterDB merge deploys
# the image whether or not anyone has applied setup/alter_venue_fit_v3.14.sql or
# setup/alter_authorship_review_add_byline_orcid_v3.15.sql. So upsert() asks
# information_schema once per call and leaves an absent optional column out of its
# statement. Every lane then writes exactly what it wrote before the column existed, and
# starts filling it the night after the migration, with no deploy in between.
# held_candidates_json (v3.27, setup/alter_authorship_review_add_held_candidates_v3.27.sql)
# likewise.
_OPTIONAL_COLS = ("top_venue_fit", "byline_orcid", "byline_scopus_authid", "top_orcid_match",
                  "held_candidates_json")

_ENGINE = None


def engine():
    global _ENGINE
    if _ENGINE is None:
        _ENGINE = create_engine(
            f"mysql+pymysql://{os.environ['DB_USERNAME']}:{os.environ['DB_PASSWORD']}"
            f"@{os.environ['DB_HOST']}/{os.environ['DB_NAME']}",
            connect_args={"connect_timeout": 15}, pool_pre_ping=True)
    return _ENGINE


DDL = f"""
CREATE TABLE IF NOT EXISTS {TABLE} (
  id                     BIGINT       NOT NULL AUTO_INCREMENT,
  source                 ENUM('pubmed','scopus','openalex') NOT NULL DEFAULT 'pubmed',
  pmid                   BIGINT       NULL,
  external_id            VARCHAR(96)  NULL,
  author_key             VARCHAR(160) NOT NULL,
  pub_type               VARCHAR(40)  NULL,
  container_id           VARCHAR(96)  NULL,
  author_position        INT          NULL,
  author_position_label  VARCHAR(8)   NULL,
  wcm_author             VARCHAR(255) NULL,
  author_affiliation     TEXT         NULL,
  byline_orcid           CHAR(19)     NULL,
  byline_scopus_authid   VARCHAR(20)  NULL,
  entrez_date            DATE         NULL,
  title                  TEXT         NULL,
  journal                VARCHAR(512) NULL,
  issn                   VARCHAR(9)   NULL,
  isbn                   VARCHAR(128) NULL,
  doi                    VARCHAR(255) NULL,
  authors_json           LONGTEXT     NULL,
  classification         ENUM('assigned','suggested','buried','absent') NULL,
  top_cwid               VARCHAR(32)  NULL,
  top_name               VARCHAR(255) NULL,
  top_person_type        VARCHAR(64)  NULL,
  top_dept               VARCHAR(255) NULL,
  top_fg_score           FLOAT        NULL,
  top_io_score           FLOAT        NULL,
  top_confidence         FLOAT        NULL,
  top_years_after_wcm    INT          NULL,
  top_venue_fit          FLOAT        NULL,
  top_orcid_match        TINYINT(1)   NULL,
  top_cohort_size        INT          NULL,
  top_given_match        VARCHAR(16)  NULL,
  top_affil_match        TINYINT(1)   NULL,
  n_candidates           INT          NULL,
  single_candidate       TINYINT(1)   NULL,
  candidate_cwids_json   LONGTEXT     NULL,
  held_candidates_json   LONGTEXT     NULL,
  dup_flag               TINYINT(1)   NOT NULL DEFAULT 0,
  dup_reason             VARCHAR(255) NULL,
  accept_conflict        VARCHAR(500) NULL COMMENT 'ExternalArticleDupCheck 409 verdict from a curator/bulk Accept; NULL = never conflicted',  -- PM-owned, never producer-written
  accept_conflict_matches JSON        NULL COMMENT 'PM: what the dup check matched when accept_conflict was set; NULL = nothing stored',  -- v3.12, PM-owned like accept_conflict
  matched_pmid           BIGINT       NULL,
  matched_pmid_source    ENUM('scopus','doi','title') NULL,
  matched_pmid_at        DATETIME     NULL,
  matched_pmid_verdict   ENUM('same','distinct') NULL,
  status                 ENUM('open','assigned','accepted','rejected','dismissed','snoozed')
                                      NOT NULL DEFAULT 'open',
  resolution_cwid        VARCHAR(32)  NULL,
  reviewer               VARCHAR(64)  NULL,
  note                   TEXT         NULL,
  snooze_until           DATE         NULL,
  resolved_at            DATETIME     NULL,
  first_seen             DATETIME     NULL,
  last_refreshed         DATETIME     NULL,
  last_checked           DATETIME     NULL,
  PRIMARY KEY (id),
  UNIQUE KEY uq_author_key (author_key),
  KEY ix_source (source),
  KEY ix_pmid (pmid),
  KEY ix_classification (classification),
  KEY ix_status (status),
  KEY ix_single_candidate (single_candidate),
  KEY ix_top_io_score (top_io_score),
  KEY ix_entrez_date (entrez_date),
  KEY ix_top_cwid (top_cwid),
  KEY ix_matched_pmid (matched_pmid),
  KEY ix_doi (doi),
  KEY idx_authorship_review_accept_conflict (accept_conflict(1))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
"""


def create_table():
    with engine().begin() as c:
        c.execute(text(DDL))


def missing_optional_cols(conn):
    """The `_OPTIONAL_COLS` the live table does not have (their migration is not applied
    yet). Same information_schema read as aar_universe_openalex.source_enum_ready."""
    stmt = text("SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = DATABASE() AND table_name = :t "
                "AND column_name IN :cols").bindparams(bindparam("cols", expanding=True))
    have = {str(r[0]).lower() for r in conn.execute(
        stmt, {"t": TABLE, "cols": list(_OPTIONAL_COLS)})}
    return [c for c in _OPTIONAL_COLS if c not in have]


def present_cols(conn, cols):
    """`cols` without the optional ones the live table lacks, for a SELECT that names a
    column whose migration may not be applied yet."""
    absent = missing_optional_cols(conn)
    return [c for c in cols if c not in absent]


def _upsert_sql(skip=()):
    """(insert columns, statement) for upsert(), without the columns in `skip`."""
    insert_cols = [c for c in _INSERT_COLS if c not in skip]
    cols = ", ".join(insert_cols)
    placeholders = ", ".join(f":{c}" for c in insert_cols)
    # A row held in Publication Manager's duplicates queue (accept_conflict set) keeps
    # what it stores: a curator's Accept is parked on the person the row names, and a
    # refresh that moved top_cwid (the byline ORCID match can, v3.15) would leave that
    # Accept on a row naming somebody else. Refreshed again once PM clears the column.
    updates = ", ".join(f"{c}=IF(accept_conflict IS NULL, VALUES({c}), {c})"
                        for c in _REFRESH_COLS if c not in skip)
    # also advance last_checked on refresh; never touch status/resolution_*/reviewer/note/snooze
    return insert_cols, (f"INSERT INTO {TABLE} ({cols}) VALUES ({placeholders}) "
                         f"ON DUPLICATE KEY UPDATE {updates}, last_checked=VALUES(last_checked)")


def upsert(rows):
    """Insert/update authorship rows by author_key. Refreshes producer-owned columns;
    PRESERVES curator status/resolution/reviewer/note/snooze on existing rows."""
    if not rows:
        return 0
    n = 0
    with engine().begin() as c:
        skip = missing_optional_cols(c)
        if skip:
            print(f"      NOTE: {TABLE} has no {', '.join(skip)} column yet (its migration "
                  f"is not applied); rows written without it", flush=True)
        insert_cols, sql = _upsert_sql(skip)
        stmt = text(sql)
        for i in range(0, len(rows), 500):
            chunk = rows[i:i + 500]
            c.execute(stmt, [{k: r.get(k) for k in insert_cols} for r in chunk])
            n += len(chunk)
    return n


def existing_author_keys(keys):
    """The subset of `keys` already present in the table.

    Lets a recovery backfill insert only NEW authorships. `upsert` preserves a curator's
    status/resolution/reviewer/note, but it refreshes every producer-owned column in
    _REFRESH_COLS, so re-exploding an article to add one missing authorship also rewrites
    the stored proposal for every OTHER authorship on it from the current matcher. That
    is the CLASS B drift aar_reconcile_open.py deliberately withholds by default, and a
    backfill has no business applying it as a side effect."""
    keys = sorted({k for k in keys if k})
    if not keys:
        return set()
    stmt = text(f"SELECT author_key FROM {TABLE} WHERE author_key IN :ks") \
        .bindparams(bindparam("ks", expanding=True))
    found = set()
    with engine().connect() as c:
        for i in range(0, len(keys), 500):
            found.update(r[0] for r in c.execute(stmt, {"ks": keys[i:i + 500]}))
    return found


def dup_flags_by_doi(dois):
    """doi -> {uid, ...}: EVERY person a DOI is already added for in reciterdb
    `external_article` (the nightly ExternalArticle projection,
    update/retrieveExternalArticles.py, which runs before the weekly AAR lane). Lives
    here (not aar_orchestrator.py) so both the PubMed lane (aar_orchestrator._db_rows)
    and the self-contained Scopus lane (aar_universe_scopus, which deliberately avoids
    importing the xgboost/S3-heavy PubMed-lane modules) can call it without a heavier
    import.

    Used to precompute authorship_review.dup_flag/dup_reason at producer time, so a
    curator sees an "already added" heads-up before spending a click on Accept/Assign.
    The live 409 conflict check at Accept/Assign time (Publication Manager) stays as
    the final same-day-race safety net — this is a heads-up, not a replacement.

    The FULL uid set per DOI, never one arbitrary uid: `authorship_review` is one row
    per AUTHORSHIP, so the heads-up is only true when the article is already added for
    a person who is a candidate for THAT authorship. Callers hand the set to
    dup_uid_for_authorship() to intersect it with the row's own candidates. Returning
    the first uid seen (what this did before issue #158) made every co-author of an
    already-added paper look like a duplicate of somebody else's authorship. The
    article_id half of that old tuple went with it — neither lane ever read it.

    Batched (500 DOIs/query) rather than one unbounded IN-clause, same convention as
    aar_gate.attributed_pmids / this module's own upsert() chunking. Read-only.

    Keyed by lowercased DOI: MySQL's IN-clause match is case-insensitive (ci collation),
    but a plain Python dict lookup isn't -- without normalizing both sides, a DOI that
    differs only in case between authorship_review and external_article would join fine
    in SQL yet silently miss the dict lookup, under-flagging the duplicate."""
    dois = sorted({d for d in dois if d})
    out = {}
    if not dois:
        return out
    stmt = text("SELECT doi, uid FROM external_article WHERE doi IN :ds") \
        .bindparams(bindparam("ds", expanding=True))
    with engine().connect() as c:
        for i in range(0, len(dois), 500):
            chunk = dois[i:i + 500]
            for doi, uid in c.execute(stmt, {"ds": chunk}):
                out.setdefault(doi.lower(), set()).add(uid)
    return out


def dup_uid_for_authorship(dup_map, doi, top, cands):
    """The candidate for THIS authorship whose ExternalArticle already covers `doi`,
    or None — the per-authorship duplicate test both lanes use to set dup_flag/
    dup_reason. Candidates are the row's own top_cwid plus every cwid that goes into
    candidate_cwids_json, tested top-first so dup_reason names the person the row
    actually proposes when more than one candidate matches.

    Article-level "this paper is already in the system for somebody" is deliberately
    not surfaced (issue #158): on a per-authorship row a "Possible duplicate" chip
    naming an unrelated co-author reads as "already handled" and sends a curator past
    work that is genuinely open."""
    uids = (dup_map or {}).get(doi.lower()) if doi else None
    if not uids:
        return None
    cwids = [top["cwid"]] if top else []
    cwids += [c.get("cwid") for c in cands or ()]
    return next((c for c in cwids if c in uids), None)


def _describe():
    with engine().connect() as c:
        cols = c.execute(text(
            "SELECT column_name, column_type FROM information_schema.columns "
            "WHERE table_schema=:d AND table_name=:t ORDER BY ordinal_position"),
            {"d": os.environ["DB_NAME"], "t": TABLE}).fetchall()
        if not cols:
            print(f"{TABLE} does not exist")
            return
        print(f"{TABLE} — {len(cols)} columns:")
        for name, typ in cols:
            print(f"  {name:24} {typ}")
        n = c.execute(text(f"SELECT COUNT(*) FROM {TABLE}")).scalar()
        print(f"rows: {n}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--create", action="store_true")
    ap.add_argument("--describe", action="store_true")
    args = ap.parse_args()
    if args.create:
        create_table()
        print(f"{TABLE} ready")
    if args.describe:
        _describe()
    if not (args.create or args.describe):
        ap.error("use --create and/or --describe")


if __name__ == "__main__":
    main()
