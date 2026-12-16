#!/usr/bin/env python3
"""Nightly rebuild of external_record_flag (v3.25): likely-duplicate flags on ACCEPTED
external records, read by PM's "Manually added publications" report (PM #1213). The query
takes ~20 s on prod, too slow for a page load, so it runs here once a night.

  DOI_PUBMED    same DOI as a PubMed paper the person accepted (ref = pmid)
  TITLE_PUBMED  same normalized title + year as an accepted PubMed paper, different or
                missing DOI (ref = pmid)
  TITLE_RECORD  same title_year_key as another ACCEPTED record of the person, different or
                missing DOI (ref = '<source_type> <doi_norm|no DOI>')

Title flags are prompts to check, not errors (recurring columns, preprint vs published).
analysis_summary_article holds synthetic NEGATIVE pmids for external articles, so every
PubMed comparison keeps pmid > 0.

Writes only external_record_flag: DELETE + INSERT ... SELECT in one transaction. Skips
(exit 0) while the table is absent, i.e. before setup/table_external_record_flag_v3.25.sql.

Usage: python3 computeExternalRecordFlags.py
"""
import os
import sys


def _u(x):
    # One collation for every UNION branch, or MariaDB refuses to mix the literals'
    # connection collation with the columns' (ER 1271).
    return f"CONVERT({x} USING utf8mb4) COLLATE utf8mb4_unicode_ci"


FLAG_SQL = f"""
SELECT DISTINCT e.id, e.uid, {_u("'DOI_PUBMED'")} AS flag, {_u('pa.pmid')} AS ref
  FROM external_record e
  JOIN person_article pa ON pa.personIdentifier = e.uid AND pa.userAssertion = 'ACCEPTED' AND pa.pmid > 0
  JOIN analysis_summary_article s ON s.pmid = pa.pmid
 WHERE e.status = 'ACCEPTED' AND e.doi_norm IS NOT NULL AND LOWER(TRIM(s.doi)) = e.doi_norm
UNION
SELECT DISTINCT e.id, e.uid, {_u("'TITLE_RECORD'")}, {_u("CONCAT(o.source_type, ' ', COALESCE(o.doi_norm, 'no DOI'))")}
  FROM external_record e
  JOIN external_record o ON o.uid = e.uid AND o.title_year_key = e.title_year_key AND o.id <> e.id AND o.status = 'ACCEPTED'
 WHERE e.status = 'ACCEPTED' AND e.title_year_key IS NOT NULL AND NOT (e.doi_norm <=> o.doi_norm)
UNION
SELECT DISTINCT e.id, e.uid, {_u("'TITLE_PUBMED'")}, {_u('pa.pmid')}
  FROM external_record e
  JOIN person_article pa ON pa.personIdentifier = e.uid AND pa.userAssertion = 'ACCEPTED' AND pa.pmid > 0
  JOIN analysis_summary_article s ON s.pmid = pa.pmid
 WHERE e.status = 'ACCEPTED' AND e.title IS NOT NULL
   AND s.articleYear = REGEXP_SUBSTR(e.pub_date, '[0-9]{{4}}')
   AND TRIM(REGEXP_REPLACE(LOWER(s.articleTitle), '[^a-z0-9]+', ' ')) = TRIM(REGEXP_REPLACE(LOWER(e.title), '[^a-z0-9]+', ' '))
   AND NOT (LOWER(TRIM(s.doi)) <=> e.doi_norm)"""

REBUILD_SQL = ("INSERT INTO external_record_flag (external_record_id, uid, flag, ref, computed_at) "
               f"SELECT f.id, f.uid, f.flag, f.ref, %s FROM ({FLAG_SQL}) f")


def main():
    import datetime
    import pymysql
    conn = pymysql.connect(host=os.getenv("DB_HOST"), user=os.getenv("DB_USERNAME"),
                           password=os.getenv("DB_PASSWORD"), db=os.getenv("DB_NAME"), charset="utf8mb4")
    try:
        with conn.cursor() as c:
            c.execute("SELECT COUNT(*) FROM information_schema.tables "
                      "WHERE table_schema = DATABASE() AND table_name = 'external_record_flag'")
            if not c.fetchone()[0]:
                print("external_record_flag absent (setup/table_external_record_flag_v3.25.sql not applied): skipped")
                return 0
            now = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None, microsecond=0)
            conn.begin()
            c.execute("DELETE FROM external_record_flag")
            c.execute(REBUILD_SQL, (now,))
            conn.commit()
            c.execute("SELECT flag, COUNT(*), COUNT(DISTINCT external_record_id) FROM external_record_flag GROUP BY flag")
            for flag, rows, records in c.fetchall():
                print(f"{flag}: {records} records ({rows} rows)")
            print(f"external_record_flag rebuilt, computed_at {now} UTC")
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
