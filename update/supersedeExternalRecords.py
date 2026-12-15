#!/usr/bin/env python3
"""Nightly supersede sweep for external_record.

PM supersedes an ACCEPTED Scopus/OpenAlex record when the same person accepts its PubMed
twin (same PMID or DOI), but only once, at the gold-standard write, and it resolves the DOI
through person_article as of the last nightly. A PMID accepted from /authorships is often
not in person_article yet, so the DOI match misses and nothing re-checks it (29 records on
2026-12-15). This sweep re-checks every night against the freshly rebuilt person_article.

It only supersedes, never revives: PM's reconcile revives a record when its twin leaves
knownpmids, and that is the only correct trigger for it.

Rules:
  - ACCEPTED external_record whose doi_norm equals the normalized DOI of exactly one
    ACCEPTED person_article row (pmid > 0) for the same person -> SUPERSEDED by that pmid.
  - Container DOIs are skipped (book chapters share the book's DOI): a DOI on more than one
    PubMed pmid in analysis_summary_article, or on external records with more than one
    distinct title.
  - Refuses to write while EXTERNAL_DYNAMO_SYNC is on: DynamoDB is then the authority.

Usage: python3 supersedeExternalRecords.py [--apply] [--ledger PATH]
Self-check: python3 supersedeExternalRecords.py --self-test
"""
import argparse
import datetime
import json
import os
import sys

DOI_NORM_SQL = ("LEFT(REGEXP_REPLACE(LOWER(TRIM({col})), "
                "'^(https?://(dx\\\\.)?doi\\\\.org/|doi:[[:space:]]*)', ''), 255)")

CANDIDATES_SQL = f"""
SELECT e.id, e.uid, e.doi_norm, pa.pmid
FROM external_record e
JOIN person_article pa
  ON pa.personIdentifier = e.uid COLLATE utf8mb4_unicode_ci
 AND pa.userAssertion = 'ACCEPTED' AND pa.pmid > 0 AND pa.doi IS NOT NULL
 AND {DOI_NORM_SQL.format(col='pa.doi')} = e.doi_norm COLLATE utf8mb4_unicode_ci
WHERE e.status = 'ACCEPTED' AND e.doi_norm IS NOT NULL
"""


def plan(candidates, pubmed_pmids_by_doi, titles_by_doi):
    """candidates: [(id, uid, doi_norm, pmid)]. Returns ([(id, uid, doi, pmid)], {skip reason: n})."""
    by_rec = {}
    for rid, uid, doi, pmid in candidates:
        by_rec.setdefault((rid, uid, doi), set()).add(int(pmid))
    out, skipped = [], {"multiple_accepted_pmids": 0, "container_doi": 0}
    for (rid, uid, doi), pmids in sorted(by_rec.items()):
        if len(pmids) > 1:
            skipped["multiple_accepted_pmids"] += 1
        elif len(pubmed_pmids_by_doi.get(doi, ())) > 1 or len(titles_by_doi.get(doi, ())) > 1:
            skipped["container_doi"] += 1
        else:
            out.append((rid, uid, doi, next(iter(pmids))))
    return out, skipped


def _norm_title(t):
    return " ".join("".join(ch for ch in (t or "").lower() if ch.isalnum() or ch.isspace()).split())


def _in(c, sql, keys):
    rows = []
    keys = list(keys)
    for i in range(0, len(keys), 500):
        chunk = keys[i:i + 500]
        c.execute(sql.format(ph=", ".join(["%s"] * len(chunk))), chunk)
        rows += c.fetchall()
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--ledger", default="supersede_external_records_ledger.jsonl")
    ap.add_argument("--self-test", action="store_true")
    args = ap.parse_args()
    if args.self_test:
        return self_test()

    sync_on = os.getenv("EXTERNAL_DYNAMO_SYNC", "on").strip().lower() not in ("off", "0", "false", "no")
    if args.apply and sync_on:
        print("EXTERNAL_DYNAMO_SYNC is on: DynamoDB is the authority, refusing to write. Dry run only.")
        args.apply = False

    import pymysql
    conn = pymysql.connect(host=os.getenv("DB_HOST"), user=os.getenv("DB_USERNAME"),
                           password=os.getenv("DB_PASSWORD"), db=os.getenv("DB_NAME"), charset="utf8mb4")
    with conn.cursor() as c:
        c.execute(CANDIDATES_SQL)
        cands = c.fetchall()
        dois = {r[2] for r in cands}
        pubmed, titles = {}, {}
        if dois:
            for doi, pmid in _in(c, f"SELECT {DOI_NORM_SQL.format(col='doi')} d, pmid FROM analysis_summary_article "
                                    "WHERE pmid > 0 AND " + DOI_NORM_SQL.format(col='doi') + " IN ({ph})", dois):
                pubmed.setdefault(doi, set()).add(int(pmid))
            for doi, title in _in(c, "SELECT doi_norm, title FROM external_record WHERE doi_norm IN ({ph})", dois):
                titles.setdefault(doi, set()).add(_norm_title(title))
        todo, skipped = plan(cands, pubmed, titles)
        print(f"candidates {len(cands)}; to supersede {len(todo)}; skipped {skipped}; "
              f"{'APPLY' if args.apply else 'dry run'}")
        now = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)
        done = 0
        with open(args.ledger, "w") as ledger:
            for rid, uid, doi, pmid in todo:
                wrote = False
                if args.apply:
                    c.execute("UPDATE external_record SET status = 'SUPERSEDED', prev_status = 'ACCEPTED', "
                              "superseded_by_pmid = %s, status_by = 'system', status_impersonated_by = NULL, "
                              "status_at = %s, pm_touched = 1 WHERE id = %s AND status = 'ACCEPTED'",
                              (pmid, now, rid))
                    if c.rowcount:
                        c.execute("INSERT INTO external_record_event (record_id, uid, action, from_status, "
                                  "to_status, actor, at, note) VALUES (%s, %s, 'TRANSITION', 'ACCEPTED', "
                                  "'SUPERSEDED', 'system', %s, %s)",
                                  (rid, uid, now, f"PubMed record {pmid} accepted (nightly supersede sweep)"))
                        conn.commit()  # ponytail: one commit per row, so a mid-run failure keeps what's done
                        wrote = True
                        done += 1
                ledger.write(json.dumps({"id": rid, "uid": uid, "doi": doi, "pmid": pmid, "applied": wrote}) + "\n")
        print(f"superseded {done}")
    conn.close()
    return 0


def self_test():
    cands = [(1, "a", "10.1/x", 100),                         # plain twin
             (2, "b", "10.1/y", 200), (2, "b", "10.1/y", 201),  # two accepted pmids share the DOI
             (3, "c", "10.1/book", 300),                       # container: two PubMed pmids
             (4, "d", "10.1/ch", 400)]                         # container: two external titles
    todo, skipped = plan(cands, {"10.1/book": {300, 301}, "10.1/x": {100}},
                         {"10.1/ch": {"intro", "preface"}, "10.1/x": {"same title"}})
    assert todo == [(1, "a", "10.1/x", 100)], todo
    assert skipped == {"multiple_accepted_pmids": 1, "container_doi": 2}, skipped
    assert _norm_title("Hepatology  Highlights!") == "hepatology highlights"
    print("self-test ok")
    return 0


if __name__ == "__main__":
    sys.exit(main())
