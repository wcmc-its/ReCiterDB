#!/usr/bin/env python3
"""
One-off: clear the producer's old PubMed "twin" flags that name a different paper.

Before same_title (aar_universe_scopus.title_in_pubmed), a Scopus/OpenAlex row was flagged
as the twin of the FIRST PubMed hit for its words in any order, so "Joints" pointed at
"Total knee arthroplasty in Charcot ... joints." Measured 2026-12-12: 292 of the 400 open
title flags name a PMID whose title is not the row's. Those rows sit in the Duplicates
queue for no reason; a curator has to answer "Not duplicates" for each.

This clears matched_pmid / matched_pmid_source / matched_pmid_at on every open,
unadjudicated title flag that fails same_title. The row goes back to the open queue as an
ordinary row, and recheck_open_scopus looks it up again under the new rule on its next run.
Rows a curator answered (matched_pmid_verdict set) and parked Accepts (accept_conflict) are
never touched.

  python update/aar_recheck_title_twins.py            # dry run: counts + samples
  python update/aar_recheck_title_twins.py --apply    # write; ledger kept for rollback

Rollback: each ledger line has id and the three old values; set them back on rows still
status='open' AND matched_pmid IS NULL.
"""
import argparse, json, os, sys
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import aar_db                                                   # noqa: E402
from aar_universe_scopus import pubmed_titles, same_title       # noqa: E402

_SELECT = ("SELECT id, source, title, matched_pmid, matched_pmid_source, matched_pmid_at "
           "FROM authorship_review WHERE status='open' AND matched_pmid_source='title' "
           "AND matched_pmid IS NOT NULL AND matched_pmid_verdict IS NULL AND accept_conflict IS NULL")
# Re-checks every condition, and the old PMID, so a curator acting in between always wins.
_CLEAR = ("UPDATE authorship_review SET matched_pmid=NULL, matched_pmid_source=NULL, "
          "matched_pmid_at=NULL WHERE id=:id AND status='open' AND matched_pmid=:p "
          "AND matched_pmid_verdict IS NULL AND accept_conflict IS NULL")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--ledger", default=None)
    a = ap.parse_args()
    from sqlalchemy import text
    eng = aar_db.engine()
    with eng.connect() as c:
        rows = [dict(r) for r in c.execute(text(_SELECT)).mappings().all()]
    pmids = sorted({r["matched_pmid"] for r in rows})
    titles = {}
    for k in range(0, len(pmids), 200):
        got = pubmed_titles(pmids[k:k + 200])
        if not got:
            sys.exit("PubMed esummary failed; nothing written. Retry later.")
        titles.update(got)
    clear = [r for r in rows if not same_title(r["title"], titles.get(str(r["matched_pmid"])))]
    print(f"open title flags: {len(rows)}; keep (same title): {len(rows) - len(clear)}; "
          f"clear (different paper): {len(clear)}")
    for r in clear[:8]:
        print(f"  {r['id']}: {(r['title'] or '')[:55]!r} -> PMID {r['matched_pmid']} "
              f"{titles.get(str(r['matched_pmid']), '')[:55]!r}")
    if not a.apply:
        print("dry run: nothing written (add --apply)")
        return
    ts = datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
    path = a.ledger or f"aar_recheck_title_twins_{ts}.jsonl"
    n = 0
    with open(path, "w") as led, eng.begin() as c:
        for r in clear:
            done = c.execute(text(_CLEAR), {"id": r["id"], "p": r["matched_pmid"]}).rowcount
            n += done
            led.write(json.dumps({"id": r["id"], "applied": bool(done),
                                  "matched_pmid": r["matched_pmid"],
                                  "matched_pmid_source": r["matched_pmid_source"],
                                  "matched_pmid_at": str(r["matched_pmid_at"]),
                                  "pubmed_title": titles.get(str(r["matched_pmid"]))}) + "\n")
    print(f"cleared {n} of {len(clear)}; ledger {path}")


if __name__ == "__main__":
    main()
