"""Put pending suggestions that carry the person's Scholars-confirmed ORCID iD into
authorship_review, for Publication Manager's "Confirmed iD" lane.

The Authorships lanes sweep by WCM affiliation and drop any authorship ReCiter already
scores at 30 or above (it is in the person's pending queue). So a paper whose byline carries
a confirmed iD never reaches Authorships, whatever its affiliation. This emitter adds those
rows straight from person_article: no affiliation is required.

Which pairs: person_article pending, scholar_active has_confirmed_orcid = 1 (WCM campus),
and a byline author (any position) whose orcid equals the confirmed iD, EXCEPT the pairs
orcidAutoAccept.py takes (score >= its threshold, iD on the target author, person not
excluded for a prior rejection, pair never rolled back). Those are accepted, or wait in the
person's pending queue while that job is off; they are never shown here.

Rows: source 'pubmed', classification 'suggested', top_orcid_match 1, one candidate (the
person) with orcid_source 'scholars'. author_key is the PubMed lane's `{pmid}:{rank - 1}`.
Insert only: an author_key the table already holds, in any status, is left alone, so a
curator's decision and another lane's row are never overwritten.

Tidying: an OPEN row of this kind (pubmed, suggested, top_orcid_match 1) whose pair is no
longer in tonight's set is dismissed with an "auto:" note. A row a person accepts is closed
by the admin_feedback_log trigger. Refuses to dismiss more than half of its open rows in one
run (and more than 20) unless --force: a short person_article must not empty the lane.

aar_report_changed_picks._open_rows skips classification 'suggested', so the drift replay
never re-ranks or reclassifies these rows.

  python3 aar_emit_confirmed_orcid.py [--dry-run]     (default; writes nothing)
  python3 aar_emit_confirmed_orcid.py --apply [--force]
  python3 aar_emit_confirmed_orcid.py --selftest      (no DB)
Env: ORCID_AUTO_ACCEPT_MIN_SCORE (shared with orcidAutoAccept.py), DB_* (never printed).
"""
import argparse, datetime, json, os, sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import orcidAutoAccept as oaa  # noqa: E402

NOTE = "auto: no longer a pending confirmed-iD suggestion"
COLS = ["source", "pmid", "author_key", "author_position", "author_position_label", "wcm_author",
        "author_affiliation", "byline_orcid", "entrez_date", "title", "journal", "doi",
        "classification", "top_cwid", "top_name", "top_dept", "top_fg_score", "top_orcid_match",
        "n_candidates", "single_candidate", "candidate_cwids_json", "dup_flag", "status",
        "first_seen", "last_refreshed", "last_checked"]


def log(msg):
    print(f"[aar_emit_confirmed_orcid] {msg}", flush=True)


# ---- pure logic (covered by --selftest) -----------------------------------------------------
def auto_accept_takes(p, threshold, excluded, rolled_back):
    return (p["score"] >= threshold and p["target"] and p["cwid"].lower() not in excluded
            and (p["cwid"].lower(), p["pmid"]) not in rolled_back)


def _trunc(s, n):
    return s[:n] if isinstance(s, str) else s


def _date(s):
    try:
        return datetime.date.fromisoformat(str(s)[:10]).isoformat()
    except ValueError:
        return None


def build_row(p, today):
    i, n = p["rank"] - 1, max(p["n_authors"] or 0, p["rank"])
    name = " ".join(x for x in (p.get("first"), p.get("last")) if x) or None
    cand = {"cwid": p["cwid"], "name": name, "name_source": "directory", "name_n": None,
            "person_type": None, "dept": p.get("dept"), "given_match": None, "affil_dept_match": None,
            "cohort_size": None, "confidence": None, "years_after_wcm": None, "io_score": None,
            "final_score": p["score"], "io_source": "person_article",
            "orcid_match": True, "orcid_source": "scholars"}
    return {
        "source": "pubmed", "pmid": p["pmid"], "author_key": f"{p['pmid']}:{i}",
        "author_position": p["rank"],
        "author_position_label": "first" if i == 0 else "last" if i == n - 1 else "middle",
        "wcm_author": _trunc(" ".join(x for x in (p.get("au_first"), p.get("au_last")) if x), 255),
        "author_affiliation": p.get("affiliation") if p["target"] else None,
        "byline_orcid": p["orcid"], "entrez_date": _date(p.get("entrez")),
        "title": p.get("title"), "journal": _trunc(p.get("journal"), 512), "doi": _trunc(p.get("doi"), 255),
        "classification": "suggested", "top_cwid": p["cwid"], "top_name": _trunc(name, 255),
        "top_dept": _trunc(p.get("dept"), 255), "top_fg_score": p["score"], "top_orcid_match": 1,
        "n_candidates": 1, "single_candidate": 0, "candidate_cwids_json": json.dumps([cand]),
        "dup_flag": 0, "status": "open", "first_seen": today, "last_refreshed": today, "last_checked": today,
    }


def choose(pairs, threshold, excluded, rolled_back):
    """One row per (cwid, pmid): the lowest byline position carrying the iD. A pair the
    auto-accept job takes on ANY of its positions is left out."""
    taken = {(p["cwid"], p["pmid"]) for p in pairs if auto_accept_takes(p, threshold, excluded, rolled_back)}
    best = {}
    for p in sorted(pairs, key=lambda p: p["rank"]):
        k = (p["cwid"], p["pmid"])
        if k not in taken:
            best.setdefault(k, p)
    return list(best.values())


def stale(open_rows, keep):
    """open_rows: [(id, top_cwid, pmid)]; keep: {(lower cwid, pmid)}."""
    return [r[0] for r in open_rows if ((r[1] or "").lower(), int(r[2])) not in keep]


def too_many(n_stale, n_open):
    return n_stale > 20 and n_stale * 2 > n_open


# ---- I/O ------------------------------------------------------------------------------------
def load(cur):
    cur.execute("SELECT TIMESTAMPDIFF(HOUR, MAX(refreshed_at), UTC_TIMESTAMP()) FROM scholar_active")
    age = cur.fetchone()[0]
    if age is None or age < 0 or age >= oaa.MAX_AGE_HOURS:
        log(f"STOP: scholar_active is {age} hours old (limit {oaa.MAX_AGE_HOURS}); nothing written")
        sys.exit(3)
    confirmed = ("JOIN scholar_active sa ON sa.cwid = pa.personIdentifier AND sa.has_confirmed_orcid = 1 "
                 "AND sa.orcid IS NOT NULL AND sa.orcid <> '' AND sa.campus = 'wcm' "
                 "JOIN person_article_author paa ON paa.personIdentifier = pa.personIdentifier "
                 "AND paa.pmid = pa.pmid AND paa.orcid = sa.orcid ")
    cur.execute("SELECT DISTINCT pa.personIdentifier FROM person_article pa " + confirmed +
                "WHERE pa.userAssertion = 'REJECTED'")
    excluded = {r[0].lower() for r in cur.fetchall()}
    rolled = set()
    if oaa.has_table(cur, "orcid_auto_accept"):
        cur.execute("SELECT DISTINCT cwid, pmid FROM orcid_auto_accept WHERE status = 'rolled_back'")
        rolled = {(r[0].lower(), int(r[1])) for r in cur.fetchall()}
    cur.execute(
        "SELECT pa.personIdentifier, pa.pmid, pa.authorshipLikelihoodScore, sa.orcid, paa.`rank`, "
        "REPLACE(paa.targetAuthor, CHAR(13), '') = '1', paa.authorFirstName, paa.authorLastName, "
        "(SELECT MAX(x.`rank`) FROM person_article_author x WHERE x.personIdentifier = pa.personIdentifier "
        " AND x.pmid = pa.pmid), "
        "pa.targetAuthorInstitutionalAffiliationArticlePubmedLabel, pa.datePublicationAddedToEntrez, "
        "pa.articleTitle, pa.journalTitleVerbose, pa.doi, pe.firstName, pe.lastName, pe.primaryOrganizationalUnit "
        "FROM person_article pa " + confirmed +
        "LEFT JOIN person pe ON pe.personIdentifier = pa.personIdentifier "
        "WHERE (pa.userAssertion IS NULL OR pa.userAssertion NOT IN ('ACCEPTED', 'REJECTED')) "
        "AND paa.`rank` IS NOT NULL AND paa.`rank` >= 1")
    keys = ("cwid", "pmid", "score", "orcid", "rank", "target", "au_first", "au_last", "n_authors",
            "affiliation", "entrez", "title", "journal", "doi", "first", "last", "dept")
    pairs = []
    for r in cur.fetchall():
        p = dict(zip(keys, r))
        p.update(pmid=int(p["pmid"]), score=float(p["score"] or 0), rank=int(p["rank"]), target=bool(p["target"]))
        pairs.append(p)
    return pairs, excluded, rolled


def run(a):
    threshold = oaa.min_score(os.getenv("ORCID_AUTO_ACCEPT_MIN_SCORE"))
    cur = oaa.db().cursor()
    pairs, excluded, rolled = load(cur)
    chosen = choose(pairs, threshold, excluded, rolled)
    today = datetime.datetime.utcnow().date().isoformat()
    rows = [build_row(p, today) for p in chosen]
    keep = {(p["cwid"].lower(), p["pmid"]) for p in chosen}

    have = set()
    ks = [r["author_key"] for r in rows]
    for i in range(0, len(ks), 1000):
        chunk = ks[i:i + 1000]
        cur.execute("SELECT author_key FROM authorship_review WHERE author_key IN (" +
                    ",".join(["%s"] * len(chunk)) + ")", chunk)
        have |= {r[0] for r in cur.fetchall()}
    new = [r for r in rows if r["author_key"] not in have]

    cur.execute("SELECT id, top_cwid, pmid FROM authorship_review WHERE status = 'open' AND source = 'pubmed' "
                "AND classification = 'suggested' AND top_orcid_match = 1 AND pmid IS NOT NULL")
    open_rows = cur.fetchall()
    gone = stale(open_rows, keep)
    held = too_many(len(gone), len(open_rows)) and not a.force
    log(f"mode={'apply' if a.apply else 'dry-run'} threshold={threshold:g} pending confirmed-iD pairs="
        f"{len({(p['cwid'], p['pmid']) for p in pairs})} for the lane={len(rows)} "
        f"people={len({r['top_cwid'] for r in rows})} new={len(new)} already in the table={len(rows) - len(new)} "
        f"open now={len(open_rows)} stale={len(gone)}" + (" (NOT dismissed: over half; use --force)" if held else ""))
    if not a.apply:
        return 0
    if new:
        cur.executemany(f"INSERT IGNORE INTO authorship_review ({', '.join(COLS)}) "
                        f"VALUES ({', '.join(['%s'] * len(COLS))})", [[r[c] for c in COLS] for r in new])
    if gone and not held:
        for i in range(0, len(gone), 1000):
            chunk = gone[i:i + 1000]
            cur.execute("UPDATE authorship_review SET status = 'dismissed', resolved_at = NOW(), "
                        "note = CONCAT_WS(' | ', NULLIF(note, ''), %s) WHERE status = 'open' AND id IN (" +
                        ",".join(["%s"] * len(chunk)) + ")", [NOTE] + chunk)
    log(f"inserted={len(new)} dismissed={0 if held else len(gone)}")
    return 0


# ---- selftest (no DB) -----------------------------------------------------------------------
def selftest():
    def pair(**kw):
        return dict({"cwid": "abc1", "pmid": 1, "score": 95.0, "orcid": "0000-0000-0000-0001", "rank": 2,
                     "target": True, "au_first": "Ann", "au_last": "Bee", "n_authors": 3, "affiliation": "Aff",
                     "entrez": "2026-01-02", "title": "T", "journal": "J", "doi": "10.1/x",
                     "first": "Ann", "last": "Bee", "dept": "Medicine"}, **kw)

    assert choose([pair()], 90, set(), set()) == []                              # auto-accept takes it
    assert len(choose([pair(score=89.9)], 90, set(), set())) == 1                # under the threshold
    assert len(choose([pair(target=False)], 90, set(), set())) == 1              # iD not on the target author
    assert len(choose([pair(cwid="Abc1")], 90, {"abc1"}, set())) == 1            # excluded person
    assert len(choose([pair()], 90, set(), {("abc1", 1)})) == 1                  # rolled back
    two = choose([pair(score=50.0, rank=3), pair(score=50.0, rank=2)], 90, set(), set())
    assert len(two) == 1 and two[0]["rank"] == 2                                 # one row per pair
    assert choose([pair(target=False, rank=1), pair(rank=2)], 90, set(), set()) == []   # taken on any position

    r = build_row(pair(score=55.0), "2026-12-01")
    assert r["author_key"] == "1:1" and r["author_position"] == 2 and r["author_position_label"] == "middle"
    assert r["classification"] == "suggested" and r["top_orcid_match"] == 1 and r["status"] == "open"
    c = json.loads(r["candidate_cwids_json"])
    assert len(c) == 1 and c[0]["cwid"] == "abc1" and c[0]["orcid_match"] is True and c[0]["orcid_source"] == "scholars"
    assert build_row(pair(rank=1), "d")["author_position_label"] == "first"
    assert build_row(pair(rank=3), "d")["author_position_label"] == "last"
    assert build_row(pair(rank=5, n_authors=None), "d")["author_position_label"] == "last"
    assert build_row(pair(target=False), "d")["author_affiliation"] is None      # that label is the target's
    assert build_row(pair(entrez="bad"), "d")["entrez_date"] is None
    assert set(COLS) == set(r)

    assert stale([(1, "abc1", 1), (2, "ABC1", 2), (3, "x", 9)], {("abc1", 1), ("abc1", 2)}) == [3]
    assert not too_many(20, 21) and too_many(21, 40) and not too_many(21, 42)
    print("aar_emit_confirmed_orcid selftest: PASS")
    return 0


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dry-run", action="store_true", help="default: report only")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--force", action="store_true", help="dismiss stale rows even when over half would go")
    ap.add_argument("--selftest", action="store_true")
    a = ap.parse_args()
    if a.selftest:
        return selftest()
    if a.apply and a.dry_run:
        ap.error("--apply and --dry-run are mutually exclusive")
    return run(a)


if __name__ == "__main__":
    sys.exit(main())
