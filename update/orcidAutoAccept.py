"""Auto-accept a pending PubMed suggestion when the byline carries the person's
Scholars-confirmed ORCID iD AND ReCiter already scores it 90 or above. Neither alone is enough.

A (person, pmid) pair qualifies when ALL hold:
  1. person_article.userAssertion is not ACCEPTED or REJECTED;
  2. person_article.authorshipLikelihoodScore >= the threshold (never below 90);
  3. scholar_active has the person with has_confirmed_orcid = 1 and an orcid, and the table
     was refreshed inside the last 48 hours. A stale table stops the WHOLE run (exit 3): the
     Scholars confirmation may have been withdrawn since;
  4. person_article_author has that pmid with targetAuthor = 1 and the same orcid;
  5. the person has NO rejected paper carrying their confirmed iD (any byline position).
     Such a person is skipped entirely (skipped_prior_rejection) and left for a curator;
  6. right before the write, the live GoldStandard (GET /reciter/goldstandard/{uid}) does not
     already list the pmid as known or rejected. person_article is a nightly copy.

Write (--apply only), one call per person:
  POST /reciter/goldstandard?goldStandardUpdateFlag=UPDATE&source=orcid-auto-accept&curatedBy=<id>
  with knownPmids. ReCiter records the source as the audit entry's userVerbose. Then one
  admin_feedback_log row per paper under the system admin_users row (personIdentifier
  'orcid-auto-accept'; setup/table_orcid_auto_accept_v3.21.sql), and person.countPendingArticles
  is lowered so the badge is right before the next rebuild.

Ledger: orcid_auto_accept, one row per pair the run reached (a run stopped early leaves the
  rest without a row). Status is would_accept (dry run), accepted, failed, rolled_back, or
  skipped_prior_rejection / skipped_already_known / skipped_already_rejected / skipped_cap /
  skipped_rolled_back. The cap counts pairs before the live read. WCM campus only.

Rollback: --rollback-run <run_id> removes each `accepted` paper of that run from knownPmids
  (goldStandardUpdateFlag=DELETE), unless a curator rejected it or a later audit entry for it
  has a different source. Dry run unless --apply is also given. A rolled-back pair is never
  auto-accepted again (skipped_rolled_back), so the nightly can stay on. Not undone: an open
  authorship_review row that the acceptance closed (trigger afl_close_open_authorship) stays
  closed; the paper is back in the person's pending queue.

Known limit: a curator who rejects a paper in the seconds between this job's live read and
  its write loses that rejection (ReCiter's UPDATE moves the paper to accepted).

  python3 orcidAutoAccept.py [--dry-run]              (default; reads live GoldStandard, writes the ledger)
  python3 orcidAutoAccept.py --apply [--uids a,b] [--limit N] [--max-per-run N]
  python3 orcidAutoAccept.py --rollback-run <run_id> [--uids a,b] [--apply]
  python3 orcidAutoAccept.py --selftest               (no network, no DB)
Env: ORCID_AUTO_ACCEPT_MIN_SCORE (90; lower values are raised to 90),
  ORCID_AUTO_ACCEPT_MAX_PER_RUN (500; a runaway guard, not a throttle),
  URL (the Feature Generator URL; the goldstandard URL is derived from it) or
  RECITER_GOLDSTANDARD_URL, API_KEY, DB_* (never printed).
"""
import argparse, datetime, json, os, sys, time
from collections import defaultdict

SOURCE = "orcid-auto-accept"
SYSTEM_USER = "orcid-auto-accept"      # admin_users.personIdentifier of the system row
SCORE_FLOOR = 90
MAX_AGE_HOURS = 48                     # the same rule Publication Manager uses for scholar_active
MAX_CONSECUTIVE_FAILURES = 5


def log(msg):
    print(f"[orcidAutoAccept] {msg}", flush=True)


# ---- pure logic (covered by --selftest) -----------------------------------------------------
def min_score(raw):
    try:
        return max(SCORE_FLOOR, float(raw))
    except (TypeError, ValueError):
        return float(SCORE_FLOOR)


def goldstandard_url(env):
    """https://host/reciter/goldstandard, from RECITER_GOLDSTANDARD_URL or the Feature
    Generator URL (https://host/reciter/feature-generator/by/uid?uid)."""
    explicit = (env.get("RECITER_GOLDSTANDARD_URL") or "").strip()
    if explicit:
        return explicit.rstrip("/")
    url = (env.get("URL") or "").strip()
    i = url.find("/reciter/")
    if i < 0:
        raise SystemExit("URL has no /reciter/ segment and RECITER_GOLDSTANDARD_URL is unset")
    return url[:i] + "/reciter/goldstandard"


def _field(obj, name):
    """Case-insensitive key lookup: the API serialises knownPmids, DynamoDB stores knownpmids."""
    if not isinstance(obj, dict):
        return None
    for k, v in obj.items():
        if k.lower() == name.lower():
            return v
    return None


def _pmids(obj, name):
    out = set()
    for p in _field(obj, name) or []:
        try:
            out.add(int(p))
        except (TypeError, ValueError):
            pass
    return out


def plan(candidates, excluded, cap, rolled_back=frozenset()):
    """candidates: [(cwid, pmid, score, orcid)]; excluded: lower-cased cwids; rolled_back:
    {(lower-cased cwid, pmid)}. Returns {cwid: [(pmid, score, orcid)]} to attempt, and
    [(cwid, pmid, score, orcid, status)] decided without a live read."""
    todo, decided, n = defaultdict(list), [], 0
    for cwid, pmid, score, orcid in sorted(candidates):
        if cwid.lower() in excluded:
            decided.append((cwid, pmid, score, orcid, "skipped_prior_rejection"))
        elif (cwid.lower(), pmid) in rolled_back:
            decided.append((cwid, pmid, score, orcid, "skipped_rolled_back"))
        elif n >= cap:
            decided.append((cwid, pmid, score, orcid, "skipped_cap"))
        else:
            todo[cwid].append((pmid, score, orcid))
            n += 1
    return dict(todo), decided


def live_status(gs, pmid):
    """None when the pair is still undecided in the live GoldStandard."""
    if pmid in _pmids(gs, "rejectedPmids"):
        return "skipped_already_rejected"
    if pmid in _pmids(gs, "knownPmids"):
        return "skipped_already_known"
    return None


def rollback_state(gs, pmid):
    """'undo' = still accepted and nothing after our entry touched it; 'gone' = already in
    neither list (an earlier rollback whose reply was lost, or a curator un-accepted it), so
    only our own records need tidying; 'keep' = a curator has ruled since."""
    if pmid in _pmids(gs, "rejectedPmids"):
        return "keep"
    if pmid not in _pmids(gs, "knownPmids"):
        return "gone"
    return "undo" if can_roll_back(gs, pmid) else "keep"


def can_roll_back(gs, pmid):
    """True when the paper is still accepted and nothing after our entry touched it. A human
    re-accepting an accepted paper writes no audit entry, so it cannot be told apart and the
    paper is rolled back; a reject or a reject-then-accept is seen and blocks."""
    if pmid not in _pmids(gs, "knownPmids") or pmid in _pmids(gs, "rejectedPmids"):
        return False
    last = None
    for e in _field(gs, "auditLog") or []:
        if pmid in _pmids(e, "pmids"):
            when = str(_field(e, "dateTime") or "")
            if last is None or when >= last[0]:
                last = (when, _field(e, "userVerbose"))
    return last is None or last[1] == SOURCE


# ---- I/O ------------------------------------------------------------------------------------
def db():
    import pymysql
    return pymysql.connect(host=os.environ["DB_HOST"], user=os.environ["DB_USERNAME"],
                           password=os.environ["DB_PASSWORD"], database=os.environ["DB_NAME"],
                           autocommit=True, charset="utf8mb4", connect_timeout=15,
                           read_timeout=600, write_timeout=600)


def api_session():
    import requests
    s = requests.Session()
    s.headers.update({"api-key": os.environ["API_KEY"], "Content-Type": "application/json",
                      "User-Agent": "reciterdb-orcid-auto-accept"})
    return s


def get_gs(s, base, uid):
    r = s.get(f"{base}/{uid}", timeout=(10, 60))
    r.raise_for_status()
    if not r.text.strip():
        return {}                      # no GoldStandard yet
    gs = r.json()
    # Anything but this person's GoldStandard must not read as "nothing decided yet".
    if not isinstance(gs, dict) or str(_field(gs, "uid") or "").lower() != uid.lower():
        raise ValueError("unexpected GoldStandard body")
    return gs


def post_gs(s, base, uid, pmids, flag, curated_by):
    r = s.post(base, params={"goldStandardUpdateFlag": flag, "source": SOURCE, "curatedBy": curated_by},
               data=json.dumps({"uid": uid, "knownPmids": pmids}), timeout=(10, 180))
    return r.status_code


def system_user_id(cur):
    cur.execute("SELECT userID FROM admin_users WHERE personIdentifier = %s", (SYSTEM_USER,))
    row = cur.fetchone()
    return row[0] if row else None


def has_table(cur, name):
    cur.execute("SELECT 1 FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = %s", (name,))
    return cur.fetchone() is not None


def ledger(cur, run_id, rows):
    """rows: [(cwid, pmid, orcid, score, status, note)]"""
    if rows:
        cur.executemany(
            "INSERT INTO orcid_auto_accept (run_id, cwid, pmid, orcid, score, status, note, created_at) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, UTC_TIMESTAMP()) "
            "ON DUPLICATE KEY UPDATE status = VALUES(status), note = VALUES(note)",
            [(run_id,) + r for r in rows])


def load_candidates(cur, threshold, uids):
    age_sql = "SELECT TIMESTAMPDIFF(HOUR, MAX(refreshed_at), UTC_TIMESTAMP()) FROM scholar_active"
    cur.execute(age_sql)
    age = cur.fetchone()[0]
    if age is None or age < 0 or age >= MAX_AGE_HOURS:
        log(f"STOP: scholar_active is {age} hours old (limit {MAX_AGE_HOURS}); nothing accepted")
        sys.exit(3)
    confirmed = ("JOIN scholar_active sa ON sa.cwid = pa.personIdentifier "
                 "AND sa.has_confirmed_orcid = 1 AND sa.orcid IS NOT NULL AND sa.orcid <> '' "
                 "AND sa.campus = 'wcm' "
                 "JOIN person_article_author paa ON paa.personIdentifier = pa.personIdentifier "
                 "AND paa.pmid = pa.pmid AND paa.orcid = sa.orcid ")
    cur.execute("SELECT DISTINCT pa.personIdentifier FROM person_article pa " + confirmed +
                "WHERE pa.userAssertion = 'REJECTED'")
    excluded = {r[0].lower() for r in cur.fetchall()}
    # MIN(score): one row per pair even if person_article holds the pair twice
    sql = ("SELECT pa.personIdentifier, pa.pmid, MIN(pa.authorshipLikelihoodScore), sa.orcid "
           "FROM person_article pa " + confirmed +
           # targetAuthor is stored with a trailing carriage return ('1\r'), so = '1' matches nothing
           "WHERE REPLACE(paa.targetAuthor, CHAR(13), '') = '1' AND pa.authorshipLikelihoodScore >= %s "
           "AND (pa.userAssertion IS NULL OR pa.userAssertion NOT IN ('ACCEPTED', 'REJECTED'))")
    args = [threshold]
    if uids:
        sql += " AND pa.personIdentifier IN (" + ",".join(["%s"] * len(uids)) + ")"
        args += uids
    sql += " GROUP BY pa.personIdentifier, pa.pmid, sa.orcid HAVING MIN(pa.authorshipLikelihoodScore) >= %s"
    cur.execute(sql, args + [threshold])
    cands = [(r[0], int(r[1]), float(r[2]), r[3]) for r in cur.fetchall()]
    cur.execute("SELECT DISTINCT cwid, pmid FROM orcid_auto_accept WHERE status = 'rolled_back'")
    return cands, excluded, {(r[0].lower(), int(r[1])) for r in cur.fetchall()}


def run(a):
    apply = a.apply
    threshold = min_score(os.getenv("ORCID_AUTO_ACCEPT_MIN_SCORE"))
    cap = a.max_per_run if a.max_per_run is not None else int(os.getenv("ORCID_AUTO_ACCEPT_MAX_PER_RUN", "500"))
    uids = [u.strip().lower() for u in (a.uids or "").split(",") if u.strip()]
    run_id = datetime.datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
    base = goldstandard_url(os.environ)
    cx = db()
    cur = cx.cursor()
    if not has_table(cur, "orcid_auto_accept"):
        log("STOP: no orcid_auto_accept table (apply setup/table_orcid_auto_accept_v3.21.sql)")
        return 2
    user_id = system_user_id(cur)
    if apply and user_id is None:
        log(f"STOP: no admin_users row with personIdentifier '{SYSTEM_USER}' "
            "(apply setup/table_orcid_auto_accept_v3.21.sql)")
        return 2
    cands, excluded, rolled = load_candidates(cur, threshold, uids)
    if a.limit:
        cands = sorted(cands)[:a.limit]
    todo, decided = plan(cands, excluded, cap, rolled)
    log(f"run {run_id} mode={'apply' if apply else 'dry-run'} threshold={threshold:g} cap={cap} "
        f"candidates={len(cands)} people={len({c[0] for c in cands})} excluded_people={len(excluded)}")
    ledger(cur, run_id, [(c, p, o, s, st, None) for c, p, s, o, st in decided])
    counts = defaultdict(int)
    for d in decided:
        counts[d[4]] += 1

    s, streak, started = api_session(), 0, time.time()
    for cwid, items in todo.items():
        if a.max_seconds and time.time() - started > a.max_seconds:
            log("STOP: --max-seconds reached; the rest is left for the next run")
            break
        if streak >= MAX_CONSECUTIVE_FAILURES:
            log(f"STOP: {streak} people failed in a row")
            break
        try:
            gs = get_gs(s, base, cwid)
            streak = 0
        except Exception as e:
            streak += 1
            counts["failed"] += len(items)
            ledger(cur, run_id, [(cwid, p, o, sc, "failed", f"read: {type(e).__name__}") for p, sc, o in items])
            continue
        rows, go = [], []
        for pmid, score, orcid in items:
            st = live_status(gs, pmid)
            if st:
                rows.append((cwid, pmid, orcid, score, st, None))
            else:
                go.append((pmid, score, orcid))
        if go and not apply:
            rows += [(cwid, p, o, sc, "would_accept", None) for p, sc, o in go]
        elif go:
            try:
                code = post_gs(s, base, cwid, [p for p, _, _ in go], "UPDATE", user_id)
            except Exception as e:
                code = type(e).__name__
            landed = go
            if code != 200:
                # ReCiter saves before its follow-up steps, so an error or a timeout can still
                # mean "accepted". Ask, rather than record a failure that is really a write.
                streak += 1
                try:
                    known = _pmids(get_gs(s, base, cwid), "knownPmids")
                except Exception:
                    known = set()
                landed = [g for g in go if g[0] in known]
                rows += [(cwid, p, o, sc, "failed", f"write: {code}") for p, sc, o in go if p not in known]
            if landed:
                # The ledger is what rollback reads: if it cannot be written, stop the run.
                ledger(cur, run_id, [(cwid, p, o, sc, "accepted", None if code == 200 else f"write: {code}, found accepted")
                                     for p, sc, o in landed])
                counts["accepted"] += len(landed)
                try:
                    cur.executemany(
                        "INSERT INTO admin_feedback_log (userID, personIdentifier, articleIdentifier, feedback, "
                        "createTimestamp) VALUES (%s, %s, %s, 'ACCEPTED', NOW())",
                        [(user_id, cwid, p) for p, _, _ in landed])
                    cur.execute("UPDATE person SET countPendingArticles = GREATEST(countPendingArticles - %s, 0) "
                                "WHERE personIdentifier = %s", (len(landed), cwid))
                except Exception as e:
                    log(f"{cwid}: accepted, but the feedback log or pending count was not written ({type(e).__name__})")
            time.sleep(0.3)
        ledger(cur, run_id, rows)
        for r in rows:
            counts[r[4]] += 1
    log(f"run {run_id} done: " + ", ".join(f"{k}={v}" for k, v in sorted(counts.items())))
    return 1 if counts["failed"] else 0


def rollback(a):
    base, cx = goldstandard_url(os.environ), db()
    cur = cx.cursor()
    user_id = system_user_id(cur)
    cur.execute("SELECT cwid, pmid FROM orcid_auto_accept WHERE run_id = %s AND status = 'accepted' "
                "ORDER BY cwid, pmid", (a.rollback_run,))
    by_person = defaultdict(list)
    only = {u.strip().lower() for u in (a.uids or "").split(",") if u.strip()}
    for cwid, pmid in cur.fetchall():
        if not only or cwid.lower() in only:
            by_person[cwid].append(int(pmid))
    if not by_person:
        log(f"STOP: run {a.rollback_run} has no accepted rows" + (" for those uids" if only else ""))
        return 2
    s, done, kept, failed = api_session(), 0, 0, 0
    for cwid, pmids in by_person.items():
        try:
            gs = get_gs(s, base, cwid)
        except Exception as e:
            log(f"{cwid}: read failed ({type(e).__name__}); left as is")
            failed += len(pmids)
            continue
        state = {p: rollback_state(gs, p) for p in pmids}
        undo = [p for p in pmids if state[p] == "undo"]
        gone = [p for p in pmids if state[p] == "gone"]
        kept += len(pmids) - len(undo) - len(gone)
        if not a.apply:
            done += len(undo) + len(gone)
            continue
        if undo:
            try:
                code = post_gs(s, base, cwid, undo, "DELETE", user_id or 0)
            except Exception as e:
                code = type(e).__name__
            if code != 200:
                log(f"{cwid}: rollback write failed ({code}); run it again")
                failed += len(undo)
                undo = []
            time.sleep(0.3)
        tidy = undo + gone
        if not tidy:
            continue
        marks = ",".join(["%s"] * len(tidy))
        cur.execute(f"UPDATE orcid_auto_accept SET status = 'rolled_back' WHERE cwid = %s AND status = 'accepted' "
                    f"AND pmid IN ({marks})", [cwid] + tidy)
        if user_id is not None:
            cur.execute(f"DELETE FROM admin_feedback_log WHERE userID = %s AND personIdentifier = %s "
                        f"AND feedback = 'ACCEPTED' AND articleIdentifier IN ({marks})", [user_id, cwid] + tidy)
        if undo:
            cur.execute("UPDATE person SET countPendingArticles = countPendingArticles + %s "
                        "WHERE personIdentifier = %s", (len(undo), cwid))
        done += len(tidy)
    log(f"rollback of run {a.rollback_run} ({'apply' if a.apply else 'dry-run'}): "
        f"{'rolled back' if a.apply else 'would roll back'}={done}, kept (changed since)={kept}, failed={failed}")
    return 1 if failed else 0


# ---- selftest (no network, no DB) -----------------------------------------------------------
def selftest():
    assert min_score(None) == 90 and min_score("95") == 95 and min_score("50") == 90 and min_score("x") == 90
    assert goldstandard_url({"URL": "https://h/reciter/feature-generator/by/uid?uid"}) == "https://h/reciter/goldstandard"
    assert goldstandard_url({"URL": "x", "RECITER_GOLDSTANDARD_URL": "https://g/reciter/goldstandard/"}) == "https://g/reciter/goldstandard"
    try:
        goldstandard_url({"URL": "https://h/other"})
        raise AssertionError("a URL without /reciter/ must refuse")
    except SystemExit:
        pass

    cands = [("b", 2, 95.0, "o-b"), ("a", 1, 99.0, "o-a"), ("a", 3, 91.0, "o-a"), ("x", 9, 99.0, "o-x")]
    todo, decided = plan(cands, {"x"}, cap=2)
    assert todo == {"a": [(1, 99.0, "o-a"), (3, 91.0, "o-a")]}, todo
    assert sorted(d[4] for d in decided) == ["skipped_cap", "skipped_prior_rejection"], decided
    assert ("x", 9, 99.0, "o-x", "skipped_prior_rejection") in decided   # excluded even under the cap
    assert plan(cands, set(), cap=0)[0] == {}
    todo, decided = plan([("Abc1", 5, 95.0, "o")], {"abc1"}, cap=9)      # exclusion ignores case
    assert not todo and decided[0][4] == "skipped_prior_rejection"
    todo, decided = plan([("a", 1, 99.0, "o"), ("a", 2, 99.0, "o")], set(), 9, {("a", 1)})
    assert todo == {"a": [(2, 99.0, "o")]} and decided[0][4] == "skipped_rolled_back"   # never re-accepted

    gs = {"knownPmids": [1, "2"], "rejectedpmids": [3]}                  # either key casing
    assert live_status(gs, 1) == "skipped_already_known" and live_status(gs, 2) == "skipped_already_known"
    assert live_status(gs, 3) == "skipped_already_rejected"
    assert live_status(gs, 4) is None and live_status({}, 4) is None and live_status(None, 4) is None

    ours = {"userVerbose": SOURCE, "pmids": [7], "dateTime": "2026-12-01T00:00:00Z", "action": "ACCEPTED"}
    human = {"userVerbose": "PublicationManagerManual", "pmids": [7], "dateTime": "2026-12-02T00:00:00Z"}
    assert can_roll_back({"knownPmids": [7], "auditLog": [ours]}, 7)
    assert can_roll_back({"knownPmids": [7]}, 7)                         # first GoldStandard write has no audit
    assert not can_roll_back({"knownPmids": [7], "auditLog": [ours, human]}, 7)   # touched after us
    assert not can_roll_back({"knownPmids": [7], "auditLog": [human, ours]}, 7)   # order in the list is not trusted
    assert not can_roll_back({"knownPmids": [], "rejectedPmids": [7], "auditLog": [ours]}, 7)
    assert not can_roll_back({"knownPmids": [8], "auditLog": [ours]}, 7)
    assert rollback_state({"knownPmids": [7], "auditLog": [ours]}, 7) == "undo"
    assert rollback_state({"knownPmids": [7], "auditLog": [ours, human]}, 7) == "keep"
    assert rollback_state({"rejectedPmids": [7]}, 7) == "keep"
    assert rollback_state({"knownPmids": [8]}, 7) == "gone" and rollback_state({}, 7) == "gone"
    print("orcidAutoAccept selftest: PASS")
    return 0


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dry-run", action="store_true", help="default: decide and write the ledger only")
    ap.add_argument("--apply", action="store_true", help="write to GoldStandard (or really roll back)")
    ap.add_argument("--selftest", action="store_true")
    ap.add_argument("--rollback-run", metavar="RUN_ID")
    ap.add_argument("--uids", help="comma-separated cwids (with --rollback-run: only these people)")
    ap.add_argument("--limit", type=int, help="consider only the first N pairs")
    ap.add_argument("--max-per-run", type=int, help="overrides ORCID_AUTO_ACCEPT_MAX_PER_RUN")
    ap.add_argument("--max-seconds", type=int, default=0, help="stop starting people after this many seconds")
    a = ap.parse_args()
    if a.selftest:
        return selftest()
    if a.apply and a.dry_run:
        ap.error("--apply and --dry-run are mutually exclusive")
    return rollback(a) if a.rollback_run else run(a)


if __name__ == "__main__":
    sys.exit(main())
