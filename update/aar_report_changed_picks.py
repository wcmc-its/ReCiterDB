#!/usr/bin/env python3
"""
Read-only measurement: open authorship_review rows whose stored top_cwid the CURRENT
matcher (identity_index.py as of ReCiterDB master 3712b35 -- PRs #172/#175/#176) would
now name a DIFFERENT person for. This is the third staleness class described in the
2026-08-30 measurement task, distinct from:

  #177 / PR #180 (aar_sweep_stale.py) -- the row now matches NOBODY  -> candidate columns
      nulled. That tool already measures/fixes this population; this script reports it
      again only as the NO_MATCH bucket, for the same run, so the three buckets partition
      every open row exactly once and nothing is double-counted.
  #181 -- the row proposes someone who ALREADY HOLDS the pmid -- filed, no tool, not this.
  THIS SCRIPT -- the row now matches SOMEONE BETTER (a different top_cwid, still a real
      candidate) -- nothing upstream refreshes this. See the finding on why
      aar_orchestrator._recheck does NOT already do this: it never rewrites top_cwid/
      top_name/top_given_match/top_confidence (only status/resolution_cwid/resolved_date/
      last_checked -- see _resolve()), and its own resolution path requires the pmid to
      already be attributed via reciterdb/GoldStandard, which is orthogonal to whether the
      identity matcher's ranking changed. It also runs on a separate CSV/S3 ledger, not
      this table -- and the scopus lane's own recheck (aar_universe_scopus.recheck_open_
      scopus) is unrelated (PubMed-reachability, not identity matching).

WHAT THIS DOES
  For every OPEN row (both lanes), replay the ORIGINAL authorship through the CURRENT
  IdentityIndex + (pubmed only) the identity-only rescore, exactly as each lane's own
  producer code would today, and classify:
    UNCHANGED  new top-1 cwid == stored top_cwid
    CHANGED    new top-1 cwid != stored top_cwid (a real candidate, just a different one)
    NO_MATCH   new candidate list is empty (already PR #180's territory -- reported here
               only so the three buckets add up to the open total; never double-counted
               against #177's own count, which came from a different run)

  Since #186 each record ALSO carries `drift`: the producer-owned columns the current
  matcher would write differently even when the top pick itself has not moved (an
  UNCHANGED row with a non-empty `drift` is aar_reconcile_open's DRIFT_ONLY class). The
  three classification values above are untouched -- they still partition every row
  exactly once, and this module's CSV and its >50%-UNCHANGED collation sanity check
  mean exactly what they meant before. See the block comment above `_drift_cols` for
  which columns are compared and, crucially, why io_score/final_score/io_source are not.
  One behavioural consequence on the scopus lane: a row the reconstruction pre-filter
  flags as drifted now gets the same live Scopus re-verify a CHANGED row gets, because
  a reconstruction is never a trustworthy basis for a write.

  PUBMED fidelity matches _classify_pubmed in aar_sweep_stale.py exactly: re-fetch the
  source article from PubMed by pmid (aar_universe.efetch_by_ids), index into the real
  AuthorList by the row's stored author_position. The new top-1 is computed with
  aar_matcher.match_authorship() -- the ACTUAL function aar_orchestrator._db_rows calls
  at row-creation time, io-rescore included -- not idx.candidates()[0], because the
  pubmed lane re-sorts idx.candidates() by identity-only score before taking top-1 and a
  replay that skipped that step could report a "change" the producer would never
  actually write, or miss one masked by score-based reordering.

  SCOPUS fidelity: aar_universe_scopus._build_row takes cands[0] directly off
  idx.candidates() with NO io-rescore (there is no per-pmid identity-only score on this
  lane at all), so that is what this script reuses -- literally idx.candidates()[0], no
  aar_matcher involved. A cheap reconstruction pre-filter (_split_byline, the same helper
  aar_sweep_stale.py uses) runs over every open scopus row first, matching exactly the
  bounded-cost two-pass shape that tool already established (dry run 2026-08-30 needed a
  live Scopus call for only the tiny fraction the pre-filter flagged, not all ~4,940).
  Only rows where the reconstruction disagrees with the stored top_cwid -- CHANGED or
  NO_MATCH by that first pass -- get a live Scopus re-fetch (real given-name/initials,
  not a byline split) to confirm before being counted; rows the reconstruction calls
  UNCHANGED are NOT live re-verified, exactly the same disclosed limitation
  aar_sweep_stale.py's own "matched" bucket carries (an undercount-only risk, never a
  false CHANGED/NO_MATCH -- see that module's FIDELITY section). A live re-fetch that
  fails to resolve (retraction, EID/author-list drift) is reported as unresolvable and
  left out of all three buckets, same convention as aar_sweep_stale.py.

VENUE TERM (v3.14): the scopus replay ranks as the producer ranks. It reads the same
  AAR_VENUE_FIT switch, resolves each row's venue from the issn/journal the row stores
  and passes the subfield to the matcher, so a row the producer scored with the venue
  term replays to itself. Run it with the CronJob's value of AAR_VENUE_FIT: with the
  switch off in this shell and on in the CronJob, every venue-scored row reads as drift
  and aar_reconcile_open would write the term back off it. `_replay_venue_lookup` warns
  about exactly that, and refuses outright when the switch is on but the lookup or the
  fit table could not be loaded.

BYLINE ORCID (v3.15): likewise. Each row is replayed with the byline_orcid IT STORES, the
  value the producer ranked it with, never a fresh lookup. PubMed rows too: the producer
  stores one with AAR_BYLINE_ORCID_PUBMED on, backfill_byline_orcid --pubmed fills older
  rows, and _replay_pubmed puts the stored value on the re-fetched author block (never the
  re-fetch's own PubMed ORCID). An ORCID-led pick change is CLASS B 'stronger'. A row whose pick came from the
  ORCID (some candidate carries `orcid_match`) only replays to itself on a roster that
  holds the ORCID map, so `_replay_orcid_guard` refuses to replay such rows without it:
  when the map did not load, and equally when AAR_BYLINE_ORCID is not on in this shell.
  Rows ranked with AAR_BYLINE_ORCID_WCM on (a candidate carries `orcid_source`: WCM and
  two-campus lists, Scholars-first maps) are refused the same way unless that switch is
  on here too. The guard cannot see the opposite mistake: with the switch on here and off
  in the CronJob, WCM rows with an ORCID read as drift. Run with the CronJob's values.

SYS.PATH FORK TRAP: same guard as aar_sweep_stale.py -- this file's own directory must
  win over the stale ~/Dropbox/Projects/ReCiter Research/scripts/ copy. Asserted below,
  resolved paths printed.

COLLATION TRAP: authorship_review is read alone, no SQL join against identity/person
  (both unicode_ci vs authorship_review's general_ci -- MySQL 1267, or a filtered
  variant that silently returns zero rows). All cwid comparisons happen in Python via
  `_cwid_eq`, which folds case (general_ci and unicode_ci both fold case; a naive `==`
  would not, and a silent all-mismatch from that bug looks exactly like "everything
  changed" -- see the loud sanity assertion in main() that refuses to report a suspicious
  zero-UNCHANGED result).

THIS SCRIPT NEVER WRITES. It issues SELECT and PubMed/Scopus GET requests only. There is
no --apply flag; that decision belongs to a human after reading this report, per the
task's own instruction.

Usage:
  python aar_report_changed_picks.py                    # full run, both lanes
  python aar_report_changed_picks.py --limit 50          # cap rows per lane (sanity)
  python aar_report_changed_picks.py --check 70797 74858 # named-row check only, no
                                                          # full sweep
  python aar_report_changed_picks.py --selftest          # offline checks, no DB/network
"""
import argparse, csv, json, os, sys, time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)  # must be the LAST insert(0, ...) before these imports.
import aar_db
import identity_index as idxmod
import aar_universe as uni
import aar_universe_scopus as scop
import aar_matcher as matcher

# Every module this script trusts for matching must resolve to THIS directory, not the
# stale ~/Dropbox/Projects/ReCiter Research/scripts/ copy (sys.path fork trap).
for _mod in (aar_db, idxmod, uni, scop, matcher):
    assert os.path.dirname(os.path.abspath(_mod.__file__)) == HERE, (
        f"{_mod.__name__} resolved to {_mod.__file__}, not {HERE} -- "
        "sys.path fork trap: a stale producer copy is winning. Refusing to trust any "
        "replay result computed against it.")

TIER_RANK = {"unknown": 0, "initial": 1, "full": 2}

# Carries all 9 producer-owned columns (aar_sweep_stale.NULL_COLUMNS) since #186, not
# just the 4 the CHANGED report prints: _drift_cols() below compares every one of them
# against what the current matcher would write. top_person_type/top_dept/
# top_affil_match/n_candidates/candidate_cwids_json ride along unused by this module's
# own CSV -- they exist so the drift check has something to compare.
_SELECT_COLS = ["id", "source", "pmid", "external_id", "doi", "author_key",
                "author_position", "wcm_author", "author_affiliation", "status",
                "first_seen", "top_cwid", "top_name", "top_given_match",
                "top_confidence", "classification", "entrez_date",
                "top_person_type", "top_dept", "top_affil_match",
                "n_candidates", "candidate_cwids_json",
                "issn", "journal",        # the venue, for the scopus replay's venue term
                "byline_orcid"]           # v3.15, optional: see aar_db.present_cols


def _cwid_eq(a, b):
    """Case-folded comparison -- both authorship_review's general_ci and identity's/
    person's unicode_ci collations are case-INsensitive, so a naive Python `==` on
    differently-cased-but-equal cwids would misreport a real UNCHANGED row as CHANGED.
    Never joined in SQL (that's the 1267 trap); this is the Python-side equivalent
    guard for the same underlying fact."""
    if a is None or b is None:
        return a is b
    return str(a).strip().lower() == str(b).strip().lower()


def _open_rows(engine, source):
    from sqlalchemy import text
    with engine.connect() as c:
        cols = ", ".join(aar_db.present_cols(c, _SELECT_COLS))
        rows = c.execute(text(
            f"SELECT {cols} FROM authorship_review "
            # 'suggested' open rows belong to aar_emit_confirmed_orcid.py (built from
            # person_article, not from a matcher replay): re-ranking or reclassifying them
            # here would move them out of the Confirmed iD lane.
            "WHERE source=:s AND status='open' "
            "AND (classification IS NULL OR classification <> 'suggested')"), {"s": source}).mappings().all()
    return [dict(r) for r in rows]


def _tier_move(old_tier, new_tier):
    if old_tier not in TIER_RANK or new_tier not in TIER_RANK:
        return "unknown"
    o, n = TIER_RANK[old_tier], TIER_RANK[new_tier]
    return "stronger" if n > o else "weaker" if n < o else "sideways"


# ---- producer-column drift (ReCiterDB #186) ----------------------------------
# WHY THIS EXISTS, and why `top_cwid != top_cwid` was never enough.
#
# The producer writes a row's proposal once and never revises it, so every matcher
# tightening strands its predecessors' suggestions. #177/#181/#182 each moved the top
# PICK, so keying staleness on top_cwid inequality caught them. #203 (affiliation
# matches must name a department, not the institution) does not: its own replay over
# all 30,711 authorship_review rows measured 3,970 rows seeing a candidate change but
# only 203 top picks moving. The other ~3,767 keep an inflated `top_confidence` (a
# phantom affil match is worth +0.25, the whole gap between a `full` and an `initial`
# given-name match) and render a "Dept match" chip in the curator UI that the current
# matcher knows is wrong -- classified UNCHANGED, never rewritten, wrong forever.
# `tier_move` cannot see it either: #203 never touches `given_match`, so all 203 of the
# picks that DO move are `sideways`, reachable only by --include-sideways, which drags
# in ~1,584 unrelated homonym reshuffles to get at them.
#
# So: drift is "any producer-owned column the current matcher would write differently",
# not "the top pick moved".
#
# THE IO TRAP -- the single thing that makes this comparison hard.
# `io_score`/`final_score`/`io_source` are re-read from live S3 scoring inputs the
# nightly inst-client keeps refreshing. Issue #182 measured the resulting run-to-run
# wobble directly: CHANGED = 2,394 vs 2,398 on two runs 50 minutes apart, same code,
# same queue. Those three fields are stored inside candidate_cwids_json (pubmed lane
# only -- aar_orchestrator._compact keeps them, aar_universe_scopus._compact has no io
# layer at all). If they were part of the drift TRIGGER, nearly every pubmed row would
# drift on every run and the pass would degenerate into rewriting the whole open queue
# nightly. They are therefore excluded from the comparison below -- but they are still
# WRITTEN, by aar_reconcile_open._write_payload, whenever a refresh fires for some
# other reason. Trigger and payload are deliberately different sets.
#
# The exclusion is safe because the candidate SET is io-independent by construction:
# `identity_index.candidates()` sorts by (full, affil_dept_match, confidence) -- all
# identity-derived -- and applies the top_k cut BEFORE `aar_matcher.match_authorship`
# re-sorts the survivors by io score. io can therefore reorder the stored candidate
# list but can never change which 5 people are in it. Two consequences the comparison
# relies on: candidate_cwids_json is compared as an unordered map keyed by cwid (never
# positionally -- position IS io-dependent), and the top_* columns are safe to compare
# field-by-field only because the caller has already established that top_cwid did not
# move, so they all describe the same person.
#
# `years_after_wcm` is identity-derived and deterministic, but is deliberately not a
# trigger either: it reaches the curator only through `confidence` (identity_index's
# TEMPORAL_PENALTY block: "the single route by which staleness reaches either sort
# key"), which IS compared, and through the separate top_years_after_wcm column, which
# is not one of the 9 columns this reconciliation owns.
#
# `orcid_match` / `orcid_source` ARE triggers: identity-derived (the stored byline_orcid
# against the roster's ORCID lists), and the only way a row whose ORCID confirms the pick
# it already had, a PubMed row once backfill_byline_orcid --pubmed fills its ORCID, gets
# the keys and top_orcid_match written. A row without an ORCID carries neither key on
# either side and never drifts on them.
_DRIFT_CAND_FIELDS = ("name", "person_type", "dept", "given_match",
                      "affil_dept_match", "cohort_size", "confidence",
                      "orcid_match", "orcid_source")

# The producer-owned COLUMNS _drift_cols can name. top_cwid is deliberately absent: its
# comparison IS the CHANGED/UNCHANGED split in _row_result, so it is never re-tested as
# drift. aar_reconcile_open asserts this tuple + top_cwid == aar_sweep_stale.NULL_COLUMNS
# when it loads CLASS B (lazily, in _load_class_b_modules), so a column added to the
# refresh set cannot silently stay outside the drift trigger (#205). It is a TRIPWIRE,
# not the source: _drift_cols still names each comparison by hand, and the selftest
# checks that the two agree -- a column added here alone is asserted, not compared.
_DRIFT_COLS = ("top_name", "top_person_type", "top_dept", "top_given_match",
               "top_affil_match", "top_confidence", "n_candidates",
               "candidate_cwids_json")

# VARCHAR widths aar_reconcile_open._write_payload truncates to, so a stored value that
# was cut to fit is not mistaken for drift. (Asserted equal to _write_payload's own
# widths by aar_reconcile_open._selftest -- #205: they used to be hand-synced, with
# nothing failing if one moved.)
_DRIFT_TRUNC = {"top_name": 255, "top_person_type": 64, "top_dept": 255}
assert set(_DRIFT_TRUNC) <= set(_DRIFT_COLS), (
    "_DRIFT_TRUNC names a column _drift_cols never emits")

# `confidence` is round(..., 3) at the source (identity_index._confidence), and
# `top_confidence` is a 4-byte FLOAT column, so a stored 0.775 reads back as
# 0.774999976... Half the 0.001 quantum is therefore both far above float32's ~6e-8
# error on [0,1] and far below the smallest real change -- it cannot manufacture drift,
# and cannot hide one.
_CONF_TOL = 5e-4


def _norm_txt(v, n=None):
    """None and '' are the same absence for drift purposes: refreshing a NULL dept to
    '' would rewrite a row to no visible effect. Truncated to the column width when one
    is given, so `_trunc`'s own cut never reads as a difference."""
    if v is None:
        return None
    s = str(v)
    if n is not None:
        s = s[:n]
    return s or None


def _norm_flag(v):
    return None if v is None else int(bool(v))


def _conf_ne(a, b):
    if a is None or b is None:
        return (a is None) != (b is None)
    return abs(float(a) - float(b)) > _CONF_TOL


def _int_ne(a, b):
    if a is None or b is None:
        return (a is None) != (b is None)
    return int(a) != int(b)


def _txt_ne(a, b):
    return _norm_txt(a) != _norm_txt(b)


def _flag_ne(a, b):
    return _norm_flag(a) != _norm_flag(b)


# One comparator per candidate field, looked up BY the field name so `_cands_drifted`
# iterates `_DRIFT_CAND_FIELDS` itself (#205). Before this, that list drove only
# `_cand_map`'s projection while `_cands_drifted` compared a second, hand-maintained
# copy: a field added to the list alone was projected, never compared, and the addition
# silently no-op'd. Fields not named here compare as text, which is right for the four
# string-valued ones; the assert below is the tripwire for a comparator left behind by a
# field that has since been removed.
_DRIFT_CAND_CMP = {
    "confidence": _conf_ne,
    "affil_dept_match": _flag_ne,
    "cohort_size": _int_ne,
    "orcid_match": _flag_ne,
}
assert set(_DRIFT_CAND_CMP) <= set(_DRIFT_CAND_FIELDS), (
    "_DRIFT_CAND_CMP names a field _cand_map does not project")


def _cand_map(cands):
    """cwid (case-folded, per the collation trap) -> the identity-derived fields only.
    Unordered on purpose: candidate ORDER is io-dependent on the pubmed lane."""
    out = {}
    for c in cands or []:
        cw = c.get("cwid")
        if cw is None:
            continue
        out[str(cw).strip().lower()] = {f: c.get(f) for f in _DRIFT_CAND_FIELDS}
    return out


def _cands_drifted(stored_json, cands):
    stored = stored_json
    if isinstance(stored, str):
        try:
            stored = json.loads(stored) if stored.strip() else []
        except ValueError:
            return True            # unparseable stored JSON -- rewriting it is the fix
    old, new = _cand_map(stored), _cand_map(cands)
    if set(old) != set(new):
        return True
    for cw, o in old.items():
        n = new[cw]
        for f in _DRIFT_CAND_FIELDS:
            if _DRIFT_CAND_CMP.get(f, _txt_ne)(o.get(f), n.get(f)):
                return True
    return False


def _drift_cols(r, cands):
    """Which of the 9 producer-owned columns the CURRENT matcher would write
    differently from what this row already stores. Returns a sorted list of column
    names; [] means the stored proposal is still exactly what the producer would emit.

    Only meaningful for a row whose top_cwid did NOT move -- top_cwid is the 9th column
    and its comparison IS the CHANGED/UNCHANGED split in _row_result, so it is not
    re-tested here. See the block comment above for what is and is not a trigger."""
    top = (cands or [None])[0]
    if top is None:
        return []
    out = []
    for col, new in (("top_name", top.get("name")),
                     ("top_person_type", top.get("person_type")),
                     ("top_dept", top.get("dept"))):
        if _norm_txt(r.get(col), _DRIFT_TRUNC[col]) != _norm_txt(new, _DRIFT_TRUNC[col]):
            out.append(col)
    if _norm_txt(r.get("top_given_match")) != _norm_txt(top.get("given_match")):
        out.append("top_given_match")
    if _norm_flag(r.get("top_affil_match")) != _norm_flag(top.get("affil_dept_match")):
        out.append("top_affil_match")
    if _conf_ne(r.get("top_confidence"), top.get("confidence")):
        out.append("top_confidence")
    n_old = r.get("n_candidates")
    if n_old is None or int(n_old) != len(cands):
        out.append("n_candidates")
    if _cands_drifted(r.get("candidate_cwids_json"), cands):
        out.append("candidate_cwids_json")
    assert not set(out) - set(_DRIFT_COLS), (
        f"_drift_cols emitted {sorted(set(out) - set(_DRIFT_COLS))}, absent from "
        "_DRIFT_COLS -- the one list aar_reconcile_open's REFRESH_COLS is tied to (#205)")
    return sorted(out)


def _row_result(r, new_top, source, cands=None):
    """Common CHANGED/UNCHANGED/NO_MATCH record for either lane.

    `cands` is the FULL ranked candidate list the classification was computed from
    (#186 -- this is the additive hand-off aar_reconcile_open's REUSE note named as the
    upgrade path out of its monkeypatch). Passing it adds `rec["drift"]`: the
    producer-owned columns that are stale even though the top PICK is not. The
    classification VALUE is deliberately unchanged -- UNCHANGED/CHANGED/NO_MATCH still
    partition every row exactly once, so this module's own CSV, its buckets and its
    >50%-UNCHANGED collation sanity check all keep their existing meaning."""
    old_cwid = r["top_cwid"]
    if new_top is None:
        cls = "NO_MATCH"
    elif _cwid_eq(old_cwid, new_top["cwid"]):
        cls = "UNCHANGED"
    else:
        cls = "CHANGED"
    rec = {
        "id": r["id"], "source": source, "pmid": r["pmid"], "external_id": r["external_id"],
        "wcm_author": r["wcm_author"], "classification": cls,
        "old_cwid": old_cwid, "old_name": r["top_name"],
        "old_given_match": r["top_given_match"], "old_confidence": r["top_confidence"],
        "new_cwid": new_top["cwid"] if new_top else None,
        "new_name": new_top["name"] if new_top else None,
        "new_given_match": new_top["given_match"] if new_top else None,
        "new_confidence": round(new_top["confidence"], 3) if new_top else None,
        "drift": _drift_cols(r, cands) if cls == "UNCHANGED" else [],
    }
    if cls == "CHANGED":
        # Nobody -> somebody is strictly stronger. A row the producer nulled (#177) or
        # never matched has no old tier, and _tier_move would call that "unknown", which
        # no apply gate accepts -- so a name the index learns later (#227) could never
        # reach the rows that were opened before it knew the name.
        # A PubMed row's ORCID-led move is stronger whatever the name tiers say (owner
        # decision 2026-11-17: the ORCID outranks the name tier) -- when the byline's name
        # reaches the person on its own as well: not added by the ORCID alone, and a real
        # given-name tier. Live anchor: rows 84447/84457, byline "A Singh", where the ORCID
        # names as3527 (initial tier) over a stored WCM full-name homonym, which the name
        # tiers alone call "weaker". PubMed only: Scopus and OpenAlex rows were ranked by
        # their ORCID when written, so an ORCID-led move there is a map change (a new
        # Scholars confirmation, the nightly inferred list), and keeps the tier rules.
        orcid_led = (source == "pubmed" and new_top.get("orcid_match")
                     and not new_top.get("orcid_added")
                     and new_top.get("given_match") in ("full", "initial"))
        rec["tier_move"] = ("stronger" if old_cwid is None or orcid_led
                            else _tier_move(r["top_given_match"], new_top["given_match"]))
    return rec


# ---- pubmed lane -------------------------------------------------------------
def _replay_pubmed(rows, idx, io_scorer, limit=None, io_rescore=True):
    """io_rescore=True (default) is what aar_orchestrator._db_rows would ACTUALLY write
    if this pmid were reprocessed today -- aar_matcher.match_authorship()'s real ranking.
    io_rescore=False reports the identity_index.py ranking alone (no IO layer at all,
    exactly what the scopus lane does), which isolates a set of identity PRs from
    elapsed-time churn in ReCiter's ongoing retrieval.

    HISTORICAL, and the reason the "weaker" bucket below exists at all: match_authorship
    used to LEAD its key with the identity-only score, so "any io_score beats no
    io_score" however small -- a candidate ReCiter's ordinary, unrelated ongoing
    retrieval had since scored, even at 1-3/100 ("not this person"), outranked a full
    given-name match nobody had retrieved yet. Measured 2026-08-31 (see the run note this
    function's caller prints): with the rescore, pubmed CHANGED=2394 including 67 weaker;
    with it turned off, pubmed CHANGED=3320, stronger=620, sideways=2700, weaker=0 --
    exactly zero, on every one of the 12,292 open rows. That tie-break was the ENTIRE
    explanation for every weaker tier-move.

    That key now leads with the given-name tier instead (see aar_matcher.match_authorship
    -- 76 curator-resolved rows fixed, 1 broken, over 19,050 replayed pubmed rows), so
    NEITHER ranking can produce a weaker-tier top pick from the io layer any more, and
    the two modes should differ only in which candidate wins WITHIN a tier. A weaker move
    surviving this replay now means the underlying identity data itself changed, not a
    tie-break artifact -- worth looking at rather than assuming, though the callers'
    hard-exclusion of weaker moves stays correct either way."""
    rows = rows[:limit] if limit else rows
    _replay_orcid_guard(rows, idx, "pubmed")
    pmids = sorted({r["pmid"] for r in rows if r["pmid"]})
    print(f"      distinct pmids to re-fetch: {len(pmids)}", flush=True)
    groups = uni.load_home_institution_groups()
    arts = uni.efetch_by_ids(pmids, groups)
    by_pmid = {a["pmid"]: a for a in arts}
    print(f"      re-fetched {len(by_pmid)}/{len(pmids)} articles from PubMed", flush=True)

    # first pass (no network): resolve each row's real author block + raw candidates,
    # so we can pre-warm the identity-only scorer over the exact distinct cwid pool the
    # io-rescore will need, mirroring aar_orchestrator.run() step 4.
    prepped, unresolvable = [], []
    pool = set()
    for r in rows:
        art = by_pmid.get(r["pmid"])
        pos = r["author_position"]
        if art is None or not pos or pos < 1 or pos > len(art["authors"]):
            unresolvable.append(r)
            continue
        # The byline ORCID the row STORES, never the re-fetch's own (BYLINE ORCID above):
        # match_authorship reads it off the author block.
        au = dict(art["authors"][pos - 1], byline_orcid=r.get("byline_orcid"))
        cands, _cohort = idx.candidates(au.get("last"), au.get("fore"), au.get("initials"),
                                        au.get("affiliations"), top_k=5,
                                        pub_year=art.get("pub_year"), **_orcid_kw(r))
        pool.update(c["cwid"] for c in cands)
        prepped.append((r, au, art.get("pub_year")))

    if not io_rescore:
        print(f"      --no-io-rescore: skipping identity-only warm-up ({len(pool)} cwids "
              f"never fetched); ranking by identity_index.py alone", flush=True)
        results = []
        for r, au, pub_year in prepped:
            cands, _c = idx.candidates(au.get("last"), au.get("fore"), au.get("initials"),
                                       au.get("affiliations"), top_k=5, pub_year=pub_year,
                                       **_orcid_kw(r))
            top = cands[0] if cands else None
            results.append(_row_result(r, top, "pubmed", cands))
        return results, unresolvable

    print(f"      identity-only pre-warm pool: {len(pool)} distinct candidate cwids "
          f"(only rows with >=1 candidate contribute)", flush=True)
    warmed = [0]

    def _warm(c):
        io_scorer.scores(c)
        warmed[0] += 1
        if warmed[0] % 500 == 0:
            print(f"      IO-warmed {warmed[0]}/{len(pool)}", flush=True)

    if pool:
        with ThreadPoolExecutor(max_workers=16) as ex:
            list(ex.map(_warm, sorted(pool)))
    print(f"      identity-only cache warm complete: {len(pool)} cwids", flush=True)

    results = []
    for r, au, pub_year in prepped:
        cands = matcher.match_authorship(au, r["pmid"], idx, io_scorer, top_k=5,
                                         pub_year=pub_year)
        top = cands[0] if cands else None
        results.append(_row_result(r, top, "pubmed", cands))
    return results, unresolvable


# ---- scopus lane --------------------------------------------------------------
def _split_byline(wcm_author):
    """Identical to aar_sweep_stale._split_byline -- kept local so this script has no
    import-order dependency on that module's own guarded sys.path setup."""
    if not wcm_author or not isinstance(wcm_author, str):
        return None, None
    parts = wcm_author.split()
    if len(parts) <= 1:
        return None, wcm_author
    return " ".join(parts[:-1]), parts[-1]


def _scopus_pub_year(r):
    """The paper's own publication year, recovered from the row itself with no network
    call: aar_universe_scopus._build_row stores Scopus `prism:coverDate` in `entrez_date`
    ("Scopus has no entrez date; coverDate ~ recency"), and that lane's own _pub_year()
    is exactly that date's first four characters.

    Passing it makes the reconstruction agree with the producer on the temporal penalty
    (issue #159). Without it every candidate who has left WCM comes back unpenalised, so
    a scopus row whose ONLY staleness is that penalty reconstructs to exactly its stored
    value, reads as un-drifted, is never live-verified and is missed -- the same
    undercount-only failure the pre-filter's own disclosed limitation describes, now
    reaching drift as well as CHANGED.

    It is a completeness fix, not a cost saving, and the measurement says so plainly:
    over the same 200 open scopus rows on 2026-09-04 the pre-filter flagged 147 rows for
    live re-verify without the year and 144 with it. The flag rate is high because the
    lane really is stale (135 of those 144 were confirmed drifted or CHANGED by the live
    re-fetch), not because the reconstruction is guessing badly."""
    d = r.get("entrez_date")
    if d is None:
        return None
    s = str(d)
    return int(s[:4]) if s[:4].isdigit() else None


def _replay_venue_lookup(rows, idx):
    """The venue lookup the scopus replay ranks with: what the producer's own run would
    load (`scop.load_venue_lookup`), None when AAR_VENUE_FIT is not on.

    The producer degrades when it cannot load the lookup or the fit table: it writes rows
    without the term and tries again next sweep. A replay must not, because its result
    is compared with what is stored and aar_reconcile_open writes the difference. One
    failed read would turn every venue-scored row into drift and strip the term from the
    whole open queue. So with the switch on and either half missing this raises.

    With the switch off there is nothing to load, and rows that already carry a venue
    fit will, correctly, replay without it. That is right when the feature really has
    been turned off and wrong when this shell merely lacks the CronJob's env, so the
    number of such rows is printed."""
    lookup = scop.load_venue_lookup()
    if scop.venue_fit_enabled():
        ithaca = getattr(idx, "ithaca", idx)
        if lookup is None or getattr(ithaca, "dept_venue_fit", None) is None:
            raise RuntimeError(
                "AAR_VENUE_FIT is on but the venue lookup or the Ithaca fit table could "
                "not be loaded (see the warning above). Refusing to replay the scopus "
                "lane without the venue term: every row scored with it would read as "
                "drift.")
        return lookup
    scored = sum(1 for r in rows if '"venue_fit"' in (r.get("candidate_cwids_json") or ""))
    if scored:
        print(f"      WARNING: {scored} open scopus rows carry a venue fit and "
              f"AAR_VENUE_FIT is not on here. They are replayed WITHOUT the venue term "
              f"and will read as drift; set AAR_VENUE_FIT=on to replay as the CronJob "
              f"does.", flush=True)
    return None


def _venue_kw(lookup, r):
    """{'venue_subfield': ...} for a stored row, or {} so the matcher call is the one it
    always was. Resolved from the row's own issn/journal, the pair the producer resolved
    it from (scop.stored_venue_subfield)."""
    subfield = scop.stored_venue_subfield(lookup, r.get("issn"), r.get("journal"))
    return {"venue_subfield": subfield} if subfield else {}


def _orcid_kw(r):
    """{'byline_orcid': ...} for a stored row that has one, or {} so the matcher call is
    the one it always was (and is, on a table without the v3.15 column)."""
    return {"byline_orcid": r["byline_orcid"]} if r.get("byline_orcid") else {}


def _replay_orcid_guard(rows, idx, lane="scopus"):
    """`_replay_venue_lookup`'s rule for the ORCID match, without the warn-only half.
    Rows whose stored candidates carry `orcid_match` were ranked by the byline ORCID;
    replayed on a roster with no ORCID map they all read as drift, and
    aar_reconcile_open --apply would write the ORCID's person back off them (a move to a
    full given-name match is the 'stronger' move CLASS B accepts). So this raises
    whenever such rows exist and the roster holds no map, whether the map failed to load
    or AAR_BYLINE_ORCID is simply not on in this shell.

    The same again for the second switch. Rows whose stored candidates carry
    `orcid_source` were ranked with AAR_BYLINE_ORCID_WCM on: from Scholars-first maps, on
    WCM and two-campus lists as well. On a roster holding only the v3.15 Ithaca map the
    WCM and mixed ones lose their pick and the rest lose the label, so they are refused
    unless the roster holds a labelled map.

    Each row is asked of the roster its matched candidate is on
    (idxmod.orcid_rows_without_map), not of the two together: with the second switch on a
    WCM index that holds a map must not pass Ithaca rows whose own index holds none."""
    ranked, sourced = idxmod.orcid_rows_without_map(
        idx, [r.get("candidate_cwids_json") or "" for r in rows])
    if ranked:
        if idxmod.byline_orcid_enabled():
            raise RuntimeError(
                f"AAR_BYLINE_ORCID is on but the Ithaca ORCID map could not be loaded (see the "
                f"warning above). Refusing to replay the {lane} lane without it: every row "
                "ranked by its byline ORCID would read as drift.")
        raise RuntimeError(
            f"{ranked} open {lane} rows were ranked by a byline ORCID and AAR_BYLINE_ORCID is "
            f"not on here. Refusing to replay the {lane} lane WITHOUT the ORCID match: they "
            f"would read as drift and --apply would move their picks. Set AAR_BYLINE_ORCID=on "
            f"to replay as the CronJob does.")
    if sourced:
        if idxmod.byline_orcid_wcm_enabled():
            raise RuntimeError(
                "AAR_BYLINE_ORCID_WCM is on but no Scholars or fallback ORCID list could be "
                f"loaded (see the warning above). Refusing to replay the {lane} lane without "
                f"them: {sourced} rows ranked through them would read as drift.")
        raise RuntimeError(
            f"{sourced} open {lane} rows were ranked with AAR_BYLINE_ORCID_WCM on (their "
            f"candidates carry orcid_source) and it is not on here. Refusing to replay the "
            f"{lane} lane with the Ithaca-only match: WCM and two-campus rows would read as "
            f"drift and --apply would move their picks. Set AAR_BYLINE_ORCID=on and "
            f"AAR_BYLINE_ORCID_WCM=on to replay as the CronJob does.")


def _replay_scopus(rows, idx, limit=None):
    rows = rows[:limit] if limit else rows
    family = scop.load_family_afids()
    venue_lookup = _replay_venue_lookup(rows, idx)
    _replay_orcid_guard(rows, idx)

    # pass 1: free reconstruction, every row, no network.
    prelim = []
    for r in rows:
        fore, last = _split_byline(r["wcm_author"])
        affils = [a for a in (r["author_affiliation"] or "").split(" | ") if a]
        cands, _cohort = idx.candidates(last, fore, None, affils, top_k=5,
                                        pub_year=_scopus_pub_year(r),
                                        **_venue_kw(venue_lookup, r), **_orcid_kw(r))
        top = cands[0] if cands else None
        rec = _row_result(r, top, "scopus", cands)
        prelim.append((r, rec))

    # `or rec["drift"]` (#186): the reconstruction pass feeds idx.candidates() a byline
    # split (initials=None), so its given_match tier can be weaker than the producer's
    # -- a reconstruction is good enough to FLAG a row but never good enough to write
    # one. (It DOES pass a pub_year, recovered from the row's own stored coverDate by
    # _scopus_pub_year above, so #159's temporal penalty is in its `confidence`; that
    # was added with this filter and is why a row stale only in that penalty is flagged
    # rather than missed. See _scopus_pub_year's docstring for the measurement.)
    # Routing drift suspects through the same live re-fetch CHANGED/NO_MATCH already
    # get keeps the standing guarantee that no scopus row is ever written from a
    # reconstruction; the second _row_result call on the live candidates is what
    # actually decides. Over-inclusive here is free (a wasted verify), under-inclusive
    # is a permanently stale row, so this filter is the cheap side of the trade.
    need_verify = [(r, rec) for r, rec in prelim
                   if rec["classification"] != "UNCHANGED" or rec["drift"]]
    kept_unverified = [rec for r, rec in prelim
                       if rec["classification"] == "UNCHANGED" and not rec["drift"]]
    print(f"      reconstruction pre-filter: {len(kept_unverified)} preliminary UNCHANGED "
          f"(not live-verified, same disclosed limitation as aar_sweep_stale.py's "
          f"'matched' bucket) / {len(need_verify)} flagged for live Scopus re-verify",
          flush=True)

    results, unresolvable = list(kept_unverified), []
    for i, (r, prelim_rec) in enumerate(need_verify, 1):
        doi, ext = r["doi"], r["external_id"]
        query = f"DOI({doi})" if doi else (f"EID(2-s2.0-{ext})" if ext else None)
        if not query:
            unresolvable.append(r)
            continue
        try:
            res = scop._scopus_get(query, 0).get("search-results", {})
            entries = res.get("entry", []) or []
            entry = entries[0] if entries and "error" not in entries[0] else None
            hit = None
            if entry is not None:
                for pos, _n, au, _hits in scop.wcm_authorships(entry, family):
                    if pos == r["author_position"] - 1:
                        hit = au
                        break
            if hit is None:
                unresolvable.append(r)
            else:
                cands, _cohort = scop.wcm_lane_candidates(
                    idx, hit, scop._pub_year(entry), None,
                    _venue_kw(venue_lookup, r).get("venue_subfield"),
                    r.get("byline_orcid"))
                top = cands[0] if cands else None
                results.append(_row_result(r, top, "scopus", cands))
        except Exception as e:                          # noqa: BLE001
            print(f"      [{i}/{len(need_verify)}] ERROR {query} (id={r['id']}): {e}",
                  flush=True)
            unresolvable.append(r)
        if i % 20 == 0:
            print(f"      live-verified {i}/{len(need_verify)}", flush=True)
        time.sleep(scop.SLEEP)
    return results, unresolvable


# ---- named-row check ----------------------------------------------------------
def _check_ids(engine, idx, io_scorer, ids):
    from sqlalchemy import text
    with engine.connect() as c:
        cols = ", ".join(aar_db.present_cols(c, _SELECT_COLS))
        rows = [dict(r) for r in c.execute(text(
            f"SELECT {cols} FROM authorship_review WHERE id IN :ids"),
            {"ids": tuple(ids)}).mappings().all()]
    pm_rows = [r for r in rows if r["source"] == "pubmed"]
    sc_rows = [r for r in rows if r["source"] == "scopus"]
    out = []
    if pm_rows:
        res, unresolv = _replay_pubmed(pm_rows, idx, io_scorer)
        out += res
        out += [{"id": r["id"], "source": "pubmed", "classification": "UNRESOLVABLE"}
                for r in unresolv]
    if sc_rows:
        res, unresolv = _replay_scopus(sc_rows, idx)
        out += res
        out += [{"id": r["id"], "source": "scopus", "classification": "UNRESOLVABLE"}
                for r in unresolv]
    return out


# ---- offline self-test --------------------------------------------------------
def _selftest():
    """Offline: no DB, no network. Proves the #205 invariant -- that the drift
    comparison is driven by `_DRIFT_CAND_FIELDS` and `_DRIFT_COLS` themselves rather
    than by a second hand-maintained copy of either -- and re-proves the io exclusion
    #204 rests on (see aar_reconcile_open.py's PRODUCER-COLUMN DRIFT section: io_score/
    final_score/io_source are re-read from live S3 inputs the nightly inst-client keeps
    refreshing, so if they triggered drift the pass would rewrite the whole open queue
    every run)."""
    ok = True

    def check(label, cond):
        nonlocal ok
        ok &= bool(cond)
        print(f"  [{'OK' if cond else '** FAIL'}] {label}")

    # ---- the two lists ARE the source of truth --------------------------------
    check("every _DRIFT_CAND_CMP comparator names a field _cand_map projects",
          set(_DRIFT_CAND_CMP) <= set(_DRIFT_CAND_FIELDS))
    check("_DRIFT_TRUNC only names columns _drift_cols can emit",
          set(_DRIFT_TRUNC) <= set(_DRIFT_COLS))
    check("top_cwid is NOT a drift column -- its comparison is the CHANGED/UNCHANGED "
          "split itself", "top_cwid" not in _DRIFT_COLS)

    def cand(cwid, **kw):
        c = {"cwid": cwid, "name": "Jane Q Doe", "person_type": "Full-Time Faculty",
             "dept": "Medicine", "division": "", "title": "", "given_match": "full",
             "affil_dept_match": True, "affil_match_on": "dept", "cohort_size": 3,
             "years_after_wcm": None, "confidence": 0.883}
        c.update(kw)
        return c

    def row(cands):
        """The stored row exactly as the producer wrote it from `cands` -- same
        truncation and 0/1 coercion aar_reconcile_open._write_payload applies."""
        top = cands[0]
        return {"id": 1, "source": "pubmed", "pmid": 1, "external_id": None,
                "wcm_author": "Jane Doe", "top_cwid": top["cwid"],
                "top_name": _norm_txt(top["name"], _DRIFT_TRUNC["top_name"]),
                "top_person_type": _norm_txt(top["person_type"],
                                             _DRIFT_TRUNC["top_person_type"]),
                "top_dept": _norm_txt(top["dept"], _DRIFT_TRUNC["top_dept"]),
                "top_given_match": top["given_match"],
                "top_affil_match": int(bool(top["affil_dept_match"])),
                "top_confidence": top["confidence"],
                "n_candidates": len(cands),
                "candidate_cwids_json": json.dumps(cands)}

    base = [cand("abc123"),
            cand("def456", name="John Doe", dept="Surgery", given_match="initial",
                 confidence=0.633)]
    stored = row(base)
    check("a row the producer would write identically today carries no drift",
          _drift_cols(stored, base) == [])

    nulled = dict(stored, top_cwid=None, top_name=None, top_given_match=None, top_confidence=None)
    check("a row that proposed nobody and now matches someone is a `stronger` pick change (#227)",
          _row_result(nulled, base[0], "pubmed", base).get("tier_move") == "stronger")

    long_cands = [cand("abc123", name="N" * 300, person_type="P" * 100, dept="D" * 300)]
    check("a stored value cut to the VARCHAR width is not mistaken for drift",
          _drift_cols(row(long_cands), long_cands) == [])

    # ---- THE io exclusion (#204) ---------------------------------------------
    io_cands = [dict(c) for c in base]
    for c, io in zip(io_cands, (91.4, None)):
        c["io_score"] = io
        c["final_score"] = io
        c["io_source"] = "retrieved" if io is not None else "not_retrieved"
    check("io_score/final_score/io_source APPEARING on the replayed candidates is not "
          "drift (the #182 run-to-run wobble can never trigger a refresh)",
          _drift_cols(stored, io_cands) == [])
    check("...nor is io DISAPPEARING from them (stored carried io, the replay does not)",
          _drift_cols(row(io_cands), base) == [])
    moved_io = [dict(io_cands[0], io_score=12.0, final_score=12.0,
                     io_source="not_retrieved"), io_cands[1]]
    check("...nor is an io score that MOVED between runs",
          _drift_cols(row(io_cands), moved_io) == [])
    check("io-driven reordering below the top pick is not drift either (the candidate "
          "map is unordered, keyed by cwid)",
          _drift_cols(stored, [base[0], base[1]][::1]) == []
          and _drift_cols(row([base[0], base[1]]), [base[0], base[1]]) == [])

    # A candidate `title` is display text, not a drift field: its arrival on the
    # replayed list (stored rows predate it) must not mark every open row stale.
    check("a candidate title APPEARING, or changing, is not drift",
          "title" not in _DRIFT_CAND_FIELDS
          and _drift_cols(stored, [dict(c, title="Graduate Research Assistant")
                                   for c in base]) == []
          and _drift_cols(row([dict(c, title="Professor") for c in base]),
                          [dict(c, title="Lecturer") for c in base]) == [])
    tech = [dict(base[0], dept="Cornell Tech"), base[1]]
    check("...while a department renamed to 'Cornell Tech' on the top pick is drift",
          _drift_cols(row([dict(base[0], dept="Faculty and Research"), base[1]]), tech)
          == ["candidate_cwids_json", "top_dept"])

    # ---- every candidate field in the list, changed ALONE, drifts -------------
    # Perturbed on the NON-top candidate, so only candidate_cwids_json can move: that
    # isolates _cands_drifted from _drift_cols' own top_* comparisons. Before #205 the
    # loop below is exactly what silently no-op'd for a field added to
    # _DRIFT_CAND_FIELDS without a matching hand-written comparison.
    cand_perturb = {"name": "Someone Else", "person_type": "Voluntary Faculty",
                    "dept": "Pediatrics", "given_match": "full",
                    "affil_dept_match": False, "cohort_size": 4, "confidence": 0.5,
                    "orcid_match": True, "orcid_source": "scholars"}
    check("every field in _DRIFT_CAND_FIELDS has a perturbation below",
          set(cand_perturb) == set(_DRIFT_CAND_FIELDS))
    for f, v in cand_perturb.items():
        moved = [base[0], dict(base[1], **{f: v})]
        check(f"candidate field '{f}' changed alone drifts candidate_cwids_json",
              _drift_cols(stored, moved) == ["candidate_cwids_json"])

    # ---- every column in _DRIFT_COLS, stale ALONE, is reported ----------------
    col_perturb = {
        "top_name": "Someone Else", "top_person_type": "Voluntary Faculty",
        "top_dept": "Pediatrics", "top_given_match": "initial",
        "top_affil_match": 0, "top_confidence": 0.5, "n_candidates": 9,
        "candidate_cwids_json": json.dumps([base[0], dict(base[1], dept="Pediatrics")]),
    }
    check("every column in _DRIFT_COLS has a perturbation below",
          set(col_perturb) == set(_DRIFT_COLS))
    for col, v in col_perturb.items():
        check(f"stored column '{col}' stale alone is reported as drift",
              _drift_cols(dict(stored, **{col: v}), base) == [col])

    # A stored candidate JSON that will not parse is drift, not a crash.
    check("unparseable stored candidate JSON reads as drift (rewriting it is the fix)",
          _drift_cols(dict(stored, candidate_cwids_json="{not json"), base)
          == ["candidate_cwids_json"])

    # ---- venue term (v3.14): the scopus replay ranks as the producer ranks -------
    # Two Cornell R. Weisses, initials-only byline, an Optics journal. Physics fits it
    # (+0.15), the Law School does not (-0.20), so the producer's row names the physicist
    # at 0.60 where the same byline without the term names the lawyer first at 0.45.
    import contextlib, io
    from venue_fit import DeptVenueFit, build_venue_lookup

    def person(given, dept, cwid):
        return {"cwid": cwid, "given": given, "middle": "", "surname": "Weiss",
                "given_norm": idxmod._norm(given), "surname_norm": "weiss", "pref_norm": "",
                "dept": dept, "division": "", "program": "", "title": "",
                "person_type": "Cornell Faculty", "historical": False, "end_year": None,
                "campus": idxmod.CAMPUS_ITHACA}

    table = DeptVenueFit([("Physics", "Optics", 20), ("Law School", "Law", 100)])
    people = [person("Rhea", "Law School", "rh_c"), person("Robert", "Physics", "rw_c")]
    ith = idxmod.IdentityIndex(people, campus=idxmod.CAMPUS_ITHACA, dept_venue_fit=table)
    lookup = build_venue_lookup([(100001, "0146-9592", None, "Optics")], [])
    au = {"last": "Weiss", "fore": "R", "initials": "R",
          "affiliations": ["Cornell University, Ithaca, NY"], "afids": []}
    produced, _ = scop.wcm_lane_candidates(ith, au, 2024, None, "Optics")
    ptop = produced[0]
    venue_row = {"id": 7, "source": "scopus", "pmid": None, "external_id": "85000000001",
                 "doi": "10.1/x", "author_position": 1, "wcm_author": "R Weiss",
                 "author_affiliation": "Cornell University, Ithaca, NY",
                 "entrez_date": "2024-05-01", "issn": "01469592", "journal": "Optics Letters",
                 "top_cwid": ptop["cwid"], "top_name": ptop["name"],
                 "top_person_type": ptop["person_type"], "top_dept": ptop["dept"],
                 "top_given_match": ptop["given_match"],
                 "top_affil_match": int(bool(ptop["affil_dept_match"])),
                 "top_confidence": ptop["confidence"], "n_candidates": len(produced),
                 "candidate_cwids_json": json.dumps(scop._compact(produced))}
    check("the fixture is a venue-decided row: the physicist leads at 0.60 with the term, "
          "the lawyer at 0.45 without it",
          [(c["cwid"], c["confidence"]) for c in produced] == [("rw_c", 0.6), ("rh_c", 0.25)]
          and [c["cwid"] for c in scop.wcm_lane_candidates(ith, au, 2024)[0]]
          == ["rh_c", "rw_c"])
    check("the replay reads the venue off the row itself",
          {"issn", "journal"} <= set(_SELECT_COLS)
          and _venue_kw(lookup, venue_row) == {"venue_subfield": "Optics"}
          and _venue_kw(None, venue_row) == {}
          and _venue_kw(lookup, dict(venue_row, issn="99999999")) == {})

    saved = (scop.load_venue_lookup, scop.load_family_afids, scop.venue_fit_enabled,
             scop._scopus_get)

    def _no_network(*_a, **_k):
        raise AssertionError("a row that replays to itself must not be live re-fetched")
    scop.load_family_afids, scop._scopus_get = (lambda *a: frozenset()), _no_network
    buf = io.StringIO()
    try:
        scop.venue_fit_enabled, scop.load_venue_lookup = (lambda: True), (lambda: lookup)
        with contextlib.redirect_stdout(buf):
            on, on_unres = _replay_scopus([venue_row], ith)
        check("venue term on: a row the producer scored with it replays to itself -- "
              "UNCHANGED, no drift, no live re-fetch",
              on_unres == [] and [(x["classification"], x["drift"], x["new_cwid"])
                                  for x in on] == [("UNCHANGED", [], "rw_c")])

        for broken, why in (((lambda: None), ith),
                            ((lambda: lookup), idxmod.IdentityIndex(
                                people, campus=idxmod.CAMPUS_ITHACA))):
            scop.load_venue_lookup = broken
            try:
                with contextlib.redirect_stdout(buf):
                    _replay_scopus([venue_row], why)
                refused = False
            except RuntimeError:
                refused = True
            check("venue term on but the " + ("lookup" if why is ith else "fit table")
                  + " did not load: the replay refuses instead of reading every scored "
                    "row as drift", refused)

        # Switched off here: the term is gone from the replay, the pick moves back, the
        # row is flagged for a live re-fetch (which this fixture cannot resolve) and the
        # warning names how many rows are in that position.
        scop.venue_fit_enabled, scop.load_venue_lookup = (lambda: False), (lambda: None)
        scop._scopus_get = lambda *a, **k: {"search-results": {"entry": []}}
        real_sleep, time.sleep = time.sleep, lambda _s: None
        buf = io.StringIO()
        try:
            with contextlib.redirect_stdout(buf):
                off, off_unres = _replay_scopus([venue_row], ith)
        finally:
            time.sleep = real_sleep
        check("venue term off here: the same row no longer replays to itself, and the "
              "run warns that 1 stored row carries a venue fit",
              off == [] and [r["id"] for r in off_unres] == [7]
              and "WARNING: 1 open scopus rows carry a venue fit" in buf.getvalue())
    finally:
        (scop.load_venue_lookup, scop.load_family_afids, scop.venue_fit_enabled,
         scop._scopus_get) = saved

    # ---- byline ORCID (v3.15): the scopus replay ranks with the row's stored ORCID ----
    # Same two Weisses plus a Rhea who publishes as Lindqvist. The byline says "R Weiss";
    # the ORCID on it is on file for Lindqvist, whom the name cannot reach.
    ORCID = "0000-0001-0000-0002"
    o_people = people + [dict(person("Rhea", "Law School", "rl_c"), surname="Lindqvist",
                              surname_norm="lindqvist")]
    o_idx = idxmod.IdentityIndex(o_people, campus=idxmod.CAMPUS_ITHACA,
                                 orcid_cwid=idxmod.orcid_map([("rl_c", ORCID)]))
    o_produced, _ = scop.wcm_lane_candidates(o_idx, au, 2024, None, None, ORCID)
    otop = o_produced[0]
    orcid_row = dict(venue_row, id=8, byline_orcid=ORCID, top_cwid=otop["cwid"],
                     top_name=otop["name"], top_person_type=otop["person_type"],
                     top_dept=otop["dept"], top_given_match=otop["given_match"],
                     top_affil_match=int(bool(otop["affil_dept_match"])),
                     top_confidence=otop["confidence"], n_candidates=len(o_produced),
                     candidate_cwids_json=json.dumps(scop._compact(o_produced)))
    check("the fixture is an ORCID-decided row: Lindqvist, absent by name, leads",
          [(c["cwid"], c["orcid_match"]) for c in o_produced]
          == [("rl_c", True), ("rh_c", False), ("rw_c", False)])
    check("the replay reads the ORCID off the row itself, and passes nothing for a row "
          "(or a table) without one",
          "byline_orcid" in _SELECT_COLS and _orcid_kw(orcid_row) == {"byline_orcid": ORCID}
          and _orcid_kw(venue_row) == {} and _orcid_kw(dict(venue_row, byline_orcid=None)) == {})
    saved = (scop.load_venue_lookup, scop.load_family_afids, scop.venue_fit_enabled,
             scop._scopus_get, idxmod.byline_orcid_enabled)
    scop.load_family_afids, scop._scopus_get = (lambda *a: frozenset()), _no_network
    scop.venue_fit_enabled, scop.load_venue_lookup = (lambda: False), (lambda: None)
    no_map = idxmod.IdentityIndex(o_people, campus=idxmod.CAMPUS_ITHACA)
    buf = io.StringIO()
    try:
        idxmod.byline_orcid_enabled = lambda: True
        with contextlib.redirect_stdout(buf):
            on, on_unres = _replay_scopus([orcid_row], o_idx)
        check("ORCID match on: a row the producer ranked by its ORCID replays to itself -- "
              "UNCHANGED, no drift, no live re-fetch",
              on_unres == [] and [(x["classification"], x["drift"], x["new_cwid"])
                                  for x in on] == [("UNCHANGED", [], "rl_c")])
        try:
            with contextlib.redirect_stdout(buf):
                _replay_scopus([orcid_row], no_map)
            refused = False
        except RuntimeError:
            refused = True
        check("ORCID match on but the map did not load: the replay refuses instead of "
              "reading every ORCID-ranked row as drift", refused)
        check("...and rows no ORCID ranked do not need the map: nothing is refused",
              _replay_orcid_guard([venue_row], no_map) is None)

        idxmod.byline_orcid_enabled = lambda: False
        try:
            with contextlib.redirect_stdout(buf):
                _replay_scopus([orcid_row], no_map)
            off = ""
        except RuntimeError as e:
            off = str(e)
        check("ORCID match off here: the replay refuses too, and says 1 stored row was "
              "ranked by a byline ORCID -- a warning would let --apply move its pick",
              "1 open scopus rows were ranked by a byline ORCID" in off
              and "AAR_BYLINE_ORCID=on" in off)
        # AAR_BYLINE_ORCID_WCM: a WCM row ranked through a Scholars-confirmed iD. Two WCM
        # Weisses; the byline spells out Rhea and the ORCID is on file for Ruth.
        def wperson(given, cwid):
            return {k: v for k, v in dict(person(given, "Medicine", cwid),
                                          person_type="Full-Time Faculty").items()
                    if k != "campus"}
        w_people = [wperson("Rhea", "rh_w"), wperson("Ruth", "ru_w")]
        maps, _ = idxmod.orcid_sources([("ru_w", ORCID, "wcm")], [("rl_c", ORCID[:-1] + "9")])
        l_roster = idxmod.CampusRoster(
            idxmod.IdentityIndex(w_people, orcid_cwid=maps[idxmod.CAMPUS_WCM]),
            ithaca=idxmod.IdentityIndex(o_people, campus=idxmod.CAMPUS_ITHACA,
                                        orcid_cwid=maps[idxmod.CAMPUS_ITHACA]))
        v315_roster = idxmod.CampusRoster(idxmod.IdentityIndex(w_people), ithaca=o_idx)
        w_au = dict(au, fore="Rhea", affiliations=["Weill Cornell Medicine, New York, NY"])
        w_produced, _ = scop.wcm_lane_candidates(l_roster, w_au, 2024, frozenset(), None, ORCID)
        wtop = w_produced[0]
        wcm_row = dict(orcid_row, id=9, wcm_author="Rhea Weiss",
                       author_affiliation=w_au["affiliations"][0], top_cwid=wtop["cwid"],
                       top_name=wtop["name"], top_person_type=wtop["person_type"],
                       top_dept=wtop["dept"], top_given_match=wtop["given_match"],
                       top_affil_match=int(bool(wtop["affil_dept_match"])),
                       top_confidence=wtop["confidence"], n_candidates=len(w_produced),
                       candidate_cwids_json=json.dumps(scop._compact(w_produced)))
        check("the fixture is a WCM row the second switch ranked: Ruth, by Scholars, leads "
              "the full-name match and the stored list says so",
              [(c["cwid"], c["orcid_match"]) for c in w_produced]
              == [("ru_w", True), ("rh_w", False)]
              and '"orcid_source": "scholars"' in wcm_row["candidate_cwids_json"])
        idxmod.byline_orcid_enabled = lambda: True
        with contextlib.redirect_stdout(buf):
            w_on, w_unres = _replay_scopus([wcm_row], l_roster)
        check("WCM switch on: the row replays to itself on a roster holding labelled maps "
              "-- UNCHANGED, no drift",
              w_unres == [] and [(x["classification"], x["drift"], x["new_cwid"])
                                 for x in w_on] == [("UNCHANGED", [], "ru_w")])
        keep_wcm = os.environ.pop("AAR_BYLINE_ORCID_WCM", None)
        try:
            refusals = []
            for val, roster in ((None, v315_roster), ("on", v315_roster),
                                (None, idxmod.CampusRoster(idxmod.IdentityIndex(w_people)))):
                os.environ.pop("AAR_BYLINE_ORCID_WCM", None)
                if val:
                    os.environ["AAR_BYLINE_ORCID_WCM"] = val
                try:
                    with contextlib.redirect_stdout(buf):
                        _replay_scopus([wcm_row], roster)
                    refusals.append("")
                except RuntimeError as e:
                    refusals.append(str(e))
        finally:
            os.environ.pop("AAR_BYLINE_ORCID_WCM", None)
            if keep_wcm is not None:
                os.environ["AAR_BYLINE_ORCID_WCM"] = keep_wcm
        check("WCM switch off here, roster with only the v3.15 Ithaca map: a row ranked "
              "through the WCM path is refused, and the message names the switch",
              "1 open scopus rows were ranked with AAR_BYLINE_ORCID_WCM on" in refusals[0]
              and "AAR_BYLINE_ORCID_WCM=on" in refusals[0])
        check("WCM switch on but the labelled maps did not load: refused as well",
              "AAR_BYLINE_ORCID_WCM is on but no Scholars or fallback ORCID list could be "
              "loaded" in refusals[1])
        check("...and with no map at all it is refused the same way, naming both switches",
              "1 open scopus rows were ranked with AAR_BYLINE_ORCID_WCM on" in refusals[2]
              and "AAR_BYLINE_ORCID=on and AAR_BYLINE_ORCID_WCM=on" in refusals[2])
        check("a v3.15 row (orcid_match, no orcid_source) needs no labelled map: it replays "
              "on the v3.15 roster as it did, and on a labelled one is not refused",
              _replay_orcid_guard([orcid_row], v315_roster) is None
              and _replay_orcid_guard([orcid_row], l_roster) is None)
        # Each row is asked of ITS roster. The WCM index holds its labelled map; the
        # Ithaca index, loaded separately, holds none (its lists failed to read).
        half = idxmod.CampusRoster(l_roster.wcm, ithaca=no_map)
        i_sourced = json.loads(orcid_row["candidate_cwids_json"])
        next(c for c in i_sourced if c["orcid_match"])["orcid_source"] = "affiliation_manager"

        def guard(r):
            try:
                return _replay_orcid_guard([r], half)
            except RuntimeError as e:
                return str(e)
        check("a WCM index that holds a map does not pass Ithaca rows when the Ithaca "
              "index holds none: the v3.15 row and the labelled Ithaca row are refused, "
              "the WCM row is not",
              "the Ithaca ORCID map could not be loaded" in guard(orcid_row)
              and "AAR_BYLINE_ORCID_WCM" in (guard(dict(
                  orcid_row, candidate_cwids_json=json.dumps(i_sourced))) or "")
              and guard(wcm_row) is None)
    finally:
        (scop.load_venue_lookup, scop.load_family_afids, scop.venue_fit_enabled,
         scop._scopus_get, idxmod.byline_orcid_enabled) = saved

    # ---- byline ORCID on the PubMed lane: the replay ranks with the row's stored ORCID ----
    # The "R Weiss" byline again, as author 1 of PubMed record 99. The re-fetched record
    # names no ORCID of its own; the row stores Lindqvist's (AAR_BYLINE_ORCID_PUBMED, or
    # backfill_byline_orcid --pubmed).
    class _NoIO:
        def scores(self, _cwid):
            return {}
    pm_art = {"pmid": 99, "pub_year": 2024, "authors": [dict(au, home_inst=True, orcid=None)]}
    pm_row = dict(venue_row, id=11, source="pubmed", pmid=99, external_id=None)
    saved_pm = (uni.efetch_by_ids, uni.load_home_institution_groups, idxmod.byline_orcid_enabled)
    uni.efetch_by_ids, uni.load_home_institution_groups = (lambda p, g: [pm_art]), (lambda: [])
    idxmod.byline_orcid_enabled = lambda: False
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            pm_on, _u1 = _replay_pubmed([dict(pm_row, byline_orcid=ORCID)], o_idx, _NoIO())
            pm_off, _u2 = _replay_pubmed([dict(pm_row, byline_orcid=None)], o_idx, _NoIO())
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                _replay_pubmed([dict(pm_row, byline_orcid=ORCID,
                                     candidate_cwids_json=orcid_row["candidate_cwids_json"])],
                               no_map, _NoIO())
            pm_refused = ""
        except RuntimeError as e:
            pm_refused = str(e)
    finally:
        uni.efetch_by_ids, uni.load_home_institution_groups, idxmod.byline_orcid_enabled = saved_pm
    check("pubmed replay ranks with the ORCID the row stores: Lindqvist, whom only the "
          "ORCID reaches, leads; that move keeps the name tiers' verdict (initial -> "
          "initial, sideways), since the 'stronger' rule needs the name to reach them too",
          [(x["new_cwid"], x["classification"], x.get("tier_move"), x["new_given_match"])
           for x in pm_on] == [("rl_c", "CHANGED", "sideways", "initial")])
    check("...and a row storing no ORCID replays by name alone, as before",
          [x["new_cwid"] for x in pm_off] == ["rh_c"])
    _led = {"cwid": "rl_c", "name": "R L", "given_match": "initial", "confidence": 0.3,
            "orcid_match": True}
    _old = dict(pm_row, top_cwid="rh_c", top_given_match="full")
    check("an ORCID-led move is 'stronger' only on the PubMed lane, and only when the name "
          "reaches the person too (not ORCID-added, a real given-name tier)",
          _row_result(_old, _led, "pubmed")["tier_move"] == "stronger"
          and _row_result(_old, _led, "scopus")["tier_move"] == "weaker"
          and _row_result(_old, dict(_led, orcid_added=True), "pubmed")["tier_move"] == "weaker"
          and _row_result(_old, dict(_led, given_match="unknown"), "pubmed")["tier_move"]
          == "weaker")
    check("a pubmed row its ORCID ranked is refused on a roster with no ORCID map, and the "
          "message names the lane", "1 open pubmed rows were ranked by a byline ORCID"
          in pm_refused)

    print("\nSELFTEST", "PASS" if ok else "FAIL")
    return ok


# ---- driver --------------------------------------------------------------
def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                  formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--limit", type=int, default=None,
                    help="cap rows considered per lane, before any network call "
                         "(sanity-check runs)")
    ap.add_argument("--check", type=int, nargs="*", default=None,
                    help="only replay these specific authorship_review ids and print "
                         "old vs new, then exit -- no full sweep")
    ap.add_argument("--no-io-rescore", action="store_true",
                    help="pubmed lane: rank by identity_index.py alone (skip "
                         "aar_matcher.match_authorship's identity-only rescore). Isolates "
                         "PRs #172/#173/#174's own effect from ordinary io-score-"
                         "availability churn -- see _replay_pubmed's docstring. The "
                         "default (rescore on) is what the producer would actually write "
                         "if these rows were reprocessed today; this flag answers a "
                         "narrower question, not a more correct one.")
    ap.add_argument("--selftest", action="store_true",
                    help="offline checks, no DB/network (the #205 drift-field "
                         "invariants and the #204 io exclusion)")
    ap.add_argument("--out-dir", default=HERE,
                    help="where the CSV/JSONL of CHANGED rows lands (default: this "
                         "file's own directory, same convention as aar_sweep_stale.py's "
                         "--ledger default -- gitignored, real prod row content, never "
                         "committed)")
    args = ap.parse_args()

    if args.selftest:
        sys.exit(0 if _selftest() else 1)

    run_ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    print("Resolved producer modules (must all live under this file's directory):")
    for _mod in (aar_db, idxmod, uni, scop, matcher):
        print(f"  {_mod.__name__:20} {_mod.__file__}")
    print()

    engine = aar_db.engine()
    # Both campuses, per byline, exactly as the producer now matches (CampusRoster) --
    # a WCM-only replay would read every Cornell proposal as drift.
    idx = idxmod.CampusRoster.load()
    n_roster = sum(len(v) for v in idx.by_surname.values())
    print(f"Identity roster: {n_roster} people\n")
    io_scorer = matcher.IdentityOnlyScorer()

    if args.check:
        print(f"==== NAMED-ROW CHECK: {args.check} ====\n")
        out = _check_ids(engine, idx, io_scorer, args.check)
        for rec in out:
            print(json.dumps(rec, indent=2, default=str))
        return

    print("[pubmed] loading open rows ...", flush=True)
    pm_rows = _open_rows(engine, "pubmed")
    print(f"      {len(pm_rows)} open pubmed rows", flush=True)
    pm_results, pm_unresolvable = _replay_pubmed(pm_rows, idx, io_scorer, args.limit,
                                                  io_rescore=not args.no_io_rescore)

    print("\n[scopus] loading open rows ...", flush=True)
    sc_rows = _open_rows(engine, "scopus")
    print(f"      {len(sc_rows)} open scopus rows", flush=True)
    sc_results, sc_unresolvable = _replay_scopus(sc_rows, idx, args.limit)

    all_results = pm_results + sc_results

    # ---- loud collation/comparison sanity check ----
    # A silent case-fold / type-mismatch bug in _cwid_eq would make EVERY row look
    # CHANGED (nothing would ever compare equal). That is indistinguishable from a real
    # "everything changed" result unless we assert UNCHANGED is a large, plausible
    # majority -- which it must be, since #172's own PR body measured only 37 of 12,171
    # open pubmed rows changing. Refuse to report a suspiciously-empty UNCHANGED bucket.
    n_unchanged = sum(1 for x in all_results if x["classification"] == "UNCHANGED")
    n_considered = len(all_results)
    assert n_considered == 0 or n_unchanged > 0.5 * n_considered, (
        f"SANITY CHECK FAILED: only {n_unchanged}/{n_considered} rows came back UNCHANGED. "
        "This is the exact signature of a silent cwid-comparison bug (collation/case/type "
        "mismatch), not a real result -- refusing to report. Check _cwid_eq and the "
        "resolved module paths above.")
    print(f"\n  [sanity check OK] {n_unchanged}/{n_considered} rows UNCHANGED "
          f"(>50% required, else refuse to report) -- cwid comparison is not silently "
          f"failing.")

    os.makedirs(args.out_dir, exist_ok=True)
    changed = [x for x in all_results if x["classification"] == "CHANGED"]
    fields = ["id", "source", "pmid", "external_id", "wcm_author", "classification",
              "old_cwid", "old_name", "old_given_match", "old_confidence",
              "new_cwid", "new_name", "new_given_match", "new_confidence", "tier_move"]
    csv_path = os.path.join(args.out_dir, f"{run_ts.replace(':', '').replace(' ', '_')}_changed_picks.csv")
    with open(csv_path, "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        for rec in changed:
            w.writerow({k: rec.get(k) for k in fields})
    jsonl_path = csv_path.replace(".csv", ".jsonl")
    with open(jsonl_path, "w") as fh:
        for rec in changed:
            fh.write(json.dumps(rec) + "\n")

    def _bucket(results, label):
        by_cls = {}
        for x in results:
            by_cls.setdefault(x["classification"], []).append(x)
        print(f"\n  {label}: considered={len(results)}"
              + "".join(f"  {k}={len(v)}" for k, v in sorted(by_cls.items())))
        return by_cls

    print("\n==== CHANGED-PICKS SWEEP SUMMARY ====")
    pm_by = _bucket(pm_results, "pubmed")
    sc_by = _bucket(sc_results, "scopus")

    pm_changed = pm_by.get("CHANGED", [])
    sc_changed = sc_by.get("CHANGED", [])
    for label, lst in (("pubmed", pm_changed), ("scopus", sc_changed)):
        moves = {}
        for x in lst:
            moves[x.get("tier_move", "unknown")] = moves.get(x.get("tier_move", "unknown"), 0) + 1
        print(f"  {label} CHANGED tier moves: " +
              ", ".join(f"{k}={v}" for k, v in sorted(moves.items())))

    weaker = [x for x in changed if x.get("tier_move") == "weaker"]
    print(f"\n  CHANGED total: {len(changed)} ({len(pm_changed)} pubmed + "
          f"{len(sc_changed)} scopus)")
    print(f"  -> moved to a WEAKER given_match tier: {len(weaker)}")
    if weaker and not args.no_io_rescore:
        print("     CAVEAT: every pubmed weaker-move measured 2026-08-31 traced to "
              "match_authorship's io-rescore ('any io_score beats none', however tiny) "
              "picking up a candidate ReCiter's ordinary unrelated scoring has since "
              "touched -- not a #172/#173/#174 regression. Re-run with --no-io-rescore: "
              "that population drops to exactly 0 weaker (identity_index.py's own given-"
              "name-tier-first ranking can never demote a full match). See "
              "_replay_pubmed's docstring.")
    if weaker:
        print("     examples:")
        for x in weaker[:10]:
            print(f"       id={x['id']} ({x['source']}) '{x['wcm_author']}': "
                  f"{x['old_cwid']}/{x['old_given_match']} -> "
                  f"{x['new_cwid']}/{x['new_given_match']}")

    if pm_unresolvable:
        print(f"\n  pubmed unresolvable ids (untouched, not in any bucket): "
              f"{[r['id'] for r in pm_unresolvable][:20]}"
              f"{' ...' if len(pm_unresolvable) > 20 else ''} ({len(pm_unresolvable)} total)")
    if sc_unresolvable:
        print(f"  scopus unresolvable ids (untouched, not in any bucket): "
              f"{[r['id'] for r in sc_unresolvable][:20]}"
              f"{' ...' if len(sc_unresolvable) > 20 else ''} ({len(sc_unresolvable)} total)")

    print(f"\n  CSV   -> {csv_path}")
    print(f"  JSONL -> {jsonl_path}")
    print(f"  ({len(changed)} CHANGED rows written)")


if __name__ == "__main__":
    main()
