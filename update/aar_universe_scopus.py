#!/usr/bin/env python3
"""
Adversarial Attribution Review — Scopus lane detector (in-cluster copy).

VENDORED from the ReCiter Research producer into the reciterdb CronJob image so the
Scopus not-in-PubMed sweep runs in the cluster (weekly, gated in run_all.py) instead
of the Mac cron. Self-contained by design: it imports only `identity_index` (the
roster) and `aar_db` (the sink) — NOT the PubMed-lane modules (aar_universe /
aar_matcher / adversarial_attribution_review), so the image needs no xgboost/S3/models.
DOI->PubMed resolution is inlined below (throttled E-utilities esearch).

Finds WCM-affiliated authorships on documents that are NOT in PubMed via an
institution-wide Scopus AF-ID sweep, matches each against the identity roster, and
upserts them into reciterdb `authorship_review` with source='scopus'. The PM
Authorships tab (WP3) lets curators Accept them as ExternalArticle records (no PMID
-> not gold standard). DB-only sink: no CSV ledger for this lane.

Per-doc pipeline (probe-verified — analysis/.../2026-07-03-scopus-probe/):
  1. Sweep Scopus COMPLETE view for the family AF-IDs over an ORIG-LOAD-DATE window.
  2. Drop docs carrying a Scopus pubmed-id (the PubMed lane owns them).
  3. Resolve remaining docs against PubMed: [DOI] esearch when a DOI exists, else an
     ISSN pre-filter (Book: ISBN instead — no ISSN) / unquoted title+author esearch
     fallback for the 13.7% with no DOI (live-measured 2026-08-14, not the ~1%
     originally assumed — see resolve_no_doi). A DOI hit -> drop (reliable); a no-DOI
     (title) hit -> KEEP, flagged with the candidate matched_pmid for curator
     adjudication instead of auto-dismissed (v2.7, #951 Layer 1).
  4. Per-author WCM tagging (afid in the family set) -> match via identity_index.
  5. Upsert via aar_db (source='scopus', external_id=numeric-id|DOI, pmid=NULL).
  6. Re-check: open scopus rows now in PubMed by DOI are resolved out; a no-DOI
     (title) hit instead persists matched_pmid and stays open for adjudication
     (v2.7, #951 Layer 1).

Windowing (in-cluster default): rolling short-lag window (Decision A) — each weekly
run sweeps ORIG-LOAD-DATE over [today-90d, today-14d]. New Scopus authorships surface
within ~1-2 weeks of load; the lag lets Scopus<->PubMed links begin settling before
we write; the re-check resolves out any that later become PubMed-reachable.

Env (never printed): SCOPUS_API_KEY, SCOPUS_INST_TOKEN (inst token REQUIRED — key
alone -> 401), PUBMED_API_KEY (DOI resolution), DB_* (identity roster + sink).

Usage:
  python aar_universe_scopus.py --selftest                 # offline pure-function checks
  python aar_universe_scopus.py --mode rolling --apply     # weekly cron: [today-90d,today-14d]
  python aar_universe_scopus.py --month 2026-05            # dry-run one month (vs probe ranges)
"""
import argparse, calendar, csv, json, os, re, sys, time, unicodedata
from datetime import date, datetime, timedelta

import requests

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from identity_index import (held_json, held_of, single_flag, IdentityIndex, CampusRoster, byline_campuses,  # identity roster(s)
                            CAMPUS_WCM, CAMPUS_ITHACA, venue_fit_enabled,
                            byline_orcid_enabled, bare_orcid)
import aar_db                              # shared authorship_review upsert sink

SCOPUS_SEARCH = "https://api.elsevier.com/content/search/scopus"
SCOPUS_KEY = os.environ.get("SCOPUS_API_KEY")
SCOPUS_TOKEN = os.environ.get("SCOPUS_INST_TOKEN")

# family AF-ID set ships alongside this script in the image (Dockerfile COPY).
DEFAULT_AFID_LIST = os.path.join(os.path.dirname(os.path.abspath(__file__)), "scopus_afids.csv")
ITHACA_AFID_LIST = os.path.join(os.path.dirname(DEFAULT_AFID_LIST), "scopus_afids_cornell_ithaca.csv")

# afid 119027669 "Weill Institute for Neurosciences" is a UCSF entity (no city, added by a
# "Weill" affil-search rather than the home list). Including it would tag UCSF authors as WCM.
EXCLUDE_AFIDS = {"119027669"}

AFID_CHUNK = 40      # >40 AF-ID() OR-clauses per query -> HTTP 400
PAGE = 25            # COMPLETE view caps count at 25/page (26+ -> 400 INVALID_INPUT)
SLEEP = 0.3          # polite Scopus throttle between pages

# ---- inline PubMed E-utilities (avoid importing the PubMed-lane aar_universe) ----
EUTILS = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils"
_PUBMED_API_KEY = os.environ.get("PUBMED_API_KEY")
_PM_SLEEP = 0.12 if _PUBMED_API_KEY else 0.34   # 10 req/s with key, 3/s without
PUBMED_STATS = {"calls": 0, "failures": 0}   # this run; see _pubmed_esearch


def _pubmed_esearch(term, retmax=1):
    """esearch result dict for a PubMed term (throttled, retrying), or None on
    persistent failure — the safe direction: an unresolved DOI/title stays a scopus
    row and is re-checked next run rather than being silently dropped.

    None also means "no match" to every caller, so a persistent failure is counted in
    PUBMED_STATS: a PubMed outage would otherwise look like a run where nothing was in
    PubMed, and queue every work the DOI drop should have removed. run() checks
    pubmed_unreliable() before it writes."""
    PUBMED_STATS["calls"] += 1
    params = {"db": "pubmed", "term": term, "retmax": retmax, "retmode": "json",
              "tool": "reciterdb-aar-scopus", "email": os.environ.get("NCBI_EMAIL", "")}
    if _PUBMED_API_KEY:
        params["api_key"] = _PUBMED_API_KEY
    for attempt in range(5):
        try:
            r = requests.get(f"{EUTILS}/esearch.fcgi", params=params, timeout=60)
            if r.status_code == 200:
                return r.json().get("esearchresult")
            if r.status_code in (429, 500, 502, 503, 504):
                time.sleep(1.5 * (attempt + 1))
                continue
            r.raise_for_status()
        except (requests.RequestException, KeyError, ValueError, TypeError) as e:
            if attempt == 4:
                return _pubmed_failed(term, e)
            time.sleep(1.5 * (attempt + 1))
    return _pubmed_failed(term, "HTTP 429/5xx on every attempt")


def _pubmed_failed(term, why):
    PUBMED_STATS["failures"] += 1
    print(f"      WARNING: PubMed esearch failed after 5 attempts ({why}): {term[:120]}",
          flush=True)
    return None


def reset_pubmed_stats():
    PUBMED_STATS.update(calls=0, failures=0)


def pubmed_unreliable(stats=None):
    """True when this run's persistent PubMed failures pass PUBMED_MAX_FAILURE_RATE
    (default 2%) of its esearch calls, with at least 3 failures so one dropped request
    doesn't skip a week. A lane then skips its upsert: rows that only exist because
    PubMed never answered would land in the curator queue."""
    st = stats or PUBMED_STATS
    try:
        rate = float(os.environ.get("PUBMED_MAX_FAILURE_RATE", "0.02"))
    except ValueError:
        rate = 0.02
    return st["failures"] >= 3 and st["failures"] > rate * max(st["calls"], 1)


def _pubmed_count(term):
    """esearch hit-count for a PubMed term. Returns 0 on any persistent failure or
    malformed response — same safe direction as _pubmed_esearch."""
    j = _pubmed_esearch(term)
    try:
        return int(j["count"]) if j else 0
    except (KeyError, ValueError, TypeError):
        return 0


def _pubmed_pmid(term):
    """esearch matched PMID (int) for a PubMed term, or None whenever there is nothing
    safe to hand back — zero hits, or a malformed/unexpected response (any KeyError/
    ValueError/TypeError) — same failure-safe direction as _pubmed_count: an
    unresolved term stays a scopus row and is re-checked next run rather than being
    matched to something wrong."""
    j = _pubmed_esearch(term)
    try:
        if int(j["count"]) <= 0:
            return None
        idlist = j["idlist"]
        if isinstance(idlist, list) and idlist and str(idlist[0]).isdigit():
            return int(idlist[0])
        return None
    except (KeyError, ValueError, TypeError):
        return None


def doi_in_pubmed(doi):
    """The PubMed PMID this Scopus DOI resolves to via exact "<doi>"[DOI] esearch, or
    None when the DOI is missing or PubMed has no match. Truthiness is unchanged from
    the old bool return — every `if hit:` call site keeps working unmodified — but a
    caller that wants the PMID itself (recheck_open_scopus) now gets it directly
    instead of it being discarded."""
    return _pubmed_pmid(f'"{doi}"[DOI]') if doi else None


def title_in_pubmed(title, author_last=None):
    """Fallback for no-DOI Scopus docs (13.7% of the corpus, not the ~1% originally
    assumed — live-measured 2026-08-14). Deliberately UNQUOTED: NCBI's exact
    quoted-phrase [Title] search is unreliable on long, punctuation-heavy titles
    (live-verified — it reports the phrase 'not found in the phrase index' even with
    punctuation matching byte-for-byte against PubMed's own stored title). Unquoted
    `{title}[ti]` instead ANDs every title word via Automatic Term Mapping
    (live-verified against the case that motivated this: 0 hits quoted, 1 exact hit
    unquoted). Titles alone are not always unique, so AND in the author's surname
    when known — cuts collision risk for shorter or more generic titles at
    negligible cost.

    Returns the matched PMID (int), or None when the title is empty or PubMed has no
    match — same truthiness as the old bool return. This heuristic is NOT reliable
    enough to auto-resolve a row on its own (see run() step 3 / recheck_open_scopus):
    it only ever proposes a candidate matched_pmid for a curator to confirm or
    reject via matched_pmid_verdict."""
    title = (title or "").strip()
    if len(_title_key(title)) < 25:   # too short ever to count (same_title): skip the call
        return None
    term = f"{title}[ti]"
    if author_last:
        term += f" AND {author_last}[au]"
    # Unquoted [ti] ANDs the words in any order, so the first hit is often a different paper
    # that only shares them ("Joints" -> "Total knee arthroplasty in Charcot ... joints").
    # Measured 2026-12-12 on the 400 open title flags: 292 named a PMID whose title was not
    # the doc's. So a hit counts only when its own title is the doc's title (same_title).
    j = _pubmed_esearch(term, retmax=5)
    try:
        ids = [i for i in j["idlist"] if str(i).isdigit()]
    except (KeyError, TypeError):
        return None
    titles = pubmed_titles(ids)
    return next((int(i) for i in ids if same_title(title, titles.get(str(i)))), None)


_TAG = re.compile(r"<[^>]+>")


def _title_key(t):
    return re.sub(r"[^a-z0-9]", "", _TAG.sub("", t or "").lower())


def same_title(a, b):
    """True when two titles are the same once tags, case, spaces and punctuation are gone,
    and long enough to mean it: a short title ("Preface", "Hepatology Highlights", a
    one-word book chapter) names many different works, so it never counts as a twin.
    ponytail: a 25-character floor, not a list of generic titles; revisit if real short
    twins show up in the duplicates queue."""
    ka = _title_key(a)
    return len(ka) >= 25 and ka == _title_key(b)


def pubmed_titles(pmids):
    """pmid (str) -> PubMed title, one esummary call. {} on any failure: no title means
    no twin, the safe direction for a flag a curator would otherwise have to clear."""
    pmids = [str(p) for p in pmids if str(p).isdigit()]
    if not pmids:
        return {}
    params = {"db": "pubmed", "id": ",".join(pmids), "retmode": "json",
              "tool": "reciterdb-aar-scopus", "email": os.environ.get("NCBI_EMAIL", "")}
    if _PUBMED_API_KEY:
        params["api_key"] = _PUBMED_API_KEY
    for attempt in range(3):
        try:
            r = requests.get(f"{EUTILS}/esummary.fcgi", params=params, timeout=60)
            if r.status_code == 200:
                res = r.json().get("result") or {}
                return {p: (res.get(p) or {}).get("title") or "" for p in pmids}
        except (requests.RequestException, ValueError):
            pass
        time.sleep(1.5 * (attempt + 1))
    return {}


def issn_in_pubmed(issn):
    """Does this journal have ANY MEDLINE/PubMed presence at all? Scopus gives ISSNs
    unhyphenated (e.g. '0732183X'); PubMed's [issn] field tag needs NNNN-NNNC (live-
    verified: unhyphenated silently falls through to a useless All-Fields text match,
    hyphenated correctly resolves to the journal). NOT proof a *specific* article is
    indexed — MEDLINE indexing is selective within a journal — only that the venue is
    indexable at all.

    GOTCHA caught live: an unrecognized ISSN doesn't error, it silently falls back to
    an All-Fields free-text search and can return a coincidental non-zero count — a
    fake '9999-9999[issn]' matched 6 unrelated articles via translation
    '"9999-9999"[All Fields]'. So a non-zero count alone isn't enough;
    querytranslation must actually show [Journal] or the "hit" is meaningless.
    Returns None (not False) whenever the ISSN is missing/malformed/unrecognized, so
    callers don't mistake "we can't check" for "confirmed absent".

    CONSEQUENCE, measured 2026-08-28 (issue #157) and left deliberately in place: on
    the open no-DOI backlog this returns True or None but essentially never False, so
    the pre-filter almost never short-circuits. All 21 distinct ISSNs among those rows
    came back either [Journal]-recognized with a non-zero count (14, -> True) or with
    no [Journal] translation at all (7, -> None). Only a venue PubMed recognizes as a
    journal AND holds zero articles for yields False, which is close to an empty set.
    Making "well-formed but unrecognized" mean False WOULD fire on that second group
    and is the safe direction (a False keeps the row open rather than dismissing it),
    but it trades away the guard that this docstring's GOTCHA paragraph exists for.
    That is a deliberate call for a human, not a silent change: don't "fix" this
    without re-reading the gotcha above."""
    hyphenated = _normalize_issn(issn)
    if not hyphenated:
        return None
    j = _pubmed_esearch(f"{hyphenated}[issn]")
    if not j or "[Journal]" not in (j.get("querytranslation") or ""):
        return None  # not recognized as a journal ISSN — don't trust the count
    try:
        return int(j["count"]) > 0
    except (KeyError, ValueError, TypeError):
        return None


def isbn_in_pubmed(isbns):
    """Does PubMed/NLM have a catalog record for this book, by any of its ISBNs (Scopus
    gives several — print/ebook editions)? Unlike [issn], PubMed's [ISBN] tag doesn't
    silently fall back to an All-Fields text match on an unrecognized value (live-
    verified: a garbage 10-digit ISBN correctly comes back with an empty
    querytranslation match and phrasesnotfound, not a coincidental hit) — still checked
    defensively here to match the [issn] guard's spirit, in case that holds only for
    the specific cases tested. Tries each ISBN in turn, first hit wins; returns False
    (not None) when nothing hits or none were supplied — resolve_no_doi falls through
    to the title search either way, same as an unconfirmable ISSN."""
    for isbn in isbns or []:
        isbn = (isbn or "").strip()
        if not isbn:
            continue
        j = _pubmed_esearch(f"{isbn}[ISBN]")
        if j and "[ISBN]" in (j.get("querytranslation") or ""):
            try:
                if int(j["count"]) > 0:
                    return True
            except (KeyError, ValueError, TypeError):
                pass
        time.sleep(_PM_SLEEP)
    return False


def resolve_no_doi(title, author_last, pub_type, issn, isbns=None):
    """Best-effort PubMed resolution for a DOI-less doc. Returns the matched PMID
    (int) or None — truthiness unchanged from the old bool return, so every
    `if hit:` call site keeps working unmodified.
    - Book: isbn_in_pubmed is no longer consulted here (v2.7) — it can only confirm
      presence, not hand back a PMID, and a bare True is not a valid value for the new
      matched_pmid BIGINT column. A live probe (2026-08-14, n=26) found ISBN alone used
      to resolve 3.8% of books that title missed (together 11.5%); that 3.8% is the
      accepted cost of requiring an actual PMID to persist. `isbns` is still accepted
      (both call sites pass it) but unused, for signature stability. Book now falls
      through to the title search exactly like every other pub_type: both of
      resolve_no_doi's hit-producing return statements are title_in_pubmed(...) — the
      ISSN pre-filter below is the only other branch, and it only ever short-circuits
      to None.
    - Non-Book: an ISSN-has-any-presence check is a cheap, high-confidence early exit
      when the whole journal has zero PubMed footprint — a title search would almost
      certainly miss too. Only short-circuits (to None) on a *confirmed* False;
      unknown/malformed ISSN (None) falls through same as no ISSN at all.
    - Falls through to the title+author search otherwise (MEDLINE indexing is
      selective even within an indexed journal, so journal-level presence alone
      isn't sufficient)."""
    if pub_type == "Book":
        return title_in_pubmed(title, author_last)
    if issn and issn_in_pubmed(issn) is False:
        return None
    return title_in_pubmed(title, author_last)


# ---- tiny local helpers -----------------------------------------------------
def _normalize_issn(issn):
    """Scopus gives ISSN unhyphenated (e.g. '0732183X'); PubMed's [issn] tag and the
    authorship_review.issn column both want hyphenated NNNN-NNNC. Returns None for
    anything that is neither (missing/malformed — stored as NULL rather than guessed
    at).

    IDEMPOTENT, and that is load-bearing: recheck_open_scopus() feeds the ALREADY-
    hyphenated stored column value back through resolve_no_doi -> issn_in_pubmed ->
    here. Normalizing only the 8-char form made that second pass fail the length test
    and return None, so the ISSN pre-filter silently no-op'd for EVERY stored row —
    the column shipped by #137/#138 could never once have changed a recheck decision.
    Live-verified 2026-08-28 (issue #157): issn_in_pubmed('0890-9091') returned None
    with no network call, while the raw '08909091' returned True."""
    issn = (issn or "").strip().upper()
    if len(issn) == 9 and issn[4] == "-":
        return issn
    return f"{issn[:4]}-{issn[4:]}" if len(issn) == 8 else None


def _extract_isbns(entry):
    """Scopus packs multiple ISBNs (print/ebook editions) into prism:isbn as a list
    holding ONE dict whose '$' is itself a bracketed comma-separated string —
    e.g. '[9781609136826, 9781469879918]' — not a real JSON array of separate
    values. Live-verified against a real Book doc, 2026-08-14; unpacked here
    rather than trusted as-is.

    _build_row stores the result comma-joined in authorship_review.isbn; recheck_open_
    scopus splits it back on ',' — hence no comma inside an individual ISBN."""
    out = []
    for item in _as_list(entry.get("prism:isbn")):
        s = (item.get("$", "") if isinstance(item, dict) else str(item or "")).strip()
        if s.startswith("[") and s.endswith("]"):
            s = s[1:-1]
        out.extend(p.strip() for p in s.split(",") if p.strip())
    return out


def _position_label(i, n):
    return "first" if i == 0 else "last" if i == n - 1 else "middle"


def _trunc(s, n):
    return s[:n] if isinstance(s, str) and len(s) > n else s


# A candidate's `title` (identity.primaryTitle) is published for the card to show beside
# the department ("Cornell Tech · Graduate Research Assistant"): whitespace collapsed, cut
# to CANDIDATE_TITLE_MAX, and present only when the record has one. It is display text,
# NOT a drift field (aar_report_changed_picks._DRIFT_CAND_FIELDS leaves it out on
# purpose): a stored row without the key is not stale, so its arrival rewrites nothing by
# itself and an open row picks it up the next time a lane or a reconcile writes it.
CANDIDATE_TITLE_MAX = 80


def candidate_title(c):
    """The candidate's title as `_compact` stores it, or None when there is none."""
    t = c.get("title")
    if not isinstance(t, str) or not t.strip():
        return None
    return " ".join(t.split())[:CANDIDATE_TITLE_MAX]


def _compact(cands):
    keep = ("cwid", "name", "name_source", "name_n", "person_type", "dept", "given_match",
            "affil_dept_match", "cohort_size", "confidence", "years_after_wcm")
    # `campus` only when a candidate carries one (Cornell): a WCM entry keeps its exact
    # pre-campus bytes, and PM spreads each entry as an opaque object, so the extra key
    # rides through to the card untouched. `venue_fit` (v3.14) by the same rule: present
    # only on a candidate the fit table scored, and 0.0 is a score. `orcid_match` (v3.15)
    # likewise: present, true or false, only on a row whose byline ORCID found somebody.
    # `orcid_source` (AAR_BYLINE_ORCID_WCM) only on the matched person, and only when the
    # matcher gave one: which list the iD came from. PM reads it off the first candidate.
    def extra(c):
        out = {"campus": c["campus"]} if c.get("campus") else {}
        if c.get("venue_fit") is not None:
            out["venue_fit"] = c["venue_fit"]
        if c.get("netid_years_after"):
            out["netid_years_after"] = c["netid_years_after"]
        if "orcid_match" in c:
            out["orcid_match"] = bool(c["orcid_match"])
        if c.get("orcid_added"):
            out["orcid_added"] = True       # only the ORCID put them here: top_orcid_match 2
        if c.get("orcid_source"):
            out["orcid_source"] = c["orcid_source"]
        if c.get("affil_college_match"):
            out["affil_college_match"] = True   # identity_index._college_match
        title = candidate_title(c)
        if title:
            out["title"] = title
        return out
    return [dict({k: c.get(k) for k in keep}, **extra(c)) for c in cands]


def top_orcid_match(top):
    """authorship_review.top_orcid_match for a top candidate (v3.15): 1 when they are the
    person the byline ORCID is on file for, NULL when the row has no ORCID or it found
    nobody (no candidate carries the key). 0 cannot come out of the matcher, which ranks
    the ORCID's person first; it is what a list re-ordered some other way would store."""
    if not top or "orcid_match" not in top:
        return None
    # 2 = the ORCID's person, and only the ORCID put them on the list (no name match).
    return 2 if top["orcid_match"] and top.get("orcid_added") else int(bool(top["orcid_match"]))


def _pub_year(entry):
    """Publication year from Scopus `prism:coverDate` ('2026-05-10'), for the matcher's
    temporal-plausibility penalty (issue #159). This IS the paper's own date on this
    lane — unlike the PubMed lane, where the stored `entrez_date` is the NCBI index
    date and the publication year comes from the record's Journal PubDate instead."""
    cover = entry.get("prism:coverDate") or ""
    return int(cover[:4]) if cover[:4].isdigit() else None


def _as_list(v):
    return v if isinstance(v, list) else [] if v is None else [v]


# ---- family AF-ID set -------------------------------------------------------
def load_family_afids(path=DEFAULT_AFID_LIST):
    fam = set()
    with open(path, newline="") as fh:
        for row in csv.DictReader(fh):
            a = (row.get("afid") or "").strip()
            if a and a not in EXCLUDE_AFIDS:
                fam.add(a)
    if not fam:
        raise RuntimeError(f"no afids loaded from {path}")
    return fam


# ---- Scopus search ----------------------------------------------------------
def _scopus_get(query, start):
    headers = {"X-ELS-APIKey": SCOPUS_KEY, "X-ELS-Insttoken": SCOPUS_TOKEN,
               "Accept": "application/json"}
    params = {"query": query, "view": "COMPLETE", "count": PAGE, "start": start}
    for attempt in range(5):
        try:
            r = requests.get(SCOPUS_SEARCH, headers=headers, params=params, timeout=60)
            if r.status_code == 200:
                return r.json()
            if r.status_code in (429, 500, 502, 503, 504):
                time.sleep(2 * (attempt + 1))
                continue
            r.raise_for_status()
        except requests.RequestException:
            if attempt == 4:
                raise
            time.sleep(2 * (attempt + 1))
    raise RuntimeError("Scopus search failed after retries")


def own_entry(entries, ext):
    """The search result that IS the row's document, for a replay that queries by DOI.

    A DOI is not unique in Scopus: the chapters of a book often share one, so DOI(x)
    can return many records in no stable order. Taking the first one replays a
    different document's author list. Prefer the record whose EID is the row's stored
    external_id; with no stored id, or none matching, fall back to the first record
    (the old behaviour) only when it is the only one."""
    entries = [e for e in entries or [] if "error" not in e]
    if ext:
        for e in entries:
            if str(e.get("eid") or "").replace("2-s2.0-", "") == str(ext):
                return e
    return entries[0] if len(entries) == 1 else None


def _chunks(seq, n):
    seq = list(seq)
    for i in range(0, len(seq), n):
        yield seq[i:i + n]


def build_query(afids, aft, bef):
    clause = " OR ".join(f"AF-ID({a})" for a in afids)
    return f"({clause}) AND ORIG-LOAD-DATE AFT {aft} AND ORIG-LOAD-DATE BEF {bef}"


def sweep(family, aft, bef, progress=True):
    """All family docs in the ORIG-LOAD-DATE window, deduped by EID across AF-ID chunks."""
    by_eid = {}
    for ci, chunk in enumerate(_chunks(sorted(family), AFID_CHUNK), 1):
        query = build_query(chunk, aft, bef)
        start = 0
        while True:
            res = _scopus_get(query, start).get("search-results", {})
            entries = res.get("entry", []) or []
            if len(entries) == 1 and "error" in entries[0]:
                break                                    # empty result set
            for e in entries:
                if e.get("eid"):
                    by_eid[e["eid"]] = e
            total = int(res.get("opensearch:totalResults", 0) or 0)
            start += PAGE
            if start >= total or not entries:
                break
            time.sleep(SLEEP)
        if progress:
            print(f"  chunk {ci}: {len(chunk)} afids -> {len(by_eid)} docs so far", flush=True)
    return list(by_eid.values())


# ---- parsing ----------------------------------------------------------------
def _numeric_scopus_id(eid):
    """'2-s2.0-105037523511' -> '105037523511' (EID minus the '2-s2.0-' prefix)."""
    return eid.split("-s2.0-")[-1] if eid else None


def _container_doi(doi, pub_type):
    """Book-chapter DOIs look like '10.1201/9781003735878-24' -> base '...9781003735878'."""
    if not doi or not pub_type or "chapter" not in pub_type.lower():
        return None
    m = re.match(r"^(.*)-\d+$", doi)
    return m.group(1) if m else None


def _affil_names(entry):
    """afid -> 'AffilName, City' from the doc-level affiliation array (COMPLETE view)."""
    out = {}
    for af in _as_list(entry.get("affiliation")):
        aid = af.get("afid")
        if aid:
            out[aid] = ", ".join(x for x in (af.get("affilname"),
                                             af.get("affiliation-city")) if x)
    return out


def wcm_authorships(entry, family, yield_to=frozenset()):
    """Yield (i, n, author-for-matcher, family_hits) for authors whose afid is in `family`.

    An author who also carries an afid in `yield_to` is skipped: the lane owning that
    family writes the row. author_key has no campus in it, so without this a dual-afid
    author would be upserted by both lanes and the later one would overwrite the pick.

    `authid` and `orcid` are the author entry's own identifiers (v3.15): the COMPLETE
    view always carries the Scopus author id and sometimes an ORCID. Read here, stored
    only when the run captures them (`run`, AAR_BYLINE_ORCID)."""
    authors = _as_list(entry.get("author"))
    affil = _affil_names(entry)
    n = len(authors)
    for i, au in enumerate(authors):
        afids = [d.get("$") for d in _as_list(au.get("afid")) if d.get("$")]
        hits = [a for a in afids if a in family]
        if not hits or any(a in yield_to for a in afids):
            continue
        yield i, n, {
            "last": au.get("surname"), "fore": au.get("given-name"),
            "initials": au.get("initials"),
            "affiliations": [affil[a] for a in afids if a in affil],
            "afids": afids,
            "authid": au.get("authid"), "orcid": bare_orcid(au.get("orcid")),
        }, hits


def _authors_json(entry):
    """Simplified {given,surname} list of EVERY author on the document (not just the
    WCM-matched one) — the Scopus Search API COMPLETE view already returns this full
    array (entry.get("author")); _build_row() previously discarded everyone but the
    one WCM author, leaving curators no way to see the paper's byline the way a PubMed
    row's PMID link shows it. Scopus-internal fields (@seq/afid) are dropped — this is
    a curator-facing display list, not a re-parseable structure. Always a JSON array
    string, never null, even when the document has no author field."""
    return json.dumps([
        {"given": a.get("given-name"), "surname": a.get("surname")}
        for a in _as_list(entry.get("author"))
    ])


def _build_row(entry, i, n, author, top, cands, run_ts, dup_map=None):
    doi = entry.get("prism:doi")
    sid = _numeric_scopus_id(entry.get("eid"))
    dedup = doi or sid          # author_key identity: DOI-first, stable across Scopus record merges
    pub_type = entry.get("subtypeDescription")
    cohort = top.get("cohort_size") if top else None
    # dup_flag/dup_reason: heads-up "already added as ExternalArticle" signal, joined
    # by DOI against reciterdb.external_article (aar_db.dup_flags_by_doi, batched once
    # per run() call, not per row — see that function's docstring) and then narrowed to
    # THIS authorship's own candidates, so a co-author's already-added authorship never
    # flags this one (issue #158). Live 409 at Accept/Assign time (Publication Manager)
    # remains the final same-day-race check.
    dup_uid = aar_db.dup_uid_for_authorship(dup_map, doi, top, cands)
    return {
        "source": "scopus", "pmid": None,
        # numeric Scopus record id -> the PM Accept builds articleId "SCOPUS:<external_id>"
        # and the "Scopus record" link. The DOI lives in `doi`; author_key stays DOI-first.
        "external_id": _trunc(sid or doi, 96),
        "author_key": _trunc(f"scopus:{dedup}:{i}", 160),
        "pub_type": _trunc(pub_type, 40),
        "container_id": _container_doi(doi, pub_type),
        "author_position": i + 1, "author_position_label": _position_label(i, n),
        "wcm_author": _trunc(_byline_name(author), 255),
        "author_affiliation": " | ".join(author.get("affiliations") or []),
        # v3.15: set on the author by run() only when AAR_BYLINE_ORCID is on, else NULL.
        "byline_orcid": author.get("byline_orcid"),
        "byline_scopus_authid": _trunc(author.get("byline_scopus_authid"), 20),
        "entrez_date": entry.get("prism:coverDate"),   # Scopus has no entrez date; coverDate ~ recency
        "title": entry.get("dc:title"),
        "journal": _trunc(entry.get("prism:publicationName"), 512),
        "issn": _normalize_issn(entry.get("prism:issn") or entry.get("prism:eIssn")),
        # comma-joined (books carry several — print/ebook editions); NULL when absent.
        # Book-like types are ISBN-keyed and carry no ISSN at all, so this is the only
        # venue identifier they ever have — see recheck_open_scopus.
        "isbn": _trunc(",".join(_extract_isbns(entry)), 128) or None,
        "doi": _trunc(doi, 255),
        "authors_json": _authors_json(entry),
        "classification": "absent",                    # no PMID -> production never scored it
        "top_cwid": top["cwid"] if top else None,
        "top_name": _trunc(top["name"], 255) if top else None,
        "top_person_type": _trunc(top["person_type"], 64) if top else None,
        "top_dept": _trunc(top["dept"], 255) if top else None,
        "top_fg_score": None, "top_io_score": None,    # scopus rail shows neither
        "top_confidence": top["confidence"] if top else None,
        "top_years_after_wcm": top.get("years_after_wcm") if top else None,
        # v3.14: the top candidate's department/venue fit, NULL when the matcher had
        # none to give (feature off, WCM candidate, venue or department unknown).
        "top_venue_fit": top.get("venue_fit") if top else None,
        "top_orcid_match": top_orcid_match(top),
        "top_cohort_size": cohort,
        "top_given_match": top["given_match"] if top else None,
        "top_affil_match": int(bool(top["affil_dept_match"])) if top else None,
        "n_candidates": len(cands), "single_candidate": single_flag(top),
        "candidate_cwids_json": json.dumps(_compact(cands)),
        "held_candidates_json": held_json(cands, _compact),
        "dup_flag": int(bool(dup_uid)),
        "dup_reason": (f"Already added as ExternalArticle for {dup_uid} (DOI match)"
                       if dup_uid else None),
        # v2.7 (#951 Layer 1): a title-heuristic hit at ingest (run() step 3) stashes
        # the candidate PMID on the doc as "_matched_pmid" instead of dropping it;
        # source is always 'title' here -- a DOI hit never reaches _build_row at all
        # (dropped before a row is built), and 'scopus' is reserved for a future
        # producer-native Scopus pubmed-id write.
        "matched_pmid": entry.get("_matched_pmid"),
        "matched_pmid_source": "title" if entry.get("_matched_pmid") else None,
        "matched_pmid_at": run_ts if entry.get("_matched_pmid") else None,
        "status": "open", "first_seen": run_ts,
        "last_checked": run_ts, "last_refreshed": run_ts,
    }


# ---- re-check open scopus rows ----------------------------------------------
def recheck_open_scopus(run_ts, source="scopus"):
    """Open scopus rows now PubMed-reachable are handled two different ways, by DOI
    when present, else delegated to resolve_no_doi (ISSN dead-journal pre-filter /
    title fallback — same logic ingest uses). A DOI hit is a reliable, unambiguous
    match: dismissed exactly as before this migration, plus matched_pmid/
    matched_pmid_source='doi' now persisted alongside the note. A no-DOI (title) hit is
    NOT dismissed — the title heuristic is not reliable enough to auto-resolve a row on
    its own (the whole point of #951 Layer 1: persist the candidate PMID and let a
    curator adjudicate matched_pmid_verdict, instead of the row silently vanishing) —
    only matched_pmid/matched_pmid_source='title'/matched_pmid_at are set; status and
    note are left untouched. The PubMed lane will surface a DOI-hit row's canonical
    version if it is still orphaned there. Guarded on status='open' so a curator's
    accept/reject is never clobbered. (No dedicated 'resolved' ENUM value; dismissed +
    an auto note is the removal-from-queue state for the DOI path — the title path
    instead stays open with matched_pmid set, awaiting a verdict.)

    `matched_pmid IS NULL` in the SELECT excludes two kinds of row on purpose: one
    already flagged by a prior recheck and awaiting a curator's verdict (re-running the
    title heuristic on it would waste an esearch call and could overwrite a value
    mid-review), and one a curator has already set matched_pmid_verdict='distinct' on
    (a verdict only ever sits on a non-NULL matched_pmid) — the producer must never
    re-flag either kind.

    `issn`/`isbn` reach the backlog two ways: rows upserted after each column shipped
    already have it; older rows stay NULL until their next producer refresh re-upserts
    them. The recurring cron's INGEST sweep (sweep()/run(), NOT this function) only
    covers a recent ORIG-LOAD-DATE window, so rows from the 2026-07-05 --mode initial
    five-year backfill are never revisited by it — they need
    update/targeted_authors_backfill.py, which looks each document up by its stored
    doi/external_id and fills the columns in place (see issue #157). This function has
    no such gap: its own SELECT is source='scopus' AND status='open' (now also
    matched_pmid IS NULL) with no date filter, so it sweeps every open row regardless
    of ingest vintage.

    ISBN is passed for every pub_type, exactly as at ingest; resolve_no_doi no longer
    consults it at all (v2.7 — see that function's docstring).

    `source` lets the OpenAlex lane (aar_universe_openalex.py) run this same recheck
    over its own open rows, which carry the same pmid-less shape; the default keeps
    this lane's behaviour unchanged."""
    from sqlalchemy import text
    eng = aar_db.engine()
    with eng.connect() as c:
        rows = c.execute(text(
            "SELECT author_key, doi, title, wcm_author, pub_type, issn, isbn FROM authorship_review "
            "WHERE source=:src AND status='open' AND matched_pmid IS NULL"),
            {"src": source}).mappings().all()
    dismissed, flagged = 0, 0
    for r in rows:
        if r["doi"]:
            hit = doi_in_pubmed(r["doi"])
            if hit:
                with eng.begin() as c:
                    c.execute(text(
                        "UPDATE authorship_review SET status='dismissed', resolved_at=:ts, "
                        "matched_pmid=:p, matched_pmid_source='doi', matched_pmid_at=:ts, "
                        "note=CONCAT('auto: now in PubMed (', :d, ') PMID ', :p) "
                        "WHERE author_key=:k AND status='open'"),
                        {"ts": run_ts, "d": r["doi"], "p": hit, "k": r["author_key"]})
                dismissed += 1
        else:
            author_last = (r["wcm_author"] or "").split()[-1] if r["wcm_author"] else None
            hit = resolve_no_doi(r["title"], author_last, r["pub_type"], r["issn"],
                                 (r["isbn"] or "").split(","))
            if hit:
                with eng.begin() as c:
                    c.execute(text(
                        "UPDATE authorship_review SET matched_pmid=:p, "
                        "matched_pmid_source='title', matched_pmid_at=:ts "
                        "WHERE author_key=:k AND status='open' AND matched_pmid IS NULL"),
                        {"ts": run_ts, "p": hit, "k": r["author_key"]})
                flagged += 1
        time.sleep(_PM_SLEEP)
    return dismissed, flagged


# ---- driver -----------------------------------------------------------------
def replay_author(entry, position, idx):
    """(author block, index to rank it against) for the author at 0-based `position` of
    a re-fetched document, or None. For the replay tools: the row does not store which
    lane wrote it, so the two sweeps' own afid rule recovers it -- WCM first, then
    Ithaca yielding dual-afid authors to WCM (`wcm_authorships` yield_to). An Ithaca-lane
    author is ranked against the Ithaca roster alone, as that lane's `run` ranks them
    (`_roster`); with no Ithaca roster to hand the answer is None, never a WCM ranking
    of a Cornell author. Before this the replays knew only the WCM family, so every
    Ithaca-lane row was reported unresolvable (3,627 on 2026-12-01)."""
    wcm, ithaca = load_family_afids(), load_family_afids(ITHACA_AFID_LIST)
    for _i, _n, au, _hits in wcm_authorships(entry, wcm):
        if _i == position:
            return au, idx
    ith_idx = idx if getattr(idx, "campus", None) == CAMPUS_ITHACA else getattr(idx, "ithaca", None)
    if ith_idx is not None:
        for _i, _n, au, _hits in wcm_authorships(entry, ithaca, wcm):
            if _i == position:
                return au, ith_idx
    return None


def _roster(campus):
    """The WCM lane matches against BOTH campuses, picked per author (`_campuses`); the
    Ithaca lane only ever sees authors with no WCM afid, so it keeps the one roster."""
    return CampusRoster.load() if campus == CAMPUS_WCM else IdentityIndex.load(campus=campus)


def _campuses(au, ithaca_family):
    """Campuses for a WCM-lane author: WCM always (the author carries a WCM afid -- that
    is how the lane picked them), plus Cornell when the author ALSO carries an Ithaca
    afid or an affiliation clause names Ithaca. The afid term is needed, not belt-and-
    braces: several Ithaca afids' canonical names ("Cornell University College of
    Engineering") carry no Ithaca marker unless Scopus appends the city, and the
    classifier reads such a name as the ambiguous-Cornell WCM default. Dual-afid authors
    are the WCM lane's alone (`wcm_authorships` yield_to), so this is the one place they
    can be offered both campuses."""
    out = {CAMPUS_WCM} | byline_campuses(au["affiliations"])
    if ithaca_family & set(au.get("afids") or ()):
        out.add(CAMPUS_ITHACA)
    return out


def load_venue_lookup():
    """The venue -> subfield lookup for this run (venue_fit.load_venue_lookup), or None
    when there is no venue term to compute: AAR_VENUE_FIT is not "on", or the lookup
    could not be read. Loaded once per run and handed to `stored_venue_subfield` per document.

    A failure here is logged and returns None, never raised: without the lookup every
    document's subfield is None, the matcher adds no term, and the lane writes what it
    wrote before the feature existed."""
    if not venue_fit_enabled():
        return None
    try:
        import venue_fit
        with aar_db.engine().connect() as c:
            lookup = venue_fit.load_venue_lookup(c)
        print(f"      venue fit: {len(lookup)} venues have a category", flush=True)
        return lookup
    except Exception as e:                                       # noqa: BLE001
        print(f"      WARNING: venue lookup unavailable ({type(e).__name__}: {e}); "
              f"matching without the venue term", flush=True)
        return None


def stored_venue_subfield(lookup, issn, journal):
    """The Science-Metrix subfield of a document's venue, or None.

    Resolved from the two values the row STORES -- the normalised ISSN and the journal
    title cut to its column width, exactly as `_build_row` writes them -- and not from the
    raw API fields, because the fit table's training rows (venue_fit.load_dept_fit) and
    backfill_venue_fit.py can only ever read the stored pair. One document must resolve
    to one subfield from all three."""
    if not lookup:
        return None
    import venue_fit
    return venue_fit.subfield_for(lookup, _normalize_issn(issn), _trunc(journal, 512))


# ---- byline ORCID (v3.15) -----------------------------------------------------
OPENALEX_DOI_BATCH = 50      # DOIs per filter=doi:a|b|... call
_DOI_UNSAFE = re.compile(r"[,|&\s]")   # would break, or widen, the OpenAlex filter


def _fold(s):
    """Lowercase, accents stripped, everything else kept: byline names compared as text."""
    s = unicodedata.normalize("NFKD", str(s or ""))
    return "".join(ch for ch in s if not unicodedata.combining(ch)).lower()


def _byline_name(author):
    """The byline name as `_build_row` stores it in wcm_author."""
    return (" ".join(x for x in (author.get("fore"), author.get("last")) if x)
            or author.get("initials") or author.get("last"))


_NAME_SPLIT = re.compile(r"[\s.]+")
_HYPHENS = re.compile(r"[-\u2010\u2011\u2013]")


def _name_parts(name):
    """(surname words, first initial) of a byline name, folded. 'Given Last' gives the
    last word, 'Last, Given' the part before the comma; a hyphenated surname gives each
    half, so 'Smith' and 'Smith-Jones' share a word. The initial is '' when the name is
    a surname alone."""
    last, comma, given = _fold(name).partition(",")
    if comma:
        words, given = _NAME_SPLIT.split(last), _NAME_SPLIT.split(given)
    else:
        toks = [t for t in _NAME_SPLIT.split(last) if t]
        words, given = toks[-1:], toks[:-1]
    words = {w for t in words for w in _HYPHENS.split(t) if w}
    return words, "".join(given)[:1]


def pick_byline_orcid(authorships, index, name):
    """The ORCID OpenAlex attaches to one byline author, or None.

    `authorships` is the work's list of (byline name, bare ORCID or None) in byline
    order, `index` the row's 0-based byline position and `name` its stored byline name
    (wcm_author). An author is the row's when the surname agrees as a WHOLE word and the
    first initial agrees too: 'Li' is not inside 'Alice Chen' or 'Yang Liu', and 'Li
    Wang' is not 'Hao Wang'. The author at `index` when that holds; otherwise the ONE
    author it holds for; otherwise nothing. OpenAlex and Scopus do not always agree on
    the author count, so the position alone is never trusted, and a row name with no
    given name or initial is never matched. The 2026-11-17 measurement (ReCiter Research
    scripts/byline_orcid_measure.py) used a looser surname-substring form of this rule."""
    surname, initial = _name_parts(name)
    if not surname or not initial or not authorships:
        return None
    hits = []
    for k, (their_name, _o) in enumerate(authorships):
        theirs, their_initial = _name_parts(their_name)
        if surname & theirs and their_initial == initial:
            hits.append(k)
    if index in hits:
        k = index
    elif len(hits) == 1:
        k = hits[0]
    else:
        return None
    return authorships[k][1] or None


def openalex_authorships(dois, get=None):
    """lower-cased DOI -> [(byline name, bare ORCID or None), ...] for the DOIs OpenAlex
    knows, in batches of OPENALEX_DOI_BATCH (filter=doi:a|b|..., select=doi,authorships).
    A DOI carrying a comma, pipe, ampersand or whitespace is never sent.

    FAIL-NEUTRAL. Any failure -- no network, a 4xx, a response that is not what it
    should be -- is printed and ends the lookup: the DOIs already answered are returned,
    the rest are simply absent, and the caller stores NULL for them. It never raises, so
    it can never fail a lane. It stops at the first failed batch rather than retrying
    the remainder into the same outage (`_openalex_get` has already retried five times).

    `get` is the request function, for the selftest; by default the OpenAlex lane's own
    `_openalex_get`, so the mailto convention and the retry policy are that lane's."""
    dois = sorted({d.lower() for d in dois if d and not _DOI_UNSAFE.search(d)})
    out = {}
    try:
        if get is None:
            from aar_universe_openalex import _openalex_get as get, SLEEP as pause
        else:
            pause = 0
        for i in range(0, len(dois), OPENALEX_DOI_BATCH):
            batch = dois[i:i + OPENALEX_DOI_BATCH]
            j = get({"filter": "doi:" + "|".join(batch), "select": "doi,authorships",
                     "per-page": OPENALEX_DOI_BATCH})
            for w in j.get("results") or []:
                doi = (w.get("doi") or "").lower().replace("https://doi.org/", "")
                out[doi] = [(a.get("raw_author_name")
                             or (a.get("author") or {}).get("display_name") or "",
                             bare_orcid((a.get("author") or {}).get("orcid")))
                            for a in w.get("authorships") or []]
            time.sleep(pause)
    except Exception as e:                                       # noqa: BLE001
        print(f"      WARNING: OpenAlex byline lookup stopped ({type(e).__name__}: {e}); "
              f"{len(out)} of {len(dois)} DOIs answered, the rest keep no ORCID", flush=True)
    return out


def wcm_lane_candidates(idx, au, pub_year, ithaca_family=None, venue_subfield=None,
                        byline_orcid=None, top_k=5):
    """`idx.candidates` for one WCM-lane author -- the producer's call, and the one the
    replay tools (aar_sweep_stale / aar_report_changed_picks) make on a live re-fetch, so
    a replay reaches the same roster(s) the producer did. A `CampusRoster` gets the
    afid-aware campus set; a bare single-campus index (the Ithaca lane, hand-built
    selftest rosters) is called exactly as before.

    `venue_subfield` (`stored_venue_subfield()` for the document) is forwarded
    only when there is one, so with the venue term off the call is the one it always
    was. A `CampusRoster` uses it only for an author the WCM roster offers nobody for
    (see `CampusRoster.candidates`): a list with a WCM candidate on it carries no term.
    `byline_orcid` (the row's byline_orcid) is forwarded the same way. What the roster
    does with it is the roster's rule: with AAR_BYLINE_ORCID alone, the venue term's;
    with AAR_BYLINE_ORCID_WCM as well, WCM and two-campus lists are matched too. Either
    way this lane takes the first candidate as top_cwid and nothing re-sorts the list
    after the matcher, so the person the ORCID is on file for is the row's pick. `top_k` is for
    aar_replay_row.py, which passes None for the whole list; the lanes leave it alone."""
    kw = {}
    if isinstance(idx, CampusRoster):
        if ithaca_family is None:
            ithaca_family = load_family_afids(ITHACA_AFID_LIST)
        kw["campuses"] = _campuses(au, ithaca_family)
    if venue_subfield:
        kw["venue_subfield"] = venue_subfield
    if byline_orcid:
        kw["byline_orcid"] = byline_orcid
    kw["external"] = True          # read only by the name score (AAR_NAME_SCORE)
    return idx.candidates(au["last"], au["fore"], au["initials"], au["affiliations"],
                          top_k=top_k, pub_year=pub_year, **kw)


def run(aft, bef, apply_writes=False, afid_list=DEFAULT_AFID_LIST, recheck=True, idx=None,
        campus=CAMPUS_WCM, venue_lookup=None):
    run_ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    reset_pubmed_stats()
    family = load_family_afids(afid_list)
    # The afid family picks which documents are FETCHED; `campus` picks which roster they
    # are MATCHED AGAINST. They must agree -- an Ithaca sweep scored against the WCM roster
    # turns every surname collision (30% of Ithaca keys, 09-25) into a confident false
    # attribution. Checked on content, not filename.
    wcm_family, ithaca_family = load_family_afids(), load_family_afids(ITHACA_AFID_LIST)
    other = ithaca_family if campus == CAMPUS_WCM else wcm_family
    if family & other:
        raise RuntimeError(f"afid list {afid_list} overlaps the other campus's family "
                           f"for campus {campus!r}: {sorted(family & other)[:5]}")
    # Dual-afid authors belong to the WCM lane (see wcm_authorships).
    yield_to = wcm_family if campus == CAMPUS_ITHACA else frozenset()

    print(f"[1/5] Scopus sweep: {len(family)} family afids, ORIG-LOAD-DATE {aft}..{bef}",
          flush=True)
    docs = sweep(family, aft, bef)
    print(f"      {len(docs)} family docs", flush=True)

    no_pmid = [d for d in docs if not str(d.get("pubmed-id") or "").strip()]
    print(f"[2/5] {len(docs) - len(no_pmid)} carry a Scopus PMID (dropped); "
          f"{len(no_pmid)} no-PMID", flush=True)

    print("[3/5] Resolving no-PMID docs against PubMed (DOI, else title) ...", flush=True)
    scopus_only, resolved, flagged_by_title = [], 0, 0
    for d in no_pmid:
        doi = d.get("prism:doi")
        if doi:
            hit = doi_in_pubmed(doi)
            time.sleep(_PM_SLEEP)
            if hit:
                resolved += 1
                continue
        else:
            authors = _as_list(d.get("author"))
            author_last = authors[0].get("surname") if authors else None
            issn = d.get("prism:issn") or d.get("prism:eIssn")
            isbns = _extract_isbns(d)
            hit = resolve_no_doi(d.get("dc:title"), author_last, d.get("subtypeDescription"), issn, isbns)
            time.sleep(_PM_SLEEP)
            if hit:
                # v2.7 (#951 Layer 1): a title-heuristic hit is too unreliable to
                # auto-drop the doc -- KEEP it and stash the candidate PMID so
                # _build_row can persist matched_pmid for curator adjudication,
                # instead of the row silently vanishing (unchanged: a DOI hit above
                # is reliable enough to still drop outright).
                flagged_by_title += 1
                d["_matched_pmid"] = hit
        scopus_only.append(d)
    print(f"      {resolved} resolved to PubMed by DOI (dropped); {flagged_by_title} title-matched "
          f"(kept, flagged with a candidate PMID for adjudication); {len(scopus_only)} SCOPUS-ONLY",
          flush=True)

    print(f"[4/5] Matching family authorships against the {campus} identity roster ...", flush=True)
    if idx is None:
        idx = _roster(campus)
    if idx.campus != campus:
        raise RuntimeError(f"roster campus {idx.campus!r} != sweep campus {campus!r}")
    # one batched dup-check join over every DOI in this month/window, not a query per
    # row (aar_db.dup_flags_by_doi docstring) — mirrors the "load the roster once"
    # convention already used for idx above.
    dois = {d.get("prism:doi") for d in scopus_only if d.get("prism:doi")}
    dup_map = aar_db.dup_flags_by_doi(dois) if dois else {}
    # Venue term (v3.14): None unless AAR_VENUE_FIT is on. Loaded once, like the roster.
    if venue_lookup is None:
        venue_lookup = load_venue_lookup()
    # Byline identifiers (v3.15): nothing is looked up or stored unless AAR_BYLINE_ORCID
    # is on. Scopus's own ORCID where the author entry has one; otherwise OpenAlex's for
    # the same DOI, asked for once per run for every such author.
    capture = byline_orcid_enabled()
    by_doi = openalex_authorships(
        d.get("prism:doi") for d in scopus_only
        if d.get("prism:doi") and any(not au["orcid"]
                                      for _i, _n, au, _ in wcm_authorships(d, family, yield_to))
    ) if capture else {}
    rows, unmatched, n_openalex = [], 0, 0
    for d in scopus_only:
        subfield = stored_venue_subfield(venue_lookup, d.get("prism:issn") or d.get("prism:eIssn"),
                                  d.get("prism:publicationName"))
        for i, n, au, _ in wcm_authorships(d, family, yield_to):
            if capture:
                au["byline_scopus_authid"] = au["authid"]
                au["byline_orcid"] = au["orcid"] or pick_byline_orcid(
                    by_doi.get((d.get("prism:doi") or "").lower()), i, _byline_name(au))
            cands, _ = wcm_lane_candidates(idx, au, _pub_year(d), ithaca_family, subfield,
                                           au.get("byline_orcid"))
            top = cands[0] if cands else None
            if top is None and not held_of(cands):
                unmatched += 1                         # nothing to assign (v1 skips unmatched)
                continue
            rows.append(_build_row(d, i, n, au, top, cands, run_ts, dup_map=dup_map))
            n_openalex += bool(au.get("byline_orcid") and not au["orcid"])
    print(f"      {len(rows)} matched authorships; {unmatched} unmatched (skipped)", flush=True)
    if venue_lookup is not None:
        print(f"      venue fit: {sum(1 for r in rows if r['top_venue_fit'] is not None)} "
              f"of {len(rows)} rows carry a top_venue_fit", flush=True)
    if capture:
        n_orcid = sum(1 for r in rows if r["byline_orcid"])
        print(f"      byline ORCID: {n_orcid} of {len(rows)} rows carry one "
              f"({n_orcid - n_openalex} from Scopus, {n_openalex} from OpenAlex); "
              f"{sum(1 for r in rows if r['top_orcid_match'])} name the person it is on "
              f"file for", flush=True)

    unreliable = pubmed_unreliable()
    print(f"      PubMed: {PUBMED_STATS['failures']} of {PUBMED_STATS['calls']} esearch calls "
          f"failed", flush=True)
    if apply_writes and unreliable:
        print(f"[5/5] SKIPPED: PubMed failed too often to trust the drops; {len(rows)} rows "
              f"NOT written (PUBMED_MAX_FAILURE_RATE)", flush=True)
    elif apply_writes:
        n = aar_db.upsert(rows)
        print(f"[5/5] upserted {n} scopus authorships -> reciterdb.authorship_review", flush=True)
        if recheck:
            n_dismissed, n_flagged = recheck_open_scopus(run_ts)
            print(f"      re-check: {n_dismissed} open scopus rows resolved out (DOI match), "
                  f"{n_flagged} flagged with a candidate PMID for adjudication (title match)",
                  flush=True)
    else:
        print(f"[5/5] DRY-RUN: {len(rows)} rows NOT written (pass --apply to upsert)", flush=True)

    return {"window": {"aft": aft, "bef": bef}, "family_docs": len(docs),
            "no_pmid": len(no_pmid), "doi_resolved_pubmed": resolved,
            "flagged_by_title": flagged_by_title,
            "scopus_only": len(scopus_only), "matched_rows": len(rows),
            "unmatched": unmatched, "pubmed_calls": PUBMED_STATS["calls"],
            "pubmed_failures": PUBMED_STATS["failures"], "writes_skipped": bool(
                apply_writes and unreliable)}


# ---- windows ----------------------------------------------------------------
def rolling_window(today=None, lag_days=14, span_days=90):
    """Decision A (in-cluster default): sweep ORIG-LOAD-DATE over [today-span_days,
    today-lag_days] (~76-day rolling window, lagged so Scopus<->PubMed links begin
    settling). Weekly cadence; overlapping windows are idempotent via the author_key
    upsert, so a re-run just refreshes the same rows."""
    today = today or date.today()
    aft = (today - timedelta(days=span_days)).strftime("%Y%m%d")
    bef = (today - timedelta(days=lag_days)).strftime("%Y%m%d")
    return aft, bef


def month_window(year, month):
    """(AFT, BEF) YYYYMMDD exclusive bounds spanning the given calendar month."""
    first = date(year, month, 1)
    last = date(year, month, calendar.monthrange(year, month)[1])
    return ((first - timedelta(days=1)).strftime("%Y%m%d"),
            (last + timedelta(days=1)).strftime("%Y%m%d"))


def recurring_month(today=None):
    """One-window-lag: a run in month M sweeps loads of month M-2."""
    today = today or date.today()
    y, m = today.year, today.month - 2
    while m <= 0:
        m += 12
        y -= 1
    return y, m


def month_range(start, end):
    """Inclusive list of (year, month) tuples from start=(y,m) to end=(y,m)."""
    (sy, sm), (ey, em) = start, end
    out, y, m = [], sy, sm
    while (y, m) <= (ey, em):
        out.append((y, m))
        m += 1
        if m > 12:
            m, y = 1, y + 1
    return out


def initial_months(years=5, today=None):
    """Backfill window: monthly slices spanning `years` back to the M-2 lag boundary."""
    ey, em = recurring_month(today)          # newest month we sweep (one-window-lag)
    return month_range((ey - years, em), (ey, em))


def run_backfill(months, apply_writes=False, afid_list=DEFAULT_AFID_LIST, campus=CAMPUS_WCM,
                 recheck=True):
    """Backfill driver: sweep each calendar month once, sharing one identity index (the
    35k-row roster loads once, not per month). The open-row re-check runs ONCE at the end
    (only when applying, and not with --no-recheck). Idempotent per month via the author_key upsert — a run that dies
    partway resumes with `--from <next-month> --to <end-month>`."""
    idx = _roster(campus)
    venue_lookup = load_venue_lookup()       # once for every month, like the roster
    print(f"Backfill: {len(months)} months, {months[0][0]}-{months[0][1]:02d} .. "
          f"{months[-1][0]}-{months[-1][1]:02d}"
          + ("  [APPLY]" if apply_writes else "  [DRY-RUN]"), flush=True)
    agg = {"months": len(months), "family_docs": 0, "scopus_only": 0,
           "matched_rows": 0, "unmatched": 0, "per_month": []}
    for k, (y, m) in enumerate(months):
        aft, bef = month_window(y, m)
        print(f"\n########## {y}-{m:02d}  ({k + 1}/{len(months)}) ##########", flush=True)
        s = run(aft, bef, apply_writes=apply_writes, afid_list=afid_list,
                recheck=recheck and apply_writes and k == len(months) - 1, idx=idx, campus=campus,
                venue_lookup=venue_lookup)
        for key in ("family_docs", "scopus_only", "matched_rows", "unmatched"):
            agg[key] += s[key]
        agg["per_month"].append({"month": f"{y}-{m:02d}", "scopus_only": s["scopus_only"],
                                 "matched_rows": s["matched_rows"]})
    return agg


# ---- self-test (offline: no network / DB) -----------------------------------
def _selftest():
    ok = True

    def check(label, cond):
        nonlocal ok
        ok &= bool(cond)
        print(f"  [{'OK' if cond else '** FAIL'}] {label}")

    check("same_title ignores case, punctuation and tags",
          same_title("Novel genes required for the fitness of Streptococcus pyogenes",
                     "Novel Genes Required for the Fitness of <i>Streptococcus pyogenes</i>."))
    check("same_title refuses a title that only shares words",
          not same_title("Total knee arthroplasty in joints", "Total knee arthroplasty in Charcot and Charcot-like joints."))
    check("same_title refuses short generic titles even when equal",
          not same_title("Hepatology Highlights", "Hepatology Highlights.") and not same_title("Preface", "Preface"))
    check("numeric scopus id strips '2-s2.0-' prefix",
          _numeric_scopus_id("2-s2.0-105037523511") == "105037523511")
    check("container doi derived from book chapter",
          _container_doi("10.1201/9781003735878-24", "Book Chapter") == "10.1201/9781003735878")
    check("container doi is None for an article",
          _container_doi("10.1007/s11940-026-00868-8", "Article") is None)
    check("119027669 (UCSF) excluded from family set",
          "119027669" not in load_family_afids())
    # The Cornell Ithaca AF-IDs ship as their OWN list, read via --afid-list by the
    # env-gated Ithaca lane in run_all.py. They must never be merged into
    # scopus_afids.csv: wcm_authorships() selects an author purely on "carries an afid
    # in the family set", so a merged list would tag every Ithaca author as WCM and
    # would roughly double one Sunday sweep's fetch volume under a single timeout.
    _ithaca = load_family_afids(ITHACA_AFID_LIST)
    check("cornell ithaca afid list parses and carries 35 afids", len(_ithaca) == 35)
    check("cornell ithaca afid list is disjoint from the WCM family set",
          not (_ithaca & load_family_afids(DEFAULT_AFID_LIST)))
    check("isbn_in_pubmed makes no network call for an empty/missing isbn list",
          isbn_in_pubmed([]) is False and isbn_in_pubmed(None) is False)
    check("_extract_isbns unpacks Scopus's bracketed-string-in-a-dict-in-a-list form",
          _extract_isbns({"prism:isbn": [{"$": "[9781609136826, 9781469879918]"}]})
          == ["9781609136826", "9781469879918"])
    check("_extract_isbns returns [] when the doc has no isbn field",
          _extract_isbns({}) == [])
    check("issn_in_pubmed rejects malformed length without a network call",
          issn_in_pubmed("bad") is None)
    check("_normalize_issn hyphenates Scopus's unhyphenated form",
          _normalize_issn("0732183X") == "0732-183X" and _normalize_issn("bad") is None)
    # regression guard for #157: recheck_open_scopus feeds the STORED (already
    # hyphenated) value back in. Re-normalizing used to return None, silently
    # disabling the ISSN pre-filter for every row that had the column populated.
    check("_normalize_issn is idempotent on the stored hyphenated form",
          _normalize_issn("0890-9091") == "0890-9091"
          and _normalize_issn(_normalize_issn("0732183X")) == "0732-183X"
          and _normalize_issn("08909-091") is None)
    check("rolling window spans [today-90d, today-14d]",
          rolling_window(date(2026, 7, 4)) == ("20260405", "20260620"))
    check("rolling window honours custom lag/span",
          rolling_window(date(2026, 7, 4), lag_days=7, span_days=30) == ("20260604", "20260627"))
    check("recurring window is month M-2",
          recurring_month(date(2026, 7, 3)) == (2026, 5)
          and recurring_month(date(2026, 1, 15)) == (2025, 11))
    check("month_window brackets the calendar month exclusively",
          month_window(2026, 5) == ("20260430", "20260601"))
    check("month_range wraps the year boundary",
          month_range((2025, 11), (2026, 2)) == [(2025, 11), (2025, 12), (2026, 1), (2026, 2)])
    check("initial 5y backfill = 61 months, 2021-05 .. 2026-05 (M-2 boundary)",
          initial_months(5, date(2026, 7, 3))[0] == (2021, 5)
          and initial_months(5, date(2026, 7, 3))[-1] == (2026, 5)
          and len(initial_months(5, date(2026, 7, 3))) == 61)

    family = {"60007997"}
    entry = {
        "eid": "2-s2.0-105037523511", "prism:doi": "10.1/x", "subtypeDescription": "Article",
        "dc:title": "T", "prism:publicationName": "J", "prism:coverDate": "2026-05-10",
        "affiliation": [{"afid": "60007997", "affilname": "Weill Cornell Medicine",
                         "affiliation-city": "New York"},
                        {"afid": "99999999", "affilname": "Other U"}],
        "author": [
            {"@seq": "1", "surname": "Smith", "given-name": "Jane", "initials": "J.",
             "afid": [{"$": "60007997"}]},
            {"@seq": "2", "surname": "Doe", "given-name": "John", "afid": [{"$": "99999999"}]},
        ],
    }
    wcm = list(wcm_authorships(entry, family))
    check("exactly one WCM authorship tagged", len(wcm) == 1)
    i, n, au, _ = wcm[0]
    check("WCM author is position 0 (Smith)", i == 0 and au["last"] == "Smith")
    check("WCM affiliation resolved to family affilname",
          any("Weill Cornell" in a for a in au["affiliations"]))

    # ---- byline identifiers (v3.15) ----
    check("an author entry with neither identifier yields None for both",
          au["authid"] is None and au["orcid"] is None)
    _ided = dict(entry, author=[dict(entry["author"][0], authid="57200000001",
                                     orcid="0000-0002-1825-009x"), entry["author"][1]])
    _i2, _n2, _au2, _ = next(wcm_authorships(_ided, family))
    check("wcm_authorships reads the entry's Scopus author id and its ORCID, bare and "
          "upper-cased",
          _au2["authid"] == "57200000001" and _au2["orcid"] == "0000-0002-1825-0097"[:-1] + "X")
    check("bare_orcid strips the URL form and refuses anything that is not an ORCID",
          bare_orcid("https://orcid.org/0000-0002-1825-0097") == "0000-0002-1825-0097"
          and bare_orcid(" 0000-0002-1825-009x ") == "0000-0002-1825-009X"
          and bare_orcid("0000-0002-1825") is None and bare_orcid(None) is None
          and bare_orcid("10000-0002-1825-0097") is None)
    _top0 = {"cwid": "js1", "name": "Jane Smith", "person_type": "Faculty", "dept": "Peds",
             "confidence": 0.9, "cohort_size": 1, "given_match": "full",
             "affil_dept_match": False}
    _off_row = _build_row(_ided, _i2, _n2, _au2, _top0, [_top0], "2026-11-17 00:00:00")
    check("capture off: the row stores neither identifier, whatever the entry carries",
          _off_row["byline_orcid"] is None and _off_row["byline_scopus_authid"] is None)
    _on_row = _build_row(_ided, _i2, _n2, dict(_au2, byline_orcid=_au2["orcid"],
                                               byline_scopus_authid=_au2["authid"]),
                         _top0, [_top0], "2026-11-17 00:00:00")
    check("capture on: the row stores both, and is otherwise the same row",
          _on_row["byline_orcid"] == "0000-0002-1825-009X"
          and _on_row["byline_scopus_authid"] == "57200000001"
          and {k: v for k, v in _on_row.items() if not k.startswith("byline_")}
          == {k: v for k, v in _off_row.items() if not k.startswith("byline_")})

    _oa = [("Jane Q. Smith", "0000-0001-0000-0001"), ("John Doe", None),
           ("Zoë Smith-Jones", "0000-0001-0000-0003"), ("J. Smith", "0000-0001-0000-0004")]
    check("pick_byline_orcid: the author at the row's position, when the surname agrees",
          pick_byline_orcid(_oa, 0, "Jane Smith") == "0000-0001-0000-0001"
          and pick_byline_orcid(_oa, 3, "J. Smith") == "0000-0001-0000-0004")
    check("...an author at that position with no ORCID gives none, not a neighbour's",
          pick_byline_orcid(_oa, 1, "John Doe") is None)
    check("...position off by one (the two sources count authors differently): the one "
          "author with the surname and the first initial",
          pick_byline_orcid(_oa, 1, "Zoe Smith") == "0000-0001-0000-0003"
          and pick_byline_orcid(_oa, 9, "John Doe") is None)
    check("...two authors share surname and initial and the position does not settle it: "
          "nothing",
          pick_byline_orcid(_oa, 1, "Jane Smith") is None)
    check("...the surname is a whole word and the initial must agree, at the position too: "
          "a shifted list never hands over a namesake's or a neighbour's ORCID",
          pick_byline_orcid([("Wei Zhang", None), ("Hao Wang", "0000-0001-0000-0005"),
                             ("Li Wang", "0000-0001-0000-0006")], 1, "Li Wang")
          == "0000-0001-0000-0006"
          and pick_byline_orcid([("Wei Zhang", None), ("Alice Chen", "0000-0001-0000-0005")],
                                1, "Jun Li") is None
          and pick_byline_orcid([("Wei Zhang", None), ("Yang Liu", "0000-0001-0000-0005"),
                                 ("Yi Li", None)], 1, "Yi Li") is None
          and pick_byline_orcid([("Matthew Jones", "0000-0001-0000-0005")], 0, "Jie He") is None
          and pick_byline_orcid([("Julie Chen", "0000-0001-0000-0005")], 7, "J. Li") is None)
    check("...'Last, Given' is read as such, and a surname alone matches nobody",
          pick_byline_orcid([("Yan Liu", "0000-0001-0000-0005"),
                             ("Li, Yi", "0000-0001-0000-0006")], 5, "Yi Li")
          == "0000-0001-0000-0006"
          and pick_byline_orcid(_oa, 0, "Smith") is None)
    check("...no such surname, no name, or no OpenAlex work: nothing",
          pick_byline_orcid(_oa, 0, "Ann Lee") is None and pick_byline_orcid(_oa, 0, "") is None
          and pick_byline_orcid(None, 0, "Jane Smith") is None)

    _sent = []

    def _fake_get(params):
        _sent.append(params)
        return {"results": [{"doi": "https://doi.org/10.1/X", "authorships": [
            {"raw_author_name": "Jane Smith",
             "author": {"display_name": "J Smith",
                        "orcid": "https://orcid.org/0000-0001-0000-0001"}},
            {"author": {"display_name": "John Doe", "orcid": None}}]}]}
    _got = openalex_authorships(["10.1/X", "10.1/x", None, "10.1/a,b", "10.1/a|b", "10.1/a&b",
                                 "10.1/a b"] + [f"10.2/{k}" for k in range(60)], get=_fake_get)
    check("openalex_authorships: unsafe DOIs are never sent, the rest go lower-cased and "
          "deduplicated in batches of 50 with select=doi,authorships",
          [len(p["filter"].split("|")) for p in _sent] == [50, 11]
          and _sent[0]["filter"].startswith("doi:10.1/x|10.2/0|")
          and all(p["select"] == "doi,authorships" and p["per-page"] == 50 for p in _sent)
          and not any(ch in p["filter"][4:] for p in _sent for ch in ", &"))
    check("...and each work comes back as (byline name, bare ORCID) under its lower-cased DOI",
          _got == {"10.1/x": [("Jane Smith", "0000-0001-0000-0001"), ("John Doe", None)]})

    def _down(params):
        if "10.2/9" in params["filter"]:          # sorts last: the second batch
            raise requests.ConnectionError("simulated outage")
        return _fake_get(params)
    import contextlib as _ctx, io as _io
    _buf0 = _io.StringIO()
    with _ctx.redirect_stdout(_buf0):
        _part = openalex_authorships(["10.1/x"] + [f"10.2/{k}" for k in range(60)], get=_down)
        _none = openalex_authorships(["10.1/x"], get=lambda p: {"results": "garbage"})
    check("...a failed batch stops the lookup, keeps what was answered, says so and never "
          "raises; a malformed response likewise",
          set(_part) == {"10.1/x"} and _none == {}
          and _buf0.getvalue().count("WARNING: OpenAlex byline lookup stopped") == 2)
    # run(): nothing is looked up or stored unless AAR_BYLINE_ORCID is on. Scopus's own
    # ORCID wins; an author without one takes OpenAlex's; a failed lookup stores NULL.
    _g = globals()
    _keep = {k: _g[k] for k in ("sweep", "doi_in_pubmed", "openalex_authorships",
                                "load_venue_lookup", "time")}
    _keep_dup, _env_o = aar_db.dup_flags_by_doi, os.environ.pop("AAR_BYLINE_ORCID", None)
    _doc = dict(entry, author=[
        dict(entry["author"][0], authid="57200000001", orcid="0000-0002-1825-0097"),
        {"@seq": "2", "surname": "Doe", "given-name": "John", "authid": "57200000002",
         "afid": [{"$": "60007997"}]}])
    from identity_index import _norm as _nrm

    def _p(given, surname, cwid):
        return {"cwid": cwid, "given": given, "middle": "", "surname": surname,
                "given_norm": _nrm(given), "surname_norm": _nrm(surname), "pref_norm": "",
                "dept": "", "division": "", "program": "", "title": "",
                "person_type": "Faculty", "historical": False, "end_year": None}
    _idx0 = IdentityIndex([_p("Jane", "Smith", "js1"), _p("John", "Doe", "jd2")])
    _asked = []

    class _Quiet:
        sleep = staticmethod(lambda _s: None)

    def _run_rows(lookup):
        _seen = []
        _real_build = _g["_build_row"]
        _g["_build_row"] = lambda *a, **k: _seen.append(_real_build(*a, **k)) or _seen[-1]
        _g["openalex_authorships"] = lookup
        try:
            with _ctx.redirect_stdout(_io.StringIO()) as _o:
                run("x", "y", idx=_idx0)
        finally:
            _g["_build_row"] = _real_build
        return _seen, _o.getvalue()
    try:
        _g["sweep"] = lambda *a, **k: [json.loads(json.dumps(_doc))]
        _g["doi_in_pubmed"] = lambda d: None
        _g["load_venue_lookup"] = lambda: None
        _g["time"] = _Quiet
        aar_db.dup_flags_by_doi = lambda ds: {}
        _from_oa = lambda ds: _asked.append(sorted(ds)) or {
            "10.1/x": [("Jane Smith", "0000-0009-9999-9999"), ("John Doe", "0000-0001-0000-0002")]}
        _rows_off, _out_off = _run_rows(_from_oa)
        _asked_off = list(_asked)
        os.environ["AAR_BYLINE_ORCID"] = "on"
        _rows_on, _out_on = _run_rows(_from_oa)
        _rows_down, _ = _run_rows(lambda ds: {})
    finally:
        _g.update(_keep)
        aar_db.dup_flags_by_doi = _keep_dup
        os.environ.pop("AAR_BYLINE_ORCID", None)
        if _env_o is not None:
            os.environ["AAR_BYLINE_ORCID"] = _env_o
    _volatile = ("byline_orcid", "byline_scopus_authid", "first_seen", "last_checked",
                 "last_refreshed")           # the identifiers, and the run's own clock
    check("run() with AAR_BYLINE_ORCID unset: OpenAlex is never asked and both columns are "
          "NULL on every row",
          _asked_off == [] and len(_rows_off) == 2 and "byline ORCID" not in _out_off
          and all(r["byline_orcid"] is None and r["byline_scopus_authid"] is None
                  for r in _rows_off))
    check("run() with it on: Scopus's own ORCID is kept over OpenAlex's, the author without "
          "one takes OpenAlex's at the same byline position, and both carry their authid",
          [(r["byline_orcid"], r["byline_scopus_authid"]) for r in _rows_on]
          == [("0000-0002-1825-0097", "57200000001"), ("0000-0001-0000-0002", "57200000002")]
          and _asked == [["10.1/x"]]
          and "byline ORCID: 2 of 2 rows carry one (1 from Scopus, 1 from OpenAlex)" in _out_on)
    check("...and the rows are otherwise the ones written with capture off",
          [{k: v for k, v in r.items() if k not in _volatile} for r in _rows_on]
          == [{k: v for k, v in r.items() if k not in _volatile} for r in _rows_off])
    check("...OpenAlex answering nothing leaves that ORCID NULL and the row written",
          [(r["byline_orcid"], r["byline_scopus_authid"]) for r in _rows_down]
          == [("0000-0002-1825-0097", "57200000001"), (None, "57200000002")])
    # The ORCID match (v3.15): run() hands the captured ORCID to the matcher, and the row
    # stores who it found. Two Cornell Does; the byline spells out John, the ORCID is on
    # file for Jordan.
    from identity_index import orcid_map as _omap
    _cu = [dict(_p("John", "Doe", "jd_c"), campus=CAMPUS_ITHACA, person_type="Cornell Faculty"),
           dict(_p("Jordan", "Doe", "jo_c"), campus=CAMPUS_ITHACA, person_type="Cornell Faculty")]
    _ith_o = IdentityIndex(_cu, campus=CAMPUS_ITHACA,
                           orcid_cwid=_omap([("jo_c", "0000-0001-0000-0002")]))
    _au_o = {"last": "Doe", "fore": "John", "initials": "J.",
             "affiliations": ["Cornell University, Ithaca, NY"], "afids": []}
    _named, _ = wcm_lane_candidates(_ith_o, _au_o, None)
    _by_orcid, _ = wcm_lane_candidates(_ith_o, _au_o, None, None, None, "0000-0001-0000-0002")
    check("wcm_lane_candidates forwards the byline ORCID only when there is one: without "
          "it the call and the answer are the ones they always were",
          [c["cwid"] for c in _named] == ["jd_c", "jo_c"]
          and not any("orcid_match" in c for c in _named)
          and wcm_lane_candidates(_ith_o, _au_o, None, None, None, None)[0] == _named)
    check("...with it, the person the ORCID is on file for leads the full-name match",
          [(c["cwid"], c["orcid_match"]) for c in _by_orcid]
          == [("jo_c", True), ("jd_c", False)])
    _row_o = _build_row(entry, 0, 2, dict(_au_o, byline_orcid="0000-0001-0000-0002"),
                        _by_orcid[0], _by_orcid, "2026-11-17 00:00:00")
    _row_n = _build_row(entry, 0, 2, _au_o, _named[0], _named, "2026-11-17 00:00:00")
    check("the row stores top_orcid_match=1 and orcid_match on every candidate, last key, "
          "as _compact writes it",
          _row_o["top_orcid_match"] == 1 and _row_o["top_cwid"] == "jo_c"
          and [(c["cwid"], c["orcid_match"], list(c)[-1])
               for c in json.loads(_row_o["candidate_cwids_json"])]
          == [("jo_c", True, "orcid_match"), ("jd_c", False, "orcid_match")])
    check("...and a row no ORCID touched stores NULL and no orcid_match key at all",
          _row_n["top_orcid_match"] is None and "orcid_match" not in _row_n["candidate_cwids_json"]
          and top_orcid_match(None) is None and top_orcid_match({"orcid_match": False}) == 0
          and top_orcid_match({"orcid_match": True, "orcid_added": True}) == 2
          and top_orcid_match(_compact([{"orcid_match": True, "orcid_added": True}])[0]) == 2)
    _roster_o = CampusRoster(IdentityIndex([_p("John", "Doe", "jd2")]), ithaca=_ith_o)
    _ith_fam = load_family_afids(ITHACA_AFID_LIST)
    _mixed_o = wcm_lane_candidates(_roster_o, _au_o, None, _ith_fam, None, "0000-0001-0000-0002")
    check("a WCM-lane author with a WCM namesake is ranked as with no ORCID: nobody "
          "carries orcid_match",
          _mixed_o == wcm_lane_candidates(_roster_o, _au_o, None, _ith_fam)
          and not any("orcid_match" in c for c in _mixed_o[0]))
    # AAR_BYLINE_ORCID_WCM: the rosters hold labelled maps (identity_index.orcid_sources),
    # and a WCM-lane author is matched on a WCM-only list and on a two-campus one. The
    # row's pick is cands[0], as run() takes it.
    from identity_index import orcid_sources as _osrc
    _O_W, _O_ADD = "0000-0001-0000-0007", "0000-0001-0000-0008"
    _maps, _ = _osrc([("jo_w", _O_W, "wcm")], [("jo_c", "0000-0001-0000-0002")],
                     [("JB_W", _O_ADD)])
    _wcm_l = IdentityIndex([_p("John", "Doe", "jd_w"), _p("Jordan", "Doe", "jo_w"),
                            _p("Jordan", "Dowe", "jb_w")], orcid_cwid=_maps[CAMPUS_WCM])
    _roster_l = CampusRoster(_wcm_l, ithaca=IdentityIndex(_cu, campus=CAMPUS_ITHACA,
                                                          orcid_cwid=_maps[CAMPUS_ITHACA]))
    _au_w = dict(_au_o, affiliations=["Weill Cornell Medicine, New York, NY"])

    def _row_l(au, orcid):
        cands, _n = wcm_lane_candidates(_roster_l, au, None, _ith_fam, None, orcid)
        return _build_row(entry, 0, 2, dict(au, byline_orcid=orcid), cands[0], cands,
                          "2026-11-18 00:00:00")
    _w1, _w2, _mx = _row_l(_au_w, _O_W), _row_l(_au_w, _O_ADD), _row_l(_au_o, "0000-0001-0000-0002")
    _w1c, _w2c, _mxc = (json.loads(r["candidate_cwids_json"]) for r in (_w1, _w2, _mx))
    check("WCM switch on, WCM-only author: the Scholars person is top_cwid over the "
          "full-name match, top_orcid_match=1, and the first stored candidate carries "
          "orcid_source 'scholars' as its last key",
          _w1["top_cwid"] == "jo_w" and _w1["top_orcid_match"] == 1
          and [(c["cwid"], c["orcid_match"]) for c in _w1c] == [("jo_w", True), ("jd_w", False)]
          and list(_w1c[0])[-1] == "orcid_source" and _w1c[0]["orcid_source"] == "scholars"
          and "orcid_source" not in _w1c[1] and "campus" not in _w1c[0])
    check("...a WCM person only the ORCID reaches (a close surname, Dowe for Doe: an "
          "inferred iD adds no unrelated one) is top_cwid with top_orcid_match=2 and "
          "orcid_source 'inferred'",
          _w2["top_cwid"] == "jb_w" and _w2["top_orcid_match"] == 2
          and _w2c[0]["orcid_source"] == "inferred" and _w2c[0]["orcid_added"] is True
          and _w2["n_candidates"] == 3 and _w2["single_candidate"] == 0)
    check("...two-campus author: the Cornell person the ORCID is on file for is top_cwid "
          "of the merged list, top_orcid_match=1, source 'affiliation_manager', and the "
          "WCM namesakes stay on the row with orcid_match false",
          _mx["top_cwid"] == "jo_c" and _mx["top_orcid_match"] == 1
          and _mxc[0]["orcid_source"] == "affiliation_manager"
          and {c["cwid"] for c in _mxc} == {"jo_c", "jd_c", "jd_w", "jo_w"}
          and [c["orcid_match"] for c in _mxc] == [True, False, False, False])
    check("...and the same authors with no ORCID are the rows they always were",
          json.dumps(wcm_lane_candidates(_roster_l, _au_w, None, _ith_fam))
          == json.dumps(wcm_lane_candidates(
              CampusRoster(IdentityIndex([_p("John", "Doe", "jd_w"), _p("Jordan", "Doe", "jo_w"),
                                          _p("Jordan", "Dowe", "jb_w")])), _au_w, None, _ith_fam))
          and "orcid" not in json.dumps(wcm_lane_candidates(_roster_l, _au_o, None, _ith_fam)))
    check("the row's byline name for the lookup is the stored wcm_author",
          _byline_name(_au2) == _on_row["wcm_author"] == "Jane Smith"
          and _byline_name({"initials": "J.", "last": "Smith"}) == "Smith")

    top = {"cwid": "js1", "name": "Jane Smith", "person_type": "Faculty", "dept": "Peds",
           "confidence": 0.9, "cohort_size": 1, "given_match": "full", "affil_dept_match": False}
    row = _build_row(entry, i, n, au, top, [top], "2026-07-03 00:00:00")
    check("row source=scopus, pmid None", row["source"] == "scopus" and row["pmid"] is None)
    check("row external_id = numeric Scopus id (for Accept), doi kept separately",
          row["external_id"] == "105037523511" and row["doi"] == "10.1/x")
    check("row author_key = scopus:{doi}:0 (DOI-first dedup)", row["author_key"] == "scopus:10.1/x:0")
    check("row classification=absent, no FG/IO",
          row["classification"] == "absent"
          and row["top_fg_score"] is None and row["top_io_score"] is None)
    check("row single_candidate=1", row["single_candidate"] == 1)
    check("row authors_json lists both authors on the document, not just the WCM one",
          json.loads(row["authors_json"]) == [
              {"given": "Jane", "surname": "Smith"}, {"given": "John", "surname": "Doe"}])
    check("row dup_flag=0/dup_reason=None with no dup_map (default)",
          row["dup_flag"] == 0 and row["dup_reason"] is None)
    check("row isbn is None when the document carries no prism:isbn (an Article)",
          row["isbn"] is None)

    # a real Book entry: Scopus's bracketed-string-in-a-dict-in-a-list, stored
    # comma-joined so recheck_open_scopus can split it straight back into a list
    book = dict(entry, **{"subtypeDescription": "Book",
                          "prism:isbn": [{"$": "[9781609136826, 9781469879918]"}]})
    row_book = _build_row(book, i, n, au, top, [top], "2026-07-03 00:00:00")
    check("row isbn stores the Scopus ISBN list comma-joined",
          row_book["isbn"] == "9781609136826,9781469879918")
    check("stored isbn splits back into exactly what _extract_isbns produced",
          row_book["isbn"].split(",") == _extract_isbns(book))

    # issue #158: dup_flag is per-AUTHORSHIP. A DOI already added for someone who is
    # not a candidate for this authorship (a co-author on the same paper) is not a
    # duplicate of this row.
    row_other = _build_row(entry, i, n, au, top, [top], "2026-07-03 00:00:00",
                           dup_map={"10.1/x": {"him4004"}})
    check("row dup_flag=0 when the DOI was added for a NON-candidate (co-author)",
          row_other["dup_flag"] == 0 and row_other["dup_reason"] is None)

    row_dup = _build_row(entry, i, n, au, top, [top], "2026-07-03 00:00:00",
                         dup_map={"10.1/x": {"js1"}})
    check("row dup_flag=1 and dup_reason names the candidate the DOI was added for",
          row_dup["dup_flag"] == 1 and row_dup["dup_reason"]
          == "Already added as ExternalArticle for js1 (DOI match)")

    alt = dict(top, cwid="jd2", name="Jane Doe")
    row_alt = _build_row(entry, i, n, au, top, [top, alt], "2026-07-03 00:00:00",
                         dup_map={"10.1/x": {"him4004", "jd2"}})
    check("row dup_flag=1 off an alternate candidate, and dup_reason names that "
          "candidate rather than the unrelated co-author",
          row_alt["dup_flag"] == 1 and row_alt["dup_reason"]
          == "Already added as ExternalArticle for jd2 (DOI match)")

    row_both = _build_row(entry, i, n, au, top, [top, alt], "2026-07-03 00:00:00",
                          dup_map={"10.1/x": {"js1", "jd2"}})
    check("dup_reason names the top candidate when several candidates match",
          row_both["dup_reason"] == "Already added as ExternalArticle for js1 (DOI match)")

    check("_authors_json returns '[]' (not null) when the document has no author field",
          _authors_json({}) == "[]")

    check("_pub_year reads the year off prism:coverDate, None when absent/malformed",
          _pub_year(entry) == 2026 and _pub_year({}) is None
          and _pub_year({"prism:coverDate": "n/a"}) is None)

    entry2 = dict(entry, **{"prism:doi": None})
    au2 = {"last": "Smith", "fore": "Jane", "initials": "J.", "affiliations": []}
    row2 = _build_row(entry2, 0, 1, au2, top, [top], "2026-07-03 00:00:00")
    check("no-DOI row falls back to numeric scopus id",
          row2["external_id"] == "105037523511"
          and row2["author_key"] == "scopus:105037523511:0")

    # ---- v2.7 (#951 Layer 1): matched-PMID resolution, offline via a monkeypatched
    # _pubmed_esearch (canned esearchresult dicts keyed by exact term). Restored in
    # `finally` no matter what fails, so a later selftest run is never left patched.
    global _pubmed_esearch, pubmed_titles
    _real_esearch, _real_titles = _pubmed_esearch, pubmed_titles
    canned = {}
    _pubmed_esearch = lambda term, retmax=1: canned.get(term)
    pubmed_titles = lambda ids: {"41": "Total knee arthroplasty in Charcot-like joints of the hip.",
                                 "42": "Predominant downgaze ophthalmoparesis in anti-Hu encephalomyelitis."}
    try:
        canned['"10.1/hit"[DOI]'] = {"count": "1", "idlist": ["12345678"]}
        check("doi_in_pubmed returns the int PMID on a hit",
              doi_in_pubmed("10.1/hit") == 12345678)
        canned['"10.1/miss"[DOI]'] = {"count": "0", "idlist": []}
        check("doi_in_pubmed returns None when count is 0",
              doi_in_pubmed("10.1/miss") is None)
        check("doi_in_pubmed returns None for a missing DOI (no lookup)",
              doi_in_pubmed(None) is None and doi_in_pubmed("") is None)

        canned["empty idlist"] = {"count": "3", "idlist": []}
        check("_pubmed_pmid returns None when count > 0 but idlist is empty",
              _pubmed_pmid("empty idlist") is None)
        canned["malformed idlist"] = {"count": "2", "idlist": ["not-a-pmid"]}
        check("_pubmed_pmid returns None when count > 0 but idlist is malformed",
              _pubmed_pmid("malformed idlist") is None)
        canned["clean hit"] = {"count": "1", "idlist": ["999"]}
        check("_pubmed_pmid returns the int PMID on a clean hit",
              _pubmed_pmid("clean hit") == 999)

        T = "Predominant downgaze ophthalmoparesis in anti-hu encephalomyelitis"
        canned[f"{T}[ti] AND Smith[au]"] = {"count": "2", "idlist": ["41", "42"]}
        check("title_in_pubmed returns the hit whose title is the doc's, not the first word match",
              title_in_pubmed(T, "Smith") == 42)
        canned["Joints in arthroplasty of the knee[ti]"] = {"count": "1", "idlist": ["41"]}
        check("title_in_pubmed returns None when no hit has the doc's own title",
              title_in_pubmed("Joints in arthroplasty of the knee") is None)
        check("title_in_pubmed skips a short title without a lookup",
              title_in_pubmed("Joints", "Smith") is None)
        check("title_in_pubmed returns None for an empty title (no lookup)",
              title_in_pubmed("") is None and title_in_pubmed(None) is None)
    finally:
        _pubmed_esearch, pubmed_titles = _real_esearch, _real_titles

    # A persistent PubMed failure is still None to callers, but now it is counted, and
    # pubmed_unreliable() trips at >=3 failures above the rate. requests/time stubbed.
    global requests, time
    _real_requests, _real_time = requests, time

    class _Down:
        RequestException = _real_requests.RequestException

        @staticmethod
        def get(*a, **k):
            raise _real_requests.ConnectionError("simulated outage")

    class _NoSleep:
        @staticmethod
        def sleep(_s):
            pass
    requests, time = _Down, _NoSleep
    try:
        reset_pubmed_stats()
        check("a persistent PubMed failure still returns None (doi kept, not dropped)",
              doi_in_pubmed("10.1/down") is None)
        check("...and is counted as one call and one failure",
              PUBMED_STATS == {"calls": 1, "failures": 1})
    finally:
        requests, time = _real_requests, _real_time
        reset_pubmed_stats()
    check("pubmed_unreliable: 2 of 2 failed stays trusted (needs >= 3 failures)",
          not pubmed_unreliable({"calls": 2, "failures": 2}))
    check("pubmed_unreliable: 3 of 1000 failed stays trusted (under 2%)",
          not pubmed_unreliable({"calls": 1000, "failures": 3}))
    check("pubmed_unreliable: 30 of 1000 failed trips the gate",
          pubmed_unreliable({"calls": 1000, "failures": 30}))
    check("pubmed_unreliable: no calls, no failures stays trusted",
          not pubmed_unreliable({"calls": 0, "failures": 0}))

    entry_matched = dict(entry, _matched_pmid=555)
    row_matched = _build_row(entry_matched, i, n, au, top, [top], "2026-07-03 00:00:00")
    check("row emits matched_pmid/matched_pmid_source/matched_pmid_at when the entry "
          "carries a title-heuristic match",
          row_matched["matched_pmid"] == 555
          and row_matched["matched_pmid_source"] == "title"
          and row_matched["matched_pmid_at"] == "2026-07-03 00:00:00")
    check("row emits None for all three matched_* keys with no title-heuristic match",
          row["matched_pmid"] is None and row["matched_pmid_source"] is None
          and row["matched_pmid_at"] is None)

    check("aar_db._INSERT_COLS carries the matched_pmid trio for first-insert only",
          all(c in aar_db._INSERT_COLS for c in
              ("matched_pmid", "matched_pmid_source", "matched_pmid_at")))
    check("aar_db._REFRESH_COLS does NOT carry the matched_pmid trio "
          "(a re-sweep must never clobber them)",
          not any(c in aar_db._REFRESH_COLS for c in
                  ("matched_pmid", "matched_pmid_source", "matched_pmid_at")))
    check("matched_pmid_verdict is curator-owned: in NEITHER column list",
          "matched_pmid_verdict" not in aar_db._INSERT_COLS
          and "matched_pmid_verdict" not in aar_db._REFRESH_COLS)

    # A dual-afid author (WCM + Ithaca afid) belongs to the WCM lane only; author_key has
    # no campus, so both lanes yielding it would let the Ithaca upsert overwrite the pick.
    _w, _i = next(iter(load_family_afids())), next(iter(_ithaca))
    _doc = {"author": [{"surname": "Dual", "afid": [{"$": _w}, {"$": _i}]},
                       {"surname": "Ith", "afid": [{"$": _i}]}]}
    check("ithaca lane yields dual-afid authors to the WCM lane",
          [a["last"] for _, _, a, _ in wcm_authorships(_doc, _ithaca, load_family_afids())] == ["Ith"])
    check("wcm lane still takes dual-afid authors",
          [a["last"] for _, _, a, _ in wcm_authorships(_doc, load_family_afids())] == ["Dual"])
    # Byline campus on the WCM lane: WCM always, Cornell added by an Ithaca afid or an
    # Ithaca clause. The dual-afid author above is the case that motivates the afid term.
    _dual = next(a for _, _, a, _ in wcm_authorships(dict(_doc, affiliation=[
        {"afid": _w, "affilname": "Weill Cornell Medicine", "affiliation-city": "New York"},
        {"afid": _i, "affilname": "Cornell University College of Engineering"}]),
        load_family_afids()))
    check("dual-afid author: afids ride on the author, both campuses offered (the Ithaca "
          "afid's city-less name alone would read as the WCM default)",
          _dual["afids"] == [_w, _i] and _campuses(_dual, _ithaca) == {CAMPUS_WCM, CAMPUS_ITHACA})
    check("WCM-afid author with a WCM affiliation only -> WCM only",
          _campuses({"affiliations": ["Weill Cornell Medicine, New York"], "afids": [_w]},
                    _ithaca) == {CAMPUS_WCM})
    check("WCM-afid author whose other affiliation names Ithaca -> both",
          _campuses({"affiliations": ["Weill Cornell Medicine, New York",
                                      "Cornell University, Ithaca"], "afids": [_w, "1"]},
                    _ithaca) == {CAMPUS_WCM, CAMPUS_ITHACA})

    from identity_index import _norm as _n

    def _rec(given, surname, cwid, campus=CAMPUS_WCM):
        return {"cwid": cwid, "given": given, "middle": "", "surname": surname,
                "given_norm": _n(given), "surname_norm": _n(surname), "pref_norm": "",
                "dept": "", "division": "", "program": "", "title": "",
                "person_type": "Cornell Faculty" if campus != CAMPUS_WCM else "Faculty",
                "historical": False, "end_year": None, "campus": campus}

    _people = [_rec("Ann", "Dual", "ad_wcm"), _rec("Ann", "Dual", "ad_cu", CAMPUS_ITHACA)]
    _roster2 = CampusRoster(IdentityIndex(_people),
                            ithaca=IdentityIndex(_people, campus=CAMPUS_ITHACA))
    _au = dict(_dual, fore="Ann")
    _both, _ = _roster2.candidates("Dual", "Ann", None, _au["affiliations"],
                                   campuses=_campuses(_au, _ithaca))
    _row = _build_row(entry, 0, 2, _au, _both[0], _both, "2026-09-27 00:00:00")
    _stored = json.loads(_row["candidate_cwids_json"])
    check("dual-afid row offers BOTH people; the Cornell entry is tagged campus, the WCM "
          "entry carries no campus key; not a single-candidate row",
          [c["cwid"] for c in _stored] == ["ad_wcm", "ad_cu"]
          and "campus" not in _stored[0] and _stored[1]["campus"] == CAMPUS_ITHACA
          and _row["single_candidate"] == 0 and _row["top_cwid"] == "ad_wcm")
    check("wcm_lane_candidates (the producer's and the replays' call) routes a dual-afid "
          "author to both campuses via a CampusRoster, and a bare index exactly as before",
          [c["cwid"] for c in wcm_lane_candidates(_roster2, _au, None, _ithaca)[0]]
          == ["ad_wcm", "ad_cu"]
          and [c["cwid"] for c in wcm_lane_candidates(IdentityIndex(_people), _au, None)[0]]
          == ["ad_wcm"])
    _wcm_only, _ = _roster2.candidates("Dual", "Ann", None, ["Weill Cornell Medicine, New York"],
                                       campuses={CAMPUS_WCM})
    check("WCM-only row: candidate_cwids_json byte-identical to the bare WCM index's",
          _build_row(entry, 0, 2, _au, _wcm_only[0], _wcm_only, "t")["candidate_cwids_json"]
          == json.dumps(_compact(IdentityIndex(_people).candidates(
              "Dual", "Ann", None, ["Weill Cornell Medicine, New York"])[0])))

    # ---- venue term (v3.14) ---------------------------------------------------------
    import contextlib, hashlib, io
    from venue_fit import DeptVenueFit, build_venue_lookup
    check("row carries every aar_db insert column, top_venue_fit among them, and it is "
          "None when the top candidate has no venue_fit",
          set(aar_db._INSERT_COLS) <= set(row) and row["top_venue_fit"] is None)
    check("_compact stores venue_fit only where a candidate carries one; 0.0 is a score, "
          "None is not",
          "venue_fit" not in _compact([top])[0]
          and "venue_fit" not in _compact([dict(top, venue_fit=None)])[0]
          and _compact([dict(top, venue_fit=0.0)])[0]["venue_fit"] == 0.0
          and _compact([dict(top, venue_fit=1.586)])[0]
          == dict(_compact([top])[0], venue_fit=1.586))

    check("_compact stores a candidate's title only when it has one, whitespace "
          "collapsed and cut to CANDIDATE_TITLE_MAX; everything else is untouched",
          "title" not in _compact([dict(top, title="")])[0]
          and "title" not in _compact([dict(top, title="   ")])[0]
          and "title" not in _compact([dict(top, title=None)])[0]
          and _compact([dict(top, title=" Graduate  Research\tAssistant ")])[0]
          == dict(_compact([dict(top, title="")])[0], title="Graduate Research Assistant")
          and len(_compact([dict(top, title="x" * 300)])[0]["title"])
          == CANDIDATE_TITLE_MAX == 80)

    _lookup = build_venue_lookup([(100001, "0146-9592", None, "Optics")], [("cleo", "Optics")])
    check("stored_venue_subfield reads what the row stores: Scopus's unhyphenated ISSN, else the "
          "title; a malformed ISSN is stored NULL and so falls to the title",
          stored_venue_subfield(_lookup, "01469592", "Optics Letters") == "Optics"
          and stored_venue_subfield(_lookup, None, "CLEO 2025") == "Optics"
          and stored_venue_subfield(_lookup, "bad", "CLEO 2025") == "Optics"
          and stored_venue_subfield(_lookup, "99999999", "CLEO 2025") is None)
    check("stored_venue_subfield is None without a lookup (the feature off)",
          stored_venue_subfield(None, "01469592", "CLEO 2025") is None
          and stored_venue_subfield({}, "01469592", "CLEO 2025") is None)

    # Physics in Optics fits (1.586 -> +0.15). The Cornell Ann Dual is in Physics; the
    # WCM one is on a roster that never holds a fit table.
    _table = DeptVenueFit([("Physics", "Optics", 20), ("Law School", "Law", 100)])
    _cu = dict(_rec("Ann", "Dual", "ad_cu", CAMPUS_ITHACA), dept="Physics")
    _ith = IdentityIndex([_cu], campus=CAMPUS_ITHACA, dept_venue_fit=_table)
    _roster3 = CampusRoster(IdentityIndex(_people, dept_venue_fit=_table), ithaca=_ith)
    _off, _ = wcm_lane_candidates(_roster3, _au, None, _ithaca)
    _on, _ = wcm_lane_candidates(_roster3, _au, None, _ithaca, "Optics")
    check("no subfield: the call and its result are what they were (a fit table alone "
          "changes nothing, and no candidate carries venue_fit)",
          _off == _roster3.candidates("Dual", "Ann", None, _au["affiliations"],
                                      campuses=_campuses(_au, _ithaca))[0]
          and [c["cwid"] for c in _off] == ["ad_wcm", "ad_cu"]
          and not any("venue_fit" in c for c in _off))
    check("a byline that offers a WCM candidate carries no venue term: only the Cornell "
          "side could earn it, so the WCM pick keeps its exact tie (0.90 each) and the "
          "stored row is the one it was",
          _on == _off and [(c["cwid"], c["confidence"]) for c in _on]
          == [("ad_wcm", 0.9), ("ad_cu", 0.9)]
          and _build_row(entry, 0, 2, _au, _on[0], _on, "t")
          == _build_row(entry, 0, 2, _au, _off[0], _off, "t"))
    # The WCM lane reaches the term only where the WCM roster has no namesake at all.
    _roster4 = CampusRoster(IdentityIndex([_rec("Bea", "Other", "bo_wcm")]), ithaca=_ith)
    _solo, _ = wcm_lane_candidates(_roster4, _au, None, _ithaca, "Optics")
    check("...and one on which the WCM roster offers nobody is the Ithaca answer, scored "
          "(0.90 + 0.15 -> 1.0)",
          [(c["cwid"], c["confidence"], c.get("venue_fit")) for c in _solo]
          == [("ad_cu", 1.0, 1.586)]
          and "venue_fit" not in wcm_lane_candidates(_roster4, _au, None, _ithaca)[0][0])
    _on, _ = wcm_lane_candidates(_ith, _au, None, None, "Optics")
    check("the Ithaca lane's bare index takes the subfield through the same call",
          _on == _solo and "venue_fit" not in wcm_lane_candidates(_ith, _au, None)[0][0])
    _row_v = _build_row(entry, 0, 1, _au, _on[0], _on, "2026-11-16 00:00:00")
    _stored_v = json.loads(_row_v["candidate_cwids_json"])
    check("the row stores top_venue_fit and the per-candidate venue_fit, and is otherwise "
          "the row the lane wrote before the venue term existed",
          _row_v["top_venue_fit"] == 1.586 and _row_v["top_cwid"] == "ad_cu"
          and _row_v["top_confidence"] == 1.0 and _stored_v[0]["venue_fit"] == 1.586
          and {k: v for k, v in _stored_v[0].items() if k not in ("venue_fit", "confidence")}
          == {k: v for k, v in _compact(wcm_lane_candidates(_ith, _au, None)[0])[0].items()
              if k != "confidence"})

    # load_venue_lookup: nothing is read unless AAR_VENUE_FIT is on, and a failed read is
    # a run without the term.
    def _no_db():
        raise RuntimeError("no reciterdb in a selftest")
    _real_engine, _env = aar_db.engine, os.environ.pop("AAR_VENUE_FIT", None)
    aar_db.engine = _no_db
    try:
        _buf = io.StringIO()
        with contextlib.redirect_stdout(_buf):
            _lk_off = load_venue_lookup()
            os.environ["AAR_VENUE_FIT"] = "yes"
            _lk_typo = load_venue_lookup()
        check("venue lookup: unset or a typo -> None, with no reciterdb read",
              _lk_off is None and _lk_typo is None and _buf.getvalue() == "")
        os.environ["AAR_VENUE_FIT"] = "on"
        with contextlib.redirect_stdout(_buf):
            _lk_down = load_venue_lookup()
        check("venue lookup: on but unreadable -> None, logged, never raised",
              _lk_down is None and "WARNING: venue lookup unavailable" in _buf.getvalue())
    finally:
        os.environ.pop("AAR_VENUE_FIT", None)
        if _env is not None:
            os.environ["AAR_VENUE_FIT"] = _env

    # aar_db: top_venue_fit is refreshed like top_years_after_wcm, and left out of the
    # statement while the live table lacks the column (code deployed before v3.14).
    check("aar_db refreshes top_venue_fit and the v3.15 byline columns, and those are "
          "the optional columns",
          all(c in aar_db._REFRESH_COLS and c in aar_db._INSERT_COLS
              for c in aar_db._OPTIONAL_COLS)
          and aar_db._OPTIONAL_COLS == ("top_venue_fit", "byline_orcid",
                                        "byline_scopus_authid", "top_orcid_match", "held_candidates_json"))
    _cols, _sql = aar_db._upsert_sql()
    _cols0, _sql0 = aar_db._upsert_sql(aar_db._OPTIONAL_COLS)
    check("upsert names top_venue_fit in the insert and in the refresh when the column exists",
          "top_venue_fit" in _cols and ":top_venue_fit" in _sql
          and "top_venue_fit=IF(accept_conflict IS NULL, VALUES(top_venue_fit), top_venue_fit)" in _sql)
    check("upsert names the byline identifiers in the insert and in the refresh when the "
          "columns exist (v3.15)",
          all(c in _cols and f"{c}=IF(accept_conflict IS NULL, VALUES({c}), {c})" in _sql
              for c in ("byline_orcid", "byline_scopus_authid", "top_orcid_match")))
    check("before v3.14 and v3.15 the statement names none of the optional columns and is "
          "otherwise the same one (sha256 of that statement, parked-row guard included)",
          not any(c in _sql0 or c in _cols0 for c in aar_db._OPTIONAL_COLS)
          and hashlib.sha256(_sql0.encode()).hexdigest()
          == "df866f4265dcf5dd552bf10a6aa99770a9eb08db6b5c22ced73af0fab8f3a12c")
    check("a row parked in PM's duplicates queue (accept_conflict set) is not refreshed: "
          "every refreshed column keeps its stored value, and last_checked still advances",
          all(f"{c}=IF(accept_conflict IS NULL, VALUES({c}), {c})" in _sql
              for c in aar_db._REFRESH_COLS)
          and _sql.endswith("last_checked=VALUES(last_checked)"))

    class _Sink:
        """Stands in for the engine and its connection: answers the information_schema
        read from `have`, records everything else."""
        def __init__(self, have):
            self.have, self.stmts = have, []

        def begin(self):
            return self

        def __enter__(self):
            return self

        def __exit__(self, *_a):
            return False

        def execute(self, stmt, params=None):
            if "information_schema" in str(stmt):
                return [(c,) for c in self.have]
            self.stmts.append((str(stmt), params))

    try:
        _before, _after = _Sink([c for c in aar_db._OPTIONAL_COLS if c != "top_venue_fit"]), _Sink(
            list(aar_db._OPTIONAL_COLS))
        _bare = _Sink([])
        _buf = io.StringIO()
        with contextlib.redirect_stdout(_buf):
            aar_db.engine = lambda: _before
            _n0 = aar_db.upsert([_row_v])
            aar_db.engine = lambda: _after
            _n1 = aar_db.upsert([_row_v])
            aar_db.engine = lambda: _bare
            aar_db.upsert([_row_v])
    finally:
        aar_db.engine = _real_engine
    check("upsert before v3.14: the row is written without the column, and says so",
          _n0 == 1 and "top_venue_fit" not in _before.stmts[0][0]
          and "top_venue_fit" not in _before.stmts[0][1][0]
          and _before.stmts[0][1][0]["top_cwid"] == "ad_cu"
          and "no top_venue_fit column yet" in _buf.getvalue())
    check("upsert after v3.14: the same row is written with it",
          _n1 == 1 and "top_venue_fit=IF(accept_conflict IS NULL, VALUES(top_venue_fit), top_venue_fit)" in _after.stmts[0][0]
          and _after.stmts[0][1][0]["top_venue_fit"] == 1.586
          and _buf.getvalue().count("no top_venue_fit column yet") == 1)
    check("upsert before v3.15: the row is written without the byline columns, and says so; "
          "after, with them",
          not any("orcid" in k or "authid" in k for k in _bare.stmts[0][1][0])
          and "orcid" not in _bare.stmts[0][0]
          and "no top_venue_fit, byline_orcid, byline_scopus_authid, top_orcid_match, "
              "held_candidates_json column yet" in _buf.getvalue()
          and "byline_orcid=IF(accept_conflict IS NULL, VALUES(byline_orcid), byline_orcid)" in _after.stmts[0][0]
          and "top_orcid_match=IF(accept_conflict IS NULL, VALUES(top_orcid_match), top_orcid_match)" in _after.stmts[0][0]
          and {"byline_scopus_authid", "top_orcid_match"} <= set(_after.stmts[0][1][0]))

    for _c, _l in ((CAMPUS_WCM, ITHACA_AFID_LIST), (CAMPUS_ITHACA, DEFAULT_AFID_LIST)):
        try:
            run("x", "y", afid_list=_l, campus=_c)
            _raised = False
        except RuntimeError:
            _raised = True
        check(f"run() refuses afid list {os.path.basename(_l)} on campus {_c}", _raised)

    print("\nSELFTEST", "PASS" if ok else "FAIL")
    return ok


def main():
    ap = argparse.ArgumentParser(description="Scopus not-in-PubMed WCM authorship detector")
    ap.add_argument("--mode", choices=["rolling", "recurring", "initial"],
                    help="rolling = [today-90d,today-14d] (weekly cron, Decision A); "
                         "recurring = month M-2; initial = backfill --years back")
    ap.add_argument("--lag-days", type=int, default=14, help="rolling mode: settle-lag before window end")
    ap.add_argument("--span-days", type=int, default=90, help="rolling mode: window width in days")
    ap.add_argument("--month", help="YYYY-MM single calendar month (testing / spot backfill)")
    ap.add_argument("--from", dest="from_month", help="YYYY-MM backfill range start (with --to)")
    ap.add_argument("--to", dest="to_month", help="YYYY-MM backfill range end (with --from)")
    ap.add_argument("--years", type=int, default=5, help="--mode initial backfill span (default 5)")
    ap.add_argument("--afid-list", default=DEFAULT_AFID_LIST)
    ap.add_argument("--campus", choices=[CAMPUS_WCM, CAMPUS_ITHACA], default=CAMPUS_WCM,
                    help="identity roster to match against; must agree with --afid-list")
    ap.add_argument("--apply", action="store_true", help="write rows (default: dry-run)")
    ap.add_argument("--no-recheck", action="store_true",
                    help="skip resolving open scopus rows out (only meaningful with --apply)")
    ap.add_argument("--selftest", action="store_true")
    args = ap.parse_args()

    if args.selftest:
        sys.exit(0 if _selftest() else 1)
    if not (SCOPUS_KEY and SCOPUS_TOKEN):
        ap.error("SCOPUS_API_KEY and SCOPUS_INST_TOKEN must be set (never printed)")

    def one_month(y, m):
        aft, bef = month_window(y, m)
        print(f"Scopus lane: loads of {y}-{m:02d}  (ORIG-LOAD-DATE {aft}..{bef})"
              + ("  [APPLY]" if args.apply else "  [DRY-RUN]"), flush=True)
        return run(aft, bef, apply_writes=args.apply, afid_list=args.afid_list,
                   recheck=not args.no_recheck, campus=args.campus)

    if args.mode == "rolling":
        aft, bef = rolling_window(lag_days=args.lag_days, span_days=args.span_days)
        print(f"Scopus lane: rolling ORIG-LOAD-DATE {aft}..{bef}"
              + ("  [APPLY]" if args.apply else "  [DRY-RUN]"), flush=True)
        summary = run(aft, bef, apply_writes=args.apply, afid_list=args.afid_list,
                      recheck=not args.no_recheck, campus=args.campus)
    elif args.mode == "recurring":
        summary = one_month(*recurring_month())
    elif args.mode == "initial":
        summary = run_backfill(initial_months(args.years), apply_writes=args.apply,
                               afid_list=args.afid_list, campus=args.campus,
                               recheck=not args.no_recheck)
    elif args.from_month and args.to_month:
        f = tuple(int(x) for x in args.from_month.split("-"))
        t = tuple(int(x) for x in args.to_month.split("-"))
        summary = run_backfill(month_range(f, t), apply_writes=args.apply, afid_list=args.afid_list,
                               campus=args.campus, recheck=not args.no_recheck)
    elif args.month:
        summary = one_month(*(int(x) for x in args.month.split("-")))
    else:
        ap.error("provide --mode rolling|recurring|initial, --month YYYY-MM, "
                 "--from/--to YYYY-MM, or --selftest")

    print("\n==== SCOPUS RUN SUMMARY ====")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
