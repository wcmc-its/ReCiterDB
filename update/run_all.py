import subprocess
import logging
import time
import boto3
import os
import sys
import psutil   # for memory logging (pip install psutil)
from botocore.config import Config        

import job_run

LOG_FILE = os.environ['LOG_FILE']
S3_BUCKET = os.environ['S3_BUCKET']
S3_KEY_PREFIX = os.environ['S3_KEY_PREFIX']


# ------------- Logging Setup -------------
logger = logging.getLogger("cronjob")
logger.setLevel(logging.INFO)

fh = logging.FileHandler(LOG_FILE)
sh = logging.StreamHandler(sys.stdout)

formatter = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
fh.setFormatter(formatter)
sh.setFormatter(formatter)

logger.addHandler(fh)
logger.addHandler(sh)

# ------------- Memory Logging -------------
def log_memory_usage(label=""):
    process = psutil.Process(os.getpid())
    mem_mb = process.memory_info().rss / (1024 * 1024)
    logger.info(f"[MEMORY] {label} - RSS: {mem_mb:.2f} MB")

# ------------- Script Runner -------------
JOB = "reciterdb"
FAILED_STEPS = []   # every step that failed tonight, isolated lanes included (job_run detail)
SOFT_FAILURES = []  # failed NON_BLOCKING_SCRIPTS steps: the run is `partial`, not `success`


def run_script(name, cmd, timeout_seconds=None):
    """_run_script inside a job_run step row, so a slow night can be read step by step."""
    step_id = job_run.start(JOB, step=name)
    ok = _run_script(name, cmd, timeout_seconds)
    job_run.finish(step_id, "success" if ok else "failed")
    if not ok:
        FAILED_STEPS.append(name)
    return ok


def _run_script(name, cmd, timeout_seconds=None):
    start_ts = time.time()
    logger.info("")
    logger.info("======================================")
    logger.info(f"STARTING SCRIPT: {name}")
    logger.info(f"COMMAND: {cmd}")
    logger.info("======================================")

    log_memory_usage(f"Before running {name}")

    try:
        process = subprocess.Popen(
            cmd,
            shell=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1

        )

        # Stream logs live
       # for line in process.stdout:
       #     logger.info(f"{name}: {line.strip()}")
       # for line in process.stderr:
       #     logger.error(f"{name} [ERR]: {line.strip()}")
        start = time.time()
        assert process.stdout is not None
        for line in iter(process.stdout.readline, ""):
            logger.info(f"{name}: {line.rstrip()}")
            if timeout_seconds and (time.time() - start) > timeout_seconds:
                logger.error(f"⏱️ TIMEOUT: {name} exceeded {timeout_seconds}s; terminating.")
                process.terminate()
                try:
                    process.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    logger.error(f"Escalating to kill for {name}.")
                    process.kill()
                return False
        process.stdout.close()
        exit_code = process.wait()
        elapsed = time.time() - start_ts

        if exit_code != 0:
            #logger.error(f"❌ SCRIPT FAILED: {name} (exit code {exit_code})")
            logger.error(f"❌ SCRIPT FAILED: {name} (exit code {exit_code}) after {elapsed:.1f}s")
            return False

        logger.info(f"✅ SCRIPT COMPLETED: {name}")
        logger.info(f"✅ SCRIPT COMPLETED: {name} in {elapsed:.1f}s")
        log_memory_usage(f"After running {name}")
        return True

    except Exception as e:
        logger.exception(f"Exception while running {name}: {e}")
        return False

# ------------- S3 Upload -------------
def upload_log_to_s3():
    try:
        cfg = Config(connect_timeout=5, read_timeout=60, retries={"max_attempts": 10, "mode": "standard"})
        s3 = boto3.client("s3", config=cfg)
        s3 = boto3.client("s3")
        filename = f"{int(time.time())}-cronjob.log"
        s3_key = f"{S3_KEY_PREFIX}{filename}"

        logger.info(f"Uploading log to s3://{S3_BUCKET}/{S3_KEY_PREFIX}")
        s3.upload_file(LOG_FILE, S3_BUCKET, s3_key)
        logger.info("Log upload complete")

    except Exception as e:
        logger.error("Failed to upload logs to S3")
        logger.exception(e)

# ------------- AAR preflight: is the attribution table whole? -------------
AAR_GUARD_DDL = """
CREATE TABLE IF NOT EXISTS aar_lane_guard (
  metric      VARCHAR(64)  NOT NULL,
  value       BIGINT       NOT NULL,
  observed_at DATETIME     NOT NULL,
  PRIMARY KEY (metric)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
"""


def aar_lanes_safe():
    """Refuse to run the AAR lanes when person_article came back materially short.

    WHY THIS EXISTS. The AAR lanes read person_article to decide what is already
    attributed — aar_gate, aar_dismiss_byline_owner and aar_reconcile_open all key off it.
    If the reporting rebuild earlier in this same job read DynamoDB Analysis while
    reciter-inst-client was still rewriting it, person_article lands partial and every lane
    then reasons from a table missing attributions. The visible result is not an error: it
    is a queue full of authorships that are in fact already attributed, plus reconciliation
    deciding stored evidence is stale when only the input was. That is the shape of the May
    2026 incident and of the -30% gate-table drop (ReCiterDB #122).

    WHY IT IS A DATA CHECK AND NOT A LIVENESS CHECK. The obvious guard would ask Kubernetes
    whether an inst-client job is still Running. This pod cannot: it runs as the `default`
    ServiceAccount, which has no get/list on jobs, and the image ships no k8s client — only
    requests. Adding RBAC plus a dependency to detect a condition already visible in the
    data is the wrong trade. A short person_article is the symptom that actually matters,
    and it also catches upstream failures that have nothing to do with timing.

    HOW. Compare today's row count against the last count that PASSED. Below
    AAR_LANE_MIN_RATIO (default 0.90) the lanes are skipped and the baseline is deliberately
    NOT advanced, so a sustained partial state keeps failing instead of quietly becoming the
    new normal. AAR_LANE_GUARD=off overrides; a fresh DB just records a baseline and runs.

    Isolated like the lanes themselves: any failure here returns True (proceed). A broken
    guard must not be able to stop the nightly — it is a safety net, not a dependency."""
    if (os.getenv("AAR_LANE_GUARD") or "").strip().lower() == "off":
        logger.info("AAR guard: disabled by AAR_LANE_GUARD=off")
        return True
    try:
        from sqlalchemy import text
        import aar_db
        ratio = float(os.getenv("AAR_LANE_MIN_RATIO") or "0.90")
        with aar_db.engine().begin() as cx:
            cx.execute(text(AAR_GUARD_DDL))
            now = cx.execute(text("SELECT COUNT(*) FROM person_article")).scalar() or 0
            prev = cx.execute(text(
                "SELECT value FROM aar_lane_guard WHERE metric = 'person_article_rows'")).scalar()
            if prev and now < prev * ratio:
                logger.error(
                    f"AAR guard: person_article has {now:,} rows vs {prev:,} at the last good run "
                    f"({now / prev:.1%} < {ratio:.0%}) — SKIPPING every AAR lane. The reporting "
                    f"rebuild most likely read Analysis mid-rewrite; check whether a "
                    f"reciter-inst-client job was still running, and note a hung inst-client pod "
                    f"stays Running without progressing. Baseline left unchanged, so this keeps "
                    f"failing until the count recovers or AAR_LANE_GUARD=off.")
                return False
            cx.execute(text(
                "INSERT INTO aar_lane_guard (metric, value, observed_at) "
                "VALUES ('person_article_rows', :v, NOW()) "
                "ON DUPLICATE KEY UPDATE value = :v, observed_at = NOW()"), {"v": now})
            logger.info(f"AAR guard: person_article {now:,} rows"
                        + (f" (prev {prev:,})" if prev else " — first run, baseline recorded"))
        return True
    except Exception as e:
        logger.exception(f"AAR guard failed (proceeding — it must never block the nightly): {e}")
        return True


# ------------- lane cadence -------------
def lane_due(cadence, weekday, default):
    """Is a cadence-gated lane due today? `weekday` is Mon=0..Sun=6.

    Anything that is not exactly "daily" falls through to Sundays-only, so a typo in a
    CronJob env patch keeps the conservative schedule instead of silently going daily on an
    API budget nobody re-checked."""
    return (cadence or default).strip().lower() == "daily" or weekday == 6


# ------------- Venue categories for the external AAR lanes (env-gated, isolated) -------------
def run_venue_infer_if_enabled():
    """Classify venues on authorship_review that have no Science-Metrix subfield yet
    (infer_venue_subfield.py), so the Scopus and OpenAlex lanes that run next can score
    venue fit for them. Runs AHEAD of those lanes: a venue first seen last night is
    classified tonight, and tonight's matcher already reads it.

    SHIPS OFF: AAR_VENUE_INFER unset (or anything but "on") skips it. Before setting it:
    (1) apply setup/alter_venue_fit_v3.14.sql (--apply refuses without the table);
    (2) add bedrock:InvokeModel on the Claude Haiku inference profile and its foundation
    model to the reciterdb role (without it every call fails and nothing is classified);
    (3) run the one-off --import-science-metrix and --import-json loads, or the first
    nights spend their --limit on venues that are already classified in a file. Set the
    env with `kubectl set env`, never `kubectl apply`.

    Nightly rather than weekly: it is one grouped read of authorship_review and, once the
    backlog is in, a batch or two of new venues. It calls no rate-limited API the lanes
    share.

    Fail-neutral as well as isolated. A venue with no category contributes no venue term,
    which is today's behaviour, so a Bedrock outage costs nothing but a day's delay; the
    script logs it and exits 0. Same contract as the lanes: timed out, and any failure is
    caught and logged so it can NEVER fail the nightly job."""
    try:
        enabled = (os.getenv("AAR_VENUE_INFER") or "off").strip().lower()
        if enabled != "on":
            logger.info("Venue inference: AAR_VENUE_INFER=%s — skipped", enabled)
            return
        run_script("venueInfer", "python3 infer_venue_subfield.py --apply",
                   timeout_seconds=int(os.getenv("VENUE_INFER_TIMEOUT_SECONDS", "1800")))
    except Exception as e:
        logger.exception(f"Venue inference failed (ignored — reporting unaffected): {e}")


# ------------- AAR Scopus lane (weekly by default, isolated) -------------
def run_scopus_lane_if_due():
    """Scopus not-in-PubMed authorship detector (AAR / PM#775).

    Cadence is env-controlled (AAR_SCOPUS_LANE_CADENCE: "weekly" default — Sundays only —
    or "daily"), mirroring AAR_PUBMED_LANE_CADENCE so it flips with a CronJob env patch
    rather than a rebuild; k8-buildspec only does `kubectl set image`, so env set on the
    live CronJob survives deploys. Default is weekly, so this change is inert until set.

    Daily is CORRECT but not FREE, and the two are worth separating:

      Correct, because overlapping ORIG-LOAD-DATE windows are idempotent via the author_key
      (see aar_universe_scopus.rolling_window) — the same property the PubMed lane already
      leans on every night.

      Not free, because the sweep is 135 AF-IDs in chunks of 40 at 25 results/page (COMPLETE
      view caps there) against Elsevier's weekly-rolling quota, so seven runs of the default
      76-day window is ~7x the calls. AAR_SCOPUS_SPAN_DAYS narrows the window when running
      daily: consecutive daily windows still overlap heavily, so coverage is unchanged while
      the call count falls back to roughly weekly cost. Setting cadence daily WITHOUT a span
      is the expensive combination — that is the knob to reach for.

    Keep the 14-day lag either way. It is not padding: it exists so Scopus<->PubMed links
    settle before the sweep reads them, and shortening it re-introduces the false
    not-in-PubMed rows the lag was added to prevent.

    Fully isolated from the reporting rebuild: keys-gated, timed out, and any failure is
    caught and logged so it can NEVER fail the nightly job."""
    try:
        import datetime as _datetime
        if not lane_due(os.getenv("AAR_SCOPUS_LANE_CADENCE"),
                        _datetime.datetime.utcnow().weekday(), "weekly"):
            logger.info("Scopus lane: not due (cadence=weekly, Sundays only) — skipped")
            return
        if not (os.getenv("SCOPUS_API_KEY") and os.getenv("SCOPUS_INST_TOKEN")):
            logger.warning("Scopus lane: SCOPUS_API_KEY/INST_TOKEN unset — skipped")
            return
        cmd = "python3 aar_universe_scopus.py --mode rolling --apply"
        span = (os.getenv("AAR_SCOPUS_SPAN_DAYS") or "").strip()
        if span.isdigit() and int(span) > 0:
            cmd += f" --span-days {span}"
            logger.info(f"Scopus lane: narrowed sweep window to {span} days (AAR_SCOPUS_SPAN_DAYS)")
        run_script("aarScopusLane", cmd,
                   timeout_seconds=int(os.getenv("SCOPUS_TIMEOUT_SECONDS", "3600")))
    except Exception as e:
        logger.exception(f"Scopus lane failed (ignored — reporting unaffected): {e}")


# ------------- AAR Scopus lane, Cornell Ithaca (env-gated, isolated) -------------
def run_scopus_ithaca_lane_if_due():
    """The same weekly Scopus sweep as run_scopus_lane_if_due(), pointed at the Cornell
    University (Ithaca) AF-ID family instead of the WCM one.

    Its own AF-ID list (update/scopus_afids_cornell_ithaca.csv, 35 AF-IDs) rather than 16
    more rows in scopus_afids.csv, deliberately. aar_universe_scopus.wcm_authorships()
    selects an author purely on "this author carries an afid in the family set", so
    appending would label every Ithaca author a WCM authorship; and one merged set would
    roughly double the volume a single Sunday sweep fetches under one
    SCOPUS_TIMEOUT_SECONDS budget (3600s).

    SHIPS OFF (AAR_SCOPUS_ITHACA_LANE unset or "off"), and that is the point of the env
    var, not an afterthought. aar_universe_scopus.py drops any authorship whose author
    matches nobody in reciterdb.identity — `top is None` -> `unmatched += 1; continue` —
    and no Cornell Ithaca people are in that table yet. Turning this on before the Ithaca
    identity load lands spends a rate-limited Elsevier key on a full sweep and writes
    zero rows: every authorship it finds is unmatched by construction.

    The precondition is TWO things, not one, and the second is the dangerous half.
    `--afid-list` changes which documents the sweep fetches; it does NOT change which
    roster they are matched against. Both `run()` and `run_backfill()` call a bare
    `IdentityIndex.load()`, so an Ithaca sweep is scored against whatever roster that
    default returns — today the flat pool, and the WCM roster once the campus-scope
    change lands. Matching a Cornell author against a roster that is not the Cornell
    roster does not merely find nothing: a Cornell surname that collides with a WCM
    person's yields a confident FALSE ATTRIBUTION to that WCM person, written to
    authorship_review as a real open row. So the lane must load the Ithaca roster
    explicitly before it is ever enabled. DONE: `--campus cornell-ithaca` below loads it,
    run() refuses an afid list that overlaps the other campus's family, and authors who
    also carry a WCM afid are left to the WCM lane (author_key has no campus).

    Sequence: (1) land whatever admits Cornell people to reciterdb.identity; (2) land the
    campus scoping AND thread it through this lane, so the Ithaca invocation loads the
    Ithaca roster rather than the default one; (3) confirm identity_index resolves a
    handful of known Ithaca authors; (4) run `aar_universe_scopus.py --mode rolling
    --afid-list scopus_afids_cornell_ithaca.csv --campus cornell-ithaca` as a dry run and read the
    matched/unmatched counts; (5) only then patch the CronJob env to
    AAR_SCOPUS_ITHACA_LANE=on. An env patch on the live CronJob survives deploys
    (k8-buildspec only does `kubectl set image`), the same escape hatch as
    AAR_DRIFT_CADENCE and AAR_PUBMED_LANE_CADENCE.

    Same isolation contract as the WCM lane: gated to Sundays, skipped if its API keys
    are absent, and any failure is caught and logged so it can NEVER fail the nightly
    job."""
    try:
        import datetime as _datetime
        enabled = (os.getenv("AAR_SCOPUS_ITHACA_LANE") or "off").strip().lower()
        if enabled != "on":
            logger.info("Scopus Ithaca lane: AAR_SCOPUS_ITHACA_LANE=%s — skipped (set it "
                        "to 'on' only once Cornell Ithaca people are loaded into "
                        "reciterdb.identity; until then every authorship the sweep finds "
                        "is dropped as unmatched)", enabled)
            return
        if _datetime.datetime.utcnow().weekday() != 6:   # 6 = Sunday
            logger.info("Scopus Ithaca lane: not due (runs weekly on Sundays) — skipped")
            return
        if not (os.getenv("SCOPUS_API_KEY") and os.getenv("SCOPUS_INST_TOKEN")):
            logger.warning("Scopus Ithaca lane: SCOPUS_API_KEY/INST_TOKEN unset — skipped")
            return
        run_script("aarScopusLaneIthaca",
                   "python3 aar_universe_scopus.py --mode rolling "
                   "--afid-list scopus_afids_cornell_ithaca.csv --campus cornell-ithaca --apply",
                   timeout_seconds=int(os.getenv("SCOPUS_ITHACA_TIMEOUT_SECONDS", "3600")))
    except Exception as e:
        logger.exception(f"Scopus Ithaca lane failed (ignored — reporting "
                         f"unaffected): {e}")


# ------------- AAR OpenAlex lane (env-gated, OFF by default, isolated) -------------
def run_openalex_lane_if_due():
    """OpenAlex not-in-PubMed detector for WCM conference abstracts and preprints
    (aar_universe_openalex.py), a sibling of the Scopus lane.

    SHIPS OFF: AAR_OPENALEX_LANE_CADENCE unset (or anything but "weekly"/"daily") means it
    never runs. Off by default, not weekly like the Scopus lane, because an accepted row
    becomes an OPENALEX: ExternalArticle and the existing pipeline puts it on the SPS
    profile automatically. Whether abstracts belong on profiles is a display-policy call
    for governance, and the queue must not fill before it is made. Before setting the env:
    (1) apply setup/alter_authorship_review_add_openalex_v3.2.sql (the lane refuses
    --apply without it); (2) ship the Publication Manager change that treats 'openalex' as
    an external source (PM today reads anything not 'scopus' as PubMed); (3) dry-run
    `aar_universe_openalex.py --mode rolling` and read the counts. An env patch on the live
    CronJob survives deploys (k8-buildspec only does `kubectl set image`).

    No OpenAlex key (page= paging is keyless); PUBMED_API_KEY is required, as on the PubMed
    lane, because every kept work is resolved against PubMed. Same isolation contract as the other
    lanes: timed out, and any failure is caught and logged so it can NEVER fail the
    nightly job."""
    try:
        import datetime as _datetime
        cadence = (os.getenv("AAR_OPENALEX_LANE_CADENCE") or "off").strip().lower()
        if cadence not in ("daily", "weekly"):
            logger.info("OpenAlex lane: AAR_OPENALEX_LANE_CADENCE=%s — skipped (off until "
                        "the abstracts/preprints display policy is decided)", cadence)
            return
        if not lane_due(cadence, _datetime.datetime.utcnow().weekday(), "weekly"):
            logger.info("OpenAlex lane: not due (cadence=weekly, Sundays only) — skipped")
            return
        if not os.getenv("PUBMED_API_KEY"):
            # Keyless OpenAlex, but every kept work is resolved against PubMed; keyed
            # like the PubMed lane so a missing key skips rather than crawls at 3 req/s.
            logger.warning("OpenAlex lane: PUBMED_API_KEY unset — skipped")
            return
        run_script("aarOpenalexLane", "python3 aar_universe_openalex.py --mode rolling --apply",
                   timeout_seconds=int(os.getenv("OPENALEX_TIMEOUT_SECONDS", "3600")))
    except Exception as e:
        logger.exception(f"OpenAlex lane failed (ignored — reporting unaffected): {e}")


# ------------- COI refresh pass (weekly, isolated) -------------
def run_conflicts_refresh_if_due():
    """Weekly refill of reporting_conflicts rows that exist but are empty (#130).

    The nightly conflictsImport backfill selects on `a.pmid IS NULL`, so a row
    written empty (no coiStatement upstream at import time) is never revisited and
    a statement PubMed adds later stays invisible -- ~5,100 rows when measured.

    Weekly, not nightly: COI statements accrue over months, and a full pass re-reads
    ~87k pmids from DynamoDB. Isolated like the AAR lanes -- any failure is caught
    and logged so it can NEVER fail the nightly, since this only ever adds data that
    was missing and is safe to skip until next week."""
    try:
        import datetime as _datetime
        if _datetime.datetime.utcnow().weekday() != 6:   # 6 = Sunday
            logger.info("COI refresh: not due (runs weekly on Sundays) — skipped")
            return
        run_script("conflictsRefresh", "python3 conflictsImport.py --refresh-empty",
                   timeout_seconds=int(os.getenv("CONFLICTS_REFRESH_TIMEOUT_SECONDS", "3600")))
    except Exception as e:
        logger.exception(f"COI refresh failed (ignored — reporting unaffected): {e}")


def run_orcid_suggestions():
    """Nightly ORCID suggestions → pubsource_orcid_person (CWID, inferred): the ORCID at a
    person's own byline position across their ACCEPTED articles (PubMed AUID, then Crossref
    for the gap), with rejected counts as negative evidence. Scholars Profile System mirrors
    the table nightly into its ORCID coverage dashboard and the self-edit "Is this your
    ORCID iD?" row. The Crossref author cache lives in S3 (orcid-suggestions/), so after the
    first run only new DOIs cost a call. Isolated like the lanes: a failure leaves yesterday's
    rows in place and can never fail the nightly."""
    try:
        run_script("orcidSuggestions", "python3 updateOrcidSuggestions.py --apply --s3-cache",
                   timeout_seconds=int(os.getenv("ORCID_SUGGESTIONS_TIMEOUT_SECONDS", "5400")))
    except Exception as e:
        logger.exception(f"ORCID suggestions failed (ignored — yesterday's rows stand): {e}")


def article_orcid_cmd(mode, max_seconds=0):
    """The command for ARTICLE_ORCID=off|dry-run|apply, or None when off. Anything
    unrecognised is off: a typo in a CronJob env patch must not start writing."""
    mode = (mode or "off").strip().lower()
    if mode not in ("apply", "dry-run"):
        return None
    cmd = f"python3 collectArticleOrcids.py --{mode}"
    return f"{cmd} --max-seconds {int(max_seconds)}" if max_seconds > 0 else cmd


def run_article_orcids():
    """Crossref byline iDs per paper -> pubsource_article_orcid (v3.18), for Scholars' ORCID
    queue. SHIPS OFF: ARTICLE_ORCID unset (or anything but dry-run/apply) skips it. Before
    setting it: apply setup/table_article_orcid_v3.18.sql and run the backfill once by hand
    (collectArticleOrcids.py --apply --max-batches 10000, about two hours). Set the env with
    `kubectl set env`, never `kubectl apply`. Isolated: a failure is logged and the slots are
    asked again the next night."""
    try:
        timeout = int(os.getenv("ARTICLE_ORCID_TIMEOUT_SECONDS", "1800"))
        # The script stops starting batches a minute before the hard timeout.
        cmd = article_orcid_cmd(os.getenv("ARTICLE_ORCID"), max(timeout - 60, 60))
        if not cmd:
            logger.info("Article ORCIDs: ARTICLE_ORCID=%s — skipped", os.getenv("ARTICLE_ORCID") or "off")
            return
        run_script("articleOrcids", cmd, timeout_seconds=timeout)
    except Exception as e:
        logger.exception(f"Article ORCIDs failed (ignored — asked again tomorrow): {e}")


def author_id_suggestions_cmd(mode):
    """The command for AUTHOR_ID_SUGGESTIONS=off|dry-run|apply, or None when off. Anything
    unrecognised is off: a typo in a CronJob env patch must not start writing."""
    mode = (mode or "off").strip().lower()
    if mode == "apply":
        return "python3 authorIdSuggestions.py --apply"
    if mode == "dry-run":
        return "python3 authorIdSuggestions.py --dry-run"
    return None


def run_author_id_suggestions():
    """Nightly author-id suggestions (3f) -> person_author_id: each person's Scopus Author IDs
    (voted from DynamoDB ScopusArticle, no Scopus quota) and OpenAlex author ids (voted via
    /works?filter=pmid:), over their newest 50 ACCEPTED papers. Strong, unshared ids are
    auto-confirmed (method AUTO); CONFIRMED, REJECTED and curator rows are never touched.
    Re-votes only people whose accepted set changed, plus never-voted people on their
    crc32(uid) % 7 weekday, so the first pass spreads over a week.

    SHIPS OFF: AUTHOR_ID_SUGGESTIONS unset (or anything but dry-run/apply) skips it. Before
    setting it: apply setup/table_person_author_id_import_harvest_v3.8.sql (--apply refuses
    without it) and add ScopusArticle GetItem/BatchGetItem/DescribeTable to the
    reciterdb-nightly-read inline policy (without it every Scopus vote fails and only
    OpenAlex votes are written). Set the env with `kubectl set env`, never `kubectl apply`.
    Same isolation contract as the lanes: timed out, and any failure is logged and can
    NEVER fail the nightly."""
    try:
        cmd = author_id_suggestions_cmd(os.getenv("AUTHOR_ID_SUGGESTIONS"))
        if not cmd:
            logger.info("Author-id suggestions: AUTHOR_ID_SUGGESTIONS=%s — skipped",
                        os.getenv("AUTHOR_ID_SUGGESTIONS") or "off")
            return
        run_script("authorIdSuggestions", cmd,
                   timeout_seconds=int(os.getenv("AUTHOR_ID_SUGGESTIONS_TIMEOUT_SECONDS", "1800")))
    except Exception as e:
        logger.exception(f"Author-id suggestions failed (ignored — yesterday's rows stand): {e}")


def import_harvest_cmd(mode, max_seconds=0):
    """The command for IMPORT_HARVEST=off|dry-run|apply, or None when off. Anything
    unrecognised is off. `apply` maps to --apply, which importHarvest.py refuses (exit 2)
    until plan PR H3 ships the write path. max_seconds > 0 adds the script's own deadline:
    run_script's timeout is only checked when the script prints."""
    mode = (mode or "off").strip().lower()
    if mode not in ("dry-run", "apply"):
        return None
    cmd = f"python3 importHarvest.py --{mode}"
    return f"{cmd} --max-seconds {int(max_seconds)}" if max_seconds and max_seconds > 0 else cmd


def run_import_harvest():
    """Nightly import harvest (3g): each person's works from ORCID (trusted iDs), CONFIRMED
    Scopus Author IDs and CONFIRMED OpenAlex author ids, through the import pipeline (scope,
    PubMed route, rejection memory, existing, auto-merge). DRY-RUN ONLY: writes
    import_harvest_run, import_harvest_person and doi_pmid_cache, never external_record.

    SHIPS OFF: IMPORT_HARVEST unset (or anything but dry-run/apply) skips it. Needs the v3.8
    tables (setup/table_person_author_id_import_harvest_v3.8.sql; without them it runs with
    no stats) and CONFIRMED person_author_id rows (AUTHOR_ID_SUGGESTIONS). Cohort:
    IMPORT_HARVEST_COHORT (s3://... uid list, or all-confirmed), one crc32(uid) % 7 shard a
    night. Set the env with `kubectl set env`, never `kubectl apply`. Isolated: timed out
    (IMPORT_HARVEST_TIMEOUT_SECONDS, default 3600) and any failure is logged; it can NEVER
    fail the nightly."""
    try:
        timeout = int(os.getenv("IMPORT_HARVEST_TIMEOUT_SECONDS", "3600"))
        cmd = import_harvest_cmd(os.getenv("IMPORT_HARVEST"), max(timeout - 120, 60))
        if not cmd:
            logger.info("Import harvest: IMPORT_HARVEST=%s — skipped", os.getenv("IMPORT_HARVEST") or "off")
            return
        run_script("importHarvest", cmd, timeout_seconds=timeout)
    except Exception as e:
        logger.exception(f"Import harvest failed (ignored — nothing is written outside its stats tables): {e}")


def orcid_auto_accept_cmd(mode, max_seconds=0):
    """The command for ORCID_AUTO_ACCEPT=off|dry-run|apply, or None when off. Anything
    unrecognised is off. max_seconds > 0 adds the script's own deadline: run_script's
    timeout is only checked when the script prints."""
    mode = (mode or "off").strip().lower()
    if mode not in ("dry-run", "apply"):
        return None
    cmd = f"python3 orcidAutoAccept.py --{mode}"
    return f"{cmd} --max-seconds {int(max_seconds)}" if max_seconds and max_seconds > 0 else cmd


def run_orcid_auto_accept():
    """Accept a pending PubMed suggestion when the byline's target author carries the person's
    Scholars-confirmed ORCID iD AND the score is 90 or above (orcidAutoAccept.py has the full
    rule). dry-run writes only the orcid_auto_accept ledger; apply writes GoldStandard through
    the ReCiter API, admin_feedback_log and the ledger.

    SHIPS OFF: ORCID_AUTO_ACCEPT unset (or anything but dry-run/apply) skips it. Needs
    setup/table_orcid_auto_accept_v3.21.sql. ORCID_AUTO_ACCEPT_MAX_PER_RUN (default 500) is a
    runaway guard. Set the env with `kubectl set env`, never `kubectl apply`. Isolated: timed
    out (ORCID_AUTO_ACCEPT_TIMEOUT_SECONDS, default 3600) and any failure is logged; it can
    NEVER fail the nightly. An interrupted run is safe to repeat: accepted papers are no
    longer pending."""
    try:
        timeout = int(os.getenv("ORCID_AUTO_ACCEPT_TIMEOUT_SECONDS", "3600"))
        cmd = orcid_auto_accept_cmd(os.getenv("ORCID_AUTO_ACCEPT"), max(timeout - 120, 60))
        if not cmd:
            logger.info("ORCID auto-accept: ORCID_AUTO_ACCEPT=%s — skipped", os.getenv("ORCID_AUTO_ACCEPT") or "off")
            return
        run_script("orcidAutoAccept", cmd, timeout_seconds=timeout)
    except Exception as e:
        logger.exception(f"ORCID auto-accept failed (ignored — the papers stay pending): {e}")


def confirmed_orcid_lane_cmd(mode):
    """The command for AAR_CONFIRMED_ORCID_LANE=off|dry-run|apply, or None when off. Anything
    unrecognised is off."""
    mode = (mode or "off").strip().lower()
    if mode not in ("dry-run", "apply"):
        return None
    return f"python3 aar_emit_confirmed_orcid.py --{mode}"


def run_confirmed_orcid_lane():
    """Rows for Publication Manager's "Confirmed iD" lane: pending suggestions whose byline
    carries the person's Scholars-confirmed ORCID iD and that orcidAutoAccept.py does not take
    (aar_emit_confirmed_orcid.py has the full rule). dry-run writes nothing; apply inserts new
    authorship_review rows and dismisses its own stale ones.

    SHIPS OFF: AAR_CONFIRMED_ORCID_LANE unset (or anything but dry-run/apply) skips it. Set
    the env with `kubectl set env`, never `kubectl apply`. Isolated: timed out
    (AAR_CONFIRMED_ORCID_LANE_TIMEOUT_SECONDS, default 900) and any failure is logged; it can
    NEVER fail the nightly."""
    try:
        cmd = confirmed_orcid_lane_cmd(os.getenv("AAR_CONFIRMED_ORCID_LANE"))
        if not cmd:
            logger.info("Confirmed-iD lane: AAR_CONFIRMED_ORCID_LANE=%s — skipped",
                        os.getenv("AAR_CONFIRMED_ORCID_LANE") or "off")
            return
        run_script("aarEmitConfirmedOrcid", cmd,
                   timeout_seconds=int(os.getenv("AAR_CONFIRMED_ORCID_LANE_TIMEOUT_SECONDS", "900")))
    except Exception as e:
        logger.exception(f"Confirmed-iD lane failed (ignored — yesterday's rows stand): {e}")


def research_security_cmd(mode, max_seconds=0):
    """The command for RESEARCH_SECURITY_MODE=off|dry-run|apply, or None when off. Anything
    unrecognised is off: a typo in a CronJob env patch must not start writing. The script
    reads the mode from the same env var, so the command carries only its deadline."""
    mode = (mode or "off").strip().lower()
    if mode not in ("dry-run", "apply"):
        return None
    cmd = "python3 collectAffiliations.py"
    return f"{cmd} --max-seconds {int(max_seconds)}" if max_seconds and max_seconds > 0 else cmd


def run_research_security():
    """Research-security collection (v3.13): every co-author's affiliation text and each
    article's grant list (DynamoDB PubMedArticle, then efetch, then OpenAlex) for articles
    with an accepted or pending WCM / Cornell author, screened against the watch lists in
    watchlist_patterns.py into watchlist_match and watchlist_funding_flag. Runs after the
    reporting rebuild because its scope is the fresh analysis_summary tables.

    SHIPS OFF: RESEARCH_SECURITY_MODE unset (or anything but dry-run/apply) skips it. Before
    apply: run setup/table_research_security_v3.13.sql (apply refuses without it) and read
    a dry run's counts. Set the env with `kubectl set env`, never `kubectl apply`. Isolated:
    timed out (RESEARCH_SECURITY_TIMEOUT_SECONDS, default 3600) and any failure is logged,
    leaving yesterday's match tables in place; it can NEVER fail the nightly."""
    try:
        timeout = int(os.getenv("RESEARCH_SECURITY_TIMEOUT_SECONDS", "3600"))
        # Collection stops ten minutes before the hard timeout, leaving the rebuild of the
        # two match tables (a regex pass over every stored string) time to finish.
        cmd = research_security_cmd(os.getenv("RESEARCH_SECURITY_MODE"), max(timeout - 600, 60))
        if not cmd:
            logger.info("Research security: RESEARCH_SECURITY_MODE=%s — skipped",
                        os.getenv("RESEARCH_SECURITY_MODE") or "off")
            return
        run_script("researchSecurity", cmd, timeout_seconds=timeout)
    except Exception as e:
        logger.exception(f"Research-security collection failed (ignored — reporting unaffected): {e}")


# ------------- AAR PubMed lane (daily by default, isolated) -------------
def run_pubmed_lane_if_due():
    """PubMed orphan-authorship detector + IO/FB scoring (AAR).

    Runs EVERY night by default. Cadence is env-controlled (AAR_PUBMED_LANE_CADENCE:
    "daily" default, or "weekly" for the old Sunday-only behaviour) so it can be rolled
    back with a CronJob env patch instead of a rebuild -- k8-buildspec only does
    `kubectl set image`, so env set on the live CronJob survives deploys.

    Daily is safe and cheap: overlapping EDAT windows are harmless because the processed
    log prevents re-gating, per-run new-article work shrinks (~35/day vs ~240/week), and
    the re-check step makes no PubMed calls at all (DynamoDB BatchGetItem, 100 cwids/call).
    The 71-day window is kept as missed-run insurance so an outage self-heals.

    Same isolation contract as the Scopus lane: keys-gated, wrapped in
    try/except with a timeout, so any failure is logged and can NEVER fail the nightly
    reporting rebuild. Ledger/processed_log state lives in S3 (--s3-state) because the
    CronJob has no persistent filesystem; upserts land in reciterdb.authorship_review
    (source='pubmed')."""
    try:
        import datetime as _datetime
        if not lane_due(os.getenv("AAR_PUBMED_LANE_CADENCE"),
                        _datetime.datetime.utcnow().weekday(), "daily"):
            logger.info("PubMed lane: not due (cadence=weekly, Sundays only) — skipped")
            return
        if not os.getenv("PUBMED_API_KEY"):
            logger.warning("PubMed lane: PUBMED_API_KEY unset — skipped")
            return
        if not (os.getenv("AAR_S3_BUCKET") or os.getenv("S3_BUCKET")):
            logger.warning("PubMed lane: AAR_S3_BUCKET/S3_BUCKET unset (needed for --s3-state) — skipped")
            return
        # 5400 -> 14400 (#186): the first run after the 40-day recency floor is
        # removed processes ~40 days of new PMIDs (~5-6x a normal week), and a timeout
        # leaves DB rows written but the S3 ledger un-pushed, so the run repeats.
        run_script("aarPubmedLane", "python3 aar_orchestrator.py --mode recurring --s3-state",
                   timeout_seconds=int(os.getenv("PUBMED_LANE_TIMEOUT_SECONDS", "14400")))
    except Exception as e:
        logger.exception(f"PubMed lane failed (ignored — reporting unaffected): {e}")


# ------------- External-source article projection (ReCiterDB #101) -------------
def run_external_article_etl():
    """Sync the ExternalArticle DynamoDB table -> reciterdb.external_record, then rebuild
    reciterdb.external_article from it (v3.6, PM #1104). EXTERNAL_DYNAMO_SYNC=off on the
    CronJob (the cutover switch) skips the DynamoDB scan and only rebuilds the projection.

    Isolated (try/except + timeout) so a scan/load hiccup can never fail the nightly
    reporting rebuild. Runs every night BEFORE `nightlyIndexing` (see main()) so the
    reporting SP's STEP 6b sees freshly-loaded external rows and unions them into the
    person-publication tables (ReCiterDB #101, Option B). Robust to an empty/absent
    DynamoDB table. Kept isolated -- NOT a fatal `scripts` entry -- so an external-
    source hiccup degrades to stale/empty external pubs, never a failed nightly."""
    try:
        run_script("externalArticles", "python3 retrieveExternalArticles.py",
                   timeout_seconds=int(os.getenv("EXTERNAL_ARTICLE_TIMEOUT_SECONDS", "600")))
    except Exception as e:
        logger.exception(f"External-article ETL failed (ignored — reporting unaffected): {e}")


def run_external_abstract_import():
    """Fill reporting_external_abstracts for external_article rows that have none yet
    (fetch-once, OpenAlex). Runs right after the external-article projection so new
    rows are picked up the same night. Isolated like it: a failure only delays
    abstracts, never the nightly. Skips itself until the v3.3 table exists."""
    try:
        run_script("externalAbstractImport", "python3 externalAbstractImport.py --apply",
                   timeout_seconds=int(os.getenv("EXTERNAL_ABSTRACT_TIMEOUT_SECONDS", "900")))
    except Exception as e:
        logger.exception(f"External-abstract import failed (ignored — reporting unaffected): {e}")



def article_enrichment_cmd(mode, max_seconds=0):
    """The command for ARTICLE_ENRICHMENT=off|dry-run|apply, or None when off. Anything
    unrecognised is off: a typo in a CronJob env patch must not start writing.
    max_seconds > 0 adds --max-seconds, the script's own per-batch deadline: run_script's
    timeout is only checked when the script prints, and a pass prints only when it ends."""
    mode = (mode or "off").strip().lower()
    if mode == "apply":
        cmd = "python3 enrichArticles.py --apply"
    elif mode == "dry-run":
        cmd = "python3 enrichArticles.py --dry-run"
    else:
        return None
    return f"{cmd} --max-seconds {int(max_seconds)}" if max_seconds and max_seconds > 0 else cmd


def run_article_enrichment():
    """Fill article_enrichment (v3.9, PM #1105 5e) for external_article rows: ISSN, volume,
    issue, pages and citation counts from OpenAlex and Scopus Search, PMCID from the NCBI ID
    converter. Runs right after the external-article projection and abstract import, and
    before nightlyIndexing, so STEP 6b joins tonight's values.

    SHIPS OFF: ARTICLE_ENRICHMENT unset (or anything but dry-run/apply) skips it. Before
    setting it: apply setup/table_article_enrichment_v3.9.sql (--apply refuses without it)
    and reload the SP. Set the env with `kubectl set env`, never `kubectl apply`. Isolated:
    timed out (ENRICH_TIMEOUT_SECONDS, default 1200) and any failure is logged, leaving
    stale or missing enrichment; it can NEVER fail the nightly."""
    try:
        timeout = int(os.getenv("ENRICH_TIMEOUT_SECONDS", "1200"))
        # The script stops starting batches a minute before the hard timeout (one batch can
        # take a while under retries), so it normally ends on its own and prints its stats.
        cmd = article_enrichment_cmd(os.getenv("ARTICLE_ENRICHMENT"), max(timeout - 60, 60))
        if not cmd:
            logger.info("Article enrichment: ARTICLE_ENRICHMENT=%s — skipped",
                        os.getenv("ARTICLE_ENRICHMENT") or "off")
            return
        run_script("articleEnrichment", cmd, timeout_seconds=timeout)
    except Exception as e:
        logger.exception(f"Article enrichment failed (ignored — reporting unaffected): {e}")

# ------------- AAR nightly closer: dismiss already-attributed open rows (#186) -------------
def run_external_supersede_sweep():
    """Supersede ACCEPTED external records whose DOI is an ACCEPTED PubMed paper of the same
    person (supersedeExternalRecords.py has the rules). PM's own supersede runs once, at the
    gold-standard write, and misses twins that reach person_article later.

    SHIPS OFF: EXTERNAL_SUPERSEDE_SWEEP=dry-run|apply turns it on. Runs after the reporting
    rebuild, so person_article is tonight's. Isolated: a failure is logged and can NEVER fail
    the nightly."""
    try:
        mode = (os.getenv("EXTERNAL_SUPERSEDE_SWEEP") or "off").strip().lower()
        if mode not in ("dry-run", "apply"):
            logger.info("External supersede sweep: EXTERNAL_SUPERSEDE_SWEEP=%s — skipped", mode)
            return
        run_script("externalSupersedeSweep",
                   "python3 supersedeExternalRecords.py" + (" --apply" if mode == "apply" else ""),
                   timeout_seconds=int(os.getenv("EXTERNAL_SUPERSEDE_TIMEOUT_SECONDS", "900")))
    except Exception as e:
        logger.exception(f"External supersede sweep failed (ignored — reports already drop the twins): {e}")


def run_external_record_flags():
    """Rebuild external_record_flag (v3.25): likely-duplicate flags on ACCEPTED external
    records for PM's "Manually added publications" report (computeExternalRecordFlags.py has
    the rules). Runs after the supersede sweep, so tonight's superseded records drop out.

    ON by default (EXTERNAL_RECORD_FLAGS=off skips it): it writes only its own table, in one
    transaction. Isolated: a failure is logged, the report keeps last night's flags, and it
    can NEVER fail the nightly."""
    try:
        mode = (os.getenv("EXTERNAL_RECORD_FLAGS") or "on").strip().lower()
        if mode == "off":
            logger.info("External record flags: EXTERNAL_RECORD_FLAGS=off — skipped")
            return
        run_script("externalRecordFlags", "python3 computeExternalRecordFlags.py",
                   timeout_seconds=int(os.getenv("EXTERNAL_RECORD_FLAGS_TIMEOUT_SECONDS", "600")))
    except Exception as e:
        logger.exception(f"External record flags failed (ignored — the report keeps last night's flags): {e}")


def run_aar_close_attributed():
    """Nightly DB-side closer for open AAR rows ReCiter has already attributed.

    Ships with the PubMed lane's 40-day recency floor removal (aar_universe.py):
    without a floor, some rows get emitted first and must self-retire later once
    reciterdb's own ground truth (person_article ACCEPTED / GoldStandard knownpmids)
    shows the article already attributed. Runs EVERY night, not Sunday-gated, so a
    row doesn't sit open for up to a week after it's already resolved. Same isolation
    contract as the lanes: DB-creds-gated (same env names aar_db.py reads), each call
    wrapped so a failure is logged and can NEVER fail the nightly reporting rebuild.

    Two independent tools, in order (their own docstrings document the write path,
    the status='open' race guard, the collation trap, and the note/CONCAT_WS 'auto:'
    reason convention -- ReCiterDB #186):
      1. aar_reconcile_open.py --class-a-only  -- the row's OWN stored proposal
         already holds the pmid.
      2. aar_dismiss_byline_owner.py           -- the BYLINE's real owner already
         holds the pmid, regardless of what the row proposes."""
    try:
        if not (os.getenv("DB_HOST") and os.getenv("DB_NAME")
                and os.getenv("DB_USERNAME") and os.getenv("DB_PASSWORD")):
            logger.warning("AAR closer: DB_HOST/DB_NAME/DB_USERNAME/DB_PASSWORD unset — skipped")
            return
        timeout = int(os.getenv("AAR_CLOSER_TIMEOUT_SECONDS", "1800"))
        # Explicit --ledger per invocation: aar_reconcile_open's default path is one
        # file, and _write_ledger truncates, so the drift step below would destroy this
        # run's ledger on any night both fire.
        run_script("aarReconcileOpenClassA",
                   "python3 aar_reconcile_open.py --apply --class-a-only "
                   "--ledger aar_reconcile_class_a_ledger.jsonl",
                   timeout_seconds=timeout)
        run_script("aarDismissBylineOwner",
                   "python3 aar_dismiss_byline_owner.py --apply",
                   timeout_seconds=timeout)
    except Exception as e:
        logger.exception(f"AAR closer failed (ignored — reporting unaffected): {e}")


# ------------- AAR producer-column drift reconciliation (env-gated, isolated) ---------
def run_aar_reconcile_drift_if_due():
    """Keep every OPEN row's stored proposal equal to what the producer would write for
    that authorship today (ReCiterDB #186, option 2).

    The producer writes a row's proposal once and can never revise it, so each matcher
    tightening strands its predecessors' suggestions and has needed a bespoke one-shot
    sweep -- #177, #181, #182, and now #203, whose own replay measured 3,970 rows seeing
    a candidate change against only 203 top picks moving. This step retires that pattern
    for the class where it is safe to do so unattended.

    --drift-only, deliberately: it queues ONLY rows whose top_cwid is unchanged and whose
    stored EVIDENCE columns are stale. No row's proposed PERSON is ever changed on this
    path -- stronger/sideways tier moves and the weaker hard-exclusion stay exactly where
    they were, manual and hand-reviewed. Curator-touched rows are untouched (the UPDATE
    re-checks status='open'), and one JSONL ledger is written per run.

    --lane pubmed, on cost: the pubmed replay is a batched efetch plus a threaded
    identity-only warm-up, ~15 minutes for the whole open queue. The scopus lane needs a
    live Scopus GET for every flagged row, and drift flags most of them -- 3,591 of 4,926
    open rows on 2026-09-04, measured at ~6s each, about six hours. That does not belong
    in a job that already runs 2.5 hours, and it shares a rate-limited API key with the
    Sunday Scopus lane. Reconcile the scopus lane by hand instead:
    `aar_reconcile_open.py --drift-only --lane scopus`, out of hours.

    SHIPS OFF (AAR_DRIFT_CADENCE unset or "off"), and this is the point of the env var,
    not an afterthought. The class is safe per row but the BACKLOG is not small: the
    2026-09-04 dry runs measured DRIFT_ONLY at 5,308 of 11,624 open pubmed rows and, on
    a re-run the same day, 5,222 of 11,335 -- about 46% of the lane, not the ~60% an
    earlier draft of this note claimed. Nothing has
    ever reconciled it against #159 (temporal penalty), #171/#173/#174, #185, #201 or
    #203. Turning this on for the first time is a one-off catch-up of thousands of rows
    and wants a human reading the ledger, not a Sunday cron discovering it. Sequence:
    run `aar_reconcile_open.py --drift-only` as a dry run, read the ledger, run it with
    --apply, then patch the CronJob env to AAR_DRIFT_CADENCE=weekly so the far smaller
    steady-state trickle is picked up automatically. "weekly" (Sundays) or "daily" both
    work; weekly is the intended setting -- this is the full CLASS-B replay (an efetch of
    every open pubmed row's article, an identity-only S3 warm-up, and a live Scopus
    re-verify for flagged rows), where the closer next door is a couple of SQL/DynamoDB
    batch reads, and a drifted row shows a curator a stale confidence or an obsolete dept
    chip, never the wrong person. An env patch on the live CronJob survives deploys
    (k8-buildspec only does `kubectl set image`), same escape hatch as
    AAR_PUBMED_LANE_CADENCE.

    Same isolation contract as the lanes: gated on cadence, on DB creds and on
    PUBMED_API_KEY (the replay re-fetches every open pubmed row's article), wrapped so a
    failure is logged and can NEVER fail the nightly reporting rebuild."""
    try:
        import datetime as _datetime
        cadence = (os.getenv("AAR_DRIFT_CADENCE") or "off").strip().lower()
        if cadence not in ("daily", "weekly"):
            logger.info("AAR drift reconciliation: AAR_DRIFT_CADENCE=%s — skipped (set "
                        "it to weekly once the one-off catch-up pass has been applied "
                        "and its ledger read; see #186)", cadence)
            return
        if cadence == "weekly" and _datetime.datetime.utcnow().weekday() != 6:  # 6 = Sunday
            logger.info("AAR drift reconciliation: not due (cadence=weekly, Sundays only) — skipped")
            return
        if not (os.getenv("DB_HOST") and os.getenv("DB_NAME")
                and os.getenv("DB_USERNAME") and os.getenv("DB_PASSWORD")):
            logger.warning("AAR drift reconciliation: DB_HOST/DB_NAME/DB_USERNAME/"
                           "DB_PASSWORD unset — skipped")
            return
        if not os.getenv("PUBMED_API_KEY"):
            logger.warning("AAR drift reconciliation: PUBMED_API_KEY unset (the replay "
                           "re-fetches every open pubmed row's article) — skipped")
            return
        # Its own --ledger, not the shared default: the nightly closer next door runs
        # the same script and _write_ledger truncates.
        run_script("aarReconcileDrift",
                   "python3 aar_reconcile_open.py --apply --drift-only --lane pubmed "
                   "--ledger aar_reconcile_drift_ledger.jsonl",
                   timeout_seconds=int(os.getenv("AAR_DRIFT_TIMEOUT_SECONDS", "3600")))
    except Exception as e:
        logger.exception(f"AAR drift reconciliation failed (ignored — reporting "
                         f"unaffected): {e}")


# ------------- Main Flow -------------
# --- R1 (PM #1105) ---
# Main-loop steps whose failure is logged but does not stop the pipeline. retrieveNIH exits
# non-zero when its iCite load, validation or swap fails, and leaves the previous analysis_nih
# in place; the reporting rebuild is still worth running on it. These failures do not change
# the job's exit code: the CronJob restarts on failure, which would re-run the whole nightly.
NON_BLOCKING_SCRIPTS = {"retrieveNIH"}
# --- end R1 ---


def main():
    scripts = [
        ("executeFeatureGenerator", "python3 executeFeatureGenerator.py"),
        ("retrieveArticles", "python3 retrieveArticles.py"),
        ("retrieveNIH", "python3 retrieveNIH.py"),
        ("retrieveReporter", "python3 retrieveReporter.py"),
        ("nightlyIndexing", "bash run_nightly_indexing.sh"),
        ("abstractImport", "python3 abstractImport.py"),
        ("conflictsImport", "python3 conflictsImport.py")
    ]

    overall_success = True
    soft_failures = SOFT_FAILURES  # R1 (PM #1105): failed NON_BLOCKING_SCRIPTS steps, reported at the end

    # External-source projection MUST run before nightlyIndexing so the reporting SP
    # (STEP 6b) unions freshly-loaded external_article rows (ReCiterDB #101). Isolated,
    # so a failure here degrades to stale/empty external pubs, never a failed nightly.
    run_external_article_etl()
    run_external_abstract_import()
    run_article_enrichment()          # OFF unless ARTICLE_ENRICHMENT=dry-run|apply (5e, v3.9)

    for name, cmd in scripts:
        #ok = run_script(name, cmd)
        ok = run_script(name, cmd, timeout_seconds=int(os.getenv("SCRIPT_TIMEOUT_SECONDS", "15000")))
        # --- R1 (PM #1105): a failed iCite load must not stop the reporting rebuild ---
        if not ok and name in NON_BLOCKING_SCRIPTS:
            soft_failures.append(name)
            logger.error(f"{name} failed; continuing (its tables keep the previous load).")
            continue
        # --- end R1 ---
        if not ok:
            overall_success = False
            logger.error("Stopping pipeline due to script failure.")
            break

    # Post-reporting projections/lanes — run only if the reporting rebuild succeeded,
    # each isolated so it can never fail the nightly.
    # The AAR lanes all reason from person_article; skip them wholesale if the rebuild above
    # produced a short one rather than let every lane draw conclusions from it.
    if overall_success and aar_lanes_safe():
        run_venue_infer_if_enabled()          # OFF unless AAR_VENUE_INFER=on: Science-Metrix
                                              # subfields for new Scopus/OpenAlex venues, ahead
                                              # of the lanes that read them (v3.14)
        run_scopus_lane_if_due()              # weekly (Sun) unless AAR_SCOPUS_LANE_CADENCE=daily
        run_scopus_ithaca_lane_if_due()       # OFF unless AAR_SCOPUS_ITHACA_LANE=on: the same
                                              # weekly (Sun) Scopus lane over the Cornell Ithaca
                                              # AF-ID family; needs the Ithaca identity load first
        run_openalex_lane_if_due()            # OFF unless AAR_OPENALEX_LANE_CADENCE=weekly|daily:
                                              # WCM conference abstracts + preprints from OpenAlex
        run_pubmed_lane_if_due()              # DAILY by default (AAR_PUBMED_LANE_CADENCE)
        run_conflicts_refresh_if_due()        # weekly (Sun): refill empty COI rows (#130)
        run_article_orcids()                  # OFF unless ARTICLE_ORCID=dry-run|apply: Crossref
                                              # byline iDs per paper (v3.18)
        run_orcid_suggestions()               # nightly: pubsource_orcid_person from accepted articles
        run_author_id_suggestions()           # OFF unless AUTHOR_ID_SUGGESTIONS=dry-run|apply:
                                              # person_author_id (Scopus AU-ID / OpenAlex author)
        run_import_harvest()                  # OFF unless IMPORT_HARVEST=dry-run: 3g harvest
                                              # measurement (stats tables only)
        run_orcid_auto_accept()               # OFF unless ORCID_AUTO_ACCEPT=dry-run|apply: accept
                                              # pending papers with the confirmed iD and score 90+
        run_confirmed_orcid_lane()            # OFF unless AAR_CONFIRMED_ORCID_LANE=dry-run|apply:
                                              # confirmed-iD suggestions the auto-accept leaves
        run_aar_close_attributed()            # nightly: dismiss already-attributed open AAR rows (#186)
        run_aar_reconcile_drift_if_due()     # OFF unless AAR_DRIFT_CADENCE is set: refresh open AAR
                                              # rows whose stored evidence columns no longer match
                                              # what the matcher would write (#186)

    # After the fatal scripts (it reads the rebuilt analysis_summary tables) and after the
    # AAR closer (so tonight's dismissed review rows are out of the pending tier). Outside
    # the AAR guard: it is incremental, and a short person_article only delays collection.
    if overall_success:
        run_external_supersede_sweep()        # OFF unless EXTERNAL_SUPERSEDE_SWEEP=dry-run|apply
        run_external_record_flags()           # nightly (EXTERNAL_RECORD_FLAGS=off skips): PM manually
                                              # added report's duplicate flags (v3.25)
        run_research_security()               # OFF unless RESEARCH_SECURITY_MODE=dry-run|apply (v3.13)

    # --- R1 (PM #1105): name the non-blocking steps that failed, last, so the log shows them ---
    # Isolated lanes too (FAILED_STEPS); a blocking failure is reported on its own below.
    failed = list(dict.fromkeys(soft_failures + FAILED_STEPS)) if overall_success else soft_failures
    for name in failed:
        logger.error(f"❌ NON-BLOCKING STEP FAILED: {name} — its data is stale (see the step log above)")
    # --- end R1 ---

    job_run.prune()
    upload_log_to_s3()

    if not overall_success:
        logger.error("One or more scripts failed ❌")
        sys.exit(1)

    # --- R1 (PM #1105): don't call a run with a failed non-blocking step a full success ---
    if failed:
        logger.warning(f"Pipeline completed, but non-blocking step(s) failed: {', '.join(failed)}")
        sys.exit(0)
    # --- end R1 ---
    logger.info("All scripts completed successfully 🎉")
    sys.exit(0)

def run_status(exit_code):
    """job_run status for the whole night: failed on a blocking step (non-zero exit),
    partial when only NON_BLOCKING_SCRIPTS steps failed, else success. detail names every
    failed step, isolated lanes included."""
    detail = ("failed steps: " + ", ".join(FAILED_STEPS)) if FAILED_STEPS else None
    if exit_code not in (None, 0):
        return "failed", detail or f"exit {exit_code}"
    return ("partial" if SOFT_FAILURES else "success"), detail


if __name__ == "__main__":
    job_run.run(JOB, main, classify=run_status)
