FROM python:3.12-slim

WORKDIR /usr/src/app

# Install required system packages
RUN apt-get update && apt-get install -y --no-install-recommends default-mysql-client libmariadb-dev gcc && rm -rf /var/lib/apt/lists/*

# Copy application files and requirements
COPY requirements.txt ./
COPY init.py ./

ENV PYTHONUNBUFFERED=1 

# Copy additional Python scripts
COPY update/retrieveNIH.py ./
COPY update/retrieveReporter.py ./
COPY update/retrieveAltmetric.py ./
COPY update/retrieveArticles.py ./
COPY update/updateReciterDB.py ./
# cwid.py: the one uid canonicalizer, imported by updateReciterDB.py and executeFeatureGenerator.py
COPY update/cwid.py ./
COPY update/abstractImport.py ./
COPY update/conflictsImport.py ./
COPY update/dataTransformer.py ./
COPY update/executeFeatureGenerator.py ./
COPY update/retrieveExternalArticles.py ./
COPY update/supersedeExternalRecords.py ./
COPY update/computeExternalRecordFlags.py ./
COPY update/externalAbstractImport.py ./
COPY update/enrichArticles.py ./
COPY update/run_all.py ./
# job_run ledger (v3.22): imported by run_all.py, buildIdentity.py, webPageSeeds.py and
# syncCornellIdentities.py.
COPY update/job_run.py ./
COPY update/updateOrcidSuggestions.py ./
# OFF unless ARTICLE_ORCID is set (v3.18). Imports updateOrcidSuggestions, enrichArticles,
# aar_universe_openalex, aar_universe_scopus and identity_index.
COPY update/collectArticleOrcids.py ./
COPY update/authorIdSuggestions.py ./
COPY update/importHarvest.py ./
# OFF unless ORCID_AUTO_ACCEPT is set (v3.21).
COPY update/orcidAutoAccept.py ./
# OFF unless AAR_CONFIRMED_ORCID_LANE is set. Imports orcidAutoAccept.
COPY update/aar_emit_confirmed_orcid.py ./
# Research-security collection (OFF unless RESEARCH_SECURITY_MODE is set; v3.13).
# collectAffiliations.py imports watchlist_patterns, enrichArticles and aar_universe.
COPY update/watchlist_patterns.py ./
COPY update/collectAffiliations.py ./

# Nightly identity build from ED (LDAP) + ASMS (MSSQL). Replaces the Splunk
# saved search "reciter identity update". Own CronJob (k8-cronjob-identity.yaml),
# runs at 12:00 UTC ahead of the reciterdb job -- deliberately NOT in run_all.py.
COPY update/buildIdentity.py ./
COPY update/cornell_hr_feed.py ./
# Cornell people -> ReCiter Identity (DynamoDB), monthly. Own CronJob
# (k8-cronjob-cornell-sync.yaml), deliberately NOT in run_all.py. Imports buildIdentity,
# cornell_hr_feed and cwid.
COPY update/syncCornellIdentities.py ./
# Manual, not run by run_all.py: loads the Cornell library's NetID -> ORCID CSV each time
# one arrives (dry run by default). Imports aar_db.
COPY update/loadCornellOrcidList.py ./

# netid -> WCM cwid bridge for the gated Cornell Ithaca identity source. Read from
# buildIdentity.py's own directory, so it must land beside it here. .gitignore has
# update/*.csv, so this file needed `git add -f` -- same trap as scopus_afids.csv.
COPY update/netid_cwid_bridge_2026-09-03.csv ./

# Cornell Ithaca web-page seeds, step 1 (incremental page store + NetID linkage). Own weekly
# CronJob (k8-cronjob-web-seeds.yaml), deliberately NOT in run_all.py: a first full crawl
# takes hours at 1 request/second/host.
COPY update/webPageSeeds.py ./
COPY update/webPageCitations.py ./
COPY update/webPageOrcid.py ./
COPY update/webPageCornellPub.py ./
COPY update/webPageExpand.py ./
COPY update/web_seed_hosts.txt ./

# AAR Scopus lane (not-in-PubMed WCM authorship detector — weekly, gated in run_all.py)
COPY update/identity_index.py ./
# Imported by identity_index.py (AAR_NAME_SCORE).
COPY update/name_score.py ./
COPY update/aar_db.py ./
COPY update/aar_universe_scopus.py ./
COPY update/scopus_afids.csv ./
# Cornell Ithaca AF-IDs stay a SEPARATE list from the WCM family set — appending them
# to scopus_afids.csv would make wcm_authorships() tag every Ithaca author as WCM, and
# would roughly double one Sunday sweep's fetch volume. Read via --afid-list by the
# env-gated Ithaca lane in run_all.py (AAR_SCOPUS_ITHACA_LANE).
COPY update/scopus_afids_cornell_ithaca.csv ./

# Venue fit for the external AAR lanes (v3.14). venue_fit.py is the venue -> subfield
# lookup and the department x subfield table; infer_venue_subfield.py classifies new
# venues on Bedrock ahead of the lanes (OFF unless AAR_VENUE_INFER=on in run_all.py).
COPY update/venue_fit.py ./
COPY update/infer_venue_subfield.py ./
# Manual one-off, not run by run_all.py: brings OPEN Cornell rows already in the queue
# to what the matcher writes once AAR_VENUE_FIT is on (dry run by default).
COPY update/backfill_venue_fit.py ./
# Manual, not run by run_all.py: re-derives OPEN Cornell rows' stored candidates from
# today's roster (dept fold, title, affiliation match, venue term); dry run by default.
COPY update/backfill_rederive_candidates.py ./
# Manual one-off, not run by run_all.py: fills authorship_review.byline_orcid (v3.15) on
# rows already in the queue, from OpenAlex by DOI (dry run by default).
COPY update/backfill_byline_orcid.py ./

# AAR OpenAlex lane (WCM conference abstracts + preprints; OFF unless
# AAR_OPENALEX_LANE_CADENCE is set in run_all.py). Imports aar_universe_scopus above.
COPY update/aar_universe_openalex.py ./

# AAR PubMed lane (orphan-authorship detector + IO/FB scoring — weekly, gated in run_all.py)
COPY update/aar_universe.py ./
COPY update/aar_gate.py ./
COPY update/aar_matcher.py ./
COPY update/adversarial_attribution_review.py ./
COPY update/aar_orchestrator.py ./
COPY update/preprocessing.py ./
COPY update/aar_models/ ./aar_models/
# name_frequency.json must land at ./data/ -- that is the FIRST path
# preprocessing.py:_load_name_frequency() resolves (Path(__file__).parent / 'data').
# If it is not there the module silently returns an empty table and every
# firstNameFrequencyScore becomes 0.0 with no error. Do not rename this dir.
COPY update/data/ ./data/

# AAR nightly closer: dismiss open rows ReCiter already attributed (#186, every night,
# gated in run_all.py). aar_report_changed_picks.py is required at runtime by
# aar_dismiss_byline_owner.py's own module-level import (for _cwid_eq) -- it cannot be
# made lazy there, unlike aar_reconcile_open.py's own CLASS-B imports (T2).
COPY update/aar_report_changed_picks.py ./
COPY update/aar_reconcile_open.py ./
COPY update/aar_dismiss_byline_owner.py ./
# aar_reconcile_open.py's CLASS B imports aar_sweep_stale for NULL_COLUMNS / _SELECT_COLS /
# _snapshot. That import is lazy (_load_class_b_modules), so CLASS A runs fine without it and
# the nightly closer never noticed it was absent -- but every CLASS B invocation from this
# image died on ModuleNotFoundError. Its own deps (aar_db, identity_index, aar_universe,
# aar_universe_scopus) are all already copied above.
COPY update/aar_sweep_stale.py ./

# Manual reference tool: per-document backfill of producer-owned authorship_review
# columns (authors_json / issn / isbn) on rows a sweep can no longer revisit. Not run by
# run_all.py -- invoked by hand as a one-off Job off this image. Its own docstring says it
# "must run inside the reciterdb container", which was not true until it was shipped here:
# it sys.path.insert("/usr/src/app") and imports aar_universe_scopus + aar_db, both of
# which are already in the image above.
COPY update/targeted_authors_backfill.py ./

# Install Python dependencies
RUN pip install --no-cache-dir -r requirements.txt
# Or, if not using requirements.txt:
# RUN pip install requests boto3 dynamodb-json


## Shell script for running the stored procedure
COPY update/run_nightly_indexing.sh ./
RUN chmod +x run_nightly_indexing.sh

# Create required directories
RUN mkdir -p temp
RUN mkdir -p temp/parsedOutput
RUN mkdir -p temp/s3Output


## Run imports then the indexing SP
CMD [ "/bin/bash", "-c", "python3 run_all.py"] 
