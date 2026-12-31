# executeFeatureGenerator.py

import json
import os
import time
import requests
import logging
import pymysql
import psutil
import boto3			 
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor
from threading import Lock, Thread
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from urllib.parse import quote
import sys

from cwid import canonical_uid


## This script is a lightweight way for using person ID's from ReCiterDB to run Feature Generator (which suggests new 
## publications). This way you don't have to bother your developer if you want to add some new people.
## Here's how it works. To do so, it first retrieves personIdentifiers from the "reporting_ad_hoc_feature_execution" table 
## in ReCiterDB.  Depending on the value of the frequency attribute ("daily", "weekly", "monthly"), the tool will make a call 
## to ReCiter Feature Generator. Note that on a monthly basis, this script asks Feature Generator to retrieve
## updated versions of publications.

## Note that this script expects two values as environmental variables that 
## aren't used by other scripts: URL and API_KEY. 
## The URL attribute has the form: https://myDomain.edu/reciter/feature-generator/by/uid?uid
## The API_KEY attribute is what you would use in ReCiter Swagger to run Feature Generator.

# ------------------------------
# Configuration
# ------------------------------
MAX_WORKERS = 10                 # Safe level of concurrency per pod
REQUESTS_PER_SECOND = 3          # Global rate limit

# Metrics settings
METRIC_INTERVAL = 10  # seconds between CPU/mem reports

# AWS clients
#s3_client = boto3.client("s3")


# Rate limiter state
_last_request_time = 0
_rate_lock = Lock()


# Database and API credentials from environment variables
import concurrent.futures  # <--- for concurrency

# ------------------------------------------------------------------------------
#  ENVIRONMENT VARIABLES
# ------------------------------------------------------------------------------
DB_USERNAME = os.environ['DB_USERNAME']
DB_PASSWORD = os.environ['DB_PASSWORD']
DB_HOST = os.environ['DB_HOST']
DB_NAME = os.environ['DB_NAME']
URL = os.environ['URL']
API_KEY = os.environ['API_KEY']


# ------------------------------
# Logging Setup (writes to file)
# ------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout)               # Also print to console
    ]
)
logger = logging.getLogger(__name__)

# ------------------------------
# Upload Logs to S3
# ------------------------------
""" def upload_log_to_s3():
    #Upload log file to S3.
    if not os.path.exists(LOCAL_LOG_FILE):
        logger.warning("Local log file does not exist; skipping S3 upload.")
        return

    timestamp = datetime.utcnow().strftime("%Y-%m-%d_%H-%M-%S")
    s3_key = f"{S3_LOG_PREFIX}{timestamp}.log"

    try:
        s3_client.upload_file(LOCAL_LOG_FILE, S3_BUCKET, s3_key)
        logger.info(f"Uploaded logs to s3://{S3_BUCKET}/{s3_key}")
    except Exception as e:
        logger.error(f"Failed to upload logs to S3: {e}") """


# ------------------------------
# CPU & Memory Metrics Thread
# ------------------------------
def metrics_loop():
    """Runs in background, logs CPU & memory every METRIC_INTERVAL seconds."""
    while True:
        cpu = psutil.cpu_percent(interval=1)
        mem = psutil.virtual_memory()

        logger.info(
            f"[METRICS] CPU={cpu}% | Memory={mem.percent}% "
            f"({mem.used/1024/1024:.1f} MB used)"
        )

        time.sleep(METRIC_INTERVAL)

# ------------------------------
# start_metrics_collector function
# ------------------------------

def start_metrics_collector():
    t = Thread(target=metrics_loop, daemon=True)
    t.start()


# ------------------------------
# Rate Limiter
# ------------------------------
def rate_limited():
    """Ensures only REQUESTS_PER_SECOND outbound API calls."""
    global _last_request_time
    with _rate_lock:
        gap = 1 / REQUESTS_PER_SECOND
        now = time.time()
        elapsed = now - _last_request_time

        if elapsed < gap:
            time.sleep(gap - elapsed)

        _last_request_time = time.time()
		
# ------------------------------
# Connect to MySQL
# ------------------------------

def connect_mysql_server(username, db_password, db_hostname, database_name):
    """
    Function to connect to MySQL database
    """
    try:
        mysql_db = pymysql.connect(user=username,
                                   password=db_password,
                                   database=database_name,
                                   host=db_hostname)
        logger.info(f"Connected to database server: {db_hostname}, database: {database_name}, with user: {username}")
        return mysql_db
    except pymysql.err.MySQLError as err:
        logger.error(f"{time.ctime()} -- Error connecting to the database: {err}")

# ------------------------------------------------------------------------------
#  FETCH PERSON IDENTIFIERS
# ------------------------------------------------------------------------------
def get_person_identifier(mysql_cursor):
    """
    Get personIdentifiers from MySQL database based on frequency rules:
      - daily
      - weekly (only on Saturday: MySQL DAYOFWEEK 7 is Saturday)
      - monthly (only on day 7)
    """
    get_metadata_query = f"""
        SELECT DISTINCT personIdentifier
        FROM {DB_NAME}.reporting_ad_hoc_feature_generator_execution
        WHERE 
            (frequency = 'daily')
            OR (frequency = 'weekly' AND DAYOFWEEK(CURRENT_DATE()) = 7)
            OR (frequency = 'monthly' AND DAY(CURRENT_DATE()) = 7);
    """
    try:
        mysql_cursor.execute(get_metadata_query)
        return canonical_person_identifiers(rec[0] for rec in mysql_cursor)
    except Exception as e:
        logger.exception(f"An error occurred while fetching person identifiers: {e}")
        return []

def canonical_person_identifiers(raw_ids):
    """Canonicalize each id (cwid.canonical_uid: trim, lowercase unless an external-cohort
    id), skip and log what is still invalid, and drop the duplicates canonicalizing makes
    (`Abl9002` and `abl9002` are one person). Sending the raw value created a second
    ReCiter person under the bad form (`xoprotop `, `cci4002 `)."""
    out, seen = [], set()
    for raw in raw_ids:
        uid, reason = canonical_uid(raw)
        if uid is None:
            logger.warning(f"Skipping personIdentifier {raw!r} from "
                           f"reporting_ad_hoc_feature_generator_execution: {reason}")
            continue
        if uid != raw:
            logger.warning(f"personIdentifier {raw!r} canonicalized to {uid!r}")
        if uid not in seen:
            seen.add(uid)
            out.append(uid)
    return out


def feature_generator_url(base_url, person_identifier, retrieval_flag):
    """The Feature Generator request URL. The uid is URL-encoded: an id with '.', '&'
    or a space must reach ReCiter as itself, not as a broken query string."""
    return (
        f"{base_url}?uid={quote(person_identifier, safe='')}"
        f"&useGoldStandard=AS_EVIDENCE"
        f"&fields=reCiterArticleFeatures.pmid,personIdentifier,"
        f"reCiterArticleFeatures.publicationDateStandardized"
        f"&analysisRefreshFlag=true"
        f"&retrievalRefreshFlag={retrieval_flag}"
    )


def create_session_with_retries(
    total_retries=3, 
    backoff_factor=2, 
    status_forcelist=(500, 502, 503, 504)
):
    """Returns a requests.Session configured with retries and backoff."""
    session = requests.Session()
    retry = Retry(
        total=total_retries,
        read=total_retries,
        connect=total_retries,
        backoff_factor=backoff_factor,
        status_forcelist=status_forcelist,
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session
	
# ------------------------------
# API Request Function
# ------------------------------

session = create_session_with_retries()
# ------------------------------------------------------------------------------
#  MAKE FEATURE-GENERATOR REQUEST
# ------------------------------------------------------------------------------
def make_curl_request(person_identifier):
    """
    Make a GET request to ReCiter's Feature Generator service for a given personIdentifier.
    
    - On the 1st day of the month, we request ALL_PUBLICATIONS.
    - On other days, ONLY_NEWLY_ADDED_PUBLICATIONS are requested.
    """
    rate_limited()

    retrieval_flag = (
        "ONLY_NEWLY_ADDED_PUBLICATIONS"
        if datetime.now().day != 1
        else "ALL_PUBLICATIONS"
    )

    curl_url = feature_generator_url(URL, person_identifier, retrieval_flag)

    headers = {
        "accept": "application/json",
        "api-key": API_KEY
    }

    try:
        response = session.get(curl_url, headers=headers, timeout=(10,180))

        if response.status_code == 200:
            logger.info(
                f"[{person_identifier}] Success: {len(response.text)} bytes received"
            )
            return "ok"
        logger.error(
            f"[{person_identifier}] Failed with status {response.status_code}: {response.text}"
        )
        return "http_error"

    except requests.exceptions.ConnectionError as e:
        # e.g. RemoteDisconnected ("Remote end closed connection without response")
        logger.exception(
            f"[{person_identifier}]  Connection error after retries: {e}"
        )
        return "connection_error"
    except requests.exceptions.RequestException as e:
        logger.exception(
            f"[{person_identifier}]  Exception occurred after retries: {e}"
        )
        return "error"
    finally:
        logger.info("")  # Blank line in logs for readability


def retry_connection_failures(person_identifiers, results, request=make_curl_request):
    """Retry, once and one at a time, the uids whose request died at the connection level
    (the remote end dropped it). HTTP errors such as a 500 are not retried: those uids fail
    the same way every run. Returns (retried, recovered)."""
    failed = [uid for uid, r in zip(person_identifiers, results) if r == "connection_error"]
    recovered = sum(1 for uid in failed if request(uid) == "ok")
    logger.info(f"Connection-error retry: {len(failed)} retried, {recovered} recovered"
                + (f" ({', '.join(failed)})" if failed else ""))
    return len(failed), recovered

# ------------------------------
# Main Execution
# ------------------------------

def main():
    logger.info("Starting Feature Generator Script.")
    start_metrics_collector()  # start CPU/memory monitoring

    try:
        # Connect to the database
        mysql_db = connect_mysql_server(DB_USERNAME, DB_PASSWORD, DB_HOST, DB_NAME)
        mysql_cursor = mysql_db.cursor()

        # Fetch all relevant personIdentifiers
        person_identifiers = get_person_identifier(mysql_cursor)

        logger.info(f"Total person identifiers: {len(person_identifiers)}")
        logger.info(f"Using {MAX_WORKERS} workers, rate limit {REQUESTS_PER_SECOND} req/sec")

        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            results = list(executor.map(make_curl_request, person_identifiers))

        retry_connection_failures(person_identifiers, results)

        logger.info("Processing complete for Feature Generator.")

    except Exception as e:
        logger.exception(f"Unexpected error in main(): {e}")

    finally:
        #upload_log_to_s3()
        logger.info("Uploaded logs to S3.")


if __name__ == "__main__":
    main()
