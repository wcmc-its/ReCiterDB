"""job_run: one row per cluster job run (and per run_all.py step), setup/table_job_run_v3.22.sql.

Scholars copies the finished whole-run rows onto its ETL status page, so a failed or hung
job here is seen there instead of only through kubectl.

BEST-EFFORT: every database error is logged and swallowed. A write to this table can
never fail or slow down the job it describes (10s connect, 30s read/write timeouts), and
a missing table or unset DB_* env just means no row.

Timestamps are UTC and set by the database (UTC_TIMESTAMP(3)), never NOW() or a client
clock: a session time zone a few hours off would shift every age Scholars shows.

Run the self-check: python3 update/test_job_run.py
"""
import logging
import os
import signal
import sys

logger = logging.getLogger("job_run")

STALE_DETAIL = "no end row (pod killed, restarted or hung)"
STALE_HOURS = 20    # under every job's interval, over a manual run overlapping a scheduled one
RETENTION_DAYS = 180


class Terminated(BaseException):
    """SIGTERM. A BaseException of our own, because jobs catch SystemExit around optional
    work (buildIdentity's optional sources) and would carry on past a plain sys.exit."""


def _conn():
    import pymysql  # lazy: importable (and testable) without the driver

    return pymysql.connect(
        host=os.environ["DB_HOST"],
        user=os.environ["DB_USERNAME"],
        password=os.environ["DB_PASSWORD"],
        database=os.environ.get("DB_NAME", "reciterdb"),
        charset="utf8mb4",
        autocommit=True,
        connect_timeout=10,
        read_timeout=30,
        write_timeout=30,
    )


def _execute(statements):
    """Run (sql, params) pairs on a fresh connection; return the last lastrowid, or None on
    any error. A fresh connection each time: jobs run for hours and an idle one is dropped."""
    try:
        db = _conn()
        try:
            with db.cursor() as c:
                for sql, params in statements:
                    c.execute(sql, params)
                return c.lastrowid
        finally:
            db.close()
    except Exception as e:  # noqa: BLE001 - the ledger must never fail the job
        logger.warning("job_run write skipped (%s: %s)", type(e).__name__, e)
        return None


def start(job, step=None):
    """Insert a `running` row and return its id (None if the write failed).

    A whole-run start (step=None) first closes rows of this job still `running` whose
    pod was killed before it could write an end row: rows from this same pod (a container
    restart) and rows older than STALE_HOURS. Not every running row: a manual run that
    overlaps a scheduled one must not mark it failed, since Scholars copies a finished
    row once and would keep the wrong status."""
    pod = os.environ.get("HOSTNAME")
    statements = []
    if step is None:
        statements.append((
            "UPDATE job_run SET status='failed', completed_at=UTC_TIMESTAMP(3), detail=%s "
            "WHERE job=%s AND status='running' "
            "AND (pod <=> %s OR started_at < UTC_TIMESTAMP() - INTERVAL %s HOUR)",
            (STALE_DETAIL, job, pod, STALE_HOURS)))
    statements.append((
        "INSERT INTO job_run (job, step, started_at, status, pod, image) "
        "VALUES (%s, %s, UTC_TIMESTAMP(3), 'running', %s, %s)",
        (job, step, pod, os.environ.get("IMAGE_TAG"))))
    return _execute(statements)


def finish(run_id, status, rows=None, detail=None):
    """Close a row. status: success | failed | partial | skipped."""
    if run_id is None:
        return
    _execute([(
        "UPDATE job_run SET status=%s, completed_at=UTC_TIMESTAMP(3), rows_processed=%s, "
        "detail=%s WHERE id=%s", (status, rows, detail and str(detail)[:4000], run_id))])


def prune():
    _execute([("DELETE FROM job_run WHERE started_at < UTC_TIMESTAMP() - INTERVAL %s DAY",
               (RETENTION_DAYS,))])


def run(job, fn, classify=None):
    """Call fn() inside a whole-run row and re-raise whatever it raises.

    Entry points leave through sys.exit, so SystemExit is caught, recorded and re-raised.
    classify(exit_code) -> (status, detail) overrides the default (0/None = success, else
    failed) for jobs with their own notion of partial. SIGTERM (activeDeadlineSeconds, pod
    eviction) closes the row `failed` the same day and exits 143; a script that installs
    its own handler afterwards keeps it."""
    def _terminate(*_):
        raise Terminated()

    if signal.getsignal(signal.SIGTERM) is signal.SIG_DFL:
        try:
            signal.signal(signal.SIGTERM, _terminate)
        except ValueError:  # not the main thread
            pass
    run_id = start(job)
    try:
        result = fn()
    except SystemExit as e:
        code = e.code
        if classify:
            status, detail = classify(code)
        elif code in (None, 0):
            status, detail = "success", None
        else:
            status, detail = "failed", f"exit {code}"
        finish(run_id, status, detail=detail)
        raise
    except Terminated:
        finish(run_id, "failed", detail="SIGTERM (deadline or eviction)")
        sys.exit(143)
    except BaseException as e:
        finish(run_id, "failed", detail=f"{type(e).__name__}: {e}")
        raise
    status, detail = classify(0) if classify else ("success", None)
    finish(run_id, status, detail=detail)
    return result
