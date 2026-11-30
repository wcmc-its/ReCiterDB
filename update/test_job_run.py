"""job_run.py: the ledger can never fail the job, and it records the right status.

Run: python3 update/test_job_run.py
"""
import job_run


class FakeDb:
    """Records every statement; hands out increasing ids."""
    def __init__(self):
        self.sql, self.lastrowid = [], 0

    def cursor(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=None):
        self.sql.append((sql, params))
        if sql.startswith("INSERT"):
            self.lastrowid += 1

    def close(self):
        pass


def boom():
    raise RuntimeError("database is down")


def outcome(fn, classify=None):
    """(what fn did, final status, final detail) for one job_run.run()."""
    db = FakeDb()
    job_run._conn = lambda: db
    try:
        did = ("returned", job_run.run("j", fn, classify))
    except SystemExit as e:
        did = ("exit", e.code)
    except Exception as e:  # noqa: BLE001
        did = ("raised", type(e).__name__)
    sql, params = db.sql[-1]
    assert sql.startswith("UPDATE job_run SET status=%s"), sql
    return did, params[0], params[2]


def exits(code):
    def fn():
        raise SystemExit(code)
    return fn


# 1. A dead database changes nothing about the job: same return value, same exit code,
#    same exception.
job_run._conn = boom
assert job_run.start("j") is None
job_run.finish(None, "success")
job_run.finish(7, "success")
job_run.prune()
assert job_run.run("j", lambda: 42) == 42
for code in (0, 1, "refusing to build"):
    try:
        job_run.run("j", exits(code))
    except SystemExit as e:
        assert e.code == code
    else:
        raise AssertionError("SystemExit must be re-raised")
try:
    job_run.run("j", lambda: 1 / 0)
except ZeroDivisionError:
    pass
else:
    raise AssertionError("the job's own exception must be re-raised")

# 2. Status for each way out.
assert outcome(lambda: 0) == (("returned", 0), "success", None)
assert outcome(exits(0)) == (("exit", 0), "success", None)
assert outcome(exits(None)) == (("exit", None), "success", None)
assert outcome(exits(1)) == (("exit", 1), "failed", "exit 1")
assert outcome(exits("refusing to build")) == (("exit", "refusing to build"), "failed", "exit refusing to build")
assert outcome(lambda: 1 / 0) == (("raised", "ZeroDivisionError"), "failed", "ZeroDivisionError: division by zero")
assert outcome(exits(0), lambda code: ("partial", "failed steps: retrieveNIH"))[1:] == \
    ("partial", "failed steps: retrieveNIH")

# SIGTERM closes the row and exits 143, even when the job swallows SystemExit.
import os, signal


def swallows_system_exit():
    try:
        os.kill(os.getpid(), signal.SIGTERM)
    except (Exception, SystemExit):
        return 0
    return 0


signal.signal(signal.SIGTERM, signal.SIG_DFL)
assert outcome(swallows_system_exit) == (("exit", 143), "failed", "SIGTERM (deadline or eviction)")
signal.signal(signal.SIGTERM, signal.SIG_DFL)

# 3. A whole-run start closes stale rows first; a step start does not. Timestamps come
#    from the database in UTC.
db = FakeDb()
job_run._conn = lambda: db
assert job_run.start("j") == 1
assert db.sql[0][0].startswith("UPDATE job_run SET status='failed'")
assert "pod <=> %s OR started_at <" in db.sql[0][0], "must not close an overlapping live run"
assert db.sql[0][1][:2] == (job_run.STALE_DETAIL, "j")
assert db.sql[1][0].startswith("INSERT INTO job_run")
db.sql.clear()
assert job_run.start("j", step="s") == 2
assert len(db.sql) == 1 and db.sql[0][1][:2] == ("j", "s")
job_run.finish(2, "failed", detail="x" * 9000)
assert len(db.sql[-1][1][2]) == 4000
job_run.prune()
for sql, _ in db.sql:
    assert "NOW()" not in sql and "UTC_TIMESTAMP" in sql, sql

print("job_run ok")
