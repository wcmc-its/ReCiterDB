#!/usr/bin/env python3
"""v3.26 authorship_review_event: the history trigger can never block a curator's write.

An error inside ar_log_event fails the authorship_review UPDATE that fired it, so this
checks that no event column is narrower than its source, nothing nullable lands in a NOT
NULL column, there is no foreign key, re-running is safe, and every automatic writer's
note still carries the 'auto' marker the trigger uses to tell it from a curator.

Offline: no database. Run: python3 update/test_authorship_review_event_ddl.py
"""
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def read(*p):
    with open(os.path.join(ROOT, *p)) as f:
        return f.read()


def columns(sql, table):
    """{column: definition} of a CREATE TABLE, comments removed."""
    body = re.search(rf"^CREATE TABLE IF NOT EXISTS `{table}` \((.*?)^\) ENGINE=([^\n]*)", sql, re.M | re.S)
    return dict(re.findall(r"^\s*`(\w+)`\s+(.*?),?\s*$", body.group(1), re.M)), body.group(2)


strip = lambda sql: re.sub(r"--[^\n]*", "", sql)
code = strip(read("setup", "table_authorship_review_event_v3.26.sql"))
event, options = columns(code, "authorship_review_event")
parent, _ = columns(strip(read("setup", "table_authorship_review.sql")), "authorship_review")
fails = []

width = lambda d: int(re.search(r"VARCHAR\((\d+)\)", d).group(1))
for col, src in [("old_person", "resolution_cwid"), ("new_person", "resolution_cwid"),
                 ("proposed_person", "top_cwid"), ("reviewer", "reviewer")]:
    if width(event[col]) < width(parent[src]):
        fails.append(f"{col} is narrower than authorship_review.{src}")
for col in ("old_status", "new_status"):   # an ENUM would refuse a status added to the parent later
    if width(event[col]) < max(map(len, re.findall(r"'(\w+)'", parent["status"]))):
        fails.append(f"{col} is too narrow for authorship_review.status")
if event["note"].split()[0] != parent["note"].split()[0]:
    fails.append("note must have the type of authorship_review.note")
not_null = {c for c, d in event.items() if "NOT NULL" in d}
if not_null != {"id", "review_id", "at"}:
    fails.append(f"NOT NULL on a nullable source: {sorted(not_null - {'id', 'review_id', 'at'})}")
if re.search(r"FOREIGN KEY|REFERENCES", code, re.I):
    fails.append("no foreign key: it could refuse a curator's write")
if "COLLATE=utf8mb4_unicode_ci" not in options:
    fails.append("not pinned to utf8mb4_unicode_ci (authorship_review's collation since v2.7)")

if re.search(r"\bDROP\b|\bTRUNCATE\b|CREATE TABLE(?! IF NOT EXISTS)|CREATE TRIGGER", code):
    fails.append("must be re-runnable without dropping anything")

# The trigger reads "automatic" off the note; a status writer without it would be
# recorded under the last curator's name.
writers = 0
for name in sorted(os.listdir(os.path.join(ROOT, "update"))):
    if not name.endswith(".py") or name.startswith("test_"):
        continue
    src = read("update", name)
    if re.search(r"TRUNCATE[^\n]*authorship_review|all_tables = \[[^\]]*authorship_review", src):
        fails.append(f"update/{name} truncates the review tables")
    if re.search(r"UPDATE authorship_review\b[^;]{0,300}?SET\s+(oa\.)?status ?=", src):
        writers += 1
        if not re.search(r"""["']auto: """, src):
            fails.append(f"update/{name} changes status without an 'auto: ' note")
if writers != 5:
    fails.append(f"{writers} automatic status writers in update/, expected 5: check the new one "
                 "against the REVIEWER rule in the migration header, then update this count")
openalex = read("update", "aar_universe_openalex.py")
for prefix in ("auto: Scopus lane holds DOI ", "auto: published version "):
    if prefix not in openalex or f"LIKE '{prefix}%'" not in code:
        fails.append(f"trigger and aar_universe_openalex.py disagree on the note {prefix!r}")

for f in fails:
    print("FAIL", f)
if fails:
    sys.exit(1)
print("PASS test_authorship_review_event_ddl")
