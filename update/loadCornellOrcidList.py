#!/usr/bin/env python3
"""
Load Cornell's NetID -> ORCID list (the library's Affiliation Manager export).

There is no feed: the library sends a CSV now and then. Run this by hand each time one
arrives. The file is the whole list, so the tables are brought in line with it: new pairs
are added, and pairs the file no longer has are removed.

Two tables hold the list, and both are written in one transaction:
  cornell_pub_orcid_mapping   read by the AAR matcher (identity_index.py) and
                              syncCornellIdentities.py
  pubsource_orcid_person      NetID rows; read by Scholars for its ORCID queue

  python3 loadCornellOrcidList.py LIST.csv            # dry run: what would change
  python3 loadCornellOrcidList.py LIST.csv --apply    # write

Columns may come in any order, with or without a header: the iD and the NetID are told
apart by their shape, and other columns are ignored. A line without exactly one valid iD
and one NetID stops the run, because skipping it would remove that person's pair. So does
a file that would remove more than --max-remove percent of either table (a short file).

Only the list's own rows are ever removed: never another mapping_source, and never a row
marked verified. Removed pairs are printed on every run; keep the output of an --apply run
as the undo record. Each applied run adds a row to cornell_pub_import_batch.

To read the file from a pipe, give /dev/stdin as the path. Needs the DB_* variables.
"""
import argparse
import csv
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

ORCID = re.compile(r"\d{4}-\d{4}-\d{4}-\d{3}[\dX]")
NETID = re.compile(r"[a-z]{2,4}\d+")
BATCH_TYPE = "cornell_orcid_list"

# (label, rows that belong to the list, insert, delete)
TABLES = [
    ("cornell_pub_orcid_mapping",
     "SELECT id, netid AS netid, orcid, verified FROM cornell_pub_orcid_mapping "
     "WHERE mapping_source='manual_csv_import'",
     "INSERT INTO cornell_pub_orcid_mapping (netid, orcid, mapping_source, confidence_score) "
     "VALUES (:netid, :orcid, 'manual_csv_import', 100) ON DUPLICATE KEY UPDATE "
     "mapping_source=VALUES(mapping_source), confidence_score=VALUES(confidence_score)",
     "DELETE FROM cornell_pub_orcid_mapping WHERE id=:id "
     "AND mapping_source='manual_csv_import' AND COALESCE(verified,0)=0"),
    ("pubsource_orcid_person",
     "SELECT id, personIdentifier AS netid, orcid, verified FROM pubsource_orcid_person "
     "WHERE personIdentifierType='NetID' AND mapping_source='manual_csv'",
     "INSERT INTO pubsource_orcid_person "
     "(personIdentifier, personIdentifierType, orcid, confidence_type, mapping_source) "
     "VALUES (:netid, 'NetID', :orcid, 'source_provided', 'manual_csv') ON DUPLICATE KEY UPDATE "
     "confidence_type=VALUES(confidence_type), mapping_source=VALUES(mapping_source)",
     "DELETE FROM pubsource_orcid_person WHERE id=:id AND personIdentifierType='NetID' "
     "AND mapping_source='manual_csv' AND COALESCE(verified,0)=0"),
]


def valid_orcid(s):
    """Right shape and right check digit (ISO 7064 11,2)."""
    if not ORCID.fullmatch(s):
        return False
    total = 0
    for c in s.replace("-", "")[:-1]:
        total = (total + int(c)) * 2
    return s[-1] == "0123456789X"[(12 - total % 11) % 11]


def parse(lines):
    """CSV lines -> ({(netid, orcid)}, [problem]). Line 1 may be a header."""
    pairs, problems = set(), []
    for n, row in enumerate(csv.reader(lines), 1):
        cells = [c.strip() for c in row]
        if not any(cells):
            continue
        orcids = [c.upper() for c in cells if valid_orcid(c.upper())]
        netids = [c.lower() for c in cells if NETID.fullmatch(c.lower())]
        if len(orcids) == 1 and len(netids) == 1:
            pairs.add((netids[0], orcids[0]))
        elif n == 1 and any(c.lower() == "netid" for c in cells):
            continue
        else:
            problems.append(f"line {n}: {len(orcids)} valid iDs, {len(netids)} NetIDs")
    return pairs, problems


def plan(pairs, rows):
    """(pairs to add, rows to remove, verified rows kept though the file lacks them)."""
    have = {(r["netid"].strip().lower(), r["orcid"].strip().upper()) for r in rows}
    gone = [r for r in rows
            if (r["netid"].strip().lower(), r["orcid"].strip().upper()) not in pairs]
    return (sorted(pairs - have), [r for r in gone if not r["verified"]],
            [r for r in gone if r["verified"]])


def repeated(values):
    seen, twice = set(), set()
    for v in values:
        (twice if v in seen else seen).add(v)
    return len(twice)


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("csv")
    ap.add_argument("--apply", action="store_true", help="write; default is a dry run")
    ap.add_argument("--max-remove", type=float, default=5.0, metavar="PCT",
                    help="stop if more than this share of a table would go (default 5)")
    a = ap.parse_args()

    with open(a.csv, encoding="utf-8-sig", newline="") as f:
        pairs, problems = parse(f)
    if problems:
        print("\n".join(problems[:20]))
        sys.exit(f"{len(problems)} bad lines; nothing written. Fix the file and run again.")
    if not pairs:
        sys.exit("no pairs in the file; nothing written")
    print(f"file: {len(pairs)} pairs; {repeated(n for n, _ in pairs)} NetIDs with more than one iD, "
          f"{repeated(o for _, o in pairs)} iDs with more than one NetID")

    import aar_db
    from sqlalchemy import text
    # One transaction for both tables: a failure part way leaves both as they were.
    with aar_db.engine().begin() as c:
        todo, short = [], []
        for name, select, insert, delete in TABLES:
            rows = [dict(r) for r in c.execute(text(select)).mappings()]
            add, remove, kept = plan(pairs, rows)
            print(f"{name}: {len(rows)} rows now, {len(add)} to add, {len(remove)} to remove"
                  + (f", {len(kept)} verified rows kept" if kept else ""))
            for r in remove:
                print(f"  remove {r['netid']} {r['orcid']}")
            if len(remove) * 100 > len(rows) * a.max_remove:
                short.append(name)
            todo.append((name, insert, add, delete, remove))
        if short:
            sys.exit(f"more than {a.max_remove:g}% of {', '.join(short)} would be removed; nothing "
                     "written. Is the file complete? Raise --max-remove if it is.")
        if not a.apply:
            print("dry run: nothing written (add --apply)")
            return
        added = removed = 0
        for name, insert, add, delete, remove in todo:
            if add:
                c.execute(text(insert), [{"netid": n, "orcid": o} for n, o in add])
            if remove:
                c.execute(text(delete), [{"id": r["id"]} for r in remove])
            added += len(add)
            removed += len(remove)
        # records_updated holds the removals: the table has no column of its own for them.
        c.execute(text(
            "INSERT INTO cornell_pub_import_batch (batch_type, source_file, records_total, "
            "records_inserted, records_updated, status, completed_at) "
            "VALUES (:t, :f, :n, :a, :r, 'completed', CURRENT_TIMESTAMP)"),
            {"t": BATCH_TYPE, "f": os.path.basename(a.csv), "n": len(pairs), "a": added, "r": removed})
    print(f"written: {added} rows added, {removed} removed, across both tables")


if __name__ == "__main__":
    main()
