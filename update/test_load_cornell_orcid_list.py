"""loadCornellOrcidList.py: reading the file and working out the change. No database.

The iDs are ORCID's published examples and the NetIDs are made up.

Run: python3 update/test_load_cornell_orcid_list.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from loadCornellOrcidList import parse, plan, repeated, valid_orcid  # noqa: E402

A, B, X = "0000-0002-1825-0097", "0000-0001-5109-3700", "0000-0002-1694-233X"

assert valid_orcid(A) and valid_orcid(B) and valid_orcid(X)
assert not valid_orcid("0000-0002-1825-0098")   # wrong check digit
assert not valid_orcid("")

want = {("zz1", A), ("zz2", X)}
# Either column order, with or without a header, extra columns, case, spaces, blank lines.
assert parse(["orcid,netid\r\n", f"{A},zz1\r\n", f"{X},zz2\r\n"]) == (want, [])
assert parse([f"zz1,{A}\n", f"zz2,{X}\n"]) == (want, [])
assert parse(["netid,emplid,orcid\n", f"ZZ1 ,1234567,{A}\n", "\n", f"zz2,7654321,{X.lower()}\n"]) == (want, [])

# A bad line is reported, never skipped in silence.
for bad in ("zz1,", f",{A}", "zz1,0000-0002-1825-0098", f"zz1,{A},{B}", f"zz1,zz2,{A}"):
    pairs, problems = parse([f"zz2,{X}\n", bad + "\n"])
    assert pairs == {("zz2", X)} and len(problems) == 1 and problems[0].startswith("line 2"), bad
# A bad first line is not mistaken for a header.
assert len(parse(["zz1,oops\n"])[1]) == 1
# A header is only a header on line 1.
assert len(parse([f"zz1,{A}\n", "netid,orcid\n"])[1]) == 1


def row(i, netid, orcid, verified=0):
    return {"id": i, "netid": netid, "orcid": orcid, "verified": verified}


rows = [row(1, "ZZ1", A), row(2, "zz2", B), row(3, "zz3", B), row(4, "zz4", B, 1)]
add, remove, kept = plan(want, rows)
assert add == [("zz2", X)]                       # zz1 is already there, whatever its case
assert [r["id"] for r in remove] == [2, 3]       # zz2's old iD, and zz3 who left the list
assert [r["id"] for r in kept] == [4]            # verified rows stay
assert plan(want, [row(1, "zz1", A), row(2, "zz2", X)]) == ([], [], [])
assert repeated(["a", "b", "a", "a"]) == 1

print("ok")
