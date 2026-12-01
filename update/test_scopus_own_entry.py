"""own_entry picks the row's own Scopus record out of a shared-DOI result set."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import aar_universe_scopus as scop


def test_own_entry():
    a, b = {"eid": "2-s2.0-111"}, {"eid": "2-s2.0-222"}
    assert scop.own_entry([a, b], "222") is b          # shared DOI: the row's own record
    assert scop.own_entry([a, b], 222) is b            # id stored as a number
    assert scop.own_entry([a, b], "333") is None       # none is ours: never guess
    assert scop.own_entry([a, b], None) is None
    assert scop.own_entry([a], "333") is a             # single record: old behaviour
    assert scop.own_entry([a], None) is a
    assert scop.own_entry([{"error": "Result set was empty"}], "111") is None
    assert scop.own_entry([], "111") is None


if __name__ == "__main__":
    test_own_entry()
    print("ok")
