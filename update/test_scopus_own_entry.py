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


def test_replay_author():
    from identity_index import CAMPUS_ITHACA
    w = next(iter(scop.load_family_afids()))
    i = next(iter(scop.load_family_afids(scop.ITHACA_AFID_LIST)))

    def au(name, *afids):
        return {"surname": name, "given-name": "A", "initials": "A.",
                "afid": [{"$": a} for a in afids]}
    entry = {"author": [au("Wcm", w), au("Ith", i), au("Dual", w, i), au("Else", "1")]}

    class Ith:
        campus = CAMPUS_ITHACA

    class Roster:                       # a CampusRoster's shape: no .campus, an .ithaca
        ithaca = Ith()
    r = Roster()
    assert scop.replay_author(entry, 0, r)[1] is r                 # WCM author: the roster
    hit, idx = scop.replay_author(entry, 1, r)
    assert hit["last"] == "Ith" and idx is r.ithaca                # Ithaca lane: its own roster
    assert scop.replay_author(entry, 2, r)[1] is r                 # dual afid: the WCM lane's
    assert scop.replay_author(entry, 3, r) is None                 # neither family
    assert scop.replay_author(entry, 1, object()) is None          # no Ithaca roster: never WCM
    ith = Ith()
    assert scop.replay_author(entry, 1, ith)[1] is ith             # a bare Ithaca index


if __name__ == "__main__":
    test_own_entry()
    test_replay_author()
    print("ok")
