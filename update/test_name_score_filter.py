#!/usr/bin/env python3
"""AAR_NAME_SCORE on the real matcher: who is suggested, who is held back, what never moves.

Offline, invented people. Run: python3 update/test_name_score_filter.py
"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import aar_matcher as matcher                                             # noqa: E402
import aar_orchestrator as orch                                           # noqa: E402
import aar_universe_scopus as scop                                        # noqa: E402
import name_score                                                         # noqa: E402
from identity_index import (CampusRoster, IdentityIndex, cornell_former_enabled,  # noqa: E402
                            cornell_former_records, held_of, prior_names, single_flag)

fails = []


def check(what, got, want):
    if got != want:
        fails.append(what)
    print(f"[{'PASS' if got == want else 'FAIL'}] {what}", "" if got == want else f"{got!r} != {want!r}")


def person(cwid, given, middle, surname="Zorn", **kw):
    low = given.lower()
    return dict({"cwid": cwid, "given": given, "middle": middle, "surname": surname,
                 "given_norm": low, "surname_norm": surname.lower(), "pref_norm": "",
                 "pref_full": "", "dept": "", "dept_names": (), "division": "", "program": "",
                 "title": "", "person_type": "Faculty", "historical": False, "end_year": None,
                 "campus": "wcm"}, **kw)


def ids(cands):
    return [c["cwid"] for c in cands]


def why(cands):
    return {c["cwid"]: c["held_reason"] for c in held_of(cands)}


PEOPLE = [person("aaa1", "Marta", "Lee"), person("aaa2", "Mona", ""),
          person("aaa3", "Marta", "Rae"), person("aaa4", "Milo", "")]
off = IdentityIndex(PEOPLE)
on = IdentityIndex(PEOPLE, names={})

# switch off
got, n = off.candidates("Zorn", "Marta L", "ML")
check("off: a plain list, nobody scored or held",
      (type(got), any("name_score" in c or "held_reason" in c for c in got), held_of(got)),
      (list, False, []))
check("off: everyone on the surname and initial is suggested", len(got), n)

# the rule
got, n_on = on.candidates("Zorn", "Marta L", "ML")
check("on: the matching middle is suggested", ids(got)[:1], ["aaa1"])
check("on: other first names are held, with the reason",
      {k: v for k, v in why(got).items() if k in ("aaa2", "aaa4")},
      {"aaa2": "first_differs", "aaa4": "first_differs"})
check("on: the cohort still counts everyone", n_on, n)
for fore, initials in (("M", "M"), ("ML", "ML"), (None, "ML")):
    check(f"on: an initials-only byline ({fore}) is what it was",
          json.dumps(on.candidates("Zorn", fore, initials)[0]),
          json.dumps(off.candidates("Zorn", fore, initials)[0]))
only = IdentityIndex([person("bbb1", "Mona", "")], names={})
got, n = only.candidates("Zorn", "Marta", "M")
check("on: nobody left to suggest, one held, still a cohort of one",
      (ids(got), why(got), n), ([], {"bbb1": "first_differs"}, 1))
check("the cut is taken after the filter: a sixth person is not lost to five held ones",
      ids(IdentityIndex([person(f"c{i}", "Mona", "") for i in range(9)] + [person("good", "Mina", "")],
                        names={"good": [{"first": "Marta", "middle": "", "last": "Zorn", "n": 2}]}).candidates("Zorn", "Marta", "M")[0]), ["good"])

# same first name, another middle or none on file, or a nickname: suggested, ranked last
no_mid = IdentityIndex([person("ddd1", "Maxim", ""), person("ddd2", "Lawrence", "")], names={})
for what, fore, cwid in (("no middle on file", "Maxim R", "ddd1"), ("nickname", "Larry", "ddd2"),
                         ("nickname and a middle not on file", "Larry R", "ddd2")):
    for e in (False, True):
        check(f"{what}: suggested (external={e})",
              ids(no_mid.candidates("Zorn", fore, fore[0], external=e)[0]), [cwid])
two = IdentityIndex([person("ddd3", "Marta", "Rolf"), person("ddd4", "Marta", "Ruth")], names={})
got, _n = two.candidates("Zorn", "Marta Ruth", "MR")
check("another middle: suggested, below the one that agrees, nobody held",
      (ids(got), why(got)), (["ddd4", "ddd3"], {}))
mid = IdentityIndex([person("ddd5", "Mona", "")],
                    names={"ddd5": [{"first": "Marta", "middle": "Rae", "last": "Zorn", "n": 2}]})
got, _n = mid.candidates("Zorn", "Marta Lee", "ML")
check("another middle never ADDS a person by an earlier paper's name",
      any(c.get("name_added") for c in got), False)

# names from earlier papers
accepted = [{"cwid": "eee1", "fore": "Minnie", "last": "Zorn", "n": 1},
            {"cwid": "eee1", "fore": "Minnie Q", "last": "Zorn", "n": 1},
            {"cwid": "eee2", "fore": "Minnie", "last": "Zorn", "n": 1},
            {"cwid": "eee3", "fore": "M", "last": "Zorn", "n": 9}]
reviewed = [{"cwid": "EEE4", "wcm_author": "Minnie De La Zorn", "pmid": None, "doi": "10.1/A",
             "author_key": "k1"},
            {"cwid": "eee4", "wcm_author": "Minnie De La Zorn", "pmid": 7, "doi": "10.1/a",
             "author_key": "k2"}]
got = prior_names(accepted, reviewed, {"eee4": {"delazorn"}})
check("prior names: two papers make a name, whatever the middle", sorted(got), ["eee1"])
check("prior names: the same paper in two lanes counts once", "eee4" in got, False)
got4 = prior_names([], reviewed + [dict(reviewed[0], doi="10.1/b")], {"eee4": {"delazorn"}})
check("prior names: the person's own compound surname is kept whole",
      [(n["first"], n["last"], n["n"]) for n in got4["eee4"]], [("Minnie", "De La Zorn", 2)])

roster = [person("eee1", "Wilhelmina", ""), person("aaa2", "Mona", ""),
          person("ggg1", "Greta", "", surname="Quill"),
          person("fff1", "Other", "", surname="Nowhere", prior_only=True)]
names = {"eee1": got["eee1"],
         "ggg1": [{"first": "Greta", "middle": "", "last": "Zorn", "n": 2}],
         "fff1": [{"first": "Minnie", "middle": "", "last": "Zorn", "n": 4}]}
idx = IdentityIndex(roster, names=names)
got, n = idx.candidates("Zorn", "Minnie", "M")
check("prior name: reaches a person the directory name does not, and one on no roster",
      sorted(ids(got)), ["eee1", "fff1"])
check("prior name: labelled, never `full`, and marked as added",
      {(c["given_match"], c.get("name_source"), c.get("name_added")) for c in got},
      {("initial", "accepted", True)})
check("prior name: counted in the cohort", n, 3)
check("prior name: never one-candidate, so never in a bulk lane",
      single_flag(IdentityIndex(roster[3:], names=names).candidates("Zorn", "Minnie", "M")[0][0]), 0)
check("prior name: works when the directory surname is another",
      ids(idx.candidates("Zorn", "Greta", "G")[0]), ["ggg1"])
check("on no roster: unreachable by any other name",
      ids(idx.candidates("Nowhere", "Other", "O")[0]), [])

# ORCID
o = IdentityIndex(PEOPLE[1:2], names={}, orcid_cwid={"0000-0000-0000-0001": ("aaa2", "scholars")})
got, _n = o.candidates("Zorn", "Marta", "M", byline_orcid="0000-0000-0000-0001")
check("ORCID match is never held", (ids(got), why(got)), (["aaa2"], {}))


# PubMed lane: production's own suggestion is never held
class Scores:
    def __init__(self, final):
        self.final = final

    def scores(self, cwid):
        return {5: (self.final, self.final)} if cwid == "zz" else {}


crowd = IdentityIndex([person("zz", "Mona", "")] + [person(f"c{i}", "Mark", "") for i in range(7)],
                      names={})
author = {"last": "Zorn", "fore": "Marta", "initials": "M", "affiliations": []}
for final, want in ((30.0, ["zz"]), (29.9, [])):
    got = matcher.match_authorship(author, 5, crowd, Scores(final))
    check(f"production score {final}: suggested", ids(got), want)
    check(f"production score {final}: off the held list", "zz" not in why(got), bool(want))
check("nobody to propose: the already-curated check still sees a person",
      orch._lead(got) is not None, True)

# rows
cands = only.candidates("Zorn", "Marta", "M", external=True)[0]
row = scop._build_row({"prism:doi": "10.1/x", "eid": "2-s2.0-1"}, 1, 1, dict(author, orcid=None),
                      None, cands, "2026-01-01")
held = json.loads(row["held_candidates_json"])
check("a row naming nobody keeps the held person",
      (row["top_cwid"], row["candidate_cwids_json"], row["single_candidate"],
       [(h["cwid"], h["held_reason"], h["name_score"] < name_score.CUT) for h in held]),
      (None, "[]", None, [("bbb1", "first_differs", True)]))
row = scop._build_row({"prism:doi": "10.1/x", "eid": "2-s2.0-1"}, 1, 1, dict(author, orcid=None),
                      None, off.candidates("Quux", "Marta", "M")[0], "2026-01-01")
check("no one held: NULL", row["held_candidates_json"], None)

# two rosters
ith = IdentityIndex([person("abc12", "Marta", "", campus="cornell-ithaca")],
                    campus="cornell-ithaca", names={})
both = CampusRoster(only, ithaca=ith)
got, n = both.candidates("Zorn", "Marta", "M", ["Weill Cornell Medicine, New York, NY, USA; "
                                                "Cornell University, Ithaca, NY, USA"])
check("two rosters: held people of both, one cohort",
      (ids(got), list(why(got)), n, {c["cohort_size"] for c in list(got) + held_of(got)}),
      (["abc12"], ["bbb1"], 2, {2}))

# Cornell's directory beyond `identity` (AAR_CORNELL_FORMER)
def dirrow(netid, given, surname="Zorn", display=None, cwid=None, year=2005, affiliation="alumni"):
    return {"netid": netid, "given_name": given, "surname": surname, "cwid": cwid,
            "display_name": display or f"{given} {surname}", "netid_year": year,
            "affiliation": affiliation, "is_active_employee": 0, "primary_department": None,
            "title": None, "primary_college": None}


former = cornell_former_records(
    [dirrow("xx1", "Marta"), dirrow("xx2", "Marta", cwid="AAA9"), dirrow("ABC12", "Marta"),
     dirrow("xx3", "Greta", display="Greta Jo Zorn"), dirrow("xx4", "M"),
     dirrow("xx6", "Nora", year=2010, affiliation=None), dirrow("xx5", "Nora", year=2020)],
    {"aaa9", "abc12"})
check("directory: a NetID or a CWID already in identity is left out, and a bare initial",
      [(r["cwid"], r["middle"], r["person_type"]) for r in former],
      [("xx1", "", "Cornell Alumni"), ("xx3", "Jo", "Cornell Alumni"),
       ("xx6", "", "Cornell Inactive"), ("xx5", "", "Cornell Alumni")])


def ithaca(*people):
    return IdentityIndex(list(people) + former, campus="cornell-ithaca", names={})


CU, WCM = "Cornell University, Ithaca, NY, USA", "Weill Cornell Medicine, New York, NY, USA"
mona = person("cu1", "Mona", "", campus="cornell-ithaca")
got, n = ithaca(mona).candidates("Zorn", "Marta", "M", [CU])
check("directory: the full name is suggested when the roster has nobody, roster cohort kept",
      (ids(got), why(got), n, got[0]["cohort_size"]), (["xx1"], {"cu1": "first_differs"}, 1, 2))
check("directory: in no bulk lane", (single_flag(got[0]), got[0]["given_match"], got[0]["name_score"] > 0,
                                     "orcid_match" in got[0], "venue_fit" in got[0]),
      (0, "initial", True, False, False))
row = scop._build_row({"prism:doi": "10.1/x", "eid": "2-s2.0-1"}, 1, 1, dict(author, orcid=None),
                      got[0], got, "2026-01-01")
check("directory: the row names them and is not one-candidate",
      (row["top_cwid"], row["single_candidate"], row["top_given_match"], row["top_orcid_match"]),
      ("xx1", 0, "initial", None))
for fore in ("M", "ML", "Mar", "Mina", None):
    check(f"directory: not on {fore}", "xx1" in ids(ithaca().candidates("Zorn", fore, "M", [CU])[0]), False)
check("directory: a middle name that disagrees is not suggested or held",
      [ids(x) + list(why(x)) for x in (ithaca().candidates("Zorn", f, "G", [CU])[0]
                                       for f in ("Greta J", "Greta P"))], [["xx3"], []])
check("directory: two people of one name are both listed, never as one candidate",
      [(ids(x), single_flag(x[0])) for x in (ithaca().candidates("Zorn", "Nora", "N", [CU], pub_year=y)[0]
                                             for y in (2024, 2015))], [(["xx6", "xx5"], 0), (["xx6"], 0)])
same = person("cu2", "Marta", "", campus="cornell-ithaca")
plain = IdentityIndex([same], campus="cornell-ithaca", names={})
check("directory: a roster suggestion leaves the list as it was",
      json.dumps(ithaca(same).candidates("Zorn", "Marta", "M", [CU])),
      json.dumps(plain.candidates("Zorn", "Marta", "M", [CU])))
wcm = IdentityIndex([person("aaa1", "Marta", "")], names={})
bare = IdentityIndex([], campus="cornell-ithaca", names={})
for where in ([WCM], [WCM, CU]):
    check(f"directory: a WCM suggestion is untouched on {len(where)} campus(es)",
          json.dumps(CampusRoster(wcm, ithaca=ithaca()).candidates("Zorn", "Marta", "M", where)),
          json.dumps(CampusRoster(wcm, ithaca=bare).candidates("Zorn", "Marta", "M", where)))
check("directory: never on a WCM-only byline",
      ids(CampusRoster(only, ithaca=ithaca()).candidates("Zorn", "Marta", "M", [WCM])[0]), [])
two = CampusRoster(IdentityIndex([person("zz", "Mona", "")], names={}), ithaca=ithaca())
for final, want in ((30.0, ["zz"]), (29.9, ["xx1"])):
    check(f"directory: beside a held person production scores {final}",
          ids(matcher.match_authorship(dict(author, affiliations=[WCM, CU]), 5, two, Scores(final))), want)
for env, want in ((("on", "on"), True), ((None, "on"), False), (("on", None), False)):
    for key, val in zip(("AAR_NAME_SCORE", "AAR_CORNELL_FORMER"), env):
        os.environ.pop(key, None)
        if val:
            os.environ[key] = val
    check(f"directory: switches {env}", cornell_former_enabled(), want)

if fails:
    sys.exit(f"{len(fails)} FAILED")
print("PASS test_name_score_filter")
