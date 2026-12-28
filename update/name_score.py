#!/usr/bin/env python3
"""ReCiter's first- and middle-name score, and the cut the AAR matcher puts on it.

`reciter_name_score` is a port of ScoreByNameStrategy.java (ReCiter, e7866157) for one
identity name against one byline forename, the surname taken as agreed. It is held to the
Java by tests/fixtures/name_score_golden.json, which scripts/name_score_golden/ regenerates
from ReCiter itself: when that class changes, regenerate and fix whatever fails.

`assess` is ours: the best score over every name we hold for a person, and the reason the
person is held back when it is under CUT.

  python name_score.py          # checks the port against the golden file and the rule
"""
import os
import re
import unicodedata

# First name matches, and the middle agrees or the byline prints none. Decided rows of
# 70 days (plan 2026-12-21): 98% (PubMed) and 99% (Scopus, OpenAlex) of picks at or over it
# were right; at 0.9, 93%.
CUT = 1.5
# What a missing middle name is worth on the external lanes: suggested, below any name whose
# middle agrees.
_NO_MIDDLE = 1.55
# ReCiter's score for the right first name on a byline that prints no middle.
_FIRST_ONLY = 2.303
# Under the cut, but the first name is theirs: somebody the matcher already found stays
# suggested, below everybody at or over it. Often wrong, and shown on purpose: a curator
# would rather dismiss a namesake than miss the person. `assess` still gives the reason, so
# nobody is ADDED on such a name.
STILL_SUGGESTED = frozenset(("middle_differs", "middle_unknown", "nickname"))

# Publication Manager carries a copy (src/lib/nicknames.ts) and its test compares
# NICKNAMES_SHA256, so the two change together. A name may sit in more than one group.
NICKNAMES = (
    "michael mike mick", "lawrence larry laurence", "thomas tom tommy",
    "robert bob rob bobby", "william bill will billy liam", "james jim jimmy jamie",
    "john jack johnny jon", "richard rick dick rich", "charles chuck charlie",
    "edward ed ted eddie", "joseph joe joey", "david dave", "daniel dan danny",
    "steven steve stephen", "anthony tony",
    "katherine kate kathy katie catherine cathy kathryn katy",
    "elizabeth liz beth betsy eliza lisa", "margaret peggy maggie meg",
    "patricia pat patty tricia", "susan sue suzanne", "jennifer jen jenny",
    "christopher chris kris", "matthew matt", "andrew andy drew", "gregory greg",
    "jeffrey jeff geoffrey geoff", "kenneth ken kenny", "ronald ron", "donald don",
    "timothy tim", "benjamin ben", "samuel sam", "alexander alex sasha",
    "nicholas nick nicolas", "natalie natalya natalia", "judith judy",
    "deborah deb debbie debra", "rebecca becky", "victoria vicky tori",
    "theodore ted theo", "gerald jerry gerry", "peter pete", "frederick fred",
    "philip phil", "raymond ray", "leonard len", "walter walt", "barbara barb",
    "cynthia cindy", "pamela pam", "sandra sandy", "jacqueline jackie", "jessica jess",
    "abigail abby", "madeline maddie", "isabelle isabella bella", "olivia olive",
    "francis frank", "henry hank harry", "albert al", "allen alan allan",
    "stephanie steph", "valerie val", "virginia ginny", "jonathan jon")
NICKNAMES_SHA256 = "eb30c64eb5a0542bd09b234478707473bc3f1ddd802f2d528168a36a84f3a91b"
_NICK = {}
for _group in NICKNAMES:
    for _name in _group.split():
        _NICK.setdefault(_name, set()).update(set(_group.split()) - {_name})


def enabled():
    """AAR_NAME_SCORE=on. Off by default: a merge to master deploys."""
    return (os.environ.get("AAR_NAME_SCORE") or "").strip().lower() == "on"


# The port: ScoreByNameStrategy.java, commit e7866157.
FIRST_SCORES = {
    "full-exact": 1.852,
    "full-prefix": 1.852,
    "full-suffix": 1.852,
    "inferredInitials-prefix": 1.852,
    "inferredInitials-exact": 0.441,
    "full-fuzzy": -0.75,
    "noMatch": -1.941,
    "full-conflictingAllButInitials": -2.646,
    "full-conflictingEntirely": -3.087,
}

MIDDLE_EXACT = 1.588
MIDDLE_EXACT_SINGLE_INITIAL = 1.191
MIDDLE_INITIAL = 0.794
MIDDLE_FUZZY = 0.0
MIDDLE_NO_MATCH = -0.794
MIDDLE_CONFLICT = -1.588
MIDDLE_IDENTITY_NULL = 0.794

COMBINED_FIRST_LAST = 0.451
WRONG_ORDER = -0.804
EXTRA_FIRST = -1.608
EXTRA_MIDDLE = -0.804
EXTRA_FIRST_MIDDLE = 0.804


def _trim(text):
    """Java's String.trim(): drop spaces and control characters from both ends."""
    return text.strip("".join(map(chr, range(33))))


def _clean(name, removed):
    """Delete the `removed` characters, then strip accents as ReCiterStringUtil.deAccent does."""
    decomposed = unicodedata.normalize("NFD", re.sub(removed, "", name, flags=re.ASCII))
    return _trim(re.sub("[\u0300-\u036f]", "", decomposed))


def _fold(text):
    """Key under which two strings are equal exactly when Java's equalsIgnoreCase says so."""
    folded = []
    for char in text:
        upper = char.upper()
        folded.append(upper.lower() if len(upper) == 1 else char)
    return "".join(folded)


def _same(left, right):
    return _fold(left) == _fold(right)


def _drop_whitespace(name):
    """Tabs and line breaks inside a byline survive _clean; one ReCiter rule ignores them."""
    return re.sub(r"\s", "", name, flags=re.ASCII)


def _capitals(name):
    return "".join(char for char in name if char.isupper())


def _has_two_capitals(name):
    """Only A-Z count here, although _capitals keeps accented and non-Latin capitals too."""
    return len(re.findall("[A-Z]", name)) > 1


def _edit_distance(left, right):
    """Levenshtein distance; case-sensitive, as in ReCiter."""
    previous = list(range(len(right) + 1))
    for row, left_char in enumerate(left, 1):
        current = [row]
        for column, right_char in enumerate(right, 1):
            replace = previous[column - 1] + (left_char != right_char)
            current.append(min(previous[column] + 1, current[-1] + 1, replace))
        previous = current
    return previous[-1]


def _result(first_type, middle_score, modifier_score=0.0):
    return first_type, round(FIRST_SCORES[first_type] + middle_score + modifier_score, 3)


def _prefix_type(first):
    return "inferredInitials-prefix" if len(first) == 1 else "full-prefix"


def _shares_three_letters(first, fore):
    return len(first) >= 3 and len(fore) >= 3 and _same(first[:3], fore[:3])


def _score_without_middle(first, fore, raw_first):
    first_low = first.lower()
    fore_low = fore.lower()
    raw_first = _trim(raw_first)
    has_several_parts = " " in raw_first or "-" in raw_first
    raw_initials = "".join(part[:1] for part in re.split(r"[-\s]", raw_first, flags=re.ASCII))

    if _same(first, fore):
        return _result("full-exact", MIDDLE_IDENTITY_NULL)
    if _same(first, _drop_whitespace(fore)):
        return _result("full-exact", MIDDLE_IDENTITY_NULL, COMBINED_FIRST_LAST)
    if has_several_parts and _same(raw_initials, fore):
        return _result("inferredInitials-exact", MIDDLE_IDENTITY_NULL)
    if fore_low.startswith(first_low):
        return _result(_prefix_type(first), MIDDLE_IDENTITY_NULL, EXTRA_FIRST)
    if first_low.startswith(fore_low):
        return _result("inferredInitials-exact", MIDDLE_IDENTITY_NULL)
    if _shares_three_letters(first, fore):
        return _result("full-fuzzy", MIDDLE_IDENTITY_NULL)
    if len(first) >= 4 and _edit_distance(first, fore) == 1:
        return _result("full-fuzzy", MIDDLE_IDENTITY_NULL)
    if _same(first[0], fore[0]):
        return _result("full-conflictingAllButInitials", MIDDLE_IDENTITY_NULL)
    return _result("full-conflictingEntirely", MIDDLE_IDENTITY_NULL)


def _score_blank_middle(first, fore):
    """Middle name stored as "" rather than null: ReCiter treats the empty middle as matching."""
    if _same(first, fore):
        return _result("full-exact", MIDDLE_EXACT)
    if _same(first[0], fore):
        return _result("inferredInitials-exact", MIDDLE_EXACT)
    if fore.lower().startswith(first.lower()):
        return _result("full-exact", MIDDLE_EXACT, EXTRA_FIRST_MIDDLE)
    if _same(first, _drop_whitespace(fore)):
        return _result("full-exact", 0.0, COMBINED_FIRST_LAST)
    if _has_two_capitals(first) and _same(_capitals(first), fore):
        return _result("inferredInitials-exact", MIDDLE_INITIAL)
    if fore.lower().endswith(first.lower()):
        return _result("full-suffix", MIDDLE_NO_MATCH, EXTRA_FIRST)
    return _result("noMatch", MIDDLE_EXACT, EXTRA_MIDDLE)


def _score_with_middle(first, middle, fore):
    first_low = first.lower()
    middle_low = middle.lower()
    fore_low = fore.lower()
    first_initial = first[0]
    middle_initial = middle[0]
    middle_exact = MIDDLE_EXACT_SINGLE_INITIAL if len(middle) == 1 else MIDDLE_EXACT
    starts_with_first = fore_low.startswith(first_low)
    after_first = fore_low[len(first_low):]

    if _same(first + middle, fore):
        return _result("full-exact", middle_exact)
    if starts_with_first and after_first.endswith(middle_low):
        return _result("full-exact", middle_exact, EXTRA_FIRST_MIDDLE)
    if _same(first + middle_initial, fore):
        return _result("full-exact", MIDDLE_INITIAL)
    if starts_with_first and after_first.endswith(middle_initial.lower()):
        return _result("full-exact", MIDDLE_INITIAL, EXTRA_FIRST_MIDDLE)
    if _same(first_initial + middle_initial, fore):
        return _result("inferredInitials-exact", MIDDLE_INITIAL)
    if _same(first_initial + middle, fore):
        return _result("inferredInitials-exact", middle_exact)
    if _same(first, _drop_whitespace(fore)):
        # ReCiter's "first + last" rule fires here, so the unmatched middle name costs nothing.
        return _result("full-exact", 0.0, COMBINED_FIRST_LAST)
    if starts_with_first and after_first.startswith(middle_low):
        return _result("full-exact", middle_exact, EXTRA_FIRST_MIDDLE)
    if starts_with_first and after_first.startswith(middle_initial.lower()):
        return _result("full-exact", MIDDLE_INITIAL, EXTRA_FIRST_MIDDLE)
    if _same(middle_initial + first_initial, fore):
        return _result("inferredInitials-exact", MIDDLE_INITIAL, WRONG_ORDER)
    if _has_two_capitals(first) or _has_two_capitals(middle):
        if _same(_capitals(first) + _capitals(middle), fore):
            return _result("inferredInitials-exact", MIDDLE_INITIAL)
    if _has_two_capitals(first) and _same(_capitals(first), fore):
        return _result("inferredInitials-exact", MIDDLE_NO_MATCH)
    if _has_two_capitals(first) and _same(_capitals(first) + middle, fore):
        return _result("inferredInitials-exact", middle_exact)
    if starts_with_first:
        return _result(_prefix_type(first), MIDDLE_NO_MATCH, EXTRA_FIRST)
    if fore_low.endswith(first_low):
        return _result("full-suffix", MIDDLE_NO_MATCH, EXTRA_FIRST)
    if _same(middle, fore):
        return _result("noMatch", middle_exact)
    if fore_low.startswith(middle_low) or fore_low.endswith(middle_low):
        return _result("noMatch", middle_exact, EXTRA_MIDDLE)
    if _edit_distance(first + middle, fore) <= 2:
        return _result("full-fuzzy", MIDDLE_FUZZY)
    if len(first) >= 4 and _edit_distance(first, fore) <= 1:
        return _result("full-fuzzy", MIDDLE_NO_MATCH)
    if _shares_three_letters(first, fore):
        return _result("full-fuzzy", MIDDLE_NO_MATCH)
    if _same(middle + first_initial, fore):
        # Only letters such as the Turkish dotless i get here; others match on the middle name above.
        return _result("inferredInitials-exact", middle_exact, WRONG_ORDER)
    if _same(first_initial, fore):
        return _result("inferredInitials-exact", MIDDLE_NO_MATCH)
    if _same(first_initial, fore[0]):
        return _result("full-conflictingAllButInitials", MIDDLE_NO_MATCH)
    return _result("full-conflictingEntirely", MIDDLE_CONFLICT)


def reciter_name_score(first, middle, fore):
    """Return (first-name match type, first + middle + modifier score), or None without a usable name.

    first, middle: the identity's raw first and middle name. Pass middle=None when there is none;
        ReCiter scores "" differently (see _score_blank_middle).
    fore: the byline's raw forename field, middle names included.
    The total leaves out ReCiter's last-name score and its first-name-frequency bonus.
    """
    first_clean = _clean(first or "", r'[-.",()\s]')
    fore_clean = _clean(_trim(fore or ""), r'[-."() ]')
    if not first_clean or not fore_clean:
        return None
    if middle is None:
        return _score_without_middle(first_clean, fore_clean, first)
    middle_clean = _clean(middle, r'[-.",()\s]')
    if not middle_clean:
        return _score_blank_middle(first_clean, fore_clean)
    return _score_with_middle(first_clean, middle_clean, fore_clean)


# The matcher's rule on top of it.
def _letters(name):
    return _clean(name or "", r'[-.",()\s]')


def _score(first, middle, fore):
    """`reciter_name_score` with a blank middle read as none on file. ReCiter itself scores ""
    as a middle name that matches everything ("Paul" on "Paul James": 4.244, not 1.038),
    which would hide the missing-middle question the cut is about."""
    return reciter_name_score(first, middle if _letters(middle) else None, fore)


def spelled_out(fore):
    """The byline spells out a first name: "Mark M" and "Yi", not "M", "JL", "J.-L." or "J P"."""
    tok = (fore or "").split()[:1]
    if not tok:
        return False
    letters = _letters(tok[0])
    return not (len(letters) <= 1 or (tok[0].isupper() and len(letters) <= 2)
                or re.fullmatch(r"([A-Z]\.-?)+", tok[0]))


def _words(name):
    return [w for w in (_letters(w).lower() for w in re.split(r"[-.\s]+", name or "")) if w]


def _words_agree(first, middle, fore):
    """The byline's own words carry the match. ReCiter compares with the spaces taken out, so
    to it "Ki Hong" agrees with Ki Heon (the middle initial H follows "Ki") and "Anne-Claire"
    with Anne E. (it ends in e). Here a word of the byline must start a middle name on file,
    or a middle name start it."""
    words, first, middles = _words(fore), "".join(_words(first)), _words(middle)
    joined = "".join(words)
    if joined in (first, first + "".join(middles), first + "".join(middles)[:1]):
        return True
    rest = next((words[k:] for k in range(1, len(words)) if "".join(words[:k]) == first), None)
    return rest is not None and any(w.startswith(m) or m.startswith(w)
                                    for w in rest for m in middles)


def assess(names, fore, external):
    """(score, name, reason): the best of `names` ({"first", "middle", ...}) against a
    spelled-out byline forename. `reason` is None when that is a name to suggest, else why
    not, in the words Publication Manager keys its text on: middle_differs, middle_unknown,
    prefix, spelling, nickname, first_differs. (None, None, None) if nothing could be scored.

    `external` (Scopus, OpenAlex) also accepts a nickname, and a person with the same first
    name and no middle name on file. On PubMed those two were right 10 times in 32 and 46 in
    76, so there they are only reasons."""
    scored = []
    for name in names:
        got = _score(name["first"], name["middle"], fore)
        if got:
            scored.append((got[1], got[0], name))
    if not scored:
        return None, None, None
    agree = [s for s in scored if s[0] >= CUT and _words_agree(s[2]["first"], s[2]["middle"], fore)]
    if agree:
        score, _kind, name = max(agree, key=lambda s: s[0])
        # A byline of one name says nothing about a middle: no order among those it matches.
        return (score if len(_words(fore)) > 1 else min(score, _FIRST_ONLY)), name, None
    score, kind, name = max(scored, key=lambda s: s[0])

    words = " ".join(fore.lower().split()) + " "
    same = next((n for n in names if len(_letters(n["first"])) > 1
                 and words.startswith(" ".join(n["first"].lower().split()) + " ")), None)
    if same:
        if not any(_letters(n["middle"]) for n in names):
            return (max(score, _NO_MIDDLE), same, None) if external else (
                score, same, "middle_unknown")
        return score, same, "middle_differs"
    for n in names:
        for alias in _NICK.get(_letters(n["first"]).lower(), ()):
            got = _score(alias, n["middle"], fore)
            if got and got[1] >= CUT and _words_agree(alias, n["middle"], fore):
                return (got[1], n, None) if external else (score, n, "nickname")
    # A nickname whose middle does not agree, or is not on file: "James M" for Jim.
    by_nick = next((n for n in names if _NICK.get(_letters(n["first"]).lower(), set())
                    & {_letters(fore.split()[0]).lower()}), None)
    if by_nick:
        return score, by_nick, "nickname"
    # HR often files a middle name with the first: "Or Shay" for givenName "Or Eliezer".
    byline_first = _letters(fore.split()[0]).lower()
    for n in names:
        word = _letters((n["first"].split() or [""])[0]).lower()
        if len(word) > 1 and word == byline_first:
            return score, n, "middle_differs"
        if byline_first in _NICK.get(word, ()):
            return score, n, "nickname"
    if kind in ("full-exact", "full-prefix", "full-suffix", "inferredInitials-prefix",
                "inferredInitials-exact"):
        return score, name, "prefix"
    return score, name, "spelling" if kind == "full-fuzzy" else "first_differs"


def _selftest():
    import json
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "tests", "fixtures",
                        "name_score_golden.json")
    with open(path) as f:
        cases = json.load(f)
    bad = []
    for c in cases:
        got = reciter_name_score(c["first"], c["middle"], c["fore"])
        want = None if c["total"] is None else (c["first_type"], c["total"])
        if got != want:
            bad.append((c, got))
    ok = not bad
    print(f"[{'PASS' if ok else 'FAIL'}] port agrees with ReCiter on {len(cases)} cases", bad[:3])

    import hashlib
    same = hashlib.sha256("\n".join(NICKNAMES).encode("utf-8")).hexdigest() == NICKNAMES_SHA256
    ok &= same
    print(f"[{'PASS' if same else 'FAIL'}] nicknames match their digest (change it here and in "
          "Publication Manager's src/lib/nicknames.ts together)")

    def rule(names, fore, external=False):
        score, _name, why = assess([dict(zip(("first", "middle"), n)) for n in names], fore, external)
        return why or ("suggest" if score is not None else None)

    for what, got, want in (
        ("same first and middle", rule([("Mark", "Lee")], "Mark L"), "suggest"),
        ("byline prints no middle", rule([("Mark", "Lee")], "Mark"), "suggest"),
        ("middle differs", rule([("Mark", "Lee")], "Mark R"), "middle_differs"),
        ("the middle initial must be a word, not a letter inside one",
         rule([("Ki", "Heon")], "Ki Hong"), "middle_differs"),
        ("...nor its last letter", rule([("Anne", "E")], "Anne-Claire", True), "prefix"),
        ("first name run into the middle", rule([("Mary", "Ann")], "MaryAnn"), "suggest"),
        ("first name spaced differently", rule([("Xiaoming", "")], "Xiao Ming"), "suggest"),
        ("a second middle name", rule([("Mark", "Lee")], "Mark R L"), "suggest"),
        ("one-name byline: no order between those it matches",
         assess([{"first": "Mark", "middle": ""}], "Mark", False)[0]
         == assess([{"first": "Mark", "middle": "Lee"}], "Mark", False)[0], True),
        ("different first name", rule([("Mona", "")], "Mark R"), "first_differs"),
        ("no middle on file, PubMed", rule([("Mark", "")], "Mark R"), "middle_unknown"),
        ("no middle on file, external", rule([("Mark", "")], "Mark R", True), "suggest"),
        ("a middle under another name counts as on file",
         rule([("Mark", ""), ("Mark", "Lee")], "Mark R", True), "middle_differs"),
        ("nickname, PubMed", rule([("Lawrence", "")], "Larry"), "nickname"),
        ("nickname, external", rule([("Lawrence", "")], "Larry", True), "suggest"),
        ("middle filed with the first name", rule([("Or Eliezer", "")], "Or"), "middle_differs"),
        ("same, another middle", rule([("Marie Anne", "")], "Marie B."), "middle_differs"),
        ("nickname with a middle filed with it", rule([("Andy Yu-Wei", "")], "Andrew"), "nickname"),
        ("a longer first word is another name", rule([("Orly Eliezer", "")], "Or"), "prefix"),
        ("nickname, middle not on file", rule([("Lawrence", "")], "Larry R", True), "nickname"),
        ("first name inside a longer one", rule([("Ann", "")], "Annabel", True), "prefix"),
        ("best of several names", rule([("Mona", ""), ("Mark", "")], "Mark"), "suggest"),
        ("no name to score", rule([("", "")], "Mark"), None),
        ("spelled out", [f for f in ("Mark M", "Yi", "M", "JL", "J.-L.", "J P", "", None, "Jo")
                         if spelled_out(f)], ["Mark M", "Yi", "Jo"]),
    ):
        ok &= got == want
        print(f"[{'PASS' if got == want else 'FAIL'}] {what}", "" if got == want else got)
    return ok


if __name__ == "__main__":
    raise SystemExit(0 if _selftest() else 1)
