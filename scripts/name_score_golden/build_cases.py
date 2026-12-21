"""Write the invented name pairs that NameScoreHarness.java scores. No real people."""
import json
import sys

LAST = "Testerman"

# (first, middle) pairs combined from common given names.
IDENTITIES = [
    ("Paul", "James"), ("Robert", "Quentin"), ("Jessica", "Marie"), ("Pascale", "Irene"),
    ("Maximilian", "Anton"), ("Cary", "Lee"), ("Amy", "Beth"), ("Ann", "Louise"), ("Li", "Na"),
    ("Bo", "Lars"), ("Shuo", "Wei"), ("Theodora", "Anna"), ("Nassar", "Omar"),
    ("Katherine", "Elizabeth"), ("Paul", "J"), ("Theresa", "M"), ("Walter", "E."), ("Amy", "B"),
    ("William", "Henry George"), ("George", "Mary-Ann"),
    ("Jean-Luc", "Marcel"), ("Mary Ann", "Louise"), ("Kun-Sung", "Clifford"), ("Anna Maria", "J"),
    ("KunSung", "Clifford"), ("McKenna", "Rose"), ("DeShawn", "Lamar"), ("JoAnn", "Carol"),
    ("LaToya", "DeLynn"), ("PAUL", "JAMES"), ("paul", "james"), ("MacArthur", "T"),
    ("M", "Carrington"), ("M.", "Carrington"), ("J", "P"), ("J.", "P."), ("A", "Beatrice"),
    ("J.P.", "Marcus"), ("JP", "Marcus"),
    ("Renée", "Zoé"), ("Björn", "Åke"), ("José", "Ángel"), ("Łukasz", "Øyvind"), ("Đorđe", "Štefan"),
    ("Işıl", "Ayşe"), ("Strauß", "Jörg"), ("Søren", "Æthel"), ("민준", "서연"),
    ("D'Angelo", "Marcus"), ("Sean", "O'Brien"), ("Ta’Nia", "Rae"), ("Robert", "Paul Jr"),
    ("Robert", "Jr."), ("Robert", "III"), ("Carrington", "Manney"), ("Anna", "Anna"),
    ("Hannah", "Han"), ("Louis", "Lou"), ("Elisabeth", "Beth"),
]

UNRELATED = ["Curtis", "Zelda", "X", "Q R", "Pau", "Mar", "J", "JM"]


def typo(name):
    return name[:-1] + ("x" if name[-1:] != "x" else "z")


def forenames(first, middle):
    """Bylines derived from one identity name, one group per branch of the Java cascade."""
    fi = first[:1]
    mi = middle[:1]
    tokens = [t for t in first.replace("-", " ").split(" ") if t]
    capitals = "".join(c for c in first if c.isupper())
    middle_capitals = "".join(c for c in middle if c.isupper())
    other_initial = "K" if mi.upper() != "K" else "T"
    return [
        # exact, first + middle, first + initial
        first, first.lower(), first.upper(),
        f"{first} {middle}", f"{first}{middle}", f"{first}-{middle}",
        f"{first} {mi}", f"{first} {mi}.", f"{first}{mi}",
        # wrong or additional middle
        f"{first} {other_initial}", f"{first} {other_initial}.", f"{first} Oliver",
        f"{first} {other_initial} {middle}", f"{first} {other_initial} {mi}",
        f"{first} {middle} {other_initial}", f"{first} {mi} {other_initial}", f"{first} {mi}. Oliver",
        # initials
        fi, f"{fi}.", f"{fi}{mi}", f"{fi} {mi}", f"{fi}.{mi}.", f"{fi}-{mi}", f"{mi}{fi}", f"{mi}. {fi}.",
        f"{fi}{other_initial}", f"{fi} {middle}", f"{fi}. {middle}", f"{middle} {fi}", f"{middle} {fi}.",
        # capitals and multi-token first names
        capitals, capitals + middle_capitals, f"{capitals} {middle}",
        tokens[0], tokens[-1], " ".join(tokens), "".join(tokens),
        # middle used as first, suffix, prefix
        middle, mi, f"{middle} {first}", f"{middle} Oliver", f"Oliver {middle}",
        f"{other_initial} {first}", f"Oliver {first}", f"{fi}olga {middle}",
        # truncated and misspelt
        first[:2], first[:3], first[:3] + "olo", first[:-1], typo(first), f"{typo(first)} {middle}",
        f"{typo(first)} {typo(middle)}", f"{first} {typo(typo(middle)[:-1])}", first[:1] + first[2:],
        # same initial only, suffix, comma
        f"{fi}yvolk", f"{first} Jr", f"{first} {middle} III", f"{first}, {mi}",
    ]


# Hand-written pairs for single rules: (first, middle, fore).
EXTRA = [
    # punctuation each side keeps or drops
    ("DAngelo", None, "D'Angelo"), ("D'Angelo", None, "DAngelo"), ("D'Angelo", None, "D’Angelo"),
    ("D'Angelo", None, "D Angelo"), ("Jean‐Luc", None, "Jean-Luc"), ("Jean–Luc", None, "Jean-Luc"),
    ("Jean-Luc", None, "Jean–Luc"), ("Jean\u00a0Luc", None, "Jean Luc"), ("Jean Luc", None, "Jean\u00a0Luc"),
    ("Jean Luc", None, "Jean\tLuc"), ("Jean Luc", "", "Jean\tLuc"), ("Jean Luc", "Marc", "Jean\tLuc"), ("Jean\tLuc", None, "Jean Luc"), ("Jean\tLuc", None, "JL"),
    ("Paul,", None, "Paul"), ("Paul", None, "Paul,"), ("Paul", None, ",Paul"), ("Paul", "James", "Paul, James"),
    ("Paul", "James", "Paul, J."), ("Paul", "James", "Paul/James"), ("Paul", None, " Paul "),
    ("Paul", "James", "\tPaul James\n"), (" Paul ", " James ", "Paul James"),
    # nicknames in quotes and parentheses, unbalanced ones too
    ('William "Bill"', None, "William"), ('William "Bill"', None, "Bill"), ('William "Bill"', None, "WB"),
    ('William "Bill"', None, 'W"'), ("William (Bill)", None, "William"), ("William (Bill)", None, "Bill"),
    ("William (Bill)", None, "W("), ("William (Bill)", "Henry", "William H"), ("William (Bill", None, "WilliamBill"),
    ("William", "(Bill)", "William B"), ("William", '"Bill"', "William Bill"), ("William", None, "William (Bill)"),
    ("William", None, 'William "Bill"'),
    # initials of a multi-token first name come from the raw name, accents included
    ("Jean-Luc", None, "JL"), ("Jean-Luc", None, "J.-L."), ("Jean-Luc", None, "jl"), ("Jean Luc", None, "J L"),
    ("Édith-Anne", None, "EA"), ("Édith-Anne", None, "ÉA"), ("Anna Maria Jose", None, "AMJ"),
    ("Anna Maria Jose", None, "AM"), ("Anna Maria Jose", None, "A"), ("Anna Maria Jose", None, "Anna M J"),
    ("Anna Maria Jose", None, "Anna Maria"), ("Anna Maria Jose", None, "Anna-Maria José Pia"),
    ("J-L", None, "JL"), ("J. L.", None, "JL"), ("J. L.", None, "Jean Luc"), ("Jean-", None, "J"),
    ("Jean-'Luc", None, "J'"), ("ı-Lin", None, "IL"),
    # Levenshtein is case-sensitive although the other rules are not
    ("Nassar", None, "Nessar"), ("Nassar", None, "NESSAR"), ("Nassar", None, "nessar"), ("Nassar", None, "Nessir"),
    ("Paula", None, "Aula"), ("Paula", None, "aula"), ("Paula", None, "SPaula"), ("Amy", None, "Emy"),
    ("Amy", None, "Aly"), ("Mary", None, "Cary"), ("Mary", None, "Gary"), ("Mary", "Ann", "Cary"),
    ("Mary", "Ann", "cary"), ("Mary", "Ann", "CaryAnna"), ("Mary", "Ann", "Caryann"), ("Mary", "Ann", "CARYANN"),
    ("Mary", "J", "Cary"), ("Mary", "J", "Gery"), ("Amy", "J", "Emy"), ("Amy", "J", "Emi"), ("Li", "J", "Bo"),
    ("Li", "J", "X"), ("Al", "B", "Cd"), ("Al", "Bo", "Cd"), ("J", "P", "K"), ("J", "P", "Kim"), ("J", "P", "Kirk"),
    ("J", "P", "Q"), ("Mary", "Ann", "Mari"), ("Mary", "Ann", "MariAnn"), ("Massimiliano", "A", "Massimo"),
    ("Massimiliano", None, "Massimo"), ("Massimiliano", None, "Massa"), ("Manney", "Carrington", "MannyCarrington"),
    # capitals; only A-Z count towards "more than one", but every capital is used
    ("KunSung", "Clifford", "KSC"), ("KunSung", "Clifford", "KS"), ("KunSung", "Clifford", "KSClifford"),
    ("KunSung", "Clifford", "K S Clifford"), ("KunSung", "Clifford", "KC"), ("KunSung", "clifford", "KS"),
    ("Kun", "SungClifford", "KSC"), ("KunSungØ", "Clifford", "KSØ"), ("KunSungØ", "Clifford", "KSØC"),
    ("KunSungØ", "Clifford", "KSC"), ("KunØ", "Clifford", "KØ"), ("KunÉ", "Clifford", "KE"),
    ("KunSungØ", "Clifford", "KSØClifford"), ("McKenna", "Rose", "MKR"), ("McKenna", "Rose", "MK"),
    ("DeShawn", "Lamar", "DSL"), ("DeShawn", "Lamar", "DS"), ("DeShawn", None, "DS"), ("DeShawn", None, "D"),
    ("JoAnn", None, "Jo Ann"), ("JoAnn", None, "Jo-Ann"), ("JoAnn", None, "JA"), ("Jo Ann", None, "JoAnn"),
    # single letters and reversed order
    ("M.", None, "Mayra"), ("M.", None, "M"), ("M", "J", "Mayra"), ("M", "J", "Mayra J"), ("M", "J", "Mayra Jo"),
    ("Cary", "Q", "MCary"), ("Cary", None, "MCary"), ("M", "Q", "Adam"), ("M", "Q", "Tomas Q"),
    ("Paul", "James", "J P"), ("Paul", "James", "James P"), ("Paul", "James", "JamesPaul"), ("Paul", "J", "JP"),
    ("Paul", "J", "J Paul"), ("Paul", "J", "James"), ("Paul", "J", "Mij"), ("Ann", "N", "A N"),
    ("Maximilian", "ışık", "IsıkM"), ("Maximilian", "ışık", "Isık"), ("Maximilian", "ışık", "ısıkM"),
    # dotless i and other letters whose case folding is unusual
    ("Işıl", None, "Isil"), ("Işıl", None, "Isıl"), ("Işıl", None, "ISIL"), ("ılkay", None, "Ilkay"),
    ("ılkay", None, "ILKAY"), ("ılkay", None, "Ilkay Can"), ("İlkay", None, "Ilkay"), ("Ilkay", None, "ılkay"),
    ("Ilkay", None, "ı"), ("Strauß", None, "STRAUSS"), ("Strauß", None, "Strauss"), ("Strauß", None, "STRAUß"),
    ("Söfia", None, "Sofia"), ("Sofia", None, "Söfia"), ("Søren", None, "Soren"), ("Søren", None, "SØREN"),
    ("Łukasz", None, "Lukasz"), ("Đorđe", None, "Dorde"), ("Æthel", None, "Aethel"), ("Þóra", None, "Thora"),
    ("ﬁona", None, "Fiona"), ("ﬁona", None, "fiona"), ("Jose\u0301", None, "José"), ("José", None, "Jose\u0301"),
    ("민준", None, "민준"), ("민준", None, "민"), ("민준", "서", "민준 서연"), ("Νίκος", None, "ΝΊΚΟΣ"),
    ("Νίκος", None, "Νίκο"), ("Ольга", None, "ольга"), ("Юрий", None, "Юрии"), ("Нина", None, "Нинa"),
    # middle name present but blank after cleaning
    ("Paul", ".", "Paul"), ("Paul", ".", "P"), ("Paul", "-", "Paul James"), ("Paul", "-", "Curtis"),
    # empty strings on either side
    ("", None, "Paul"), ("", "James", "James"), ("Paul", None, ""), ("Paul", "James", ""), ("", None, ""),
    (".", None, "Paul"), ("Paul", None, "."), ("Paul", "J", "()"), ("Li", "", ""), ("Paul", None, None),
    # Java throws on these: an empty piece when the raw first name is split on hyphen or space
    ("Jean  Luc", None, "JL"), ("Jean - Luc", None, "Peter"), ("-Jean", None, "J"),
]

# A second last name is needed to reach these; they are scored but not in the golden file.
LAST_NAME_EXTRA = [
    ("Paul", "James", "Quill", "Paul", "Testerman"), ("Lando", None, "Lopez Quezada", "Lando Lopez", "Quezada"),
    ("Lando", "B", "Lopez Quezada", "Lando Lopez", "Quezada"), ("Paul", "Garcia", "Marquez", "Paul", "GarciaMarquez"),
    ("Paul", "Garcia", "Marquez", "P", "Garcia-Marquez"), ("Paul", "James", "Del Cole", "Paul", "Cole"),
    ("Paul", None, "Kaushal", "Paul", "Kaushai"), ("Paul", None, "Quill", "Paul", "Testerman"),
]


def build():
    cases = {}

    def add(first, middle, fore, last=LAST, article_last=LAST):
        row = dict(first=first, middle=middle, last=last, fore=fore, article_last=article_last)
        cases.setdefault(tuple(row.values()), row)

    for number, (first, middle) in enumerate(IDENTITIES):
        for position, fore in enumerate(forenames(first, middle) + UNRELATED):
            # Strides thin the cross product while every byline form still meets several names.
            if (3 * number + position) % 5 < 2:
                add(first, middle, fore)
            if (number + position) % 7 == 0:
                add(first, None, fore)
            if (number + position) % 29 == 0:
                add(first, "", fore)
    for first, middle, fore in EXTRA:
        add(first, middle, fore)
    for first, middle, last, fore, article_last in LAST_NAME_EXTRA:
        add(first, middle, fore, last, article_last)
    return list(cases.values())


def main():
    with open(sys.argv[1], "w", encoding="utf-8") as handle:
        json.dump(build(), handle, ensure_ascii=False)


if __name__ == "__main__":
    main()
