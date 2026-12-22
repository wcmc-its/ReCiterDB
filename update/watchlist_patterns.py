"""watchlist_patterns.py: research-security watch lists as regexes. Pure: no I/O, no DB.

Used by collectAffiliations.py to screen every co-author affiliation string and every
grant on an article. A hit is a screening result, not a determination.

Lists (list_code):

  house-1286-nominations  The 134 entities nominated in the House Select Committee's
                          2026-10-01 letter (14 CAS institutes, 62 laboratories with the
                          duplicate names 3/4, 11/12, 14/15, 28/55 merged, 58 SASTIND
                          universities). Ported unchanged, with every false-positive
                          guard, from ReCiter Research/scripts/section1286_match.py;
                          test_watchlist_patterns.py holds the two tables equal.
  usual-suspects          A short curated list.
  section-1286-designated The institutions the Defense Department designated: Table 1 of its
                          FY2025 Section 1286 list. Not the House nominations above.
  bis-entity-list-academic  Universities, institutes, academies and colleges on the BIS
                          Entity List (inclusion rule above INSTITUTIONS).
  country-of-concern      Any affiliation in China (incl. Hong Kong and Macau), Russia,
                          Iran, North Korea, Cuba or Venezuela. entity = the country.
                          Started as a port of Scholars-Profile-System
                          scripts/bulk-data-rule/coauthor_affil.py; the guards now run per
                          ';'-separated clause and skip US place names, so the two differ
                          on purpose. A far wider net than the entity lists: keep it out
                          of entity totals.
  country-additional      Any affiliation in Belarus, Burma/Myanmar, Eritrea, Nicaragua,
                          Pakistan, Saudi Arabia, Tajikistan or Turkmenistan. entity = the
                          country. Its own code, so country-of-concern counts do not
                          change. A configured set of countries, not a transcription of one
                          published list. As wide a net: keep it out of entity totals too.
  funding-flags           China Scholarship Council and named talent programs (the ported
                          screen's 20, plus the six the FY2025 Section 1286 list names) in grant
                          metadata (match_funder). Paper-level: says nothing about which
                          author held the award.

  match_affiliation(aff) -> [(list_code, category, list_no, entity), ...]
  guard_sensitive(aff) -> True when a whole-string guard took part in the answer, so a
                          string holding several affiliations cannot be trusted
  match_funder(agency, grant_id) -> [program, ...]

Adding a list or fixing a pattern needs no refetch: collectAffiliations.py rebuilds
watchlist_match and watchlist_funding_flag from the stored strings every night.
"""
import re
import unicodedata
from re import _constants as _op, _parser

HOUSE = 'house-1286-nominations'
USUAL = 'usual-suspects'
COUNTRY = 'country-of-concern'
COUNTRY_ADDITIONAL = 'country-additional'
FUNDING = 'funding-flags'

CAS = r'(Chinese Academy of Sciences|\bCAS\b)'
NOT_OF = r'(?![\s,]+(of|for)\b)'  # "Hebei University" must not swallow "Hebei University of Technology"

# (list_code, category, list number or None, entity, regex, extra-required regex or None,
#  exclusion regex or None). House entries test all three against the whole normalized
#  string, as the original script does. Every other list tests them against one
#  ';'-separated clause at a time: all three must hold in the same clause.
ENTITIES = []
_WORDS = []  # one per entity: _required_words(regex)


def _required_words(rx):
    """Lower-case texts of which every match of rx holds at least one, or None when that
    cannot be told. match_affiliation skips a regex when the string holds none of them:
    with ~400 regexes over ~400,000 articles, running them all outlasts the nightly timeout."""
    # ponytail: reads the stdlib's private regex parser (3.11+); test_required_words pins it.
    def walk(items):
        found, run = [], ''
        for op, av in list(items) + [(None, None)]:
            if op is _op.LITERAL:
                run += chr(av).lower()
                continue
            if len(run) > 2:
                found.append({run})
            run, words = '', None
            if op is _op.SUBPATTERN:
                words = walk(av[3])
            elif op is _op.BRANCH:
                each = [walk(b) for b in av[1]]
                words = set().union(*each) if all(each) else None
            elif op in (_op.MAX_REPEAT, _op.MIN_REPEAT) and av[0] > 0:
                words = walk(av[2])
            if words:
                found.append(words)
        return max(found, key=lambda w: min(map(len, w)), default=None)
    return walk(_parser.parse(rx, re.I))


def _add(list_code, cat, n, name, rx, req=None, excl=None):
    _WORDS.append(_required_words(rx))
    ENTITIES.append((list_code, cat, n, name, re.compile(rx, re.I),
                     re.compile(req, re.I) if req else None,
                     re.compile(excl, re.I) if excl else None))


# ---- house-1286-nominations ---------------------------------------------------
def add(cat, n, name, rx, req=None, excl=None):
    _add(HOUSE, cat, n, name, rx, req, excl)


C = 'CAS institute'
add(C, 1, 'Changchun Institute of Applied Chemistry', r'Changchun Institute of Applied Chemistry')
add(C, 2, 'Changchun Institute of Optics, Fine Mechanics and Physics', r'Changchun Institute of Optics')
add(C, 3, 'Dalian Institute of Chemical Physics', r'Dalian Institute of Chemical Physics')
add(C, 4, 'Hefei Institutes of Physical Science', r'Hefei Institutes? (of|for) Physical Sciences?')
add(C, 5, 'Institute of Automation', r'Institute of Automation', CAS)
add(C, 6, 'Institute of High Energy Physics', r'Institute of High Energy Physics', CAS)
add(C, 7, 'Institute of Mechanics', r'\bInstitute of Mechanics', CAS)
add(C, 8, 'Institute of Metal Research', r'Institute of Metal Research', CAS)
add(C, 9, 'Institute of Semiconductors', r'Institute of Semiconductors', CAS)
add(C, 10, 'Lanzhou Institute of Chemical Physics', r'Lanzhou Institute of Chemical Physics')
add(C, 11, 'Ningbo Institute of Materials Technology and Engineering', r'Ningbo Institute of Materials? Technology')
add(C, 12, 'Shanghai Institute of Ceramics', r'Shanghai Institute of Ceramics')
add(C, 13, 'Shenzhen Institutes of Advanced Technology', r'Shenzhen Institutes? of Advanced Technology')
add(C, 14, 'Technical Institute of Physics and Chemistry', r'Technical Institute of Physics and Chemistry', CAS)

L, CN = 'Laboratory', r'China|P\.?\s?R\.?\s?C\b'
KL = r'Key Lab\w*\s+(of|for|on)\s+(Science and Technology on\s+)?'
labs = [
    (1, 'Wuhan National Laboratory for Optoelectronics (WNLO)', r'Wuhan National (Laboratory|Research Center) for Optoelectronics|\bWNLO\b'),
    (2, 'Purple Mountain Laboratory (PML)', r'Purple Mountain Lab'),
    (3, 'Sci. & Tech. on Advanced High Temperature Structural Materials Lab (#3/#4)', r'Advanced High[\s-]Temperature Structural Materials'),
    (5, 'National Key Laboratory of Advanced Composite Materials', KL + r'Advanced Composites? Materials|Advanced Composites? Materials (Key )?Lab'),
    (6, 'National Key Laboratory of Fire Control Technology', r'Fire Control Technology'),
    (7, 'National Key Laboratory for High Energy Density Beam Processing Technology', r'High Energy Density Beam Processing'),
    (8, 'Key Laboratory of Inertial Technology', KL + r'Inertial Technology'),
    (9, 'National Key Laboratory of Sci. & Tech. on Aero-Engine Aero-Thermodynamics', r'Aero-?\s?Engine Aero-?\s?Thermodynamics'),
    (10, 'Science and Technology on Aircraft Control Laboratory', r'Aircraft Control Lab|' + KL + r'Aircraft Control'),
    (11, 'Reliability and Environmental Engineering Sci. & Tech. Lab (#11/#12)', r'Reliability and Environmental Engineering'),
    (13, 'Science and Technology on Metrology and Calibration Laboratory', r'Metrology and Calibration (Technology )?Lab|' + KL + r'Metrology and Calibration'),
    (14, 'State Key Laboratory of Explosion Science and Technology / Safety Protection (#14/#15)', r'Explosion Science'),
    (16, 'National Key Lab of Sci. & Tech. on Materials under Shock and Impact', r'Materials under Shock and Impact'),
    (17, 'Science and Technology on Electromechanical Dynamic Control Laboratory', r'Electromechanical Dynamic Control'),
    (18, 'National Key Laboratory of Sci. & Tech. on Space Microwave', KL + r'Space Microwave|Space Microwave (Technology )?Lab'),
    (19, 'National Key Laboratory of Sci. & Tech. on Aerospace Intelligence Control', r'Aerospace Intelligen\w* Control'),
    (20, 'Science and Technology on Space System Simulation Laboratory', r'Space System Simulation'),
    (21, 'State Key Laboratory of Powder Metallurgy', KL + r'Powder Metallurgy'),
    (22, 'Science and Technology on Electronic Information Control Laboratory', r'Electronic Information Control'),
    (23, 'Science and Technology on Communication Information Security Control Laboratory', r'Communication Information Security Control'),
    (24, 'National Key Laboratory of Electromagnetic Environment', KL + r'Electromagnetic Environment'),
    (25, 'Key Laboratory of Electronic Measurement Technology', KL + r'Electronic Measurement Technology'),
    (26, 'National Key Laboratory of Application Specific Integrated Circuit', KL + r'(Application Specific Integrated Circuits?|ASIC)\b'),
    (27, 'National Key Laboratory of Computational Physics', KL + r'Computational Physics'),
    (28, 'Sci. & Tech. on Plasma Physics / Plasma Dynamics Laboratory (#28/#55)', r'Science and Technology on Plasma (Physics|Dynamics)|' + KL + r'(Aero\w*\s+)?Plasma Dynamics'),
    (29, 'Science and Technology on High Power Microwave Laboratory', KL + r'High Power Microwave|High Power Microwave (Technology )?Lab'),
    (30, 'Science and Technology on Surface Physics and Chemistry Laboratory', r'Surface Physics and Chemistry (Lab|Key)|' + KL + r'Surface Physics and Chemistry'),
    (31, 'Science and Technology on Sonar Laboratory', r'on Sonar Lab|Sonar (Technology )?Lab|' + KL + r'Sonar'),
    (32, 'State Key Laboratory for Marine Corrosion and Protection', r'Marine Corrosion and Protection'),
    (33, 'Science and Technology on Electromagnetic Compatibility Laboratory', KL + r'Electromagnetic Compatibility|Electromagnetic Compatibility Lab'),
    (34, 'National Key Lab of Sci. & Tech. on Underwater Acoustic Antagonizing', r'Underwater Acoustic (Antagonizing|Technology)'),
    (35, 'Fundamental Science on Nuclear Safety and Simulation Technology Laboratory', r'Nuclear Safety and Simulation'),
    (36, 'Science and Technology on Autonomous Underwater Vehicle Laboratory', KL + r'(Autonomous )?Underwater Vehicles?|Autonomous Underwater Vehicle Lab'),
    (37, 'National Key Lab of Sci. & Tech. on Advanced Composites in Special Environments', r'Composites? in Special Environments?'),
    (38, 'National Key Laboratory of Sci. & Tech. on Tunable Laser', KL + r'Tunable Laser|Tunable Laser (Technology )?Lab'),
    (39, 'National Key Laboratory for Precision Hot Processing of Metals', r'Precision Hot Processing'),
    (40, 'National Key Laboratory of Sci. & Tech. on Rotorcraft Aeromechanics', r'Rotorcraft Aeromechanics'),
    (41, 'National Key Laboratory of Sci. & Tech. on Helicopter Transmission', r'Helicopter Transmission'),
    (42, 'National Key Laboratory of Transient Physics', r'Transient Physics'),
    (43, 'Sci. & Tech. on Advanced Ceramic Fibres and Composites Laboratory', r'Ceramic Fib\w+ and Composites'),
    (44, 'Sci. & Tech. on Parallel and Distributed Processing Laboratory', r'Parallel and Distributed Processing'),
    (45, 'National Key Laboratory of Automatic Target Recognition', r'Automatic Target Recognition'),
    (46, 'National Key Laboratory of Unmanned Aerial Vehicle Technology', KL + r'(Unmanned Aerial Vehicle|UAV) (Special )?Technolog'),
    (47, 'Key Laboratory for Space Biosciences and Biotechnology', r'Space Bioscience\w* (and|&) Biotechnolog'),
    (48, 'State Key Laboratory of Solidification Processing', r'Solidification Processing'),
    (49, 'National Key Lab of Sci. & Tech. on Aerodynamic Design and Research', r'Aerodynamic Design and Research'),
    (50, 'National Key Laboratory of Aerospace Flight Dynamics', r'Aerospace Flight Dynamics'),
    (51, 'National Key Laboratory of Combustion, Flow and Thermo-Structure', r'Combustion,? Flow,? and Thermo-?\s?Structure'),
    (52, 'National Key Laboratory for Underwater Information Processing and Control', r'Underwater Information Processing'),
    (53, 'National Key Lab of Thermostructure Composite Materials', r'Thermo-?\s?structure Composite'),
    (54, 'Radiochemistry and Radiation Chemistry Key Laboratory of Fundamental Science', r'Radiochemistry and Radiation Chemistry'),
    (56, 'National Key Laboratory of Human Factors Engineering', KL + r'Human Factors Engineering'),
    (57, 'National Key Lab of Sci. & Tech. on Vessel Integrated Power System', r'Vessel Integrated Power'),
    (58, 'National Key Lab of Sci. & Tech. on Micro/Nano Fabrication', KL + r'Micro\s?/\s?Nano\s?(Fabrication|Technology)'),
    (59, 'Nuclear Waste and Environmental Safety Key Laboratory of Defense', r'Nuclear Waste and Environmental Safety'),
    (60, 'National Key Laboratory of Sci. & Tech. on Communications', r'Science and Technology on Communications|Communication Anti-?\s?jamming'),
    (61, 'Vacuum Electronics National Laboratory', r'Vacuum Electronics National Lab'),
    (62, 'Key Laboratory of Wide Band Gap Semiconductor Technology', r'Wide[\s-]?Band[\s-]?Gap Semiconductor (Technology|Materials)'),
]
for n, name, rx in labs:
    add(L, n, name, rx, CN)

U = 'SASTIND university'
TW = r'Taiwan|Taipei|Kaohsiung|Hsinchu'
unis = [
    (1, 'Anhui University', r'Anhui University' + NOT_OF),
    (2, 'Beijing University of Chemical Technology', r'Beijing University of Chemical Technology'),
    (3, 'Changchun University of Science and Technology', r'Changchun University of Science and Technology'),
    (4, 'Dalian University of Technology', r'Dalian University of Technology'),
    (5, 'East China University of Technology', r'East China University of Technology'),
    (6, 'Fuzhou University', r'Fuzhou University' + NOT_OF),
    (7, 'Guilin University of Electronic Technology', r'Guilin University of Electronic Technology'),
    (8, 'Hangzhou Dianzi University', r'Hangzhou Dianzi University'),
    (9, 'Harbin University of Science and Technology', r'Harbin University of Science and Technology'),
    (10, 'Hebei University', r'(?<!North )Hebei University' + NOT_OF),
    (11, 'Hebei University of Science and Technology', r'Hebei University of Science and Technology'),
    (12, 'Hefei University of Technology', r'Hefei University of Technology'),
    (13, 'Heilongjiang Institute of Technology', r'Heilongjiang Institute of Technology'),
    (14, 'Heilongjiang University', r'Heilongjiang University' + NOT_OF),
    (15, 'Henan University of Science and Technology', r'Henan University of Science and Technology'),
    (16, 'Huazhong University of Science and Technology', r'Huazhong University of Science (and|&) Technology|\bHUST\b(?=.*(Wuhan|China))'),
    (17, 'Hunan University', r'Hunan University' + NOT_OF),
    (18, 'Hunan University of Science and Technology', r'Hunan University of Science and Technology'),
    (19, 'Jiangsu University of Science and Technology', r'Jiangsu University of Science and Technology'),
    (20, 'Jilin University', r'Jilin University' + NOT_OF),
    (21, 'Kunming University of Science and Technology', r'Kunming University of Science and Technology'),
    (22, 'Lanzhou University', r'Lanzhou University' + NOT_OF),
    (23, 'Lanzhou University of Technology', r'Lanzhou University of Technology'),
    (24, 'Nanchang Hangkong University', r'Nanchang Hangkong University'),
    (25, 'Nanjing Tech University', r'Nanjing Tech University|Nanjing University of Technology'),
    (26, 'North China University of Science and Technology', r'North China University of Science and Technology'),
    (27, 'North China Institute of Aerospace Engineering', r'North China Institute of Aerospace Engineering'),
    (28, 'North University of China', r'North University of China'),
    (29, 'Peking University', r'Peking University' + NOT_OF),
    (30, 'Shandong University', r'Shandong University' + NOT_OF),
    (31, 'Shandong University of Technology', r'Shandong University of Technology'),
    (32, 'Shanghai Jiao Tong University', r'Shanghai Jiao\s?Tong University'),
    (33, 'Shanghai University', r'Shanghai University' + NOT_OF + r'(?! School of Medicine)'),
    (34, 'Shenyang Aerospace University', r'Shenyang Aerospace University'),
    (35, 'Shenyang Ligong University', r'Shenyang Ligong University'),
    (36, 'Shijiazhuang Tiedao University', r'Shijiazhuang Tiedao University'),
    (37, 'Sichuan University', r'Sichuan University' + NOT_OF),
    (38, 'Soochow University', r'Soochow University', None, TW),
    (39, 'South China University of Technology', r'South China University of Technology'),
    (40, 'Southeast University', r'Southeast University', r'Nanjing'),
    (41, 'Southwest University of Science and Technology', r'Southwest University of Science and Technology'),
    (42, 'Sun Yat-sen University', r'(?<!National )Sun Yat[\s-]?sen University'),
    (43, 'Tianjin Polytechnic University (now Tiangong University)', r'Tianjin Polytechnic University|Tiangong University'),
    (44, 'Tianjin University', r'Tianjin University' + NOT_OF),
    (45, 'Tsinghua University', r'Tsinghua University', None, r'National Tsing\s?Hua'),
    (46, 'University of Electronic Science and Technology of China', r'University of Electronic Science and Technology of China'),
    (47, 'University of Science and Technology Beijing', r'University of Science and Technology,? Beijing'),
    (48, 'University of Shanghai for Science and Technology', r'University of Shanghai for Science and Technology'),
    (49, 'University of South China', r'University of South China'),
    (50, 'Wuhan University', r'Wuhan University' + NOT_OF),
    (51, 'Wuhan University of Technology', r'Wuhan University of Technology'),
    (52, "Xi'an Jiaotong University", r"Xi'?\s?an Jiao\s?tong University(?!-?\s?Liverpool)"),
    (53, "Xi'an Technological University", r"Xi'?\s?an Technological University"),
    (54, 'Xiamen University', r'Xiamen University' + NOT_OF),
    (55, 'Xiangtan University', r'Xiangtan University'),
    (56, 'Xidian University', r'Xidian University'),
    (57, 'Yanshan University', r'Yanshan University'),
    (58, 'Zhejiang University', r'Zhejiang University' + NOT_OF + r'(?! City College)'),
]
for u in unis:
    add(U, *u)


# ---- usual-suspects -------------------------------------------------
# Entities of concern regardless of any one letter. No list numbers.
def usual(cat, name, rx, req=None, excl=None):
    _add(USUAL, cat, None, name, rx, req, excl)


# Bounded, unlike the house list's CN: "Indochina", "Chinatown" and "UPRC" must not count.
# The PRC arm is case-sensitive.
_CHINA = r"\bChina\b|(?-i:\bP\.?\s?R\.?\s?C\b)"
# For names that only mean the Chinese institution when the clause places it in China.
CN_PLACE = _CHINA + r"|\bChinese\b|\bBeijing\b|\bShanghai\b|\bXi'?\s?an\b|\bChongqing\b"

S7 = 'Seven Sons of National Defence'
usual(S7, 'Beihang University', r'\bBeihang\b|Beijing University of Aeronautics (and|&) Astronautics')
usual(S7, 'Beihang University', r'(?-i:\bBUAA\b)', CN_PLACE)
usual(S7, 'Beijing Institute of Technology', r'\bBeijing Institute of Technology')
usual(S7, 'Harbin Engineering University', r'\bHarbin Engineering University')
usual(S7, 'Harbin Institute of Technology', r'\bHarbin Institute of Technology')
usual(S7, 'Nanjing University of Aeronautics and Astronautics', r'\bNanjing University of Aeronautics (and|&) Astronautics')
# "Nanjing University of Information Science and Technology" is a different school and does not match.
usual(S7, 'Nanjing University of Science and Technology', r'\bNanjing University of Science (and|&) Technology')
# Northwestern Polytechnic University (Fremont, California) is an unrelated namesake. The
# "Polytechnical" spelling is Xi'an's; the "Polytechnic" spelling counts only when the same
# clause places it in Xi'an / Shaanxi / China and does not place it in the United States.
usual(S7, 'Northwestern Polytechnical University', r'\bNorthwest(ern)? Polytechnical Univ')
usual(S7, 'Northwestern Polytechnical University', r'\bNorthwestern Polytechnic University',
      r"\bXi'?\s?an\b|\bShaanxi\b|" + _CHINA,
      r'Fremont|California|(?-i:\bCA\b)|(?-i:\bUSA\b)|United States')

D = 'Defence university / research academy'
usual(D, 'National University of Defense Technology', r'\bNational University of Defen[cs]e Technology')
# "Chinese Academy of Engineering" alone is the civilian academy and does not match.
usual(D, 'China Academy of Engineering Physics', r'\bChin(a|ese) Academy of Engineering Physics')
usual(D, 'Academy of Military Medical Sciences', r'\bAcademy of Military Medical Sciences?')

P = 'PLA medical'
# (?-i:...) keeps the acronym case-sensitive: "Pla" is a Catalan place-name word and a
# surname. Each PLA entity has two entries. Names with no namesake outside China match on
# their own: "(Second|Third|Fourth) Military Medical University" and anything saying
# "Chinese PLA" / "Chinese People's Liberation Army". The bare forms ("PLA", "People's
# Liberation Army", "Army Medical University") need CN_PLACE in the same clause.
_CPLA = r"Chinese (People'?s Liberation Army|(?-i:PLA\b))"
_PLA_WORDS = r"People'?s Liberation Army"
_PLA_ACR = r"(?-i:\bPLA\b)"
_PLA = r"(" + _PLA_WORDS + r"|" + _PLA_ACR + r")"
_HOSP = r"(Hospital|Medical Cent(er|re))"
# The Second / Third / Fourth Military Medical Universities, under their current names too
# (Naval / Army / Air Force Medical University), and the PLA's own medical school. The
# former First Military Medical University is the civilian Southern Medical University
# since 2004 and is not matched.
usual(P, 'PLA medical universities',
      r'\b(Second|Third|Fourth) Military Medical University'
      r'|Medical (School|College) of (the )?' + _CPLA +
      r'|' + _CPLA + r' Medical (School|College|University)')
usual(P, 'PLA medical universities',
      r'\b(Naval|Army|Air Force) (Military )?Medical University'
      r'|Medical (School|College) of (the )?' + _PLA +
      r'|' + _PLA + r' Medical (School|College|University)', CN_PLACE)
# The gap between the PLA token and the hospital word stays inside one clause, and inside
# one comma-delimited part for the bare acronym (PLA is also polylactic acid).
usual(P, 'PLA hospitals',
      _CPLA + r'[^;]{0,80}' + _HOSP + r'|' + _HOSP + r'[^;]{0,80}' + _CPLA)
usual(P, 'PLA hospitals',
      _PLA_WORDS + r'[^;]{0,80}' + _HOSP + r'|' + _HOSP + r'[^;]{0,80}' + _PLA_WORDS +
      r'|' + _PLA_ACR + r'[^;,]{0,60}' + _HOSP + r'|' + _HOSP + r'[^;,]{0,60}' + _PLA_ACR, CN_PLACE)

# ---- section-1286-designated, bis-entity-list-academic ---------------------------
# Transcribed from the published documents on 2026-12-16, not from memory.
#
# section-1286-designated (lists 'D'): Table 1 of "Fiscal Year 2025 Lists Published in
#   Response to Section 1286 of the National Defense Authorization Act for Fiscal Year 2019",
#   cleared 2026-06-26. The table has 130 rows; 129 are one entity each here and the Chinese
#   Academy of Sciences row is one entity per affiliate it names (10).
#   https://www.cto.mil/wp-content/uploads/2026/07/FY25-Section-1286-List.pdf
# bis-entity-list-academic (lists 'E'): Supplement No. 4 to 15 CFR Part 744 (the BIS Entity
#   List), eCFR text as of 2026-12-10.
#   https://www.ecfr.gov/current/title-15/part-744/appendix-Supplement%20No.%204%20to%20Part%20744
#   Inclusion rule. IN: an entry whose own name is a university, institute, academy or
#   college, or a unit of the Chinese or Russian Academy of Sciences. OUT: (1) any entry with
#   a company form (Co., Ltd., JSC, AO, LLC, Corp.) or holding company in one of its listed
#   names; a state unitary enterprise (FSUE) is not treated as a company; (2) the research
#   institutes of state industrial groups (AVIC, CASC, CASIC, CETC, CSSC), which are units of
#   companies; (3) laboratories, supercomputing centers, research centers and design bureaus
#   outside the two academies; (4) people and firms listed at an institute's address; (5)
#   training businesses that are not schools of higher education (flight schools, Security 2
#   Business Academy).
#
# The category is the country the document gives. An institution on both lists is one line
# here and is stored once per list.
#
# Rows the patterns leave narrower than the document, on purpose:
#   - "Chinese Academy of Sciences" alone does not match: the document says "and select
#     affiliates", so only the affiliates it names do.
#   - Aliases that are, or read as, another institution: Xi'an University of Technology,
#     Luoyang Institute of Technology, Shenyang Institute of Technology, Army University,
#     Institute / School of International Relations, Lebedev Institute, Ninth Academy, Ninth
#     Institute, Key Laboratory of Signal Detection, and short acronyms (AMMS, BUPT, CSCC,
#     CSU, IHEP, MAI, SUT, USTC and the like).
#   - Generic names (an army, naval or air force school, "Institute of Solid State Physics")
#     count only next to a place or parent that identifies them (_near).
DESIGNATED = 'section-1286-designated'
ENTITY_LIST = 'bis-entity-list-academic'


def _ph(name):
    """One listed name as a regex: whole words, flexible spacing and hyphens, and/&,
    Defense/Defence, optional apostrophe. A trailing ~ refuses "... University of X"."""
    bare = name.endswith('~')
    rx = re.escape(name.rstrip('~')).replace(r'\ ', ' ').replace(r'\-', '-')
    rx = rx.replace(' and ', ' (and|&) ').replace('Defense', 'Defen[cs]e').replace("'", "'?")
    rx = re.sub(r'[ -]', r'[\\s-]+', rx.replace('[cs]', '\0')).replace('\0', '[cs]')
    return r'\b' + rx + r'(?!\w)' + (NOT_OF if bare else '')


def _near(names, ctx, gap=30):
    """A generic name that counts only when ctx follows within gap characters of the same
    clause, or comes directly before it. A local test, so two affiliations joined into one
    string rarely vouch for each other."""
    n = '(' + '|'.join(_ph(x) for x in names.split('|')) + ')'
    return (n + r'(?![^;]{0,20}(Taiwan|Taipei|Taoyuan|\bUSA\b|United States|Pakistan))[^;]{0,' + str(gap) +
            '}?(' + ctx + ')|(' + ctx + r")('s)?[\s,(]{1,3}" + n)


_PRC = (r"(?<!Republic of )\bChina\b|People'?s Republic|\bChinese\b|(?-i:\bPLA\b)|Liberation Army|\bBeijing\b|"
        r"\bBengbu\b|\bChangchun\b|\bChangsha\b|\bChongqing\b|\bDalian\b|\bGuilin\b|\bHarbin\b|\bHefei\b|"
        r"\bLuoyang\b|\bNanjing\b|\bQingdao\b|\bQingzhou\b|\bShanghai\b|\bShijiazhuang\b|\bTianjin\b|"
        r"\bWuhan\b|\bXi'?\s?an\b|\bXuzhou\b|\bYantai\b|\bZhengzhou\b")
_RU = r"\bRussian?\b|\bRAS\b|\bMoscow\b|\bRAN\b"
_SIB = r"Siberian Branch|\bSB[\s,]+(of[\s,]+)?(the[\s,]+)?(RAS|Russian)\b|Novosibirsk"


def _mil(names):
    return _near(names, _PRC)


def _cas(name):
    """A Chinese Academy of Sciences institute with the Academy right beside it."""
    n, cas = _ph(name), r'(Chinese Academy of Sciences?|\bCAS\b)'
    return n + r'[\s,(]*(of[\s]+)?(the[\s]+)?' + cas + '|' + cas + r"('s?)?[\s,]+" + n + r'(?![\s,]+(and|&)\b)'


def _klab(topic):
    return (r'(Key|State|National) Lab\w*\s+(of|for|on)\s+(Science and Technology (on|for)\s+(National Defen[cs]e on\s+)?)?'
            + topic + r'|Science and Technology on ' + topic + r'[\w\s]{0,15}Lab|' + topic
            + r'( Technology)?( National)?( Key)? Lab')


# (lists, country, entity, names, [regexes]). names: '|'-separated, each exactly as the
# document(s) spell it, matched by _ph(). regexes: everything that needs more than that,
# including correct spellings where the document has a typo.
INSTITUTIONS = [
    # China
    ('DE', 'China', 'Academy of Military Medical Sciences', 'Academy of Military Medical Sciences', []),
    ('D', 'China', 'Air Force Aviation Institute', '', [_mil('Air Force Aviation Institute|Air Force Aviation University')]),
    ('D', 'China', 'Air Force Command College', '', [_mil('Air Force Command College')]),
    ('D', 'China', 'Air Force Communication NCO Academy', 'Air Force Communication NCO Academy', []),
    ('D', 'China', 'Air Force Early Warning Academy', 'Air Force Early Warning Academy', []),
    ('DE', 'China', 'Air Force Engineering University', '', [_mil('Air Force Engineering University')]),
    ('D', 'China', 'Air Force Harbin Flight Academy', 'Air Force Harbin Flight Academy', []),
    ('D', 'China', 'Air Force Logistics Academy', '', [_mil('Air Force Logistics Academy')]),
    ('D', 'China', 'Air Force Medical University', '', [_mil('Air Force Medical University')]),
    # "Shinjianzhuang" in the document; its native name is Shijiazhuang
    ('D', 'China', 'Air Force Shijiazhuang Flight Academy', 'Air Force Shinjianzhuang Flight Academy',
     [_ph('Air Force Shijiazhuang Flight Academy')]),
    ('D', 'China', "Air Force Xi'an Flight Academy", "Air Force Xi'an Flight Academy", []),
    ('D', 'China', 'Army Academy of Armored Forces', '', [_mil('Army Academy of Armored Forces')]),
    ('D', 'China', 'Army Academy of Artillery and Air Defense', '', [_mil('Army Academy of Artillery and Air Defense')]),
    ('D', 'China', 'Army Academy of Border and Coastal Defense', 'Army Academy of Border and Coastal Defense', []),
    ('D', 'China', 'Army Aviation Academy', '', [_mil('Army Aviation Academy')]),
    ('D', 'China', 'Army Engineering University', '', [_mil('Army Engineering University')]),
    ('D', 'China', 'Army Infantry College', '', [_mil('Army Infantry College')]),
    ('D', 'China', 'Army Institute of NBC Defense', '', [_mil('Army Institute of NBC Defense')]),
    ('D', 'China', 'Army Logistics Academy', '', [_mil('Army Logistics Academy')]),
    ('D', 'China', 'Army Medical University', '', [_mil('Army Medical University')]),
    ('D', 'China', 'Army Military Transportation University', 'Army Military Transportation University', []),
    ('D', 'China', 'Army Service Arms University', '',
     [_mil('Army Service Arms University|Army Combat Arms University|Army Branches University')]),
    ('D', 'China', 'Army Special Operations Academy', '', [_mil('Army Special Operations Academy')]),
    ('D', 'China', 'ATR Defense S&T Key Laboratory of Intelligent Information Processing at Shenzhen University', '',
     [r'(?-i:\bATR\b)[^;]{0,60}\bKey Lab[^;]{0,100}Shenzhen University|\bKey Lab[^;]{0,60}(?-i:\bATR\b)[^;]{0,60}Shenzhen University']),
    ('DE', 'China', 'Beihang University', 'Beihang University|Beijing University of Aeronautics and Astronautics', []),
    ('DE', 'China', 'Beijing Academy of Quantum Information Sciences', 'Beijing Academy of Quantum Information Sciences', []),
    ('D', 'China', 'Beijing Aeronautical Manufacturing Technology Research Institute',
     'Beijing Aeronautical Manufacturing Technology Research Institute', []),
    ('D', 'China', 'Beijing Computational Science Research Center',
     'Beijing Computational Science Research Center|Beijing Computing Science Research Center', []),
    ('DE', 'China', 'Beijing Institute of Technology', 'Beijing Institute of Technology', []),
    ('DE', 'China', 'Beijing University of Posts and Telecommunications',
     'Beijing University of Posts and Telecommunications', []),
    ('D', 'China', 'Center for High Pressure Science and Technology Advanced Research',
     'Center for High Pressure Science and Technology Advanced Research|Beijing High Voltage Research Center', []),
    ('D', 'China', 'Center for International Security and Strategy of Tsinghua University', 'CISS Tsinghua',
     [_near('Center for International Security and Strategy', 'Tsinghua')]),
    # "Changchung" in the document. The older name is not the CAS institute "... of Optics,
    # Fine Mechanics and Physics".
    ('D', 'China', 'Changchun University of Science and Technology', '',
     [_ph('Changchun University of Science and Technology'),
      r'\bChangchun Institute of Optics (and|&) Fine Mechanics\b(?!,?\s+(and|&)\s+Physics)']),
    ('D', 'China', 'China Coast Guard Academy', 'China Coast Guard Academy', []),
    ('DE', 'China', 'China Academy of Engineering Physics',
     'Southwest Computing Center|Southwest Institute of Applied Electronics|Southwest Institute of Chemical Materials|'
     'Southwest Institute of Electronic Engineering|Southwest Institute of Environmental Testing|'
     'Southwest Institute of Explosives and Chemical Engineering|Southwest Institute of Fluid Physics|'
     'Southwest Institute of Machining Technology|Southwest Institute of Nuclear Physics and Chemistry|'
     'Southwest Institute of Structural Materials|Institute of Applied Physics and Computational Mathematics',
     [r'\bChin(a|ese) Academy of Engineering Physics\b']),
    ('DE', 'China', 'Aerospace Information Research Institute, Chinese Academy of Sciences',
     'Aerospace Information Research Institute',
     [_cas('Institute of Remote Sensing and Digital Earth'), _cas('Academy of Optoelectronics'),
      _cas('Academy of Opto-Electronics'), _cas('Institute of Electronics')]),
    ('DE', 'China', 'Institute of Computing Technology, Chinese Academy of Sciences', '',
     [_cas('Institute of Computing Technology')]),
    ('DE', 'China', 'Institute of Physics, Chinese Academy of Sciences', '', [_cas('Institute of Physics')]),
    ('DE', 'China', 'National Time Service Center, Chinese Academy of Sciences', '',
     [_cas('National Time Service Center'), _cas('Shaanxi Astronomical Observatory')]),
    ('DE', 'China', 'Institute of Microelectronics, Chinese Academy of Sciences', '',
     [_cas('Institute of Microelectronics')]),
    ('DE', 'China', 'Key Laboratory for Quantum Information, Chinese Academy of Sciences', '',
     [r'(Chinese Academy of Sciences?|\bCAS\b)[\s,]+(Key Laboratory (for|of) Quantum Information)\b',
      r'\bKey Laboratory (for|of) Quantum Information[\s,(]+(Chinese Academy of Sciences?|\bCAS\b|University of Science and Technology of China)']),
    ('DE', 'China', 'Shenyang Institute of Automation, Chinese Academy of Sciences', 'Shenyang Institute of Automation', []),
    ('DE', 'China', 'Shanghai Institute of Microsystem and Information Technology, Chinese Academy of Sciences',
     'Shanghai Institute of Microsystem and Information Technology', []),
    ('DE', 'China', 'Center for Excellence in Quantum Information and Quantum Physics, Chinese Academy of Sciences',
     'Center for Excellence in Quantum Information and Quantum Physics', []),
    ('DE', 'China', 'Technology and Engineering Center for Space Utilization, Chinese Academy of Sciences',
     'Technology and Engineering Center for Space Utilization', []),
    ('D', 'China', 'Chongqing University', 'Chongqing University~', []),
    ('D', 'China', 'Chongqing University of Technology', 'Chongqing University of Technology', []),
    ('D', 'China', 'Dalian Naval Academy', 'Dalian Naval Academy', []),
    ('D', 'China', 'Dalian University of Technology', 'Dalian University of Technology', []),
    ('D', 'China', 'Defense S&T Key Laboratory of Antennas and Microwave Technology at Xidian University', '',
     [_klab(r'Antennas? (and|&) Microwaves?')]),
    ('D', 'China', 'Defense S&T Key Laboratory of Electronic Measurement Technology at North University of China', '',
     [_klab(r'Electronic Measurement Technology')]),
    ('D', 'China', 'Defense S&T Key Laboratory of High-Power Semiconductor Lasers at Changchun University of Science and Technology',
     '', [_klab(r'High[\s-]+Power Semiconductor Lasers?')]),
    ('D', 'China', 'Defense S&T Key Laboratory of Information Systems Engineering', '',
     [_klab(r'Information Systems Engineering')]),
    ('D', 'China', 'Defense S&T Key Laboratory of Lightweight, High-strength Structural Materials at Central South University', '',
     [_klab(r'(Light[\s-]?weight,?\s+(and\s+)?)?High[\s-]+strength (Light[\s-]?weight )?Structural Materials')]),
    ('D', 'China', 'Defense S&T Key Laboratory of Multi-spectral Information Processing Technology at Huazhong University of S&T',
     '', [_klab(r'Multi[\s-]?spectral (Image )?Information Processing')]),
    ('D', 'China', 'Defense S&T Key Laboratory of Radar Signal Processing at Xidian University',
     'Xidian Electronic Research Institute', [_klab(r'Radar Signal Processing')]),
    ('D', 'China', 'Fudan University', 'Fudan University~', []),
    ('D', 'China', 'Ground Force Command College', '', [_mil('Ground Force Command College')]),
    ('D', 'China', 'Guilin University of Electronic Technology', 'Guilin University of Electronic Technology', []),
    # "Hangzhao" in the document
    ('D', 'China', 'Hangzhou Dianzi University', 'Hangzhou Electronic Science and Technology University',
     [_ph('Hangzhou Dianzi University')]),
    ('DE', 'China', 'Harbin Engineering University', 'Harbin Engineering University', []),
    ('DE', 'China', 'Harbin Institute of Technology', 'Harbin Institute of Technology', []),
    ('D', 'China', 'Hefei National Laboratory for Physical Sciences at the Microscale', '',
     [r'\bHefei National Laboratory (for|of) Physical Sciences? at (the )?Microscale\b']),
    ('D', 'China', 'Joint Logistics Support Force Engineering University', 'Joint Logistics Support Force Engineering University', []),
    ('DE', 'China', 'Luoyang Institute of Science and Technology', 'Luoyang Institute of Science and Technology', []),
    ('DE', 'China', 'Nanjing Institute of Astronomical Optics and Technology',
     'Nanjing Institute of Astronomical Optics and Technology', []),
    ('DE', 'China', 'Nanjing University of Aeronautics and Astronautics', 'Nanjing University of Aeronautics and Astronautics', []),
    ('DE', 'China', 'Nanjing University of Science and Technology', 'Nanjing University of Science and Technology', []),
    # Not the United States, Taiwan, Pakistan or Malaysia university of the same name
    ('D', 'China', 'National Defense University (China)', '', [_near('National Defense University', _PRC, 20)]),
    ('DE', 'China', 'National University of Defense Technology',
     'National University of Defense Technology|Central South CAD Center|Hunan Guofang Keji University', []),
    ('D', 'China', 'Naval Aviation University', '', [_mil('Naval Aviation University')]),
    ('D', 'China', 'Naval Command College', '', [_mil('Naval Command College')]),
    ('D', 'China', 'Naval Medical University', '', [_mil('Naval Medical University')]),
    ('D', 'China', 'Naval Non-Commissioned Officer School', '', [_mil('Naval Non-Commissioned Officer School')]),
    ('D', 'China', 'Naval Submarine Academy', '', [_mil('Naval Submarine Academy')]),
    ('D', 'China', 'Naval University of Engineering', '', [_mil('Naval University of Engineering')]),
    ('D', 'China', 'North University of China', 'North University of China|Zhongbei University', []),
    # "Polytechnic" is also an unrelated school in Fremont, California (see usual-suspects)
    ('DE', 'China', 'Northwestern Polytechnical University',
     'Northwestern Polytechnical University|Northwest Polytechnical University|Northwest Polytechnic University',
     [_near('Northwestern Polytechnic University', _PRC + r'|\bShaanxi\b')]),
    ('D', 'China', 'Ocean University of China', 'Ocean University of China', []),
    ('D', 'China', 'Rocket Force Command College', 'Rocket Force Command College', []),
    ('D', 'China', 'Rocket Force Engineering University', 'Rocket Force Engineering University', []),
    ('D', 'China', 'Rocket Force Non-Commissioned Officer School', 'Rocket Force Non-Commissioned Officer School', []),
    ('D', 'China', 'Shandong University', 'Shandong University~', []),
    ('D', 'China', 'Shanghai Jiao Tong University', '', [r'\bShanghai Jiao\s?Tong University\b']),
    ('D', 'China', 'Shenyang Aerospace University',
     'Shenyang Aerospace University|Shenyang Institute of Aeronautical Engineering', []),
    ('D', 'China', 'Shenyang Ligong University', 'Shenyang Ligong University', []),
    ('DE', 'China', 'Sichuan University', 'Sichuan University~', []),
    ('D', 'China', 'Space Engineering University', 'Strategic Support Force Space Engineering University',
     [_mil('Space Engineering University'), r'\bAerospace Engineering University of the People\'?s Liberation Army']),
    ('D', 'China', 'Strategic Support Force Information Engineering University',
     'Strategic Support Force Information Engineering University|Zhengzhou Information Science and Technology Institute', []),
    ('D', 'China', 'Sun Yat-sen University', '', [r'(?<!National )\b(Sun Yat[\s-]?sen|Zhongshan) University\b']),
    ('DE', 'China', 'Tianjin University', 'Tianjin University~', []),
    ('DE', 'China', 'University of Electronic Science and Technology of China',
     'University of Electronic Science and Technology of China', []),
    ('D', 'China', 'University of International Relations', '', [_mil('University of International Relations')]),
    ('DE', 'China', 'University of Science and Technology of China', 'University of Science and Technology of China', []),
    # "Jiatong" in the document; not Xi'an Jiaotong-Liverpool University
    ('D', 'China', "Xi'an Jiaotong University", '', [r"\bXi'?\s?an Jiao\s?tong University\b(?!\s?-?\s?Liverpool)"]),
    ('D', 'China', "Xi'an Technological University", '', [r"\bXi'?\s?an Technological University\b"]),
    ('D', 'China', 'Xidian University', 'Xidian University', [r"\bXi'?\s?an Electronic Science (and|&) Technology University\b"]),
    ('E', 'China', 'Beijing Academy of Artificial Intelligence',
     'Beijing Academy of Artificial Intelligence|Beijing Zhiyuan Artificial Intelligence Research Institute', []),
    ('E', 'China', 'Changchun Institute of Optics, Fine Mechanics and Physics', '',
     [r'\bChangchun Institute of Optics,? (and )?Fine Mechanics,? (and|&) Physics\b']),
    ('E', 'China', 'Jinan Institute of Quantum Technology', 'Jinan Institute of Quantum Technology', []),
    ('E', 'China', 'Nanjing Fiberglass Research and Design Institute', 'Nanjing Fiberglass Research and Design Institute', []),
    ('E', 'China', 'Ningbo Institute of Materials Technology and Engineering',
     'Ningbo Institute of Materials Technology and Engineering', []),
    ('E', 'China', 'Northwest Institute of Nuclear Technology', 'Northwest Institute of Nuclear Technology', []),
    ('E', 'China', 'Peac Institute of Multiscale Science',
     'Peac Institute of Multiscale Science|Peak Multiscale Science Institute', []),
    ('E', 'China', 'Shanghai Institute of Optics and Fine Mechanics', 'Shanghai Institute of Optics and Fine Mechanics', []),
    ('E', 'China', 'Shenzhen Institute of Quantum Science and Engineering', '',
     [r'\bShenzhen Institute (of|for) Quantum Science (and|&) Engineering\b']),
    ('E', 'China', 'Wuxi Institute of Advanced Technology', 'Wuxi Institute of Advanced Technology', []),
    ('E', 'China', 'Wuxi Jiangnan Institute of Computing Technology', 'Jiangnan Institute of Computing Technology', []),
    ('E', 'China', 'Xinjiang Police College', 'Xinjiang Police College', []),
    # Iran
    ('D', 'Iran', 'Amirkabir University of Technology', 'Amirkabir University of Technology', []),
    ('D', 'Iran', 'Baqiyatallah University of Medical Sciences',
     'Baqiyatallah University of Medical Sciences|Baghyatollah Medical Sciences University',
     [r"\bBaqiyat[ao]?ll?ah( \(?a\.?s\.?\)?)? (Medical Sciences? University|University)"]),
    ('D', 'Iran', 'Imam Baqir University', 'Imam Baqir University', []),
    ('D', 'Iran', 'Imam Hussein University',
     'Imam Hussein University|Imam Hossein University|Imam Hossein Comprehensive University|Imam Hussein Military University', []),
    ('D', 'Iran', 'Malek Ashtar University',
     'Malek Ashtar University|Malik Ashtar University of Technology|Malek Ashtar Technical University|'
     'Malek Ashtar Aviation University Complex', [_ph('Malek-Ashtar University')]),
    # Not Imam Khomeini International University or Imam Khomeini Hospital
    ('D', 'Iran', 'Naval University of Imam Khomeini',
     'Naval University of Imam Khomeini|Imam Khomeini Maritime University|Imam Khomeini Naval Academy|'
     'Imam Khomeini Naval University of Noshahr|Imam Khomeini University of Marine Sciences and Technologies', []),
    ('D', 'Iran', 'Shahid Sattari Air Force University',
     'Shahid Sattari Air Force University|Shahid Sattari University of Aeronautical Engineering|Shahid Sattari Air Academy|'
     'Shahid Sattari University of Aeronautical Sciences and Technologies', []),
    ('D', 'Iran', 'Sharif University of Technology', 'Sharif University of Technology|Sharif Technical University', []),
    ('D', 'Iran', 'Supreme National Defense University', 'Supreme National Defense University|'
     'University and Higher Research Institute for National Defense and Strategic Research', []),
    # Russia
    # Not Astrakhan State Medical / Technical University
    ('D', 'Russia', 'Astrakhan State University', 'Astrakhan State University~', []),
    ('D', 'Russia', 'Bauman Moscow State Technical University', 'Bauman Moscow State Technical University', []),
    ('DE', 'Russia', 'Boreskov Institute of Catalysis', 'Boreskov Institute of Catalysis', []),
    ('D', 'Russia', 'MIREA - Russian Technological University', 'Russian Technological University', [r'\bMIREA\b']),
    ('DE', 'Russia', 'Zhirmunsky National Scientific Center of Marine Biology, Far Eastern Branch, Russian Academy of Sciences', '',
     [r'\b(Zhirmunsk\w+|Shirmunsk\w+)[^;]{0,50}Marine Biology',
      _near('National Scientific Center of Marine Biology', r'Far East|Vladivostok|\bFEB\b|' + _RU)]),
    # Not the Pacific, Polish, Belarusian or Uzbek institutes of bioorganic chemistry
    ('DE', 'Russia', 'Shemyakin-Ovchinnikov Institute of Bioorganic Chemistry, Russian Academy of Sciences', '',
     [r'\bShemyakin\b[^;]{0,40}Bioorganic Chemistry|\bBioorganic Chemistry[^;]{0,60}\bShemyakin\b|\bIBCh RAS\b']),
    ('DE', 'Russia', 'Pushchino Scientific Center for Biological Research, Russian Academy of Sciences', '',
     [r'\bPushchino Scientific Cent(er|re) (for|of) Biolog']),
    # Not the Institute of Molecular and Cell Biology in Singapore
    ('DE', 'Russia', 'Institute of Molecular and Cellular Biology, Siberian Branch, Russian Academy of Sciences', '',
     [_near('Institute of Molecular and Cell Biology|Institute of Molecular and Cellular Biology', _SIB)]),
    ('DE', 'Russia', 'Valiev Institute of Physics and Technology, Russian Academy of Sciences', '',
     [r'(?-i:\bFTIAN\b)|\bK\.?\s?A\.?\s?Valiev\b[^;]{0,40}(Institute|\bRAS\b|\bIPT\b)|\bValiev Institute of Physics (and|&) Technology']),
    ('D', 'Russia', 'Research and Production Complex Technology Center (SMC Technological Centre)', '',
     [r'\bSMC\W{0,3}Technological Cent(re|er)\b|\bScientific[\s-]Manufacturing Complex\W{0,3}Technological Cent(re|er)\b|\bNPK Technological Cent(re|er)\b']),
    ('DE', 'Russia', 'Scientific Research Institute for System Analysis, Russian Academy of Sciences', '',
     [_near('Scientific Research Institute for System Analysis|Scientific Research Institute of System Analysis', _RU),
      r'\bNIISI RAN\b|\bSRISA RAS\b']),
    ('DE', 'Russia', 'All-Russian Research Institute of Physical, Technical and Radio Engineering Measurements (VNIIFTRI)', '',
     [r'\bVNIIFTRI\b|\bInstitute (of|for) Physical,?[\s-]*(and\s+)?Technical,? (and|&) Radio[\s-]*(Engineering|technical) Measurements']),
    ('DE', 'Russia', 'Central Scientific Research Institute of Chemistry and Mechanics (TsNIIKhM)', '',
     [r'\b(CNIIHM|TSNIIKHM|CNIIXM)\b|\bCentral (Scientific[\s-])?Research Institute (of|for) Chemistry (and|&) Mechanics\b']),
    # Not the Czech institute of the same name in Prague
    ('D', 'Russia', 'Institute of Radio-Engineering and Electronics', '',
     [_near('Institute of Radio-Engineering and Electronics|Institute of Radioengineering and Electronics',
            _RU + r"|Kotel'?nikov|Fryazino|Saratov|Ulyanovsk")]),
    # Not the institutes in Tokyo, Sofia, Riga or Vienna
    ('DE', 'Russia', 'Institute of Solid State Physics, Russian Academy of Sciences', 'Osipyan Institute of Solid State Physics',
     [_near('Institute of Solid State Physics', _RU + r'|Chernogolovka')]),
    # Not Kazan National Research Technological University
    ('D', 'Russia', 'Kazan National Research Technical University named after A.N. Tupolev-KAI',
     'Kazan National Research Technical University|Kazan National Technical Research University|Kazan Aviation Institute', []),
    ('DE', 'Russia', 'Keldysh Institute of Applied Mathematics', 'Keldysh Institute of Applied Mathematics',
     [r'\bInstitute of Applied Mathematics[^;]{0,25}Keldysh']),
    ('D', 'Russia', 'Kuznetsov Naval Academy', 'Kuznetsov Naval Academy', []),
    ('D', 'Russia', 'Lobachevsky State University of Nizhny Novgorod', 'Lobachevsky State University|'
     'National Research State University of Nizhny Novgorod|Nizhny Novgorod National Research State University',
     [r'\bLobachevsk(y|ii|iy|i) (University|(National )?Research State University)']),
    ('DE', 'Russia', 'Moscow Aviation Institute', 'Moscow Aviation Institute', []),
    ('D', 'Russia', 'National Research University Higher School of Economics',
     'National Research University Higher School of Economics|Moscow\'s Higher School of Economics',
     [_near('Higher School of Economics', _RU + r'|(St\.?|Saint)[\s-]Petersburg|Nizhny Novgorod|\bPerm\b|National Research University')]),
    ('DE', 'Russia', 'Moscow Institute of Physics and Technology', 'Moscow Institute of Physics and Technology', []),
    # Not Moscow State University of Medicine and Dentistry, of Civil Engineering, ...
    ('D', 'Russia', 'Lomonosov Moscow State University', 'Moscow State University~', []),
    ('DE', 'Russia', 'National Research Centre Kurchatov Institute', '', [r'\bKurchatov(sky|skiy)? Institute\b']),
    ('DE', 'Russia', 'Baranov Central Institute of Aviation Motor Development', '',
     [r'\bCentral Institute (of|for) Aviation Motors?\b']),
    ('DE', 'Russia', 'Lebedev Physical Institute, Russian Academy of Sciences', 'Lebedev Physical Institute|Lebedev Institute of Physics',
     [r'\bLebedev Physics Institute\b|\bPhysical Institute[^;]{0,25}Lebedev\b|\bInstitute of Physics Named After P\.?\s?N\.? Lebedev\b']),
    ('DE', 'Russia', 'Rzhanov Institute of Semiconductor Physics, Siberian Branch, Russian Academy of Sciences',
     'Rzhanov Institute of Semiconductor Physics',
     [r'\bInstitute of Semiconductor Physics[^;]{0,20}Rzhanov', _near('Institute of Semiconductor Physics', _SIB)]),
    ('DE', 'Russia', 'Chaplygin Siberian Scientific Research Institute of Aviation', '',
     [r'\bSiberian (Scientific[\s-])?(Aeronautical )?Research Institute [Oo]f Aviation\b|\bSibNIA\b']),
    ('DE', 'Russia', 'Skolkovo Institute of Science and Technology', 'Skolkovo Institute of Science and Technology', [r'\bSkoltech\b']),
    ('D', 'Russia', 'Concern MPO - Gidropribor', '', [r'\bGidropribor\b']),
    ('D', 'Russia', 'GosNIIMash (Bakhirev State Research Institute of Mechanical Engineering)', '',
     [r'\bGosNIIMash\b', _near('State Research Institute of Mechanical Engineering', r'Bakhirev|Dzerzhinsk')]),
    ('D', 'Russia', 'Tomsk Polytechnic University', 'Tomsk Polytechnic University', []),
    ('D', 'Russia', 'Ural Federal University', 'Ural Federal University', [r'(?-i:\bUrFU\b)']),
    ('E', 'Russia', '33rd Scientific Research and Testing Institute', '33rd Scientific Research and Testing Institute', []),
    ('E', 'Russia', '46th TSNII Central Scientific Research Institute', '', [r'\b46th (TSNII )?Central (Scientific )?Research Institute\b']),
    ('E', 'Russia', '48th Central Scientific Research Institute', '48th Central Scientific Research Institute',
     [_ph('48th Central Research Institute')]),
    ('E', 'Russia', 'Kharkevich Institute for Information Transmission Problems, Russian Academy of Sciences',
     'Institute for Information Transmission Problems', []),
    ('E', 'Russia', 'Aleksandrov Scientific Research Technological Institute (NITI)',
     'Aleksandrov Scientific Research Technological Institute', []),
    ('E', 'Russia', 'All-Russian Research Institute for Optical and Physical Measurements (VNIIOFI)',
     'All-Russian Research Institute for Optical and Physical Measurements|'
     'Scientific Research Institute of Optical Physical Measurements', [r'\bVNIIOFI\b']),
    ('E', 'Russia', 'All-Russian Scientific Research Institute of Technical Physics (VNIITF)',
     'All-Russian Scientific Research Institute of Technical Physics', [r'\bVNIITF\b', _ph('All-Russian Research Institute of Technical Physics')]),
    ('E', 'Russia', 'All-Russian Scientific Research Institute of Experimental Physics (VNIIEF)',
     'All-Russian Scientific Research Institute of Experimental Physics|All-Russian Research Institute of Experimental Physics',
     [r'\bVNIIEF\b']),
    ('E', 'Russia', 'Central Aerohydrodynamic Institute (TsAGI)', 'Central Aerohydrodynamic Institute|Central Aerohydrodynamics Institute',
     [r'\bTsAGI\b']),
    ('E', 'Russia', 'State Scientific Research and Testing Institute of Military Medicine',
     'State Scientific Research and Testing Institute of Military Medicine|State Institute for Experimental Military Medicine|'
     'State Research Experimental Institute of Military Medicine', []),
    ('E', 'Russia', 'Scientific Research Institute Specialized Security Computing Devices and Automation',
     'Scientific Research Institute Specialized Security Computing Devices and Automation', [r'\bSpecvuzavtomatika\b']),
    ('E', 'Russia', 'National Research Center Institute named after N.E. Zhukovsky', 'Zhukovsky National Research Institute',
     [r'\bNational Research Cent(er|re) \W?(Zhukovsky Institute|Institute n\.a\. N\.E\. Zhukovsky)']),
    ('E', 'Russia', 'Institute of Cell Biophysics, Russian Academy of Sciences', '',
     [_near('Institute of Cell Biophysics', _RU + '|Pushchino')]),
    # Not the Institute of High Energy Physics of the Chinese Academy of Sciences
    ('E', 'Russia', 'Institute of High Energy Physics, Protvino', '',
     [_near('Institute of High Energy Physics|Institute for High Energy Physics', _RU + '|Protvino|Kurchatov')]),
    ('E', 'Russia', 'Institute of Marine Technology Problems, Far Eastern Branch, Russian Academy of Sciences',
     'Institute of Marine Technology Problems', []),
    ('E', 'Russia', 'Institute of Theoretical and Experimental Physics', '',
     [r'\bInstitute (of|for) Theoretical (and|&) Experimental Physics\b']),
    ('E', 'Russia', 'Institute of High-Current Electronics, Siberian Branch, Russian Academy of Sciences',
     'Institute of High-Current Electronics', []),
    ('E', 'Russia', 'Special Research Bureau for Automation of Marine Researches, Far East Branch, Russian Academy of Sciences',
     'Special Research Bureau for Automation of Marine Researches', []),
    ('E', 'Russia', 'Ekran Scientific Research Institute', 'Ekran Scientific Research Institute', []),
    ('E', 'Russia', 'Central Research Institute of Structural Materials Prometey', '',
     [r'\bCentral Research Institute of Structural Materials\W+(Prometey|Prometheus)\b|\bCRISM\W+Prometey\b']),
    ('E', 'Russia', 'Dukhov Automatics Research Institute (VNIIA)', 'Dukhov Automatics Research Institute',
     [r'\bDukhov (All-Russia\w* )?(Scientific )?Research Institute of Automatics\b']),
    ('E', 'Russia', 'Rostov-On-Don Research Institute of Radio Communications', 'Rostov-On-Don Research Institute of Radio Communications|'
     'Rostov-On-Don Scientific Research Institute of Radio Communications', []),
    ('E', 'Russia', 'State Scientific-Research Institute for Aviation Systems (GosNIIAS)', '',
     [r'\bGosNIIAS\b|\bState (Scientific[\s-])?Research Institute (for|of) Aviation Systems\b']),
    ('E', 'Russia', 'Nizhegorodsky Scientific Research Institute of Radiotechnics (NNIIRT)',
     'Nizhegorodsky Scientific Research Institute of Radiotechnics', [r'\bNNIIRT\b']),
    ('E', 'Russia', 'Mitishinskiy Scientific Research Institute of Radio Measuring Instruments',
     'Mitishinskiy Scientific Research Institute of Radio Measuring Instruments|Mytishchi Research Institute for RF Measurement Instruments',
     [r'\bMNIIRIP\b']),
    ('E', 'Russia', 'Shirshov Institute of Oceanology, Russian Academy of Sciences', 'Shirshov Institute of Oceanology', []),
    ('E', 'Russia', 'Radio Technical Institute named after A. L. Mints', 'Mints Radiotechnical Institute|Mints Radio-Technical Institute',
     [r'\bRadio Technical Institute named after (Academician )?A\.?\s?L\.? Mints\b']),
    ('E', 'Russia', 'Russian Institute of Radio Navigation and Time', '', [r'\bRussian Institute of Radio\s?navigation (and|&) Time\b']),
    ('E', 'Russia', 'Scientific-Research Institute of Radio-Components', '', [_near('Scientific-Research Institute of Radio-Components', _RU)]),
    ('E', 'Russia', 'Scientific Research Institute NII Submikron', '', [r'\b(Scientific )?Research Institute (NII )?Submikron\b|\bNII Submikron\b']),
    ('E', 'Russia', 'Scientific Research Institute of Applied Acoustics', '',
     [_near('Scientific Research Institute of Applied Acoustics', _RU + '|Dubna')]),
    ('E', 'Russia', 'Scientific Research Institute of Applied Chemistry', '',
     [_near('Scientific Research Institute of Applied Chemistry', _RU + '|Sergiev Posad')]),
    ('E', 'Russia', 'State Scientific Research Institute of Organic Chemistry and Technology (GosNIIOKhT)',
     'State Scientific Research Institute of Organic Chemistry and Technology', [r'\bGosNIIOKhT\b',
      _ph('State Research Institute of Organic Chemistry and Technology')]),
    ('E', 'Russia', 'Ural Scientific Research Institute for Composite Materials', 'Ural Scientific Research Institute for Composite Materials', []),
    ('E', 'Russia', 'Trapeznikov Institute of Control Sciences, Russian Academy of Sciences', 'Trapeznikov Institute of Control Sciences', []),
    ('E', 'Russia', 'Voronezh Scientific Research Institute Vega', '', [r'\bVoronezh (Scientific )?Research Institute \W?Vega\b']),
    # Pakistan, Syria
    ('E', 'Pakistan', 'Pakistan Institute for Nuclear Science and Technology (PINSTECH)', '',
     [r'\bPakistan Institute (of|for) Nuclear Science (and|&) Technology\b|\bPINSTECH\b']),
    ('E', 'Pakistan', 'National Institute of Lasers and Optronics (NILOP)', 'National Institute of Lasers and Optronics', []),
    ('E', 'Pakistan', 'United Institute of Technical Professional Education', 'United Institute of Technical Professional Education', []),
    ('E', 'Syria', 'Higher Institute of Applied Science and Technology (HIAST)', '',
     [r'\bHIAST\b', _near('Higher Institute of Applied Science and Technology|Higher Institute for Applied Sciences and Technology',
                          r'Syria|Damascus|Aleppo')]),
]
for _code, _flag in ((DESIGNATED, 'D'), (ENTITY_LIST, 'E')):
    for _lists, _country, _name, _names, _rx in INSTITUTIONS:
        if _flag in _lists:
            _add(_code, _country, None, _name, '|'.join([_ph(x) for x in _names.split('|') if x] + _rx))


# ---- funding-flags --------------------------------------------------------------
# Paper-level flags from grant metadata (agency text). Not attributable to a person.
FUND = [
    ('China Scholarship Council (CSC)', r'China Scholarship Council|\bCSC\b.*China|China.*\bCSC\b'),
    ('Overseas Excellent Young Scientists Fund', r'Excellent Young Scien\w+.*Overseas|Overseas.*Excellent Young'),
    ('Postdoctoral Innovation Talent Support Program', r'Postdoctoral Innovati\w+ Talent'),
    ('Research Fund for International Scientists', r'Research Fund for International (Young |Senior |Excellent )?Scien'),
    ('International Outstanding Young Scientists Program', r'International Outstanding Young Scien'),
    ('Qiming Plan', r'Qiming'),
    ('Peacock Team Project', r'Peacock'),
    ('Shanghai Magnolia / Pujiang (Category D)', r'Magnolia|Baiyulan|Pujiang'),
    ('Oriental Talent Plan', r'Oriental Talent|Oriental Ying\s?cai'),
    ('Foreign Scholar "Huizhi" Project', r'Huizhi'),
    ('Yicheng Talent AI Super Individual', r'Yicheng'),
    ('Chip Elite Plan', r'Chip Elite|Xinying'),
    ('AI Guangbo 300 / AI Photon Plan', r'Guangbo|AI Photon'),
    ('Optics Valley 3551 / Global Talent Hunting', r'3551|Optics Valley|Global Talent Hunting'),
    ('Gusu Innovation and Entrepreneurship Leading Talent Plan', r'Gusu'),
    ('Suzhou Young Scientists', r'Suzhou Young Scien'),
    ('Taihu Talent Plan', r'Taihu'),
    ('Zijinshan Talent Plan', r'Zijinshan'),
    ('West Lake Pearl Project', r'West\s?Lake Pearl'),
    ('Yongjiang Talent Program', r'Yongjiang'),
]
FUND = [(n, re.compile(r, re.I)) for n, r in FUND]

# Table 2 of the FY2025 Section 1286 list (source and date at INSTITUTIONS): all six programs
# it names; none was in FUND. Kept apart because FUND is held equal to the original script.
# The Ten Thousand Talents program is a different one, and the document does not name it.
FUND_1286 = [(n, re.compile(r, re.I)) for n, r in (
    ('Changjiang Scholar Distinguished Professorship', r'\bChang\s?jiang Scholar'),
    ('Hundred Talents Plan', r'\b(Hundred|100)[\s-]+Talents?\b'),
    ('Pearl River Talent Program', r'\bPearl River Talents?\b'),
    ('Project 5-100', r'\b(Project|Programme?|Initiative)\W{0,3}(Top\W?)?5-100\b|\b5-100\W{0,3}(Russian Academic |Excellence )*(Project|Program|Initiative)'),
    ('River Talents Plan', r'(?<!Pearl )(?<!Yangtze )\bRiver Talents? (Plan|Program)'),
    ('Thousand Talents Plan', r'(?<!\bTen )(?<!\bTen-)\b(Thousand|1000)[\s-]+((Youth|Young)\s+)?Talents?\b'),
)]


# ---- country-of-concern ---------------------------------------------------------
COUNTRY_CATEGORY = 'Country'


_US_STATES = ("Alabama|Alaska|Arizona|Arkansas|California|Colorado|Connecticut|Delaware|Florida|Georgia|"
              "Hawaii|Idaho|Illinois|Indiana|Iowa|Kansas|Kentucky|Louisiana|Maine|Maryland|Massachusetts|"
              "Michigan|Minnesota|Mississippi|Missouri|Montana|Nebraska|Nevada|New Hampshire|New Jersey|"
              "New Mexico|New York|North Carolina|North Dakota|Ohio|Oklahoma|Oregon|Pennsylvania|"
              "Rhode Island|South Carolina|South Dakota|Tennessee|Texas|Utah|Vermont|Virginia|Washington|"
              "West Virginia|Wisconsin|Wyoming")
_US_CODES = ("AL|AK|AZ|AR|CA|CO|CT|DE|FL|GA|HI|ID|IL|IN|IA|KS|KY|LA|ME|MD|MA|MI|MN|MS|MO|MT|NE|NV|NH|NJ|"
             "NM|NY|NC|ND|OH|OK|OR|PA|RI|SC|SD|TN|TX|UT|VT|VA|WA|WV|WI|WY|DC")
# A country word that is a US town ("Cuba, NM", "Russia, Ohio") or part of a street or
# town name ("China Grove", "Havana Street", "Hong Kong Road") is not the country. The
# state must end its comma part ("..., China, MD Anderson" and "..., China, Washington
# University" still count).
_NOT_US_PLACE = (r"(?!\s+(Grove|Street|St|Road|Rd|Avenue|Ave|Blvd|Boulevard|Drive|Lane)\b)"
                 r"(?!\s*,\s*((?-i:" + _US_CODES + r")|" + _US_STATES + r")\b(?=\s*(\d{5}|,|\.?\s*$)))")
_RX_CHINA = re.compile(r"(\bChina\b" + _NOT_US_PLACE + r")|p\.?\s*r\.?\s*china|people'?s republic of china"
                       r"|chinese academy", re.I)
_RX_HK = re.compile(r"(hong kong" + _NOT_US_PLACE + r")|\bmaca[uo]\b", re.I)
# Taiwan: by name, by its main university cities, or as "Republic of China" (not "People's ...").
_RX_TAIWAN = re.compile(r"taiwan|\btaipei\b|\btaichung\b|\bkaohsiung\b|\bhsinchu\b"
                        r"|(?<!people's )(?<!peoples )republic of china", re.I)
_RX_RUSSIA = re.compile(r"(\brussia\b" + _NOT_US_PLACE + r")|russian federation", re.I)
_RX_IRAN = re.compile(r"\biran\b", re.I)
_RX_NK = re.compile(r"north korea|d\.?p\.?r\.?\s*korea|pyongyang|democratic people'?s republic of korea", re.I)
_RX_CUBA = re.compile(r"(\bcuba\b|havana)" + _NOT_US_PLACE, re.I)
_RX_VENEZUELA = re.compile(r"\bvenezuela\b|caracas", re.I)
_RX_IRAN_JOURNAL = re.compile(r"iranian journal", re.I)
_RX_COLUMBIA = re.compile(r"columbia", re.I)
_COUNTRY_ORDER = ("China", "Russia", "Iran", "North Korea", "Cuba", "Venezuela")


def _clauses(a):
    return [c for c in a.split(';') if c.strip()] or [a]


def countries_of_concern(aff):
    """Countries of concern named in one affiliation string, in a fixed order. Each
    ';'-separated clause is judged on its own, so a guard word in one clause (Taiwan,
    Columbia, "Iranian Journal") does not hide a real hit in another. The Taiwan guard
    applies to the China / PRC / 'Chinese Academy' tokens only, so Hong Kong and Macau
    count regardless."""
    found = set()
    for c in _clauses(aff):
        if (_RX_CHINA.search(c) and not _RX_TAIWAN.search(c)) or _RX_HK.search(c):
            found.add("China")
        if _RX_RUSSIA.search(c):
            found.add("Russia")
        if _RX_IRAN.search(c) and not _RX_IRAN_JOURNAL.search(c):
            found.add("Iran")
        if _RX_NK.search(c):
            found.add("North Korea")
        if _RX_CUBA.search(c) and not _RX_COLUMBIA.search(c):
            found.add("Cuba")
        if _RX_VENEZUELA.search(c):
            found.add("Venezuela")
    return [c for c in _COUNTRY_ORDER if c in found]


# ---- country-additional ---------------------------------------------------------
# The country name, plus the capital for all but Eritrea (and Yangon for Burma). A string
# that names only another city (Karachi, Jeddah, Asmara) is missed.
# Every guard is a lookaround next to the token, never a whole-string or whole-clause
# test: stored DynamoDB strings join an author's affiliations with ", ", so a wider guard
# could let one institution hide another. That is also why guard_sensitive() does not
# need to know about this list.
_NOT_STREET = r"(?<!\bcalle )(?<!\bavenida )(?<!\bjalan )(?<!\brue )"
_NOT_PLACE = _NOT_US_PLACE + r"(?!\s+Journal\b)"
_COUNTRIES_ADDITIONAL = [(name, re.compile(rx, re.I)) for name, rx in (
    # Minsk Mazowiecki is a town in Poland.
    ("Belarus", r"\b(Belarus|B[yi]elorussia|Minsk(?! Mazowiecki))\b" + _NOT_PLACE),
    # "Burma" is also a surname and a street name, so it counts only as a whole comma part
    # or bracket ("Rangoon, Burma", "Myanmar (Burma)") or as "Union of Burma". "Thailand-
    # Myanmar border" describes sites in Thailand.
    ("Burma/Myanmar", r"\b(?<!Thailand-)(?<!Thai-)Myanmar\b(?!-Thai)(?!\s+border\b)" + _NOT_PLACE +
                      r"|(?:^|[,;(])\s*Burma\s*(?=$|[,;)]|\.\s*$)" + _NOT_PLACE +
                      r"|\bUnion of Burma\b"
                      r"|\b(Yangon|Rangoon|Nay\s?pyi\s?(daw|taw))\b" + _NOT_PLACE),
    ("Eritrea", r"\bEritrea\b" + _NOT_PLACE),
    ("Nicaragua", _NOT_STREET + r"\b(Nicaragua|Managua)\b" + _NOT_PLACE),
    # East Pakistan is Bangladesh since 1971. Islamabad is also a name of Anantnag, Kashmir.
    ("Pakistan", r"(?<!\bEast )\bPakistan\b" + _NOT_PLACE +
                 r"|\bIslamabad\b(?!\s*[,(]?\s*(Anantnag|Kashmir))" + _NOT_PLACE),
    # Not "Saudi" alone: the Saudi German Hospitals are also in Egypt and the UAE.
    ("Saudi Arabia", r"\b(Saudi Arabia|Riyadh)\b" + _NOT_PLACE),
    ("Tajikistan", r"\b(Tajikistan|Tadzhikistan|Dushanbe)\b" + _NOT_PLACE),
    ("Turkmenistan", r"\b(Turkmenistan|Ashgabat|Ashkhabad)\b" + _NOT_PLACE),
)]


def additional_countries(aff):
    """The country-additional countries named in one normalized affiliation string, in a
    fixed order."""
    return [name for name, rx in _COUNTRIES_ADDITIONAL if rx.search(aff)]


# ---- matching ---------------------------------------------------------------------
def norm(s):
    s = unicodedata.normalize('NFKD', s if isinstance(s, str) else '')
    s = ''.join(ch for ch in s if not unicodedata.combining(ch))
    return re.sub(r'\s+', ' ', s.replace('’', "'").replace('‘', "'").replace('`', "'").replace('‐', '-').replace('–', '-'))


def name_key(first, last):
    # full given name, letters only ("Yi-Ming" == "Yi Ming" == "Yiming"); initials-only forenames won't match (conservative)
    return (re.sub(r'[^a-z]', '', norm(last).lower()), re.sub(r'[^a-z]', '', norm(first).lower()))


def _hit(list_code, a, clauses, rx, req, excl):
    if list_code != HOUSE:
        return any(rx.search(c) and (req is None or req.search(c)) and (excl is None or not excl.search(c))
                   for c in clauses)
    return bool(rx.search(a) and (req is None or req.search(a)) and (excl is None or not excl.search(a)))


def match_affiliation(aff):
    """Every (list_code, category, list_no, entity) one affiliation string hits, each at
    most once. Case-insensitive, accent- and apostrophe-normalized."""
    a = norm(aff)
    clauses = _clauses(a)
    low = a.lower().replace('\u0131', 'i')  # re.I matches a dotless i to i; lower() keeps it
    out, seen = [], set()
    for (list_code, cat, n, name, rx, req, excl), words in zip(ENTITIES, _WORDS):
        if words and not any(w in low for w in words):
            continue
        if (list_code, name) in seen:
            continue
        if _hit(list_code, a, clauses, rx, req, excl):
            seen.add((list_code, name))
            out.append((list_code, cat, n, name))
    for country in countries_of_concern(a):
        out.append((COUNTRY, COUNTRY_CATEGORY, None, country))
    for country in additional_countries(a):
        out.append((COUNTRY_ADDITIONAL, COUNTRY_CATEGORY, None, country))
    return out


def guard_sensitive(aff):
    """True when a whole-string (or whole-clause) guard took part in screening this string:
    an entity whose name matched carries a required or an excluded term, or a country
    token shares a clause with its guard word. The answer is then only right if the
    string is ONE affiliation. DynamoDB joins all of an author's affiliations with ", "
    into one string, so collectAffiliations.py refetches such an article from efetch,
    which keeps them apart."""
    a = norm(aff)
    if any((req or excl) and rx.search(a) for _, _, _, _, rx, req, excl in ENTITIES):
        return True
    return any((_RX_CHINA.search(c) and _RX_TAIWAN.search(c))
               or (_RX_IRAN.search(c) and _RX_IRAN_JOURNAL.search(c))
               or (_RX_CUBA.search(c) and _RX_COLUMBIA.search(c)) for c in _clauses(a))


def match_funder(agency, grant_id=None):
    """Program names flagged by one grant. Agency text for every program; the grant id as
    well for the China Scholarship Council only, as in the original screen."""
    agency, grant_id = norm(agency), norm(grant_id)
    return [name for name, rx in FUND + FUND_1286
            if rx.search(agency) or (name.startswith('China Scholarship') and rx.search(grant_id))]
