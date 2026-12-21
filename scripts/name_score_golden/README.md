# Name-score golden cases

`tests/fixtures/name_score_golden.json` holds invented name pairs scored by ReCiter's own Java
(`ScoreByNameStrategy.executeStrategy`), for testing the Python port. Generated from ReCiter commit `e7866157`.

## Regenerate

Needs a ReCiter checkout, Java 17 and Maven. Nothing else is contacted: no database, no AWS.

    git -C <ReCiter repo> worktree add --detach ~/worktrees/reciter-golden <commit>
    JAVA_HOME=/opt/homebrew/opt/openjdk@17 ./regenerate.sh ~/worktrees/reciter-golden

- `build_cases.py` writes the name pairs. Add a case to `EXTRA`.
- `NameScoreHarness.java` scores them. The score values come from that checkout's `application.properties`.
- `make_golden.py` writes the fixture.

## Reading the fixture

- `middle` is `null` when the identity has no middle name. ReCiter scores `""` differently, so both appear.
- `total` is first + middle + modifier score. The last names always match, and the last-name score is left out.
- The first-name-frequency bonus that ReCiter adds to the modifier in production is not included.
- When a name is blank after cleaning, `total` is `null` because the port returns `None`. ReCiter's own answer
  is kept in `java_first_type` and `java_total`.
- Each case is one identity name, supplied as an alternate name. ReCiter splits a primary name containing
  quotes or parentheses into two names and keeps the better score.
- Three pairs in `build_cases.py` make ReCiter throw (for example, two spaces inside a first name). They are
  left out of the fixture and listed when the script runs.
