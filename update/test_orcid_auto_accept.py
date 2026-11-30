"""orcidAutoAccept.py: the selftest, the run_all.py env gate and the hook placement.

The gate is driven by a CronJob env patch, so the case worth pinning is the typo: an
unrecognised ORCID_AUTO_ACCEPT must mean off, never a write.

Run: python3 update/test_orcid_auto_accept.py
"""
import os
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

# run_all imports boto3/psutil at module scope; stubbed so this runs on a bare checkout
# (same approach as test_import_harvest.py).
for _name in ("psutil", "boto3", "botocore"):
    try:
        __import__(_name)
    except ImportError:
        sys.modules[_name] = types.ModuleType(_name)
try:
    from botocore.config import Config  # noqa: F401
except ImportError:
    _cfg = types.ModuleType("botocore.config")
    _cfg.Config = object
    sys.modules["botocore.config"] = _cfg
    sys.modules["botocore"].config = _cfg

os.environ.setdefault("LOG_FILE", "/tmp/test_orcid_auto_accept.log")
os.environ.setdefault("S3_BUCKET", "unused-in-this-test")
os.environ.setdefault("S3_KEY_PREFIX", "unused-in-this-test")

import orcidAutoAccept                       # noqa: E402
from run_all import orcid_auto_accept_cmd    # noqa: E402

assert orcidAutoAccept.selftest() == 0

cases = [
    (None, None), ("", None), ("off", None), ("aply", None), ("yes", None), ("true", None),
    ("dry-run", "python3 orcidAutoAccept.py --dry-run"),
    (" Dry-Run ", "python3 orcidAutoAccept.py --dry-run"),
    ("apply", "python3 orcidAutoAccept.py --apply"),
]
for value, want in cases:
    got = orcid_auto_accept_cmd(value)
    assert got == want, f"FAIL ORCID_AUTO_ACCEPT={value!r}: got {got!r}, wanted {want!r}"
    print(f"  PASS ORCID_AUTO_ACCEPT={value!r} -> {got!r}")
assert orcid_auto_accept_cmd("apply", 3480) == "python3 orcidAutoAccept.py --apply --max-seconds 3480"

# After the person_article guard (it reads person_article) and before the AAR closer.
src = open(os.path.join(HERE, "run_all.py")).read()
guard = src.index("if overall_success and aar_lanes_safe():")
call = src.index("        run_orcid_auto_accept()")
assert guard < call < src.index("        run_aar_close_attributed()"), "hook is outside the guarded block"
print("  PASS hook sits inside the person_article guard, before the AAR closer")

# The Confirmed iD lane emitter: same gate shape, runs after the auto-accept, and the drift
# replay must leave its rows alone.
import aar_emit_confirmed_orcid                  # noqa: E402
from run_all import confirmed_orcid_lane_cmd     # noqa: E402
assert aar_emit_confirmed_orcid.selftest() == 0
for value, want in [(None, None), ("on", None), ("aply", None),
                    ("dry-run", "python3 aar_emit_confirmed_orcid.py --dry-run"),
                    (" APPLY ", "python3 aar_emit_confirmed_orcid.py --apply")]:
    assert confirmed_orcid_lane_cmd(value) == want, (value, confirmed_orcid_lane_cmd(value))
lane = src.index("        run_confirmed_orcid_lane()")
assert call < lane < src.index("        run_aar_close_attributed()"), "lane hook must follow the auto-accept"
picks = open(os.path.join(HERE, "aar_report_changed_picks.py")).read()
assert "classification <> 'suggested'" in picks[picks.index("def _open_rows"):picks.index("def _open_rows") + 900]
print("  PASS confirmed-iD lane: selftest, env gate, hook order, drift replay skips its rows")
print("test_orcid_auto_accept: PASS")
