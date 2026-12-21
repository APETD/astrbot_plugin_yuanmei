"""Test bootstrap: isolate AstrBot data and make the plugin package importable."""

from __future__ import annotations

import atexit
import os
import shutil
import sys
import tempfile
from pathlib import Path

# AstrBot initializes config and SQLite at import time.  Never let unit tests
# touch a real AstrBot data directory.  Also point pytest's tmp_path factory at
# this run's own directory, and remove it when pytest exits.
_TEST_ROOT = Path(tempfile.mkdtemp(prefix="astrbot-yuanmei-tests-"))
_TMP_SUBDIR = _TEST_ROOT / "tmp"
_TMP_SUBDIR.mkdir(parents=True, exist_ok=True)
os.environ["ASTRBOT_ROOT"] = str(_TEST_ROOT)
for _tmp_name in ("TMP", "TEMP", "TMPDIR", "tmp", "temp", "tmpdir"):
    os.environ[_tmp_name] = str(_TMP_SUBDIR)
tempfile.tempdir = str(_TMP_SUBDIR)
atexit.register(shutil.rmtree, _TEST_ROOT, ignore_errors=True)

# Remove inherited proxy variables so local/mock tests are deterministic.
for _name in (
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "no_proxy",
):
    os.environ.pop(_name, None)

PLUGIN_ROOT = Path(__file__).resolve().parents[1]
if str(PLUGIN_ROOT.parent) not in sys.path:
    sys.path.insert(0, str(PLUGIN_ROOT.parent))
