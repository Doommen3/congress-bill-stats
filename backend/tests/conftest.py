"""
Keep the test suite away from the repo's real cache files and database.

These variables are read when illinois_database.py, illinois_stats.py and
congress_stats.py are first imported, so they must be set before any test
module imports them. Without this, API tests wrote fixture data into
cache/illinois/il_stats_104.json, which was then committed and served live.
"""
import os
import tempfile

_TMP = tempfile.mkdtemp(prefix="cbs-tests-")

# Nothing reads DATABASE_PATH since the old Congress build was removed. A host may still
# set it, and the Illinois tables must not follow it (test_il_collection.py checks that).
os.environ["DATABASE_PATH"] = os.path.join(_TMP, "test.db")
os.environ["IL_DATABASE_PATH"] = os.path.join(_TMP, "il_test.db")
os.environ["IL_CACHE_DIR"] = os.path.join(_TMP, "cache", "illinois")
os.environ["IL_RAW_DIR"] = os.path.join(_TMP, "ilga_raw")
os.environ["IL_REQUEST_DELAY"] = "0"
os.environ["CONGRESS_CACHE_DIR"] = os.path.join(_TMP, "cache", "congress")
os.environ["GOVINFO_RAW_DIR"] = os.path.join(_TMP, "govinfo_raw")
os.environ["GOVINFO_REQUEST_DELAY"] = "0"
