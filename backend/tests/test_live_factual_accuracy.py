"""
Live factual checks for the deployed site.

These tests are opt-in because they call live services and can fail when the
deployed cache is stale versus source-of-truth datasets.
"""
import json
import os
import re
from typing import Dict, Set

import pytest
import requests


RUN_LIVE = os.getenv("RUN_LIVE_FACT_CHECKS") == "1"

LIVE_SITE_URL = os.getenv("LIVE_SITE_URL", "https://congress-bill-stats.onrender.com").rstrip("/")
LIVE_CONGRESS = int(os.getenv("LIVE_CONGRESS", "119"))
LIVE_IL_SESSION = int(os.getenv("LIVE_IL_SESSION", "104"))
REQUEST_TIMEOUT = int(os.getenv("LIVE_REQUEST_TIMEOUT", "90"))

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
ILGA_BILLSTATUS_DIR = os.getenv(
    "LIVE_ILGA_BILLSTATUS_DIR",
    f"https://ilga.gov/ftp/legislation/{LIVE_IL_SESSION}/BillStatus/XML",
).rstrip("/")
ILGA_PUBLIC_ACTS_URL = os.getenv("LIVE_ILGA_PUBLIC_ACTS_URL", "https://www.ilga.gov/legislation/publicacts/").rstrip("/")


pytestmark = [
    pytest.mark.live_factual,
    pytest.mark.skipif(not RUN_LIVE, reason="Set RUN_LIVE_FACT_CHECKS=1 to run live factual checks."),
]


def _get_json(url: str, params: Dict[str, object] | None = None, headers: Dict[str, str] | None = None) -> Dict[str, object]:
    resp = requests.get(url, params=params, headers=headers, timeout=REQUEST_TIMEOUT)
    resp.raise_for_status()
    return resp.json()


def _get_text(url: str) -> str:
    resp = requests.get(url, timeout=REQUEST_TIMEOUT)
    resp.raise_for_status()
    return resp.text


def _extract_hb_sb_bill_files(directory_html: str) -> Set[str]:
    hrefs = re.findall(r'href=["\']?([^"\'> ]+)', directory_html, flags=re.IGNORECASE)
    filenames = {h.rsplit("/", 1)[-1] for h in hrefs}
    hb_sb_pattern = re.compile(r"^\d{3}00(HB|SB)\d+\.xml$", re.IGNORECASE)
    return {f for f in filenames if hb_sb_pattern.match(f)}


def _extract_public_act_numbers(public_acts_html: str, ga_session: int) -> Set[str]:
    pattern = re.compile(rf"\b{ga_session}-\d{{4}}\b")
    return set(pattern.findall(public_acts_html))


def test_live_congress_is_the_committed_verified_file():
    """
    The deployed site serves the stats file committed in this checkout (pull first: the
    nightly job commits to main), and its newest Congress was checked within 36 hours.
    The numbers themselves are checked against GovInfo and Congress.gov when the file is
    built (backend/scripts/reconcile_congress.py), not here.
    """
    listed = _get_json(f"{LIVE_SITE_URL}/api/congresses")["congresses"]
    assert LIVE_CONGRESS in [c["congress"] for c in listed]
    newest = listed[0]
    assert newest["congress"] == max(c["congress"] for c in listed)
    assert newest["stale"] is False, f"Congress {newest['congress']} was last verified {newest['verified_at']}"

    stats = _get_json(f"{LIVE_SITE_URL}/api/stats", params={"congress": LIVE_CONGRESS})
    with open(os.path.join(REPO, "cache", "congress", f"stats_{LIVE_CONGRESS}.json"), encoding="utf-8") as f:
        committed = json.load(f)
    assert stats["summary"] == committed["summary"]
    assert stats["rows"] == committed["rows"]

    summary, rows = stats["summary"], stats["rows"]
    assert summary["total_legislators"] == len({r["bioguideId"] for r in rows})
    assert sum(r["sponsored_total"] for r in rows) + summary["bills_without_sponsor"] == summary["total_bills"]
    assert sum(r["enacted_total"] for r in rows) + summary["laws_without_sponsor"] == summary["total_laws"]


def test_live_ilga_summary_matches_authoritative_sources():
    stats = _get_json(f"{LIVE_SITE_URL}/api/il-stats", params={"session": LIVE_IL_SESSION})
    summary = stats["summary"]
    rows = stats["rows"]

    # Internal consistency of what's displayed.
    assert summary["total_legislators"] == len(rows)
    assert summary["total_laws"] == sum(r.get("enacted_total", 0) for r in rows)

    # External factual checks against ILGA.
    billstatus_html = _get_text(ILGA_BILLSTATUS_DIR)
    source_total_bills = len(_extract_hb_sb_bill_files(billstatus_html))

    public_acts_html = _get_text(ILGA_PUBLIC_ACTS_URL)
    source_total_public_acts = len(_extract_public_act_numbers(public_acts_html, LIVE_IL_SESSION))

    mismatches = []
    if summary["total_bills"] != source_total_bills:
        mismatches.append(f"total_bills site={summary['total_bills']} source={source_total_bills}")
    if summary["total_laws"] != source_total_public_acts:
        mismatches.append(f"total_laws site={summary['total_laws']} source={source_total_public_acts}")

    assert not mismatches, "; ".join(mismatches)
