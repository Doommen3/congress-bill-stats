"""
Congress routes: /api/congresses lists only Congresses whose committed stats file
passed its checks (D-048), flags the newest one when its check is older than 36
hours (D-042), and /api/stats serves that file and nothing else (D-045).
"""
import json
import os
import sys
from datetime import datetime, timedelta, timezone

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import congress_stats as cs

NOW = datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc)


def stats_file(congress, verified_at, complete=True):
    return {
        "congress": congress,
        "generated_at": int(verified_at.timestamp()) - 3600,
        "rows": [{
            "bioguideId": "J000299", "sponsorName": "Rep. Johnson, Mike [R-LA-4]", "party": "R", "state": "LA",
            "chamber": "House", "sponsored_total": 1, "primary_sponsor_total": 1, "cosponsor_total": 0,
            "original_cosponsor_total": 0, "enacted_total": 0, "public_law_count": 0, "private_law_count": 0,
        }],
        "summary": {"total_legislators": 1, "total_bills": 1, "total_laws": 0, "public_laws": 0,
                    "private_laws": 0, "bills_without_sponsor": 0},
        "verification": {
            "complete": complete,
            "verified_at": verified_at.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "types": {t: {"listed": 1 if t == "hr" else 0, "parsed": 1 if t == "hr" else 0,
                          "zip_modified": "01-Dec-2026 12:31"} for t in ("hr", "s", "hjres", "sjres")},
            "checks": {"files_match_listing": complete},
            "member_conflicts": [],
        },
    }


@pytest.fixture
def served(tmp_path, monkeypatch):
    """A cache folder the routes read, a fixed clock, and a web client. Returns (client, write)."""
    from fastapi.testclient import TestClient
    import main

    folder = tmp_path / "congress"
    folder.mkdir()
    monkeypatch.setattr(cs, "CONGRESS_CACHE_DIR", str(folder))
    monkeypatch.setattr(cs, "_now", lambda: NOW)
    # The host sets these for the old build; the new routes must not follow them.
    monkeypatch.setenv("REMOTE_CACHE_BASE_URL", "http://127.0.0.1:9/nothing-here")
    monkeypatch.setattr(main, "CACHE_DIR", str(tmp_path / "old-cache"), raising=False)

    def write(congress, data):
        (folder / f"stats_{congress}.json").write_text(json.dumps(data), encoding="utf-8")

    return TestClient(main.app), write


def listed(client):
    resp = client.get("/api/congresses")
    assert resp.status_code == 200
    return resp.json()["congresses"]


class TestCongressList:
    def test_lists_complete_files_newest_first(self, served):
        client, write = served
        write(118, stats_file(118, NOW - timedelta(days=300)))
        write(119, stats_file(119, NOW - timedelta(hours=10)))

        found = listed(client)

        assert [c["congress"] for c in found] == [119, 118]
        assert found[0]["verified_at"] == "2026-12-10T02:00:00Z"
        assert [c["stale"] for c in found] == [False, False]

    def test_placeholder_and_incomplete_files_are_not_listed(self, served):
        client, write = served
        write(119, stats_file(119, NOW - timedelta(hours=10)))
        write(117, {"congress": 117, "generated_at": 1234567890, "rows": [], "summary": {}})   # the old placeholder
        write(116, stats_file(116, NOW - timedelta(hours=10), complete=False))

        assert [c["congress"] for c in listed(client)] == [119]

    def test_newest_congress_is_stale_after_36_hours(self, served):
        client, write = served
        write(118, stats_file(118, NOW - timedelta(days=300)))
        write(119, stats_file(119, NOW - timedelta(hours=35)))
        assert [c["stale"] for c in listed(client)] == [False, False]

        write(119, stats_file(119, NOW - timedelta(hours=37)))
        found = listed(client)
        # A finished Congress is not re-checked every night, so only the newest can go stale.
        assert [(c["congress"], c["stale"]) for c in found] == [(119, True), (118, False)]

    def test_no_files_gives_an_empty_list(self, served):
        client, _ = served
        assert listed(client) == []


class TestStatsRoute:
    def test_serves_the_committed_file(self, served):
        client, write = served
        data = stats_file(119, NOW - timedelta(hours=10))
        write(119, data)

        resp = client.get("/api/stats?congress=119")

        assert resp.status_code == 200
        body = resp.json()
        for key in ("congress", "generated_at", "rows", "summary", "verification"):
            assert body[key] == data[key], key

    def test_unlisted_congress_is_not_found(self, served):
        client, write = served
        write(119, stats_file(119, NOW - timedelta(hours=10)))
        write(117, {"congress": 117, "generated_at": 1234567890, "rows": [], "summary": {}})
        write(116, stats_file(116, NOW - timedelta(hours=10), complete=False))

        for congress in (118, 117, 116):   # no file, placeholder, failed its checks
            assert client.get(f"/api/stats?congress={congress}").status_code == 404, congress

    def test_stale_file_is_still_served(self, served):
        client, write = served
        write(119, stats_file(119, NOW - timedelta(days=5)))

        assert client.get("/api/stats?congress=119").status_code == 200

    def test_a_refresh_request_from_a_visitor_builds_nothing(self, served, monkeypatch):
        client, write = served
        write(119, stats_file(119, NOW - timedelta(hours=10)))
        monkeypatch.setattr(cs, "build_congress_stats", lambda *a, **k: pytest.fail("built from a web request"))

        assert client.get("/api/stats?congress=119&refresh=true").status_code == 200
        assert client.get("/api/stats?congress=118&refresh=true").status_code == 404
