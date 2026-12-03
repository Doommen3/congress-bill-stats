"""
Step 6 of the Congress pipeline: the build that ran inside the web process is
gone (D-039, D-045), and what the Illinois routes still need from main.py is not.

The admin check (ADMIN_IP_ALLOWLIST) was written for the old Congress build but
/api/il-stats uses it too: it is what keeps a visitor from starting an Illinois
rebuild, and with it a run of requests to ILGA. It must outlive the clean-up.
"""
import os
import sys
from unittest.mock import patch

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

BACKEND = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REPO = os.path.dirname(BACKEND)


@pytest.fixture
def client():
    from fastapi.testclient import TestClient
    import main

    return TestClient(main.app)


class TestOldCongressBuildIsGone:
    def test_its_modules_are_removed(self):
        for name in ("database", "bulk_bill_status", "govinfo_bulk_sync", "sync_billstatus_bulk", "cron_refresh"):
            assert not os.path.exists(os.path.join(BACKEND, f"{name}.py")), name

    def test_main_has_no_build_code_left(self):
        import main

        for name in (
            "build_stats", "api_get", "load_cache", "save_cache", "fetch_all_bills_for_congress",
            "fetch_all_laws_for_congress", "fetch_cosponsors_for_bill", "_do_background_refresh",
            "_fetch_remote_cache", "_select_api_key", "API_KEY", "CACHE_DIR", "db", "bulk_status",
        ):
            assert not hasattr(main, name), name

    def test_main_reads_no_api_key_and_requests_nothing(self):
        with open(os.path.join(BACKEND, "main.py"), encoding="utf-8") as f:
            source = f.read()
        for word in ("CONGRESS_API_KEY", "api.congress.gov", "requests.get", "REMOTE_CACHE_BASE_URL", "DATABASE_PATH"):
            assert word not in source, word

    def test_refresh_status_route_is_gone(self, client):
        assert client.get("/api/refresh-status?congress=119").status_code == 404

    def test_placeholder_stats_files_are_gone(self):
        for path in ("cache/stats_119.json", "backend/cache/stats_119.json"):
            assert not os.path.exists(os.path.join(REPO, path)), path

    def test_health_still_answers(self, client):
        resp = client.get("/health")
        assert resp.status_code == 200
        assert resp.json()["status"] == "ok"


class TestIllinoisRebuildsStayAdminOnly:
    CACHED = {"ga_session": 104, "years": "2025-2026", "generated_at": 1234567890, "rows": [], "summary": {}}
    VISITOR = {"x-forwarded-for": "1.2.3.4"}

    def test_a_visitor_asking_for_a_refresh_gets_the_cached_data_and_no_rebuild(self, client, monkeypatch):
        monkeypatch.setenv("ADMIN_IP_ALLOWLIST", "10.0.0.1")
        with patch("illinois_stats.load_il_cache", side_effect=lambda session: dict(self.CACHED)), \
             patch("illinois_stats.build_il_stats") as build, \
             patch("illinois_stats.do_il_background_refresh") as background:
            plain = client.get("/api/il-stats?session=104&refresh=true", headers=self.VISITOR)
            queued = client.get("/api/il-stats?session=104&refresh=true&background=true", headers=self.VISITOR)

        assert plain.status_code == 200 and queued.status_code == 200
        assert queued.json()["_refresh_status"] == "blocked"
        build.assert_not_called()
        background.assert_not_called()

    def test_a_visitor_never_starts_a_cold_build(self, client, monkeypatch):
        monkeypatch.setenv("ADMIN_IP_ALLOWLIST", "10.0.0.1")
        with patch("illinois_stats.load_il_cache", return_value=None), \
             patch("illinois_stats.build_il_stats") as build:
            cold = client.get("/api/il-stats?session=104", headers=self.VISITOR)
            forced = client.get("/api/il-stats?session=104&refresh=true", headers=self.VISITOR)

        assert (cold.status_code, forced.status_code) == (503, 403)
        build.assert_not_called()

    def test_with_no_allowlist_nobody_is_an_admin(self, client, monkeypatch):
        monkeypatch.delenv("ADMIN_IP_ALLOWLIST", raising=False)
        with patch("illinois_stats.load_il_cache", return_value=None), \
             patch("illinois_stats.build_il_stats") as build:
            assert client.get("/api/il-stats?session=104&refresh=true").status_code == 403

        build.assert_not_called()

    def test_an_allowlisted_address_can_rebuild(self, client, monkeypatch):
        monkeypatch.setenv("ADMIN_IP_ALLOWLIST", "1.2.3.4")
        with patch("illinois_stats.load_il_cache", return_value=None), \
             patch("illinois_stats.build_il_stats", return_value=dict(self.CACHED)) as build:
            resp = client.get("/api/il-stats?session=104&refresh=true", headers=self.VISITOR)

        assert resp.status_code == 200
        build.assert_called_once()
