# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

Use the project's virtual environment for every Python command (`pip install -r backend/requirements.txt`).

```bash
# Run the app (API + static frontend) at http://localhost:8000
cd backend && uvicorn main:app --reload

# Tests (run from backend/; pytest.ini lives there)
cd backend && python -m pytest -q tests
cd backend && python -m pytest tests/test_il_collection.py::TestRawFiles::test_offline_run_makes_no_request_at_all

# Illinois data
python backend/refresh_illinois.py --session 104            # request only what changed at ILGA
python backend/refresh_illinois.py --session 103 --full --offline   # re-parse kept files, no requests
python backend/scripts/reconcile_il_sponsors.py data/ilga/104/bills --session 104   # parser cross-check
```

- There is no lint step and no frontend build; `frontend/static/` is served as is.
- `tests/conftest.py` points the database, cache and raw-file folders at a temp directory and sets `IL_REQUEST_DELAY=0`, so tests never touch repo data.
- `tests/test_live_factual_accuracy.py` is skipped unless `RUN_LIVE_FACT_CHECKS=1`. It contacts the live site and official sources; ask before running it.

## Architecture

One FastAPI app (`backend/main.py`) serves the static page and the JSON API. Behind it are two pipelines that share nothing but the page.

**U.S. Congress: built on demand inside the web process.** `build_stats()` in `main.py` pulls bills, sponsors and laws from the Congress.gov API (needs `CONGRESS_API_KEY`), takes cosponsors from the API or from GovInfo's BILLSTATUS bulk XML (`bulk_bill_status.py`, `govinfo_bulk_sync.py`), and writes to SQLite through `database.py` (`DATABASE_PATH`) plus `cache/stats_<congress>.json`. `/api/stats` serves the cache. Rebuilds and cold builds are admin-only (`ADMIN_IP_ALLOWLIST`); a non-admin request with no cache gets 503. Nothing refreshes Congress data on a schedule yet (`BACKLOG.md` B-10).

**Illinois General Assembly: built offline, shipped as committed data.** `refresh_illinois.py` calls `illinois_stats.build_il_stats()`, which reads ILGA's bulk XML and writes the `il_*` tables and `cache/illinois/il_stats_<session>.json`. The table reads that JSON file; the timeline and network endpoints read the database.

- The Illinois tables live in the database file committed with the code, `backend/congress_stats.db`, addressed by `IL_DATABASE_PATH`. This is deliberately separate from `DATABASE_PATH`, which the host keeps on its own disk (decision D-022). Do not merge the two settings.
- Deploying Illinois data means committing that database and `cache/illinois/` to `main`; the host redeploys from `main`. `.github/workflows/refresh-illinois.yml` does this nightly for session 104 (schedule or manual start only; a push triggers no workflow). Pull before rebuilding locally, because the nightly job commits to the same files.
- Session 103 is finished and static. Session 104 is the default (`DEFAULT_IL_SESSION`) and the only one the nightly job refreshes.

## ILGA request rules

These are standing decisions (D-024, D-033, D-037 in `docs/decisions.md`), not suggestions.

- Every request to ILGA goes through `il_http_get` in `illinois_stats.py`, which sends one request at a time and waits 10 seconds after the previous response (ILGA's `robots.txt` crawl delay). Never fetch ILGA in parallel, and make one-off `curl` or script requests wait 10 seconds too.
- Never request a file already held. Raw files are kept in `data/ilga/<session>/` (member files, `bills/*.xml`, and `stamps.json` with ILGA's timestamp per file). That folder is ignored by git and exists only on the machine that fetched it; do not commit it.
- A bill file is requested only when the kept copy is missing or ILGA's listing timestamp differs from `stamps.json`. `--full` re-parses kept files. `--offline` requests nothing and refuses to run if a kept file is older than what the database holds.
- `IL_MAX_FETCH_PER_RUN` caps requests, not re-parsing.
- ILGA rejects the default `python-requests` client name and omits an intermediate certificate. The fetcher sends `il-bill-stats/1.0` and verifies against `backend/certs/ilga_intermediates.pem`. Never turn certificate verification off.

## Illinois parsing rules that the code alone does not explain

- Sponsors and their roles come from ILGA's own sponsor line in each bill file, not from replaying the action log (D-005). `reconcile_il_sponsors.py` is the independent check: check 1 must show zero disagreements; check 2 (the action-log replay) is expected to differ on a small share of bills.
- `backend/il_roster_overrides.json` holds, per session, name aliases and members who left mid-session. Aliases are applied when a bill is stored, so after editing them run a `--full` refresh.
- ILGA's member file is the roster at session end. A sponsor who left earlier matches nobody unless seeded as a former member; a member who served in both chambers gets one row per chamber.
- A Public Act is detected from two wordings: "Public Act . . . NNN-NNNN" and "Governor Item/Reduction Veto PA NNN-NNNN" (D-029).
- Collective entries such as "All Senators" are not people and are not stored.

## Project records

- `docs/decisions.md` is the decision journal. `DECIDED` rows are Devin's; `OPEN` rows were made while working and await his ruling. Record a new decision there in the same change.
- `.claude/data-dictionary.md` describes each dataset's shape and join keys. Read it before profiling data, and update it when a dataset's shape changes.
- `BACKLOG.md` holds triaged work items in the format of `BACKLOG.format.md`. New to-do files go in `todo_backlog_inbox/` (ignored by git); `/backlog triage` turns them into items. Verify lines use the test command above.
- `PLAN.md` and `CHECKLIST.md` are historical and partly out of date. `README.md` and `docs/` are current.
