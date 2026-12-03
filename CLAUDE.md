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
IL_FTP_ROOT=https://ftp.ilga.gov IL_REQUEST_DELAY=0 IL_REQUEST_INTERVAL=0.0715 IL_MAX_FETCH_PER_RUN=0 \
  python backend/refresh_illinois.py --session 102 --kept-members   # first load of a past session; ask Devin first (D-065)
python backend/scripts/reconcile_il_sponsors.py data/ilga/104/bills --session 104   # parser cross-check
python backend/scripts/check_il_session.py 101   # data checks of a loaded past session; --public-acts sends one request to ILGA the first time and keeps the listing

# Congress data
python backend/refresh_congress.py --congress 119             # one Congress; downloads only zips not already held unchanged
python backend/refresh_congress.py --congress 119 --offline   # rebuild from kept zips, no requests
python backend/refresh_congress.py --newest 2                 # what the nightly job runs
python backend/scripts/reconcile_congress.py data/govinfo/119 --congress 119   # independent check; must exit 0
```

- There is no lint step and no frontend build; `frontend/static/` is served as is.
- `tests/conftest.py` points the database, cache and raw-file folders at a temp directory and sets `IL_REQUEST_DELAY=0` and `GOVINFO_REQUEST_DELAY=0`, so tests never touch repo data.
- `tests/test_live_factual_accuracy.py` is skipped unless `RUN_LIVE_FACT_CHECKS=1`. It contacts the live site and official sources; ask before running it.

## Architecture

One FastAPI app (`backend/main.py`) serves the static page and the JSON API. Behind it are two pipelines that share nothing but the page. Both are built offline and shipped as committed data.

**U.S. Congress: one committed file per Congress, no database.** `refresh_congress.py` calls `congress_stats.build_congress_stats()`, which reads GovInfo's BILLSTATUS bulk zips, runs its checks and writes `cache/congress/stats_<N>.json` with a `verification` block. A failed check writes nothing and leaves the last good file. `/api/stats` returns that file, read by absolute repo path (`CONGRESS_CACHE_DIR`); `/api/congresses` lists only files marked complete; a Congress not listed gives 404. The web process builds nothing for Congress and needs no API key.

- The build that used to run inside the web process (Congress.gov API, `database.py`, `DATABASE_PATH`, `CACHE_DIR`, `/api/refresh-status`) was removed (D-039). `tests/test_api_build_retired.py` pins that; do not bring it back.
- `.github/workflows/refresh-congress.yml` runs `refresh_congress.py --newest 2` nightly and commits `cache/congress/` to `main` (schedule or manual start only). It commits every night, because the file's check time moves even when GovInfo is unchanged (D-049). Pull before rebuilding locally.
- The 108th to 118th are finished and static. The two newest Congresses GovInfo lists are the ones refreshed, so a new Congress needs no code change (D-061).
- `reconcile_congress.py` is the independent check, with its own reader. It must exit 0 for a Congress before its file is committed by hand. `CONGRESS_API_KEY` is used only by its optional check 3c.

**Illinois General Assembly: built offline, shipped as committed data.** `refresh_illinois.py` calls `illinois_stats.build_il_stats()`, which reads ILGA's bulk XML and writes the `il_*` tables and `cache/illinois/il_stats_<session>.json`. The table reads that JSON file; the timeline and network endpoints read the database.

- The Illinois tables live in the database file committed with the code, `backend/congress_stats.db`, addressed by `IL_DATABASE_PATH`. Nothing reads `DATABASE_PATH` any more, but a host may still set it; the Illinois tables must not follow it (decision D-022).
- Deploying Illinois data means committing that database and `cache/illinois/` to `main`; the host redeploys from `main`. `.github/workflows/refresh-illinois.yml` does this nightly for session 104 (schedule or manual start only; a push triggers no workflow). Pull before rebuilding locally, because the nightly job commits to the same files.
- Sessions 103 down to 98 are finished and static. The 98th is the earliest ILGA publishes member files for (D-072). Session 104 is the default (`DEFAULT_IL_SESSION`) and the only one the nightly job refreshes.
- `/api/il-stats?refresh=true` starts an Illinois rebuild only for an address in `ADMIN_IP_ALLOWLIST`; anyone else gets the cached file (D-060).

## ILGA request rules

These are standing decisions (D-024, D-033, D-037, D-065, D-066, D-077 in `docs/decisions.md`), not suggestions.

- Every request to ILGA goes through `il_http_get` in `illinois_stats.py`, which sends one request at a time and waits 10 seconds after the previous response (ILGA's `robots.txt` crawl delay). Never fetch ILGA in parallel, and make one-off `curl` or script requests wait 10 seconds too.
- The one other pace is the first load of a past session: 140 requests every 10 seconds and no more (D-066, D-077), still one at a time on one kept-open connection, set with `IL_REQUEST_DELAY=0 IL_REQUEST_INTERVAL=0.0715` on that command only. Devin expects a load to reach that rate, not only stay under it; measure it from the log and tell him if it falls short. The nightly job and every other request keep the 10 seconds. ILGA's `robots.txt` says `Crawl-delay: 10` and nothing about connections; "one at a time" is this project's rule.
- Ask Devin before the first request for each past session (D-065). The round is in `.claude/plans/il-past-sessions.md`.
- A refresh stops itself after 5 failed bill files in a row (D-070). Read the log before starting it again; do not loop on a refusing server.
- Never request a file already held. Raw files are kept in `data/ilga/<session>/` (member files, `bills/*.xml`, and `stamps.json` with ILGA's timestamp per file). That folder is ignored by git and exists only on the machine that fetched it; do not commit it.
- A bill file is requested only when the kept copy is missing or ILGA's listing timestamp differs from `stamps.json`. `--full` re-parses kept files. `--offline` requests nothing and refuses to run if a kept file is older than what the database holds.
- `IL_MAX_FETCH_PER_RUN` caps requests, not re-parsing.
- ILGA rejects the default `python-requests` client name and omits an intermediate certificate. The fetcher sends `il-bill-stats/1.0` and verifies against `backend/certs/ilga_intermediates.pem`. Never turn certificate verification off.

## Illinois parsing rules that the code alone does not explain

- Sponsors and their roles come from ILGA's own sponsor line in each bill file, not from replaying the action log (D-005). `reconcile_il_sponsors.py` is the independent check: check 1 must show zero disagreements; check 2 (the action-log replay) is expected to differ on a small share of bills.
- `backend/il_roster_overrides.json` holds, per session, name aliases and members who left mid-session. Aliases are applied when a bill is stored, so after editing them run a `--full` refresh.
- ILGA's member file is the roster at session end. A sponsor who left earlier matches nobody unless seeded as a former member; a member who served in both chambers gets one row per chamber.
- A Public Act is detected from three wordings: "Public Act . . . NNN-NNNN", "Governor Item/Reduction Veto PA NNN-NNNN" (D-029) and the 98th's and 99th's "Governor Item Veto PA NN-NNNN" (D-091). The 98th's and 99th's bill files write act numbers with two digits (99-0007) and they are stored that way; their file names use three (`09900HB0001.xml`).
- Collective entries such as "All Senators" are not people and are not stored.

## GovInfo request rules

Standing decisions D-044 and D-052.

- Every request to GovInfo goes through `govinfo_get` in `congress_stats.py`, which sends one request at a time and waits 2 seconds after the previous response. One-off `curl` or script requests wait 2 seconds too.
- Never request a zip already held. Zips, the listing served with each and `stamps.json` are kept in `data/govinfo/<N>/`, which git ignores; do not commit it.
- A zip is requested only when a rebuild is needed and the kept copy is missing or GovInfo's timestamp differs from `stamps.json`, and only from an address under `https://www.govinfo.gov/bulkdata/` (D-062). The nightly runner keeps no zips, so a rebuild there downloads all four of that Congress. `--offline` requests nothing and refuses to run when a kept zip is older than the one the stats file was built from.

## Congress parsing rules that the code alone does not explain

- Only hr, s, hjres and sjres are counted (D-040). Simple and concurrent resolutions are not downloaded.
- Sponsors, cosponsors, laws and actions are read from the direct children of `<bill>` only. Amendments inside the same file carry their own `sponsors` and `cosponsors`.
- A measure is a law only when its file says so twice: a `<laws>` entry and a "Became Public/Private Law No:" action, or a "Signed by President." action where the file has no such action at all (D-053, D-056). GovInfo's files can be wrong (H.R. 766 of the 119th names S. 766's law); a law named once is set aside, not counted. Do not loosen this to make a build pass.
- A build fails when a member's id, name, party or state contains `<` or `>` (D-062). The page writes those fields as HTML without escaping them (`BACKLOG.md` B-16); do not remove the check before the page is fixed.
- Rows are keyed by (Bioguide id, chamber); `total_legislators` counts people, not rows (D-051). Name, party and state come from the member's most recent measure in that chamber.
- Some measures name no sponsor (reserved House numbers, four debt-limit joint resolutions that became law). They count as bills, and as laws where enacted, on nobody's row (D-055, D-059).
- Congress.gov counts reserved House bill numbers that GovInfo publishes no file for, so check 3c shows a small difference in House bills (D-059).

## Project records

- `docs/decisions.md` is the decision journal. `DECIDED` rows are Devin's; `OPEN` rows were made while working and await his ruling. Record a new decision there in the same change.
- `.claude/data-dictionary.md` describes each dataset's shape and join keys. Read it before profiling data, and update it when a dataset's shape changes.
- `BACKLOG.md` holds triaged work items in the format of `BACKLOG.format.md`. New to-do files go in `todo_backlog_inbox/` (ignored by git); `/backlog triage` turns them into items. Verify lines use the test command above.
- `PLAN.md` and `CHECKLIST.md` are historical and partly out of date. `README.md` and `docs/` are current.
