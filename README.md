<div align="center">

# Legislative Bill Stats

**A full-stack dashboard that aggregates and ranks bill activity across the U.S. Congress and the Illinois General Assembly.**

[![Python](https://img.shields.io/badge/Python-3776AB?style=flat&logo=python&logoColor=white)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-009688?style=flat&logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![SQLite](https://img.shields.io/badge/SQLite-003B57?style=flat&logo=sqlite&logoColor=white)](https://www.sqlite.org/)
[![JavaScript](https://img.shields.io/badge/JavaScript-F7DF1E?style=flat&logo=javascript&logoColor=black)](https://developer.mozilla.org/docs/Web/JavaScript)
[![Chart.js](https://img.shields.io/badge/Chart.js-FF6384?style=flat&logo=chartdotjs&logoColor=white)](https://www.chartjs.org/)
[![D3.js](https://img.shields.io/badge/D3.js-F9A03C?style=flat&logo=d3dotjs&logoColor=white)](https://d3js.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

[**Live demo**](https://congress-bill-stats.onrender.com/)

</div>

## Overview

Legislative Bill Stats answers a simple question with hard data: which legislators actually move bills, and how many of those bills become law? It pulls bill and sponsorship records from the official Congress.gov API and the Illinois General Assembly (ILGA) bulk data, normalizes them into a local SQLite database, and serves a searchable dashboard that ranks legislators by bills sponsored and laws enacted. Results are cached on disk and refreshed in the background so the interface stays responsive even while a full Congress is being ingested.

## Features

- **Two legislatures, one interface** — toggle between the U.S. Congress and the Illinois General Assembly, each with its own session selector.
- **Ranked legislator stats** — bills sponsored, cosponsorships, and laws enacted, sorted high to low with a computed success rate.
- **Search and filtering** — free-text search and chamber filters to narrow results instantly.
- **Cosponsorship network graph** — an interactive D3.js force-directed visualization of cosponsorship relationships, with zoom, label toggles, and a minimum-connections threshold.
- **Activity timeline** — a Chart.js timeline of legislative activity over the session.
- **CSV export** — download the current ranked view (Congress or Illinois) as a CSV file.
- **On-disk caching with background refresh** — for Congress, the first load of a session ingests the full dataset and later loads serve cached results while updates run in the background; Illinois data is refreshed by a separate script (see [Illinois data](#illinois-data)).

## Tech stack

| Layer | Technology |
| --- | --- |
| Backend | Python, [FastAPI](https://fastapi.tiangolo.com/), [Uvicorn](https://www.uvicorn.org/) |
| Storage | SQLite (Python `sqlite3`) |
| HTTP / ingestion | `requests`, `httpx` |
| Frontend | Vanilla JavaScript, HTML, CSS |
| Visualization | [Chart.js](https://www.chartjs.org/) (timeline), [D3.js](https://d3js.org/) (network graph) |
| Data sources | [Congress.gov API](https://api.congress.gov/) (via Data.gov), ILGA bulk XML, GovInfo Bill Status XML |
| Testing | `pytest`, `pytest-asyncio` |

## How it works

### Backend (FastAPI + SQLite)

The backend is a FastAPI application (`backend/main.py`) that both serves the static frontend and exposes a JSON API. Bill, legislator, and law records are ingested from external sources, parsed, and written into a local SQLite database (`backend/database.py` for Congress, `backend/illinois_database.py` for Illinois). For Congress data, "became law" is computed from the action codes in each bill's `latestAction` (public-law codes 36000–40000, private-law codes 41000–45000); for Illinois, enacted bills are detected by parsing Public Act numbers from the ILGA Bill Status XML.

Aggregated stats are cached on disk. For Congress, the first request for a given session does the heavy ingestion and later requests are served from cache while a background refresh keeps the data current; Illinois stats are served from the stored cache file and refreshed with `backend/refresh_illinois.py`. Key endpoints include:

- `GET /api/stats?congress=119` — ranked U.S. Congress legislator stats
- `GET /api/refresh-status?congress=119` — background refresh status
- `GET /api/il-stats?session=104` — ranked Illinois General Assembly stats
- `GET /api/il-sessions` — available Illinois sessions
- `GET /api/il-timeline` and `GET /api/il-network` — data for the timeline and network views
- `GET /health` — health check

### Frontend (JavaScript + Chart.js + D3.js)

The frontend is a single static page (`frontend/static/index.html`, `app.js`, `styles.css`) served by FastAPI — no build step. It calls the JSON API and renders a sortable, filterable table of legislators along with two visualizations: a Chart.js timeline of legislative activity and a D3.js force-directed cosponsorship network with interactive zoom, label toggles, and connection-threshold controls. The legislature toggle reuses the same table layout and swaps in the appropriate data source and column headers (State for Congress, District for Illinois), and an export button serializes the current view to CSV client-side.

## Getting started

> The Congress data path requires an API key from [Data.gov](https://api.data.gov/signup/) (it works for the Congress.gov API). Illinois data does not require a key.

### Backend

```bash
cd backend
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt

# configure your key
cp .env.example .env                                 # then edit .env and set CONGRESS_API_KEY

# run the API (also serves the frontend)
uvicorn main:app --reload
# or: python main.py
```

The app listens on `http://localhost:8000` by default (override with the `PORT` environment variable).

### Frontend

The frontend is static and is served by the backend at the root URL — there is nothing separate to build or start. Once the server is running, open:

```
http://localhost:8000
```

The first load for a given Congress ingests the full dataset and can take a minute or more; subsequent loads are served from cache. Illinois data is served from `cache/illinois/` and refreshed separately (see below).

### Configuration

Common environment variables (see `backend/.env.example`):

| Variable | Description |
| --- | --- |
| `CONGRESS_API_KEY` | Data.gov / Congress.gov API key (required for Congress data) |
| `DEFAULT_CONGRESS` | Default Congress number, e.g. `119` (optional) |
| `CONGRESS_API_ROOT` | Congress API base URL (optional) |
| `DEFAULT_IL_SESSION` | Default Illinois GA session, e.g. `104` (optional) |
| `PORT` | Port to bind the server to (defaults to `8000`) |

### Illinois data

Illinois data comes from ILGA's public files at `https://ilga.gov/ftp`: the member lists (`Members/104HouseMembers.xml`, `104SenateMembers.xml`) and one Bill Status XML file per House and Senate bill. Sponsors are read from each file's own sponsor line, which ILGA keeps current: the first name is the chief sponsor, a name after `-` is a chief co-sponsor, and a name after `,` or `and` is a co-sponsor. Sponsors in the second chamber (ILGA's alternate sponsors) are stored but not counted, scored or graphed.

Members who leave during a session keep their bills and appear in the table marked "(former)". The refresh detects departures itself: a stored member whose seat (chamber and district) is no longer held by someone matching their name becomes a former member, while a member ILGA merely respells stays the same person. `backend/il_roster_overrides.json` covers what it cannot: `former_members` for members who left before the data was first stored, and `aliases` mapping a name ILGA used on older bills to the member's current name. An alias reaches already stored bills only after a `--full` run, which re-parses the kept files.

Refresh from the repo root:

```bash
python backend/refresh_illinois.py              # process new or changed bill files
python backend/refresh_illinois.py --full       # re-parse every bill file
python backend/refresh_illinois.py --session 104
python backend/refresh_illinois.py --session 103 --full --offline   # no requests to ILGA
```

Each run requests from ILGA only the bill files whose timestamp in ILGA's directory listing differs from our kept copy's, then rebuilds the stats in the database and in `cache/illinois/il_stats_<session>.json`. A run with no upstream change writes nothing. The script exits non-zero on any error, and stops before writing anything if a member list comes back empty.

| Variable | Default | Description |
| --- | --- | --- |
| `IL_REQUEST_DELAY` | `10` | Seconds between requests to ILGA |
| `IL_MAX_WORKERS` | `1` | Worker threads; requests still go out one at a time |
| `IL_MAX_FETCH_PER_RUN` | `1500` | Bill files requested from ILGA per run; `0` means no cap |
| `IL_USER_AGENT` | `il-bill-stats/1.0` | User-Agent sent to ILGA (it refuses `python-requests`) |
| `IL_FTP_ROOT` | `https://ilga.gov/ftp` | Where the ILGA files are read from |
| `IL_CACHE_DIR` | `<repo>/cache/illinois` | Where the stats file is written |
| `IL_RAW_DIR` | `<repo>/data/ilga` | Where ILGA's raw files are kept |
| `IL_DATABASE_PATH` | `backend/congress_stats.db` | SQLite file holding the Illinois tables; ships with the code |

Illinois tables do not follow `DATABASE_PATH`, so a host that keeps the Congress database on a persistent disk still serves the Illinois data committed by the nightly job.

The defaults are slow on purpose: ILGA's `robots.txt` asks for a 10-second crawl delay. Every request to ILGA, retries included, goes out one at a time and waits 10 seconds after the previous response. A session whose roughly 10,000 bill files we do not yet hold therefore takes about 7 nightly runs at the default cap, or about 29 hours in one run with `IL_MAX_FETCH_PER_RUN=0`; later runs request only what changed. Do not lower `IL_REQUEST_DELAY` against ILGA (decision D-024 in `docs/decisions.md`); that override is for the test suite. ILGA's `robots.txt` also asks automated systems to prefer its file repository, `https://ftp.ilga.gov/`, which carries the same folders.

**Raw files.** Every file requested from ILGA is kept in `data/ilga/<session>/`: the two member files, each bill file under `bills/`, and `stamps.json`, which records ILGA's timestamp for each kept bill file. Git ignores that folder, so the files stay on the machine that requested them and are not pushed (D-037); the nightly job's copies are discarded with its runner. A bill file is requested from ILGA only when the kept copy is missing or ILGA's timestamp for it has changed. So `--full` re-parses the kept files and requests only what changed, and the per-run cap counts requests, not re-parsing. `--offline` requests nothing at all: member lists, the bill list and bills all come from the kept files. It refuses to run when a kept file is older than the version the database already holds, which happens for the current session after the nightly job stores a newer one; run without `--offline` then, and only the changed files are requested.

**Past sessions.** The 103rd GA (2023-2024) is loaded once and is not part of the nightly refresh; the session is over and its files no longer change. Rebuild it with `python backend/refresh_illinois.py --session 103 --full --offline`. The 104th and 103rd were each first downloaded in one batch on 4 parallel connections, which did not follow the crawl delay (D-023); ILGA answered 38 of the 9,930 requests for the 103rd with `429 Too Many Requests`. Every request since is paced. Details of the 103rd load are in `docs/il-103-load-report.md`.

**Nightly refresh.** `.github/workflows/refresh-illinois.yml` runs `backend/refresh_illinois.py` on GitHub Actions every night at 09:17 UTC. When the data changed, it commits `backend/congress_stats.db` and `cache/illinois/` to `main`; on a night with no change it commits nothing. The deployed site serves those committed files, so it shows the new data once the host redeploys from `main`. The workflow runs only on its schedule or when started by hand from the Actions tab, never on push or pull request. A failed run (ILGA unreachable, certificate error, empty member list) fails the job and leaves the data as it was. GitHub disables scheduled workflows in a public repository after 60 days without repository activity; re-enable it from the Actions tab if that happens.

ilga.gov does not send its intermediate certificate, so the refresh trusts certifi's root certificates plus the intermediate stored in `backend/certs/ilga_intermediates.pem`. If ILGA changes its certificate chain, the refresh fails with a certificate error. Replace the PEM with the new intermediate and check it with the `openssl verify` command in the file's header. Never turn certificate verification off.

`backend/scripts/reconcile_il_sponsors.py <folder of bill XML files>` checks the sponsor parser on a local copy of the files. Check 1 compares every parsed name and role with ILGA's sponsor line and must find no disagreement. Check 2 rebuilds the sponsor lists independently from each bill's action log; on the 104th GA the two readings differ on 39 bills, where ILGA corrected a sponsor record without logging an action or logged same-day actions out of order. A jump in that number means ILGA has started using a sponsor wording the replay does not know, or the parser has broken. The script exits non-zero if check 1 finds anything or check 2 exceeds `--max-replay-diff` (default 60).

### Tests

```bash
cd backend
pytest -v
```

`backend/tests/conftest.py` points the suite at a temporary database and cache directory, so running the tests never changes the repo's data files.

## Author

**Devin Oommen** — [devinoommen.com](https://devinoommen.com) · Oommen & Company

## License

Released under the [MIT License](LICENSE).
