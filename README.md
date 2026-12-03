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

Legislative Bill Stats answers a simple question with hard data: which legislators actually move bills, and how many of those bills become law? It reads bill and sponsorship records from official bulk files (GovInfo's Bill Status files for the U.S. Congress, the Illinois General Assembly's (ILGA) files for Illinois), checks the counts against the source, and serves a searchable dashboard that ranks legislators by bills sponsored and laws enacted. The data is built offline and committed to this repository, and the current Congress and Illinois session are refreshed every night; the site itself only reads those files.

## Features

- **Two legislatures, one interface** — toggle between the U.S. Congress and the Illinois General Assembly, each with its own session selector.
- **Ranked legislator stats** — bills sponsored, cosponsorships, and laws enacted, sorted high to low with a computed success rate.
- **Search and filtering** — free-text search and chamber filters to narrow results instantly.
- **Cosponsorship network graph** — an interactive D3.js force-directed visualization of cosponsorship relationships, with zoom, label toggles, and a minimum-connections threshold.
- **Activity timeline** — a Chart.js timeline of legislative activity over the session.
- **CSV export** — download the current ranked view (Congress or Illinois) as a CSV file.
- **Checked data, refreshed nightly** — each legislature's numbers are built from official bulk files and written only when they pass their checks against the source (see [Congress data](#congress-data) and [Illinois data](#illinois-data)). The Congress list offers only Congresses whose check passed, and shows a "Last verified" warning when the newest one has gone 36 hours without a check.

## Tech stack

| Layer | Technology |
| --- | --- |
| Backend | Python, [FastAPI](https://fastapi.tiangolo.com/), [Uvicorn](https://www.uvicorn.org/) |
| Storage | One JSON file per Congress; SQLite (Python `sqlite3`) for Illinois |
| HTTP / ingestion | `requests`, `httpx` |
| Frontend | Vanilla JavaScript, HTML, CSS |
| Visualization | [Chart.js](https://www.chartjs.org/) (timeline), [D3.js](https://d3js.org/) (network graph) |
| Data sources | [GovInfo Bill Status bulk XML](https://www.govinfo.gov/bulkdata/BILLSTATUS) (Congress), ILGA bulk XML (Illinois) |
| Testing | `pytest`, `pytest-asyncio` |

## How it works

### Backend (FastAPI)

The backend is a FastAPI application (`backend/main.py`) that both serves the static frontend and exposes a JSON API. The data behind it is built by two separate scripts, not by the web server:

- **U.S. Congress.** `backend/refresh_congress.py` reads GovInfo's Bill Status zips and writes one file per Congress, `cache/congress/stats_<N>.json`, holding the ranked rows and a record of the checks the build passed. There is no database for Congress. A measure counts as enacted when its file names the law twice: in its list of laws and in a "Became Public Law No:" action.
- **Illinois.** `backend/refresh_illinois.py` reads ILGA's files into SQLite tables (`backend/illinois_database.py`) and writes `cache/illinois/il_stats_<session>.json`. Enacted bills are detected by parsing Public Act numbers from the ILGA Bill Status XML.

Both sets of files are committed to this repository, and the site serves them as they are. Key endpoints include:

- `GET /api/congresses` — the Congresses whose data passed its checks, newest first, each with the time it was last verified and a `stale` flag
- `GET /api/stats?congress=119` — ranked U.S. Congress legislator stats; 404 for a Congress that is not listed
- `GET /api/il-stats?session=104` — ranked Illinois General Assembly stats
- `GET /api/il-sessions` — available Illinois sessions
- `GET /api/il-timeline` and `GET /api/il-network` — data for the timeline and network views
- `GET /health` — health check

### Frontend (JavaScript + Chart.js + D3.js)

The frontend is a single static page (`frontend/static/index.html`, `app.js`, `styles.css`) served by FastAPI — no build step. It calls the JSON API and renders a sortable, filterable table of legislators along with two visualizations: a Chart.js timeline of legislative activity and a D3.js force-directed cosponsorship network with interactive zoom, label toggles, and connection-threshold controls. The legislature toggle reuses the same table layout and swaps in the appropriate data source and column headers (State for Congress, District for Illinois), and an export button serializes the current view to CSV client-side.

## Getting started

> No API key is needed to run the site. The Congress and Illinois data ship in the repository.

### Backend

```bash
cd backend
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt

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

Congress data is served from `cache/congress/` and Illinois data from `cache/illinois/`. Both are refreshed separately (see below).

### Configuration

Common environment variables (see `backend/.env.example`):

| Variable | Description |
| --- | --- |
| `DEFAULT_CONGRESS` | Congress that `/api/stats` returns when the request names none, e.g. `119` (optional) |
| `DEFAULT_IL_SESSION` | Default Illinois GA session, e.g. `104` (optional) |
| `PORT` | Port to bind the server to (defaults to `8000`) |

### Congress data

Congress data comes from GovInfo's Bill Status bulk files at `https://www.govinfo.gov/bulkdata/BILLSTATUS`: one zip per Congress and measure type, holding one XML file per measure. The site covers the twelve Congresses GovInfo publishes there, the 108th to the 119th.

What is counted (decisions D-040, D-046, D-053 and D-056 in `docs/decisions.md`):

- **Measures:** House and Senate bills and joint resolutions (`hr`, `s`, `hjres`, `sjres`). Simple and concurrent resolutions are not counted.
- **Sponsor:** the first sponsor the measure's own record names. A few measures name none; they are counted as bills on nobody's row.
- **Cosponsors:** those on the measure itself who have not withdrawn, once per member per measure. Cosponsors of an amendment are not cosponsors of the measure.
- **Laws:** a measure counts as enacted only when its file says so twice: an entry in its list of laws and a "Became Public Law No:" (or "Private Law") action with the same number. Where a file has no such action at all, a "Signed by President." action stands in. A law named only once is set aside and listed in the file's verification record.
- **Members:** one row per member per chamber, keyed by Bioguide id. Name, party and state are those on the member's most recent measure in that chamber.

Refresh from the repo root:

```bash
python backend/refresh_congress.py --congress 119             # one Congress
python backend/refresh_congress.py --congress 119 --offline   # rebuild from the kept zips, no requests to GovInfo
python backend/refresh_congress.py --newest 2                 # the two newest Congresses GovInfo lists (the nightly job)
```

Each run reads GovInfo's four listings for the Congress, one per counted type. When a zip's timestamp or a file count differs from what the stats file was built from, the run downloads the zips it does not already hold unchanged, counts every file again and runs its checks: the files in each zip are exactly the ones the listing names; sponsored totals plus measures without a sponsor equal the bill total; enacted totals plus laws without a sponsor equal the law total; every law of that Congress that was set aside is confirmed on another measure; and no member's id, name, party or state contains `<` or `>` (D-062). If a check fails, the script exits non-zero and the stats file stays as it was. When nothing changed at GovInfo, nothing is downloaded or counted again and only the file's check time (`verification.verified_at`) moves.

| Variable | Default | Description |
| --- | --- | --- |
| `GOVINFO_REQUEST_DELAY` | `2` | Seconds between requests to GovInfo |
| `CONGRESS_CACHE_DIR` | `<repo>/cache/congress` | Where the stats files are written and read |
| `GOVINFO_RAW_DIR` | `<repo>/data/govinfo` | Where GovInfo's zips and listings are kept |

Requests to GovInfo go out one at a time, 2 seconds apart. Its `robots.txt` set no crawl delay when read on 2026-12-03 (D-044).

**Raw files.** Each zip is kept in `data/govinfo/<N>/` beside the listing GovInfo served for it and `stamps.json`, which records GovInfo's timestamp for each kept zip. Git ignores that folder; the nightly job's copies are discarded with its runner. A zip is requested only when the kept copy is missing or GovInfo's timestamp for it has changed, and only from an address under `https://www.govinfo.gov/bulkdata/`. `--offline` requests nothing. It refuses to run when a kept zip is older than the one the stats file was built from, which happens for the current Congress after the nightly job commits a newer file; run without `--offline` then.

**Nightly refresh.** `.github/workflows/refresh-congress.yml` runs `backend/refresh_congress.py --newest 2` on GitHub Actions every night at 09:43 UTC and commits `cache/congress/` to `main`. Because the check time moves even on a quiet night, there is one small commit every night (D-049); the page shows "Last verified" as a warning when the newest Congress has gone more than 36 hours without one. The two Congresses are refreshed separately: one that fails its checks keeps its last good file and fails the job, and the other is still committed. The runner keeps no zips from the night before, so a Congress with any change has all four of its zips downloaded again. A new Congress is picked up without a code change once GovInfo serves all four of its type folders; until then it is skipped (D-061). The workflow runs only on its schedule or when started by hand from the Actions tab, never on push or pull request. Finished Congresses are not part of the nightly job; rebuild one with `--congress N`.

**Independent check.** `backend/scripts/reconcile_congress.py data/govinfo/119 --congress 119` reads the kept zips with a second reader that shares no code with the parser. Check 1 compares the two on every file (sponsor, cosponsors, original cosponsors, laws) and must find no disagreement. Check 2 looks for the two pieces of evidence behind each law. Check 3 compares the files in each zip with GovInfo's listing and the stats file with a tally from the second reader. With `CONGRESS_API_KEY` in the environment it also compares bill and law counts with the Congress.gov API (six requests); a difference there fails the run only with `--strict-api`. One difference is expected: Congress.gov counts reserved House bill numbers that GovInfo publishes no file for, 60 across ten Congresses when read on 2026-12-03 (D-059).

### Illinois data

Illinois data comes from ILGA's public files at `https://ilga.gov/ftp`: the member lists (`Members/104HouseMembers.xml`, `104SenateMembers.xml`) and one Bill Status XML file per House and Senate bill. Sponsors are read from each file's own sponsor line, which ILGA keeps current: the first name is the chief sponsor, a name after `-` is a chief co-sponsor, and a name after `,` or `and` is a co-sponsor. Sponsors in the second chamber (ILGA's alternate sponsors) are stored but not counted, scored or graphed.

Members who leave during a session keep their bills and appear in the table marked "(former)". The refresh detects departures itself: a stored member whose seat (chamber and district) is no longer held by someone matching their name becomes a former member, while a member ILGA merely respells stays the same person. `backend/il_roster_overrides.json` covers what it cannot: `former_members` for members who left before the data was first stored, and `aliases` mapping a name ILGA used on older bills to the member's current name. A seeded former member is kept unless a sitting member with the same full name holds that seat, so a successor who shares the surname is not taken for the member who left (D-080). An alias reaches already stored bills only after a `--full` run, which re-parses the kept files.

Refresh from the repo root:

```bash
python backend/refresh_illinois.py              # process new or changed bill files
python backend/refresh_illinois.py --full       # re-parse every bill file
python backend/refresh_illinois.py --session 104
python backend/refresh_illinois.py --session 103 --full --offline   # no requests to ILGA
```

Each run requests from ILGA only the bill files whose timestamp in ILGA's directory listing differs from our kept copy's, then rebuilds the stats in the database and in `cache/illinois/il_stats_<session>.json`. A run with no upstream change writes nothing. The script exits non-zero on any error, and stops before writing anything if a member list comes back empty. Once five bill files in a row fail to arrive or to parse, it requests nothing more, stores the bills that did arrive, leaves the stats as they were and exits non-zero (D-070). It prints each sponsor name that matched no member.

| Variable | Default | Description |
| --- | --- | --- |
| `IL_REQUEST_DELAY` | `10` | Seconds waited after ILGA's previous answer before the next request |
| `IL_REQUEST_INTERVAL` | `0` | Least seconds between the starts of two requests; `0` means no such limit. Only a past-session load sets it |
| `IL_MAX_WORKERS` | `1` | Worker threads; requests still go out one at a time |
| `IL_MAX_FETCH_PER_RUN` | `1500` | Bill files requested from ILGA per run; `0` means no cap |
| `IL_USER_AGENT` | `il-bill-stats/1.0` | User-Agent sent to ILGA (it refuses `python-requests`) |
| `IL_FTP_ROOT` | `https://ilga.gov/ftp` | Where the ILGA files are read from |
| `IL_CACHE_DIR` | `<repo>/cache/illinois` | Where the stats file is written |
| `IL_RAW_DIR` | `<repo>/data/ilga` | Where ILGA's raw files are kept |
| `IL_DATABASE_PATH` | `backend/congress_stats.db` | SQLite file holding the Illinois tables; ships with the code |

Nothing reads `DATABASE_PATH` any more; it belonged to the Congress build that used to run inside the web server. The Illinois tables never followed it, so a host that still sets it serves the Illinois data committed by the nightly job.

The defaults are slow on purpose: ILGA's `robots.txt` asks for a 10-second crawl delay. Every request to ILGA, retries included, goes out one at a time and waits 10 seconds after the previous response. At that pace a session whose roughly 10,000 bill files we do not yet hold takes about 7 nightly runs at the default cap, or about 29 hours in one run with `IL_MAX_FETCH_PER_RUN=0`; later runs request only what changed. Do not lower `IL_REQUEST_DELAY` for the nightly job or for one-off requests (decision D-024 in `docs/decisions.md`). The first load of a past session is the one exception and has its own limit; see Past sessions below. ILGA's `robots.txt` also asks automated systems to prefer its file repository, `https://ftp.ilga.gov/`, which carries the same folders.

**Raw files.** Every file requested from ILGA is kept in `data/ilga/<session>/`: the two member files, each bill file under `bills/`, and `stamps.json`, which records ILGA's timestamp for each kept bill file. Git ignores that folder, so the files stay on the machine that requested them and are not pushed (D-037); the nightly job's copies are discarded with its runner. A bill file is requested from ILGA only when the kept copy is missing or ILGA's timestamp for it has changed. So `--full` re-parses the kept files and requests only what changed, and the per-run cap counts requests, not re-parsing. `--offline` requests nothing at all: member lists, the bill list and bills all come from the kept files. It refuses to run when a kept file is older than the version the database already holds, which happens for the current session after the nightly job stores a newer one; run without `--offline` then, and only the changed files are requested.

**Past sessions.** The 103rd GA (2023-2024), the 102nd (2021-2022), the 101st (2019-2020), the 100th (2017-2018), the 99th (2015-2016) and the 98th (2013-2014) are each loaded once and are not part of the nightly refresh; those sessions are over and their files no longer change. Rebuild one with `python backend/refresh_illinois.py --session 103 --full --offline`. The 104th and 103rd were each first downloaded in one batch on 4 parallel connections, at about 140 requests a second, which did not follow the crawl delay (D-023); ILGA answered 38 of the 9,930 requests for the 103rd with `429 Too Many Requests`. Details of the 103rd load are in `docs/il-103-load-report.md`; the 102nd to the 98th were loaded at the pace below, and each has a report, `docs/il-<session>-load-report.md`. The 98th is the earliest session loaded: ILGA publishes no member files for the 93rd to 97th (D-072). `python backend/scripts/check_il_session.py <session>` runs the data checks of a load; with `--public-acts` it sends one request to ILGA for the session's Public Acts listing and keeps it in `data/ilga/<session>/public_acts.html`, so a later run sends none. Its special-session check reads ILGA's bill folder listing where one is kept as `data/ilga/<session>/listing.html`, and says so when none is.

Sessions before the 103rd are loaded one General Assembly at a time, each only after the owner's go-ahead (D-065):

```bash
IL_FTP_ROOT=https://ftp.ilga.gov IL_REQUEST_DELAY=0 IL_REQUEST_INTERVAL=0.0715 IL_MAX_FETCH_PER_RUN=0 \
  python backend/refresh_illinois.py --session 102 --kept-members
```

`IL_REQUEST_INTERVAL=0.0715` is 10 seconds divided by 140: requests start that far apart, one at a time on one kept-open connection, so a load sends up to 140 every 10 seconds and never more (D-066, D-077 to D-079); the 102nd, 101st, 100th and 98th averaged 132 and the 99th 131. When ILGA takes longer than that to answer, the next request waits for the answer. That is faster than the `Crawl-delay: 10` in ILGA's `robots.txt`, by decision D-066, and a tenth of the rate of the two bulk downloads. ILGA's `robots.txt` states no other limit and says nothing about parallel connections (`ilga.gov` and `ftp.ilga.gov`, read 2026-12-03). `--kept-members` reads a member file from `data/ilga/` when it is held and requests it only when it is not; a finished session's roster no longer changes. An interrupted load resumes with the same command. ILGA publishes member files for the 98th GA onward only, so the 93rd to 97th cannot be loaded this way (D-072). The round and its checks are in `.claude/plans/il-past-sessions.md`.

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
