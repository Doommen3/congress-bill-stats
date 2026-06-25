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
- **On-disk caching with background refresh** — first load of a session ingests the full dataset; subsequent loads serve cached results while updates run in the background.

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

Aggregated stats are cached on disk, so the first request for a given session does the heavy ingestion and later requests are served from cache while a background refresh keeps the data current. Key endpoints include:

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

The first load for a given Congress or Illinois session ingests the full dataset and can take a minute or more; subsequent loads are served from cache.

### Configuration

Common environment variables (see `backend/.env.example`):

| Variable | Description |
| --- | --- |
| `CONGRESS_API_KEY` | Data.gov / Congress.gov API key (required for Congress data) |
| `DEFAULT_CONGRESS` | Default Congress number, e.g. `119` (optional) |
| `CONGRESS_API_ROOT` | Congress API base URL (optional) |
| `DEFAULT_IL_SESSION` | Default Illinois GA session, e.g. `104` (optional) |
| `PORT` | Port to bind the server to (defaults to `8000`) |

### Tests

```bash
cd backend
pytest -v
```

## Author

**Devin Oommen** — [devinoommen.com](https://devinoommen.com) · Oommen & Company

## License

Released under the [MIT License](LICENSE).
