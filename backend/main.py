import os
import ipaddress
import time
from typing import List

from fastapi import FastAPI, HTTPException, Query, BackgroundTasks, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, HTMLResponse
from fastapi.staticfiles import StaticFiles

# Import Illinois stats module
try:
    from . import illinois_stats as il_stats
except ImportError:
    import illinois_stats as il_stats

# The committed, verified Congress stats files (D-045)
try:
    from . import congress_stats
except ImportError:
    import congress_stats

# =======================
# Config
# =======================
DEFAULT_CONGRESS = int(os.environ.get("DEFAULT_CONGRESS", "119"))
DEFAULT_IL_SESSION = int(os.environ.get("DEFAULT_IL_SESSION", "104"))  # Illinois GA session

app = FastAPI(title="Congress Bill Stats", version="1.0.0")

# CORS for local dev. Tighten in production.
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Serve the static frontend
app.mount(
    "/static",
    StaticFiles(directory=os.path.join(os.path.dirname(__file__), "..", "frontend", "static")),
    name="static"
)

# -------------------------------
# Small helpers
# -------------------------------
def _get_client_ip(request: Request) -> str:
    forwarded = request.headers.get("x-forwarded-for")
    if forwarded:
        return forwarded.split(",")[0].strip()
    real_ip = request.headers.get("x-real-ip")
    if real_ip:
        return real_ip.strip()
    if request.client:
        return request.client.host
    return ""


def _parse_admin_allowlist() -> List[ipaddress._BaseNetwork]:
    raw = os.environ.get("ADMIN_IP_ALLOWLIST", "")
    entries = [e.strip() for e in raw.split(",") if e.strip()]
    networks: List[ipaddress._BaseNetwork] = []
    for entry in entries:
        try:
            if "/" in entry:
                networks.append(ipaddress.ip_network(entry, strict=False))
            else:
                ip_obj = ipaddress.ip_address(entry)
                suffix = "/32" if ip_obj.version == 4 else "/128"
                networks.append(ipaddress.ip_network(f"{entry}{suffix}", strict=False))
        except ValueError:
            continue
    return networks


def _is_admin_request(request: Request) -> bool:
    networks = _parse_admin_allowlist()
    if not networks:
        return False
    ip_str = _get_client_ip(request)
    if not ip_str:
        return False
    try:
        ip_obj = ipaddress.ip_address(ip_str)
    except ValueError:
        return False
    return any(ip_obj in net for net in networks)


# -------------------------------
# Routes
# -------------------------------
@app.get("/health")
def health_check():
    """Health check endpoint for keeping the service warm."""
    return {"status": "ok", "timestamp": int(time.time())}


@app.get("/api/congresses")
def api_congresses():
    """Congresses whose committed stats file passed its checks, newest first (D-048, D-042)."""
    return {"congresses": congress_stats.verified_congresses()}


@app.get("/api/stats")
def api_stats(congress: int = Query(DEFAULT_CONGRESS, ge=81, le=999)):
    """
    Legislator statistics for a Congress: the committed, verified stats file and nothing else (D-045).
    The site builds nothing; a refresh parameter is ignored. 404 when the Congress is not listed.
    """
    stats = congress_stats.verified_stats(congress)
    if stats is None:
        raise HTTPException(status_code=404, detail=f"No verified data for Congress {congress}.")
    return JSONResponse(stats)


# -------------------------------
# Illinois Routes
# -------------------------------
@app.get("/api/il-stats")
def api_il_stats(
    session: int = Query(DEFAULT_IL_SESSION, ge=98, le=999, description="Illinois GA session number"),
    refresh: bool = Query(False, description="Force rebuild and refresh cache."),
    full: bool = Query(False, description="Full refresh: re-fetch ALL bills (not incremental). Use when sponsor data needs correction."),
    background: bool = Query(False, description="Run refresh in background, return cached data immediately."),
    background_tasks: BackgroundTasks = None,
    request: Request = None,
):
    """
    Get Illinois legislator statistics for a General Assembly session.

    - If cached data exists and refresh=False, returns cached data immediately.
    - If refresh=True and background=True, returns cached data and refreshes in background.
    - If refresh=True and background=False, rebuilds stats synchronously.
    - If full=True, does a non-incremental refresh (re-fetches ALL bills, not just new ones).
    """
    print(f"[api_il_stats] start session={session} refresh={refresh} full={full} background={background}", flush=True)

    is_admin = _is_admin_request(request) if request else False

    cached = il_stats.load_il_cache(session)

    # If background refresh requested and we have cached data
    if refresh and background and cached and background_tasks:
        if not is_admin:
            cached["_refresh_status"] = "blocked"
            return JSONResponse(cached)
        # Check if already refreshing
        status = il_stats.get_il_refresh_status(session)
        if status.get("status") != "running":
            incremental = not full
            background_tasks.add_task(il_stats.do_il_background_refresh, session, incremental)
            print(f"[api_il_stats] Started background refresh for IL session {session} (incremental={incremental})", flush=True)

        # Return cached data with refresh status
        cached["_refresh_status"] = "pending"
        return JSONResponse(cached)

    # Return cached if not forcing refresh
    if not refresh and cached:
        return JSONResponse(cached)

    if refresh and not is_admin:
        if cached:
            return JSONResponse(cached)
        raise HTTPException(status_code=403, detail="Refresh is restricted to admin.")

    # Block cold builds for non-admins
    if not cached and not is_admin:
        raise HTTPException(status_code=503, detail="Cache not ready. Admin must refresh.")

    # Synchronous refresh (admin-only or cache miss for admin)
    incremental = not full
    stats = il_stats.build_il_stats(session, incremental=incremental)
    return JSONResponse(stats)


@app.get("/api/il-refresh-status")
def il_refresh_status(session: int = Query(DEFAULT_IL_SESSION, ge=98, le=999)):
    """Check the status of an Illinois background refresh."""
    status = il_stats.get_il_refresh_status(session)
    return JSONResponse(status)


@app.get("/api/il-sessions")
def il_sessions():
    """Return list of available Illinois GA sessions."""
    return JSONResponse({"sessions": il_stats.get_available_sessions()})


@app.get("/api/il-timeline")
def api_il_timeline(
    session: int = Query(DEFAULT_IL_SESSION, ge=98, le=999, description="Illinois GA session number"),
):
    """
    Get Illinois timeline data for chart visualization.
    Returns bills filed and enacted aggregated by month.
    """
    try:
        from . import illinois_database as il_db
    except ImportError:
        import illinois_database as il_db

    data = il_db.get_il_timeline_data(session)
    return JSONResponse(data)


@app.get("/api/il-network")
def api_il_network(
    session: int = Query(DEFAULT_IL_SESSION, ge=98, le=999, description="Illinois GA session number"),
    min_connections: int = Query(3, ge=1, le=50, description="Minimum co-sponsorship connections to include"),
    view: str = Query("network", pattern="^(network|edge_bundling)$", description="Graph view mode"),
):
    """
    Get Illinois co-sponsor network data for D3.js visualization.
    Returns nodes (legislators) and links (co-sponsorship relationships).
    For `view=edge_bundling`, also returns a hierarchical grouping payload.
    """
    try:
        from . import illinois_database as il_db
    except ImportError:
        import illinois_database as il_db

    data = il_db.get_il_network_data(session, min_connections=min_connections, view=view)
    return JSONResponse(data)


@app.get("/", response_class=HTMLResponse)
def index():
    """Serve the frontend index.html"""
    html_path = os.path.join(os.path.dirname(__file__), "..", "frontend", "static", "index.html")
    if not os.path.exists(html_path):
        return HTMLResponse("<h1>Congress Bill Stats</h1><p>Frontend not found.</p>")
    with open(html_path, "r", encoding="utf-8") as f:
        return HTMLResponse(f.read())


if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", 8000))
    print(f"Starting server on http://localhost:{port}", flush=True)
    uvicorn.run(app, host="0.0.0.0", port=port)
