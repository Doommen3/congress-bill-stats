"""
Illinois General Assembly statistics module.
Fetches and parses ILGA FTP XML data for bill sponsorship tracking.
"""
import os
import re
import time
import json
import functools
import tempfile
import threading
import xml.etree.ElementTree as ET
from datetime import datetime
from typing import Dict, Any, List, Optional, Tuple
from concurrent.futures import ThreadPoolExecutor, as_completed

import certifi
import requests
from requests.exceptions import Timeout, RequestException, ConnectionError as ReqConnErr

# Import database module
try:
    from . import illinois_database as il_db
except ImportError:
    import illinois_database as il_db

# =======================
# Config
# =======================
_BACKEND_DIR = os.path.dirname(os.path.abspath(__file__))
_REPO_ROOT = os.path.dirname(_BACKEND_DIR)

IL_FTP_ROOT = os.environ.get("IL_FTP_ROOT", "https://ilga.gov/ftp")
IL_CACHE_DIR = os.environ.get("IL_CACHE_DIR", os.path.join(_REPO_ROOT, "cache", "illinois"))
# ILGA's raw files, kept on disk (ignored by git) so a file we hold unchanged is never requested again.
IL_RAW_DIR = os.environ.get("IL_RAW_DIR", os.path.join(_REPO_ROOT, "data", "ilga"))
IL_ROSTER_OVERRIDES_PATH = os.environ.get(
    "IL_ROSTER_OVERRIDES_PATH", os.path.join(_BACKEND_DIR, "il_roster_overrides.json")
)
# ILGA's robots.txt sets Crawl-delay: 10, so fetch one file at a time, 10 s apart
# (enforced for every request in _il_paced_get).
IL_MAX_WORKERS = int(os.environ.get("IL_MAX_WORKERS", "1"))
IL_REQUEST_DELAY = float(os.environ.get("IL_REQUEST_DELAY", "10"))
# Least seconds between the starts of two requests; 0 means no such limit.
# A past-session load sets 0.0715 (10 s / 140) with IL_REQUEST_DELAY=0.
IL_REQUEST_INTERVAL = float(os.environ.get("IL_REQUEST_INTERVAL", "0"))
IL_MAX_FETCH_PER_RUN = int(os.environ.get("IL_MAX_FETCH_PER_RUN", "1500"))  # 0 means no cap
IL_MAX_FAILED_IN_A_ROW = 5  # a run stops requesting bill files after this many failures in a row
# ILGA answers 403 to the python-requests User-Agent.
IL_USER_AGENT = os.environ.get("IL_USER_AGENT", "il-bill-stats/1.0")
# ilga.gov does not send its intermediate certificate; we ship it.
IL_INTERMEDIATES_PEM = os.path.join(_BACKEND_DIR, "certs", "ilga_intermediates.pem")
BIPARTISAN_PRIOR_WEIGHT = max(0, int(os.environ.get("IL_BIPARTISAN_PRIOR_WEIGHT", "20")))

os.makedirs(IL_CACHE_DIR, exist_ok=True)

# Session years mapping
SESSION_YEARS = {
    104: "2025-2026",
    103: "2023-2024",
    102: "2021-2022",
    101: "2019-2020",
    100: "2017-2018",
    99: "2015-2016",
    98: "2013-2014",
}

# Public Act detection regex - matches "Public Act . . . . . . . . . 103-0324", and
# "Governor Item/Reduction Veto PA 103-0006" (an act signed with appropriation items reduced).
# The 99th's files write two digits ("99-0324") and one act as "Governor Item Veto PA 99-0007".
PUBLIC_ACT_PATTERN = re.compile(
    r'(?:Public\s+Act\s*[.\s]*|Item(?:/Reduction)?\s+Veto\s+PA\s+)(\d{2,3}-\d{4})', re.IGNORECASE
)

# Sponsor action patterns, used only when a bill file has no <sponsors> summary line
PRIMARY_FILED_PATTERN = re.compile(r'\b(Prefiled|Filed)\b.*\bby\b\s+(.+)$', re.IGNORECASE)
# "Alternate Chief Sponsor Changed to" names the second chamber's sponsor, not the primary.
CHIEF_SPONSOR_CHANGED_PATTERN = re.compile(r'(?<!Alternate )\bChief\s+Sponsor\s+Changed\s+to\b\s+(.+)$', re.IGNORECASE)

# Sponsor summary line (<sponsors> / <altsponsors>)
CONTROL_CHARS = re.compile(r'[\x00-\x08\x0b\x0c\x0e-\x1f]')
# The mark before each later name gives its role: "-" chief co-sponsor, ", " or " and " co-sponsor.
# A comma before a suffix belongs to the name ("Edgar González, Jr.").
SPONSOR_LINE_DELIMITER = re.compile(r'(-|,(?!\s*(?:Jr\.?|Sr\.?|II|III|IV)\b)\s*|\s+and\s+)')
ACTION_NAME_PATTERN = re.compile(r'\b(Rep|Sen)\.\s+(.+)$')
# Collective entries ILGA lists among sponsors, e.g. "All Senators",
# "All Other Republican Members of the House".
NOT_PEOPLE = re.compile(
    r'all (senators|representatives|other (\w+ )?members of the (house|senate))', re.IGNORECASE
)

# Name normalization patterns
TITLE_PATTERN = re.compile(r'^(Rep\.|Sen\.|Representative|Senator)\s+', re.IGNORECASE)
SUFFIX_PATTERN = re.compile(r',?\s+(Jr\.?|Sr\.?|II|III|IV|V)$', re.IGNORECASE)

# Track background refresh status for Illinois
_il_refresh_status: Dict[int, Dict[str, Any]] = {}


# A row of ILGA's directory listing:
#  2/18/2025 11:22 PM         1568 <A HREF="/ftp/.../10400HB0001.xml">10400HB0001.xml</A><br>
BILL_FILE_PATTERN = re.compile(r'(\d{3})00(HB|SB)(\d+)\.xml$', re.IGNORECASE)
LISTING_ROW_PATTERN = re.compile(
    r'(\d{1,2}/\d{1,2}/\d{4}\s+\d{1,2}:\d{2}\s*[AP]M)\s+\d+\s+<A\s+HREF="[^"]*?([^"/]+\.xml)"',
    re.IGNORECASE,
)


# =======================
# HTTP helpers
# =======================
@functools.lru_cache(maxsize=None)
def _il_ca_bundle() -> str:
    """Path to a CA file holding certifi's roots plus ILGA's missing intermediate (built once per process)."""
    with open(certifi.where(), encoding="utf-8") as f:
        roots = f.read()
    with open(IL_INTERMEDIATES_PEM, encoding="utf-8") as f:
        intermediates = f.read()
    with tempfile.NamedTemporaryFile("w", suffix=".pem", prefix="il-ca-", delete=False, encoding="utf-8") as f:
        f.write(roots.rstrip("\n") + "\n" + intermediates)
        return f.name


_il_pace_lock = threading.Lock()
_il_last_response_at: Optional[float] = None
_il_last_request_at: Optional[float] = None
_il_session = requests.Session()  # one kept-open connection; the lock keeps its use one at a time


def _il_paced_get(url: str, timeout: Tuple[int, int]) -> requests.Response:
    """
    One request to ILGA at a time, started no earlier than IL_REQUEST_DELAY after the last
    response and no earlier than IL_REQUEST_INTERVAL after the start of the last request.
    """
    global _il_last_response_at, _il_last_request_at
    with _il_pace_lock:
        now = time.monotonic()
        wait = 0.0
        if _il_last_response_at is not None:
            wait = max(wait, _il_last_response_at + IL_REQUEST_DELAY - now)
        if _il_last_request_at is not None:
            wait = max(wait, _il_last_request_at + IL_REQUEST_INTERVAL - now)
        if wait > 0:
            time.sleep(wait)
        _il_last_request_at = time.monotonic()
        try:
            return _il_session.get(
                url,
                headers={"User-Agent": IL_USER_AGENT},
                verify=_il_ca_bundle(),
                timeout=timeout,
            )
        finally:
            _il_last_response_at = time.monotonic()


def il_http_get(url: str, timeout: Tuple[int, int] = (15, 45)) -> requests.Response:
    """
    GET helper for ILGA FTP with retries and timeouts. Every attempt is paced.
    Returns the raw response object.
    """
    for attempt in range(3):
        try:
            t0 = time.time()
            print(f"[il_http] GET {url}", flush=True)

            resp = _il_paced_get(url, timeout)
            dt = time.time() - t0
            print(f"[il_http] <- {resp.status_code} in {dt:.2f}s", flush=True)

            if resp.status_code == 200:
                return resp

            if resp.status_code >= 500 and attempt < 2:
                time.sleep(1.2 * (attempt + 1))
                continue

            resp.raise_for_status()

        except (Timeout, ReqConnErr) as e:
            if attempt < 2:
                time.sleep(1.2 * (attempt + 1))
                continue
            raise RuntimeError(f"ILGA FTP timeout: {type(e).__name__}") from e

        except RequestException as e:
            if attempt < 2:
                time.sleep(1.2 * (attempt + 1))
                continue
            raise RuntimeError(f"ILGA FTP error: {type(e).__name__}") from e

    raise RuntimeError("ILGA FTP unavailable after retries.")


def _decode_xml(raw: bytes) -> str:
    """Decode an ILGA XML file, stripping BOM if present."""
    # Try UTF-8 first, fall back to Latin-1 for files with accented characters
    try:
        return raw.decode('utf-8-sig')
    except UnicodeDecodeError:
        # Some ILGA files contain Latin-1 encoded characters (e.g., accented names)
        return raw.decode('latin-1')


def il_fetch_directory_listing(url: str) -> Dict[str, str]:
    """Fetch a directory listing; returns {filename: ILGA's timestamp text for it}."""
    resp = il_http_get(url)
    return {name: " ".join(stamp.split()) for stamp, name in LISTING_ROW_PATTERN.findall(resp.text)}


# =======================
# Name normalization and matching
# =======================
def normalize_name(raw_name: str) -> str:
    """
    Normalize name for matching:
    1. Remove title prefix (Rep., Sen., Representative, Senator)
    2. Remove suffix (Jr., Sr., II, III, IV)
    3. Lowercase and strip whitespace
    """
    if not raw_name:
        return ""

    # Step 1: Remove title
    name = TITLE_PATTERN.sub('', raw_name.strip())

    # Step 2: Remove suffix
    name = SUFFIX_PATTERN.sub('', name)

    # Step 3: Normalize whitespace and case
    name = ' '.join(name.split()).lower().strip()

    return name


def normalize_name_for_lookup(raw_name: str) -> str:
    """
    Create a simplified lookup key from a name.
    Removes middle names/initials for broader matching.
    """
    normalized = normalize_name(raw_name)
    parts = normalized.split()
    if len(parts) >= 2:
        # Return "firstname lastname" without middle parts
        return f"{parts[0]} {parts[-1]}"
    return normalized


def _parse_action_date(date_str: str) -> Optional[datetime]:
    """Parse IL action date in M/D/YYYY format."""
    if not date_str:
        return None
    try:
        return datetime.strptime(date_str.strip(), "%m/%d/%Y")
    except ValueError:
        return None


def _calculate_days_between(start_date_str: str, end_date_str: str) -> Optional[int]:
    """Calculate days between two date strings in M/D/YYYY format."""
    start = _parse_action_date(start_date_str)
    end = _parse_action_date(end_date_str)
    if start and end:
        delta = end - start
        return max(0, delta.days)  # Ensure non-negative
    return None


def _create_member_stats_record(member: Dict[str, Any]) -> Dict[str, Any]:
    """Create a new member stats record with all fields initialized."""
    return {
        "memberId": member["member_id"],
        "sponsorName": member["name"],
        "party": member["party"],
        "chamber": member["chamber"],
        "district": member["district"],
        "former": bool(member.get("is_former")),
        "sponsored_total": 0,
        "primary_sponsor_total": 0,
        "chief_co_sponsor_total": 0,
        "co_sponsor_total": 0,
        "enacted_total": 0,
        "public_act_numbers": [],
        # New fields for velocity and bipartisan score
        "avg_days_to_enactment": None,
        "bipartisan_score": None,  # Empirical-Bayes adjusted cross-party co-sponsorship rate
        "bipartisan_score_raw": None,  # Raw cross-party co-sponsorship rate
        "bipartisan_cross_party_total": 0,
        "bipartisan_total": 0,
    }


def _calculate_smoothed_rate(
    cross_count: int,
    total_count: int,
    baseline_rate: float,
    prior_weight: int,
) -> Optional[float]:
    """
    Empirical-Bayes smoothing for bipartisan rates.
    Returns a value in [0, 1], or None when there is no denominator.
    """
    if total_count <= 0:
        return None

    baseline = max(0.0, min(1.0, baseline_rate))
    weight = max(0, prior_weight)
    denominator = total_count + weight
    if denominator <= 0:
        return None

    return (cross_count + (weight * baseline)) / denominator


def _calculate_advanced_metrics(
    by_member: Dict[str, Dict[str, Any]],
    all_bills: List[Dict[str, Any]],
    all_members: List[Dict[str, Any]],
    matcher: "ILNameMatcher"
) -> None:
    """
    Calculate advanced metrics for each legislator:
    - avg_days_to_enactment: Average days from filing to enactment for enacted bills
    - bipartisan_score_raw: Raw percentage of co-sponsored bills from opposite party
    - bipartisan_score: Smoothed bipartisan score adjusted for small sample sizes
    """
    # Build member party lookup
    member_party = {m["member_id"]: m.get("party", "").upper() for m in all_members}
    member_chamber = {m["member_id"]: m.get("chamber", "") for m in all_members}

    # Track velocity and bipartisan data for each member
    velocity_data: Dict[str, List[int]] = {}  # member_id -> list of days
    bipartisan_data: Dict[str, Dict[str, Any]] = {}

    for bill in all_bills:
        sponsor_id = bill.get("sponsor_member_id")
        if not sponsor_id:
            continue

        sponsor_party = member_party.get(sponsor_id, "")

        # Calculate velocity for enacted bills
        if bill.get("public_act_number"):
            filing_date = bill.get("filing_date")
            enactment_date = bill.get("enactment_date")
            if filing_date and enactment_date:
                days = _calculate_days_between(filing_date, enactment_date)
                if days is not None:
                    if sponsor_id not in velocity_data:
                        velocity_data[sponsor_id] = []
                    velocity_data[sponsor_id].append(days)

        # Calculate bipartisan score based on co-sponsor relationships
        # For each co-sponsor, check if they're from a different party than the sponsor
        bill_type = bill.get("bill_type", "").lower()
        fallback_chamber = "house" if bill_type in ("hb", "hr", "hjr", "hjrca") else "senate"

        for cosponsor_type in ["chief_co_sponsors", "co_sponsors"]:
            cosponsors = _coerce_json_list(bill.get(cosponsor_type))
            for name in cosponsors:
                chamber_hint = _infer_chamber_from_name(name) or fallback_chamber
                cosponsor_member = matcher.match(name, chamber_hint)
                if not cosponsor_member:
                    continue

                cosponsor_id = cosponsor_member["member_id"]
                cosponsor_party = member_party.get(cosponsor_id, "")
                cosponsor_chamber = cosponsor_member.get("chamber", "") or member_chamber.get(cosponsor_id, "")

                # Initialize bipartisan tracking for this co-sponsor
                if cosponsor_id not in bipartisan_data:
                    bipartisan_data[cosponsor_id] = {
                        "cross": 0,
                        "total": 0,
                        "party": cosponsor_party,
                        "chamber": cosponsor_chamber,
                    }

                bipartisan_data[cosponsor_id]["total"] += 1

                # Check if cross-party (both have valid parties and they differ)
                if sponsor_party and cosponsor_party and sponsor_party != cosponsor_party:
                    bipartisan_data[cosponsor_id]["cross"] += 1

    # Build bipartisan baselines by chamber/party group and globally.
    group_totals: Dict[Tuple[str, str], Dict[str, int]] = {}
    overall_cross = 0
    overall_total = 0
    for counts in bipartisan_data.values():
        total = counts.get("total", 0)
        if total <= 0:
            continue
        cross = counts.get("cross", 0)
        group_key = (counts.get("chamber", ""), counts.get("party", ""))
        bucket = group_totals.setdefault(group_key, {"cross": 0, "total": 0})
        bucket["cross"] += cross
        bucket["total"] += total
        overall_cross += cross
        overall_total += total

    overall_baseline = (overall_cross / overall_total) if overall_total > 0 else 0.0

    # Apply calculated metrics to each member
    for member_id, record in by_member.items():
        # Velocity
        if member_id in velocity_data and velocity_data[member_id]:
            days_list = velocity_data[member_id]
            record["avg_days_to_enactment"] = round(sum(days_list) / len(days_list), 1)
        else:
            record["avg_days_to_enactment"] = None

        # Bipartisan score
        if member_id in bipartisan_data and bipartisan_data[member_id]["total"] > 0:
            bp = bipartisan_data[member_id]
            cross = bp["cross"]
            total = bp["total"]
            raw_rate = cross / total

            group_key = (member_chamber.get(member_id, ""), member_party.get(member_id, ""))
            group_bucket = group_totals.get(group_key)
            if group_bucket and group_bucket["total"] > 0:
                baseline_rate = group_bucket["cross"] / group_bucket["total"]
            else:
                baseline_rate = overall_baseline

            smoothed_rate = _calculate_smoothed_rate(
                cross_count=cross,
                total_count=total,
                baseline_rate=baseline_rate,
                prior_weight=BIPARTISAN_PRIOR_WEIGHT,
            )
            adjusted_rate = raw_rate if smoothed_rate is None else smoothed_rate

            record["bipartisan_cross_party_total"] = cross
            record["bipartisan_total"] = total
            record["bipartisan_score_raw"] = round(raw_rate * 100, 1)
            record["bipartisan_score"] = round(adjusted_rate * 100, 1)
        else:
            record["bipartisan_score"] = None
            record["bipartisan_score_raw"] = None
            record["bipartisan_cross_party_total"] = 0
            record["bipartisan_total"] = 0


def _normalize_action_text(text: str) -> str:
    """Normalize action text for matching."""
    return ' '.join((text or "").split())


def _strip_title_prefix(name: str) -> str:
    """Remove title prefixes like Rep./Sen. from a name."""
    return TITLE_PATTERN.sub('', (name or "").strip()).strip()


def _strip_action_suffixes(name: str) -> str:
    """Remove trailing parentheticals, text after ';' and stray punctuation from action names."""
    if not name:
        return ""
    cleaned = name.split('(')[0].split(';')[0].strip()
    cleaned = cleaned.rstrip(' ,;')
    return cleaned


def _extract_primary_sponsor_from_actions(actions: List[Dict[str, Any]]) -> Optional[str]:
    """
    Extract the current primary sponsor from actions.

    Checks for:
    1. "Chief Sponsor Changed to X" actions (use the LATEST one if multiple)
    2. "Filed/Prefiled by X" actions (use as fallback if no sponsor change)

    If the sponsor changed after filing, we use the new sponsor.
    """
    filed_candidates = []
    sponsor_changes = []

    for idx, action in enumerate(actions):
        text = _normalize_action_text(action.get("text", ""))
        if not text:
            continue

        action_date = _parse_action_date(action.get("date", ""))

        # Check for "Chief Sponsor Changed to X"
        change_match = CHIEF_SPONSOR_CHANGED_PATTERN.search(text)
        if change_match:
            name_text = _strip_action_suffixes(change_match.group(1) or "")
            cleaned = _strip_title_prefix(name_text)
            if cleaned:
                sponsor_changes.append((action_date, idx, cleaned))
            continue

        # Check for original "Filed/Prefiled by X"
        filed_match = PRIMARY_FILED_PATTERN.search(text)
        if filed_match:
            name_text = _strip_action_suffixes(filed_match.group(2) or "")
            if not re.search(r'(Rep\.|Sen\.|Representative|Senator)', name_text, re.IGNORECASE):
                continue
            cleaned = _strip_title_prefix(name_text)
            if cleaned:
                filed_candidates.append((action_date, idx, cleaned))

    # If there are sponsor changes, use the LATEST one (most recent date/index)
    if sponsor_changes:
        sponsor_changes.sort(key=lambda item: (item[0] is None, item[0] or datetime.min, item[1]), reverse=True)
        return sponsor_changes[0][2]

    # Otherwise, use the earliest filed sponsor
    if filed_candidates:
        filed_candidates.sort(key=lambda item: (item[0] is None, item[0] or datetime.max, item[1]))
        return filed_candidates[0][2]

    return None


def _parse_actions(root: ET.Element) -> List[Dict[str, Any]]:
    """Parse actions from structured or flat ILGA XML formats."""
    actions: List[Dict[str, Any]] = []

    # Try flat action list first (<actions><statusdate>...</statusdate><action>...</action>...)
    # This is the format used by ILGA FTP XML files
    actions_elem = root.find('.//actions') or root.find('.//Actions')
    if actions_elem is not None:
        current: Dict[str, Any] = {}
        for child in list(actions_elem):
            tag = (child.tag or "").lower()
            text = (child.text or "").strip()
            if not text:
                continue
            if tag in ("statusdate", "date", "actiondate"):
                current["date"] = text
            elif tag == "chamber":
                current["chamber"] = text
            elif tag in ("action", "description"):
                current["text"] = text
                actions.append(current)
                current = {}
        # If we found actions with dates, return them
        if actions and any(a.get("date") for a in actions):
            return actions
        # Otherwise reset and try structured format
        actions = []

    # Structured action elements (<Actions><Action>...)
    for action_path in ['.//Actions/Action', './/Action', './/actions/action']:
        for action in root.findall(action_path):
            action_text = _get_text(action, 'Description') or _get_text(action, 'Action') or (action.text or "")
            action_date = _get_text(action, 'Date') or _get_text(action, 'ActionDate') or ""
            action_chamber = _get_text(action, 'Chamber') or _get_text(action, 'chamber') or ""
            if action_text and action_text.strip():
                actions.append({
                    "text": action_text.strip(),
                    "date": action_date.strip(),
                    "chamber": action_chamber.strip(),
                })
        if actions:
            return actions

    return actions


def _action_names_by_chamber(actions: List[Dict[str, Any]]) -> Dict[str, set]:
    """Every "Rep. X" / "Sen. X" that ends an action (X cut at ';'), lowercased, per chamber."""
    names: Dict[str, set] = {"house": set(), "senate": set()}
    for action in actions:
        match = ACTION_NAME_PATTERN.search(_normalize_action_text(action.get("text", "")))
        if match:
            name = match.group(2).split(";")[0].strip().lower()
            names["house" if match.group(1) == "Rep" else "senate"].add(name)
    return names


def _join_hyphenated_names(pieces: List[str], known: set) -> List[str]:
    """
    Split a run of hyphen-joined pieces into names. A hyphen separates names
    ("A B-C D") but also occurs inside them ("Eva-Dina Delgado", "Diane Blair-Sherlock").
    Take the longest join that is a name from the bill's own actions; failing that,
    a one-word piece starting the run joins the next piece and a one-word piece
    after a name joins that name.
    """
    names: List[str] = []
    i = 0
    while i < len(pieces):
        for j in range(len(pieces), i, -1):
            joined = "-".join(pieces[i:j])
            if joined.lower() in known:
                names.append(joined)
                i = j
                break
        else:
            piece = pieces[i]
            one_word = " " not in piece
            if one_word and names:
                names[-1] += "-" + piece
                i += 1
            elif one_word and i == 0 and len(pieces) > 1:
                names.append(piece + "-" + pieces[1])
                i += 2
            else:
                names.append(piece)
                i += 1
    return names


def _read_sponsor_line(line: Optional[str], known: set) -> Tuple[Optional[str], List[str], List[str]]:
    """
    Read an ILGA sponsor summary line such as "Sen. A, B-C, D and E" or "(Rep. A-B)".
    The first name is the chief sponsor; for each later name the mark before it gives
    the role: "-" chief co-sponsor, ", " or " and " co-sponsor. Returns
    (chief, chief_co_sponsors, co_sponsors) in ILGA's order.
    """
    text = " ".join((line or "").split())
    text = re.sub(r"^\(|\)$", "", text).strip()
    text = re.sub(r"^(Rep|Sen)\.\s+", "", text)
    if not text:
        return None, [], []

    # parts alternates piece, mark, piece, mark, ...; group hyphen-joined pieces into runs.
    parts = SPONSOR_LINE_DELIMITER.split(text)
    runs: List[Tuple[bool, List[str]]] = []  # (is first run, pieces)
    for i in range(0, len(parts), 2):
        piece = parts[i].strip()
        if i > 0 and parts[i - 1] == "-":
            runs[-1][1].append(piece)
        else:
            runs.append((i == 0, [piece]))

    chief: Optional[str] = None
    chief_co: List[str] = []
    co: List[str] = []
    for is_first, pieces in runs:
        for k, name in enumerate(_join_hyphenated_names([p for p in pieces if p], known)):
            if NOT_PEOPLE.fullmatch(name):
                continue
            if k > 0:
                chief_co.append(name)
            elif is_first:
                chief = name
            else:
                co.append(name)
    return chief, chief_co, co


def _infer_chamber_from_name(raw_name: str) -> Optional[str]:
    """Infer chamber from title in raw name."""
    if not raw_name:
        return None
    if re.search(r'\b(Sen\.|Senator)\b', raw_name, re.IGNORECASE):
        return "senate"
    if re.search(r'\b(Rep\.|Representative)\b', raw_name, re.IGNORECASE):
        return "house"
    return None


def _coerce_json_list(value: Any) -> List[str]:
    """Coerce a stored JSON list or Python list into a list of strings."""
    if not value:
        return []
    if isinstance(value, list):
        return [v for v in value if v]
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
            if isinstance(parsed, list):
                return [v for v in parsed if v]
        except Exception:
            return []
    return []


class ILNameMatcher:
    """
    Matches sponsor names to members of one chamber: exact name, then
    first + last, then last name when it is unique in that chamber.
    """

    def __init__(self, members: List[Dict[str, Any]]):
        self.members = members
        self.lookup_exact = {}  # (chamber, normalized name) -> member
        self.lookup_simple = {}  # (chamber, "first last") -> member
        self.lookup_last = {}  # (chamber, last name) -> list of members
        self.unmatched: List[Dict[str, Any]] = []

        self._build_lookups()

    def _build_lookups(self):
        """Build multiple lookup dictionaries for matching, scoped by chamber."""
        for m in self.members:
            chamber = m.get("chamber", "")
            name = m.get("name", "")
            first = m.get("first_name", "")
            last = m.get("last_name", "")

            exact_key = normalize_name(name)
            if exact_key:
                self.lookup_exact[(chamber, exact_key)] = m

            if first and last:
                self.lookup_simple.setdefault((chamber, f"{first.lower()} {last.lower()}"), m)

            if last:
                self.lookup_last.setdefault((chamber, last.lower()), []).append(m)

    def match(self, sponsor_name: str, chamber: str) -> Optional[Dict[str, Any]]:
        """Match a sponsor name to a member of `chamber`, or None."""
        if not sponsor_name:
            return None

        exact_key = normalize_name(sponsor_name)
        if (chamber, exact_key) in self.lookup_exact:
            return self.lookup_exact[(chamber, exact_key)]

        simple_key = normalize_name_for_lookup(sponsor_name)
        if (chamber, simple_key) in self.lookup_simple:
            return self.lookup_simple[(chamber, simple_key)]

        parts = exact_key.split()
        if parts:
            candidates = self.lookup_last.get((chamber, parts[-1]), [])
            if len(candidates) == 1:
                return candidates[0]

        # No match found
        self.unmatched.append({
            "name": sponsor_name,
            "chamber": chamber,
            "normalized": exact_key,
        })
        return None


# =======================
# XML Parsing
# =======================
def _first_and_last(name: str) -> Tuple[str, str]:
    """First and last word of a full name, suffix (Jr., III, ...) dropped; ("", "") for no name."""
    parts = SUFFIX_PATTERN.sub("", name.strip()).split()
    return (parts[0], parts[-1]) if parts else ("", "")


def parse_members_xml(xml_content: str, chamber: str, ga_session: int) -> List[Dict[str, Any]]:
    """
    Parse member XML file and return list of member dicts.
    Expected structure:
    <Members>
      <Member>
        <Name>Full Name</Name>
        <FirstName>First</FirstName>
        <LastName>Last</LastName>
        <Party>D</Party>
        <District>1</District>
        ...
      </Member>
    </Members>
    """
    members = []

    try:
        root = ET.fromstring(xml_content)
    except ET.ParseError as e:
        print(f"[il_xml] Failed to parse members XML: {e}", flush=True)
        return members

    for member_elem in root.findall('.//Member'):
        name = _get_text(member_elem, 'Name') or _get_text(member_elem, 'MemberName') or ""
        first, last = _first_and_last(name)  # the 98th to 102nd GA's files give Name only
        first_name = _get_text(member_elem, 'FirstName') or first
        last_name = _get_text(member_elem, 'LastName') or last
        party = _get_text(member_elem, 'Party') or ""
        district_str = _get_text(member_elem, 'District') or "0"
        title = _get_text(member_elem, 'Title') or ""

        # Parse district number
        try:
            district = int(district_str)
        except ValueError:
            district = 0

        # Generate member ID
        member_id = f"{ga_session}-{chamber}-{district}"

        members.append({
            "member_id": member_id,
            "ga_session": ga_session,
            "chamber": chamber,
            "district": district,
            "name": name,
            "first_name": first_name,
            "last_name": last_name,
            "party": party,
            "title": title,
        })

    return members


def parse_bill_xml(xml_content: str, filename: str, ga_session: int) -> Optional[Dict[str, Any]]:
    """
    Parse bill status XML file and return bill dict.
    Expected structure varies, but typically:
    <BillStatus>
      <Synopsis>...</Synopsis>
      <PrimarySponsor>
        <Name>Rep. John Smith</Name>
      </PrimarySponsor>
      <Actions>
        <Action>
          <Date>01/15/2025</Date>
          <Description>Public Act . . . 104-0001</Description>
        </Action>
      </Actions>
    </BillStatus>
    """
    # Extract bill type and number from filename
    # Format: 10400HB0001.xml or 10400SB0001.xml
    match = re.match(r'(\d{3})00(HB|SB|HR|SR|HJR|SJR|HJRCA|SJRCA)(\d+)\.xml', filename, re.IGNORECASE)
    if not match:
        return None

    session_from_file = int(match.group(1))
    bill_type = match.group(2).lower()
    bill_number = int(match.group(3))

    try:
        root = ET.fromstring(CONTROL_CHARS.sub("", xml_content))
    except ET.ParseError as e:
        print(f"[il_xml] Failed to parse bill XML {filename}: {e}", flush=True)
        return None

    # Extract sponsor from sponsor block (fallback only)
    sponsor_name = None
    sponsor_paths = [
        './/PrimarySponsor/Name',
        './/PrimarySponsor',
        './/ChiefSponsor/Name',
        './/ChiefSponsor',
        './/Sponsor/Name',
        './/sponsor/sponsors',
        './/Sponsors/Sponsor',
    ]

    for path in sponsor_paths:
        elem = root.find(path)
        if elem is not None:
            text = elem.text
            if text and text.strip():
                # Handle comma-separated sponsors (take first)
                sponsor_name = text.strip().split(',')[0].strip()
                break

    # Extract title/synopsis
    title = _get_text(root, './/ShortTitle') or _get_text(root, './/Title') or ""
    synopsis = _get_text(root, './/Synopsis') or _get_text(root, './/Description') or ""

    # Extract actions (flat or structured) and detect Public Act
    public_act_number = None
    latest_action_text = None
    latest_action_date = None
    filing_date = None
    enactment_date = None

    actions = _parse_actions(root)
    if actions:
        for action in actions:
            action_text = action.get("text") or ""
            action_date = action.get("date") or ""

            # Track filing date (first Filed/Prefiled action)
            if filing_date is None and action_date:
                if re.search(r'\b(Filed|Prefiled)\b', action_text, re.IGNORECASE):
                    filing_date = action_date

            # Check for Public Act
            pa_match = PUBLIC_ACT_PATTERN.search(action_text)
            if pa_match:
                public_act_number = pa_match.group(1)
                enactment_date = action_date  # Date when it became a public act

            # Track latest action
            if action_text:
                latest_action_text = action_text
                latest_action_date = action_date

    # Also check lastaction element
    last_action = root.find('.//lastaction')
    if last_action is not None:
        action_text = _get_text(last_action, 'action') or ""
        if action_text:
            pa_match = PUBLIC_ACT_PATTERN.search(action_text)
            if pa_match:
                public_act_number = pa_match.group(1)
            latest_action_text = action_text
            latest_action_date = _get_text(last_action, 'statusdate') or latest_action_date

    # Sponsor roles come from ILGA's summary line: <sponsors> for the chamber of origin,
    # <altsponsors> for the second chamber. Hyphenated names are resolved with the
    # names the bill's own actions use in each chamber.
    own_line = _get_text(root, './/sponsor/sponsors')
    alt_chief_sponsor: Optional[str] = None
    alt_chief_co_sponsors: List[str] = []
    alt_co_sponsors: List[str] = []
    if own_line:
        known = _action_names_by_chamber(actions)
        own_chamber, other_chamber = ("house", "senate") if bill_type.startswith("h") else ("senate", "house")
        primary_sponsor_name, chief_co_sponsors, co_sponsors = _read_sponsor_line(own_line, known[own_chamber])
        alt_chief_sponsor, alt_chief_co_sponsors, alt_co_sponsors = _read_sponsor_line(
            _get_text(root, './/sponsor/altsponsors'), known[other_chamber]
        )
    else:
        primary_sponsor_name = _extract_primary_sponsor_from_actions(actions)
        chief_co_sponsors, co_sponsors = [], []

    if not primary_sponsor_name:
        primary_sponsor_name = sponsor_name

    bill_id = f"{ga_session}-{bill_type}-{bill_number}"

    return {
        "bill_id": bill_id,
        "ga_session": ga_session,
        "bill_type": bill_type,
        "bill_number": bill_number,
        "sponsor_name_raw": primary_sponsor_name or sponsor_name,
        "primary_sponsor_name": primary_sponsor_name,
        "chief_co_sponsors": chief_co_sponsors,
        "co_sponsors": co_sponsors,
        # Second-chamber sponsors: stored, never counted (D-001)
        "alt_chief_sponsor": alt_chief_sponsor,
        "alt_chief_co_sponsors": alt_chief_co_sponsors,
        "alt_co_sponsors": alt_co_sponsors,
        "title": title[:500] if title else None,  # Truncate long titles
        "synopsis": synopsis[:1000] if synopsis else None,  # Truncate long synopsis
        "latest_action_text": latest_action_text[:500] if latest_action_text else None,
        "latest_action_date": latest_action_date,
        "filing_date": filing_date,
        "enactment_date": enactment_date,
        "public_act_number": public_act_number,
    }


def _get_text(element, path: str) -> Optional[str]:
    """Safely get text from XML element at path."""
    if element is None:
        return None
    found = element.find(path) if path.startswith('.') else element.find(path)
    if found is not None and found.text:
        return found.text.strip()
    return None


# =======================
# Data Fetching
# =======================
class ILDataFetcher:
    """
    Reads ILGA's XML files. Every file requested from ILGA is kept under
    IL_RAW_DIR/<session>/, and stamps.json there records ILGA's timestamp for each
    kept bill file, so a bill file we hold unchanged is read from disk, not requested.
    With offline=True nothing is requested: members, the bill list and bills all come
    from the kept files. With kept_members=True a member file is read from its kept
    copy when one exists, and requested only when it does not.
    """

    def __init__(self, ga_session: int = 104, offline: bool = False, kept_members: bool = False):
        self.ga_session = ga_session
        self.session_str = str(ga_session)
        self.offline = offline
        self.kept_members = kept_members
        self.members_url = f"{IL_FTP_ROOT}/Members"
        self.bills_url = f"{IL_FTP_ROOT}/legislation/{ga_session}/BillStatus/XML"
        self.raw_dir = os.path.join(IL_RAW_DIR, str(ga_session))
        self.stamps_path = os.path.join(self.raw_dir, "stamps.json")
        self.stamps: Dict[str, str] = {}  # bill filename -> ILGA's timestamp of our kept copy
        self.stamps_changed = False
        if os.path.exists(self.stamps_path):
            with open(self.stamps_path, encoding="utf-8") as f:
                self.stamps = json.load(f)

    def _read(self, url: str, path: str, use_kept: bool = False) -> str:
        """A file's text: requested from ILGA and kept at path, or read from path when offline (or use_kept and held)."""
        if self.offline or (use_kept and os.path.exists(path)):
            with open(path, "rb") as f:
                return _decode_xml(f.read())
        raw = il_http_get(url).content
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as f:
            f.write(raw)
        return _decode_xml(raw)

    def save_stamps(self) -> None:
        """Write stamps.json if a kept bill file changed since it was last written."""
        if not self.stamps_changed:
            return
        self.stamps_changed = False
        with open(self.stamps_path, "w", encoding="utf-8") as f:
            json.dump(dict(self.stamps), f, indent=0, sort_keys=True)  # a copy: workers add entries
            f.write("\n")

    def fetch_members(self) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        """Fetch both House and Senate member XMLs."""
        house_members = []
        senate_members = []

        # Fetch House members
        house_url = f"{self.members_url}/{self.ga_session}HouseMembers.xml"
        try:
            house_xml = self._read(
                house_url, os.path.join(self.raw_dir, f"{self.ga_session}HouseMembers.xml"), self.kept_members
            )
            house_members = parse_members_xml(house_xml, "house", self.ga_session)
            print(f"[il_fetch] Fetched {len(house_members)} House members", flush=True)
        except Exception as e:
            print(f"[il_fetch] Error fetching House members: {e}", flush=True)

        # Fetch Senate members
        senate_url = f"{self.members_url}/{self.ga_session}SenateMembers.xml"
        try:
            senate_xml = self._read(
                senate_url, os.path.join(self.raw_dir, f"{self.ga_session}SenateMembers.xml"), self.kept_members
            )
            senate_members = parse_members_xml(senate_xml, "senate", self.ga_session)
            print(f"[il_fetch] Fetched {len(senate_members)} Senate members", flush=True)
        except Exception as e:
            print(f"[il_fetch] Error fetching Senate members: {e}", flush=True)

        return house_members, senate_members

    def fetch_bill_list(self) -> Dict[str, str]:
        """Get {bill XML filename: ILGA's timestamp for it} from the directory listing, HB and SB only."""
        try:
            files = self.stamps if self.offline else il_fetch_directory_listing(self.bills_url)
            # Filter to HB and SB files only (exclude amendments, resolutions, etc. for now)
            bill_files = {f: stamp for f, stamp in files.items() if BILL_FILE_PATTERN.match(f)}
            print(f"[il_fetch] Found {len(bill_files)} bill XML files", flush=True)
            return bill_files
        except Exception as e:
            print(f"[il_fetch] Error fetching bill list: {e}", flush=True)
            return {}

    def has_current(self, filename: str, stamp: str) -> bool:
        """True when our kept copy of a bill file carries ILGA's timestamp `stamp`."""
        return self.stamps.get(filename) == stamp and os.path.exists(os.path.join(self.raw_dir, "bills", filename))

    def fetch_bill(self, filename: str, stamp: str) -> Optional[Dict[str, Any]]:
        """
        Parse a single bill XML. stamp is ILGA's current timestamp for the file: our
        kept copy is used when it carries that timestamp, otherwise the file is
        requested and the kept copy replaced.
        """
        url = f"{self.bills_url}/{filename}"
        path = os.path.join(self.raw_dir, "bills", filename)
        try:
            if self.has_current(filename, stamp):
                with open(path, "rb") as f:
                    xml_content = _decode_xml(f.read())
            else:
                xml_content = self._read(url, path)
                self.stamps[filename] = stamp
                self.stamps_changed = True
            return parse_bill_xml(xml_content, filename, self.ga_session)
        except Exception as e:
            print(f"[il_fetch] Error fetching bill {filename}: {e}", flush=True)
            return None


# =======================
# Cache helpers
# =======================
def il_cache_path(ga_session: int) -> str:
    """Get cache file path for Illinois session."""
    return os.path.join(IL_CACHE_DIR, f"il_stats_{ga_session}.json")

def _remote_cache_url(base_url: str, filename: str) -> Optional[str]:
    if not base_url:
        return None
    base = base_url.strip().rstrip("/")
    if not base:
        return None
    return f"{base}/{filename}"


def _fetch_remote_cache(base_url: str, filename: str) -> Optional[Dict[str, Any]]:
    """Fetch cached JSON from a remote URL (e.g., GitHub raw)."""
    url = _remote_cache_url(base_url, filename)
    if not url:
        return None
    try:
        resp = requests.get(url, timeout=(5, 20))
        if resp.status_code != 200:
            return None
        data = resp.json()
        if isinstance(data, dict):
            return data
    except (ValueError, RequestException, Timeout, ReqConnErr):
        return None
    return None


def _il_remote_base_url() -> str:
    return (
        os.environ.get("REMOTE_IL_CACHE_BASE_URL")
        or os.environ.get("REMOTE_CACHE_BASE_URL", "")
    ).strip()


def load_il_cache(ga_session: int) -> Optional[Dict[str, Any]]:
    """Load cached Illinois stats from file or database."""
    # Try remote cache first (e.g., GitHub raw or object storage)
    remote = _fetch_remote_cache(_il_remote_base_url(), f"il_stats_{ga_session}.json")
    if remote:
        return remote

    # Try file cache first
    fp = il_cache_path(ga_session)
    if os.path.exists(fp):
        try:
            with open(fp, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass

    # Try database cache
    try:
        cached = il_db.load_il_stats_cache(ga_session)
        if cached:
            return cached
    except Exception as e:
        print(f"[il_cache] Database cache lookup failed: {e}", flush=True)

    return None


def save_il_cache(ga_session: int, data: Dict[str, Any]) -> None:
    """Save Illinois stats to both file and database cache."""
    # Save to file (atomic write)
    tmp = il_cache_path(ga_session) + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f)
    os.replace(tmp, il_cache_path(ga_session))

    # Save to database
    try:
        il_db.save_il_stats_cache(ga_session, data)
    except Exception as e:
        print(f"[il_cache] Database cache save failed: {e}", flush=True)


# =======================
# Roster: current members, former members, aliases
# =======================
ROSTER_FIELDS = ("chamber", "district", "name", "first_name", "last_name", "party", "title")


def _load_roster_overrides(ga_session: int) -> Dict[str, Any]:
    """The session's entry in the overrides file: {"aliases": {...}, "former_members": [...]}."""
    if not os.path.exists(IL_ROSTER_OVERRIDES_PATH):
        return {}
    with open(IL_ROSTER_OVERRIDES_PATH, encoding="utf-8") as f:
        return json.load(f).get(str(ga_session), {})


def _alias(name: Optional[str], aliases: Dict[str, str]) -> Optional[str]:
    """Map a name as ILGA wrote it to the member's current name. aliases is keyed by normalize_name()."""
    if not name:
        return name
    return aliases.get(normalize_name(name), name)


def _apply_aliases(bill: Dict[str, Any], aliases: Dict[str, str]) -> None:
    for field in ("primary_sponsor_name", "alt_chief_sponsor"):
        bill[field] = _alias(bill.get(field), aliases)
    for field in ("chief_co_sponsors", "co_sponsors", "alt_chief_co_sponsors", "alt_co_sponsors"):
        bill[field] = [_alias(name, aliases) for name in bill.get(field) or []]


def _slug(name: str) -> str:
    return re.sub(r"[^\w]+", "-", name.lower()).strip("-")


def _build_roster(
    ga_session: int,
    current: List[Dict[str, Any]],
    seeded_former: List[Dict[str, Any]],
    stored: List[Dict[str, Any]],
    aliases: Dict[str, str],
) -> List[Dict[str, Any]]:
    """
    Current members plus former members: those seeded in the overrides file, and any
    stored legislator (former or not) who no longer holds a seat, keeping the stored
    party and district. A seeded entry wins over a stored one with the same chamber and
    name. Former ids are {session}-{chamber}-former-{slug}.

    "Still a current member" is decided by seat, not spelling (ILGA respells sitting
    members, e.g. "Dan Ugaste" -> "Daniel J. Ugaste"): the name, after alias mapping,
    matched within its chamber against the current roster must resolve to a member in
    the same district. A seeded entry is dropped only when its exact name holds that
    seat, so a namesake successor (Scott M. -> Stacy M. Bennett) does not swallow it.
    """
    current_matcher = ILNameMatcher(current)

    def holds_seat(member: Dict[str, Any], exact: bool = False) -> bool:
        name = _alias(member["name"], aliases)
        if exact:
            match = current_matcher.lookup_exact.get((member["chamber"], normalize_name(name)))
        else:
            match = current_matcher.match(name, member["chamber"])
        return match is not None and match["district"] == member["district"]

    roster = [dict(m, is_former=False) for m in current]
    stored_former_ids = {m["member_id"] for m in stored if m.get("is_former")}

    seeded = []
    for m in seeded_former:
        first, last = _first_and_last(m["name"])
        seeded.append(dict(m, first_name=first, last_name=last, title=None))

    taken = set()  # (chamber, name) of former entries already added
    for is_seeded, m in [(True, m) for m in seeded] + [(False, m) for m in stored]:
        key = (m["chamber"], normalize_name(_alias(m["name"], aliases)))
        if key in taken or holds_seat(m, exact=is_seeded):
            continue
        taken.add(key)
        former = {field: m.get(field) for field in ROSTER_FIELDS}
        former.update(
            member_id=f"{ga_session}-{m['chamber']}-former-{_slug(m['name'])}",
            ga_session=ga_session,
            is_former=True,
        )
        if former["member_id"] not in stored_former_ids:
            print(f"[il_build] Now former: {m['name']} ({m['chamber']} {m['district']})", flush=True)
        roster.append(former)
    return roster


def _roster_signature(members: List[Dict[str, Any]]) -> Dict[str, tuple]:
    return {
        m["member_id"]: tuple(m.get(field) for field in ROSTER_FIELDS) + (bool(m.get("is_former")),)
        for m in members
    }


# =======================
# Stats
# =======================
def _bill_chamber(bill: Dict[str, Any]) -> str:
    return "house" if (bill.get("bill_type") or "").lower().startswith("h") else "senate"


def _bill_id_for_file(filename: str, ga_session: int) -> str:
    match = BILL_FILE_PATTERN.match(filename)
    return f"{ga_session}-{match.group(2).lower()}-{int(match.group(3))}"


def _resolve_sponsor_id(bill: Dict[str, Any], matcher: ILNameMatcher) -> Optional[str]:
    """The primary sponsor's member id, matched in the bill's own chamber (HB House, SB Senate)."""
    member = matcher.match(bill.get("primary_sponsor_name") or bill.get("sponsor_name_raw"), _bill_chamber(bill))
    return member["member_id"] if member else None


def compute_il_stats(
    ga_session: int,
    bills: List[Dict[str, Any]],
    roster: List[Dict[str, Any]],
    matcher: ILNameMatcher,
    current_member_count: int,
) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
    """
    Stats for a session from its stored bills (sponsor_member_id already resolved) and
    roster. Every roster member gets a row. Second-chamber sponsors are never counted
    (D-001). Returns (stats, laws).
    """
    by_member = {m["member_id"]: _create_member_stats_record(m) for m in roster}
    laws: List[Dict[str, Any]] = []
    unmatched_count = 0

    bills = sorted(bills, key=lambda b: (b.get("bill_type") or "", b.get("bill_number") or 0))
    for bill in bills:
        chamber = _bill_chamber(bill)
        public_act = bill.get("public_act_number")
        if public_act:
            laws.append({
                "public_act_number": public_act,
                "bill_id": bill["bill_id"],
                "sponsor_member_id": bill.get("sponsor_member_id"),
            })

        sponsor = by_member.get(bill.get("sponsor_member_id"))
        if sponsor is None:
            unmatched_count += 1
        else:
            sponsor["sponsored_total"] += 1
            sponsor["primary_sponsor_total"] += 1
            if public_act:
                sponsor["enacted_total"] += 1
                sponsor["public_act_numbers"].append(public_act)

        for field, total in (("chief_co_sponsors", "chief_co_sponsor_total"), ("co_sponsors", "co_sponsor_total")):
            for name in _coerce_json_list(bill.get(field)):
                member = matcher.match(name, chamber)
                if member:
                    by_member[member["member_id"]][total] += 1
                else:
                    unmatched_count += 1

    _calculate_advanced_metrics(by_member, bills, roster, matcher)

    rows = sorted(by_member.values(), key=lambda r: (-r["sponsored_total"], r["sponsorName"] or "", r["memberId"]))
    years = SESSION_YEARS.get(ga_session, f"{ga_session}")
    stats = {
        "ga_session": ga_session,
        "years": years,
        "generated_at": int(time.time()),
        "rows": rows,
        "summary": {
            "total_legislators": current_member_count,
            "total_bills": len(bills),
            "total_laws": len(laws),
        },
        "unmatched_sponsors": unmatched_count,
        "note": f"Data from Illinois General Assembly FTP XML files for the {ga_session}th GA ({years}).",
    }
    return stats, laws


def _without_generated_at(stats: Dict[str, Any]) -> Dict[str, Any]:
    return {k: v for k, v in stats.items() if k != "generated_at"}


# =======================
# Refresh cycle
# =======================
def _fetch_and_store_bills(
    ga_session: int,
    fetcher: "ILDataFetcher",
    filenames: List[str],
    listing: Dict[str, str],
    aliases: Dict[str, str],
    matcher: ILNameMatcher,
) -> int:
    """
    Fetch, parse and store bill files, replacing each whole row. A file that fails stays
    stale. After IL_MAX_FAILED_IN_A_ROW failures in a row no further file is requested:
    what arrived is stored, then the run raises.
    """
    print(f"[il_build] Fetching {len(filenames)} new or changed bill files", flush=True)
    stored, failed = 0, 0
    in_a_row, skipped = 0, 0
    batch: List[Dict[str, Any]] = []

    def fetch(filename: str) -> Optional[Dict[str, Any]]:
        # Counted in the worker, so a queued file is never requested once the limit is reached.
        nonlocal in_a_row, skipped
        if in_a_row >= IL_MAX_FAILED_IN_A_ROW:
            skipped += 1
            return None
        bill = fetcher.fetch_bill(filename, listing[filename])
        in_a_row = 0 if bill else in_a_row + 1
        return bill

    with ThreadPoolExecutor(max_workers=IL_MAX_WORKERS) as pool:
        futures = {pool.submit(fetch, f): f for f in filenames}
        for fut in as_completed(futures):
            bill = fut.result()
            if not bill:
                failed += 1
                continue
            _apply_aliases(bill, aliases)
            bill["source_modified"] = listing[futures[fut]]
            bill["sponsor_member_id"] = _resolve_sponsor_id(bill, matcher)
            batch.append(bill)
            if len(batch) >= 100:  # store as we go so a long run keeps its progress
                il_db.save_il_bills_batch(ga_session, batch)
                fetcher.save_stamps()
                stored += len(batch)
                batch = []
    if batch:
        il_db.save_il_bills_batch(ga_session, batch)
        stored += len(batch)
    fetcher.save_stamps()
    failed -= skipped  # a skipped file was never requested
    print(f"[il_build] Stored {stored} bills, {failed} failed (left stale for the next run)", flush=True)
    if skipped or in_a_row >= IL_MAX_FAILED_IN_A_ROW:
        raise RuntimeError(
            f"IL GA {ga_session}: {IL_MAX_FAILED_IN_A_ROW} bill files in a row failed; stopped, {skipped} files not tried"
        )
    return stored


def build_il_stats(
    ga_session: int, incremental: bool = True, offline: bool = False, kept_members: bool = False
) -> Dict[str, Any]:
    """
    Refresh one GA session from ILGA, store it and return its stats.

    Processes only bill files whose listing timestamp differs from the stored one (every
    file when incremental=False), requesting at most IL_MAX_FETCH_PER_RUN from ILGA per
    run (0 = no cap).
    Writes nothing, and returns the stored stats, when nothing changed.

    A bill file is requested from ILGA only when our kept copy (IL_RAW_DIR) is missing
    or older than ILGA's; incremental=False therefore re-parses kept files. With
    offline=True no request is made at all, and the run refuses to start if a kept
    file is older than the version the database already holds. With kept_members=True
    a member file already kept is read from disk instead of requested (a finished session).
    """
    print(f"[il_build] Starting refresh for IL GA session {ga_session} (incremental={incremental})", flush=True)
    fetcher = ILDataFetcher(ga_session, offline=offline, kept_members=kept_members)

    # 1. Members. Refuse to run on a broken member file, before any write.
    house_members, senate_members = fetcher.fetch_members()
    if not house_members or not senate_members:
        raise RuntimeError(
            f"IL GA {ga_session}: a member file has no members "
            f"(house={len(house_members)}, senate={len(senate_members)}); nothing written"
        )

    # 2. Bill files and ILGA's timestamp for each
    listing = fetcher.fetch_bill_list()
    if not listing:
        raise RuntimeError(f"No bill files found for IL GA session {ga_session}")

    # 3. Roster: current members plus former members
    overrides = _load_roster_overrides(ga_session)
    aliases = {normalize_name(k): v for k, v in (overrides.get("aliases") or {}).items()}
    stored_roster = il_db.get_il_legislators_by_session(ga_session)
    roster = _build_roster(
        ga_session, house_members + senate_members, overrides.get("former_members") or [], stored_roster, aliases
    )
    matcher = ILNameMatcher(roster)

    # 4. Files to fetch: changed or not stored, sorted, capped
    stored_stamps = {b["bill_id"]: b.get("source_modified") for b in il_db.get_all_bills_for_session(ga_session)}
    if offline:  # kept files are local; the database may have moved on (the nightly job) since they were kept
        behind = [f for f, stamp in listing.items() if stored_stamps.get(_bill_id_for_file(f, ga_session)) not in (None, stamp)]
        if behind:
            raise RuntimeError(
                f"IL GA {ga_session}: {len(behind)} kept bill files are older than the database "
                f"(first: {behind[0]}); run without --offline to request them; nothing written"
            )
    if not incremental:
        il_db.clear_il_source_modified(ga_session)
        stored_stamps = {}
    stale = sorted(f for f, stamp in listing.items() if stored_stamps.get(_bill_id_for_file(f, ga_session)) != stamp)
    print(f"[il_build] {len(listing)} bill files listed, {len(stale)} new or changed", flush=True)
    if IL_MAX_FETCH_PER_RUN > 0:  # the cap is on requests to ILGA, not on re-parsing kept files
        to_request = [f for f in stale if not fetcher.has_current(f, listing[f])]
        deferred = set(to_request[IL_MAX_FETCH_PER_RUN:])
        stale = [f for f in stale if f not in deferred]

    # 5. Fetch, parse, map aliases, store
    stored_count = _fetch_and_store_bills(ga_session, fetcher, stale, listing, aliases, matcher)

    # 6. Resolve the primary sponsor of every stored bill
    bills = il_db.get_all_bills_for_session(ga_session)
    sponsor_updates = []
    for bill in bills:
        member_id = _resolve_sponsor_id(bill, matcher)
        if member_id != bill.get("sponsor_member_id"):
            sponsor_updates.append((member_id, bill["bill_id"]))
            bill["sponsor_member_id"] = member_id

    # 7. Stats from stored bills and the roster
    stats, laws = compute_il_stats(ga_session, bills, roster, matcher, len(house_members) + len(senate_members))
    unmatched = {(u["chamber"], u["normalized"]): u["name"] for u in matcher.unmatched}  # one line a name
    for (chamber, _), name in sorted(unmatched.items()):
        print(f"[il_build] Unmatched: {chamber} | {name}", flush=True)

    # 8. Persist only what changed
    stored_stats = il_db.load_il_stats_cache(ga_session)
    if (
        stored_count == 0
        and not sponsor_updates
        and _roster_signature(roster) == _roster_signature(stored_roster)
        and stored_stats is not None
        and _without_generated_at(stored_stats) == _without_generated_at(stats)
        and os.path.exists(il_cache_path(ga_session))
    ):
        print(f"[il_build] Nothing changed for IL session {ga_session}; nothing written", flush=True)
        return stored_stats

    if sponsor_updates:
        il_db.update_il_bill_sponsors(sponsor_updates)
    il_db.replace_il_legislators(ga_session, roster)
    il_db.replace_il_laws(ga_session, laws)
    save_il_cache(ga_session, stats)
    print(
        f"[il_build] Final: {len(roster)} legislators ({len(roster) - len(house_members) - len(senate_members)} former), "
        f"{len(bills)} bills ({stored_count} fetched), {len(laws)} laws, {stats['unmatched_sponsors']} unmatched sponsor names",
        flush=True,
    )
    return stats


# =======================
# Background refresh
# =======================
def do_il_background_refresh(ga_session: int, incremental: bool = True):
    """Run Illinois stats refresh in background, updating status."""
    global _il_refresh_status
    _il_refresh_status[ga_session] = {"status": "running", "started_at": int(time.time()), "incremental": incremental}
    try:
        stats = build_il_stats(ga_session, incremental=incremental)
        _il_refresh_status[ga_session] = {
            "status": "completed",
            "completed_at": int(time.time()),
            "summary": stats.get("summary", {}),
        }
    except Exception as e:
        _il_refresh_status[ga_session] = {
            "status": "error",
            "error": str(e),
            "completed_at": int(time.time()),
        }


def get_il_refresh_status(ga_session: int) -> Dict[str, Any]:
    """Get the current refresh status for an Illinois session."""
    return _il_refresh_status.get(ga_session, {"status": "none"})


def get_session_years(ga_session: int) -> str:
    """Get the years for a GA session."""
    return SESSION_YEARS.get(ga_session, str(ga_session))


def get_available_sessions() -> List[Dict[str, Any]]:
    """Return list of available IL GA sessions."""
    return [
        {"session": 104, "years": "2025-2026", "current": True},
        {"session": 103, "years": "2023-2024", "current": False},
        {"session": 102, "years": "2021-2022", "current": False},
        {"session": 101, "years": "2019-2020", "current": False},
        {"session": 100, "years": "2017-2018", "current": False},
        {"session": 99, "years": "2015-2016", "current": False},
        {"session": 98, "years": "2013-2014", "current": False},
    ]
