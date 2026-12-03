"""
U.S. Congress statistics module.
Builds per-member sponsorship counts for one Congress from GovInfo's BILLSTATUS
bulk zips, checks them, and writes the stats file the site serves.

No database: the result is one committed file per Congress,
cache/congress/stats_<N>.json, with a verification record (D-045).
"""
import os
import re
import json
import time
import threading
import zipfile
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone

import requests

# =======================
# Config
# =======================
_BACKEND_DIR = os.path.dirname(os.path.abspath(__file__))
_REPO_ROOT = os.path.dirname(_BACKEND_DIR)

GOVINFO_BULK = "https://www.govinfo.gov/bulkdata"
CONGRESS_CACHE_DIR = os.environ.get("CONGRESS_CACHE_DIR", os.path.join(_REPO_ROOT, "cache", "congress"))
# GovInfo's zips and listings, kept on disk (ignored by git) so a zip we hold unchanged is never requested again (D-044).
GOVINFO_RAW_DIR = os.environ.get("GOVINFO_RAW_DIR", os.path.join(_REPO_ROOT, "data", "govinfo"))
# GovInfo's robots.txt sets no crawl delay; we still send one request at a time, 2 s apart (D-044).
GOVINFO_REQUEST_DELAY = float(os.environ.get("GOVINFO_REQUEST_DELAY", "2"))

# House and Senate bills and joint resolutions; simple and concurrent resolutions are not counted (D-040).
COUNTED_TYPES = ("hr", "s", "hjres", "sjres")

# "Became Public Law No: 119-32." (logged twice, codes E40000 and 36000) or "Became Private Law No: ..."
BECAME_LAW_PATTERN = re.compile(r"Became (Public|Private) Law No:\s*(\d+-\d+)")
# GovInfo's formattedLastModifiedTime, e.g. "01-Dec-2026 12:31"
GOVINFO_TIME_FORMAT = "%d-%b-%Y %H:%M"


class CongressBuildError(RuntimeError):
    """A build check failed, or the kept files cannot support the build. Nothing was written."""


class CongressNotReady(CongressBuildError):
    """A Congress with no stats file yet that GovInfo does not serve in full: a type folder or its zip is missing (D-061)."""


def _now() -> datetime:
    """Every timestamp this module writes comes from here (tests move it)."""
    return datetime.now(timezone.utc)


def _iso(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def congress_cache_path(congress: int) -> str:
    return os.path.join(CONGRESS_CACHE_DIR, f"stats_{congress}.json")


# =======================
# HTTP helper
# =======================
_govinfo_pace_lock = threading.Lock()
_govinfo_last_response_at = None


def govinfo_get(url: str, headers=None, timeout=(15, 120)) -> requests.Response:
    """
    The one door for requests to GovInfo: one at a time, held until GOVINFO_REQUEST_DELAY
    has passed since the last response. Raises on a failed request (never an empty answer).
    """
    global _govinfo_last_response_at
    with _govinfo_pace_lock:
        if _govinfo_last_response_at is not None:
            wait = _govinfo_last_response_at + float(GOVINFO_REQUEST_DELAY) - time.monotonic()
            if wait > 0:
                time.sleep(wait)
        print(f"[govinfo] GET {url}", flush=True)
        try:
            resp = requests.get(url, headers=headers, timeout=timeout)
        finally:
            _govinfo_last_response_at = time.monotonic()
    resp.raise_for_status()
    return resp


def newest_congresses(count: int) -> list:
    """The `count` highest-numbered Congresses GovInfo's BILLSTATUS folder lists, newest first (D-047, D-061)."""
    listing = json.loads(govinfo_get(f"{GOVINFO_BULK}/json/BILLSTATUS", headers={"Accept": "application/json"}).content)
    numbers = [
        int(e["justFileName"]) for e in listing.get("files", [])
        if e.get("folder") and (e.get("justFileName") or "").isdigit()
    ]
    if not numbers:
        # A listing that names no Congress means GovInfo changed its shape; checking nothing is not a success.
        raise CongressBuildError("GovInfo's BILLSTATUS listing names no Congress folder")
    return sorted(numbers, reverse=True)[:count]


# =======================
# Parsing one BILLSTATUS file
# =======================
def _text(element, tag: str) -> str:
    return (element.findtext(tag) or "").strip()


def _person(item) -> dict:
    return {
        "bioguide_id": _text(item, "bioguideId"),
        "name": _text(item, "fullName"),
        "party": _text(item, "party"),
        "state": _text(item, "state"),
    }


def parse_bill_status(raw: bytes) -> dict:
    """
    One bill from a BILLSTATUS file. Reads only direct children of <bill>: amendments
    carry their own <sponsors>, <cosponsors> and <actions>, which are not the bill's.
    """
    bill = ET.fromstring(raw).find("bill")

    sponsor = None
    for item in bill.findall("sponsors/item"):
        if _text(item, "bioguideId"):
            sponsor = dict(_person(item), by_request=_text(item, "isByRequest") == "Y")
            break

    # Active cosponsors once each, in file order; a member who withdrew and signed on
    # again is placed by the entry that still stands. Never the bill's own sponsor.
    cosponsors = {}
    for item in bill.findall("cosponsors/item"):
        who = _text(item, "bioguideId")
        if not who or _text(item, "sponsorshipWithdrawnDate") or (sponsor and who == sponsor["bioguide_id"]):
            continue
        original = _text(item, "isOriginalCosponsor").lower() == "true"
        if who in cosponsors:
            cosponsors[who]["original"] = cosponsors[who]["original"] or original
        else:
            cosponsors[who] = dict(_person(item), original=original)

    congress = int(_text(bill, "congress"))
    became = {}  # ("Public" | "Private", "119-32") -> action date
    signed = None  # date of the first "Signed by President." action
    for item in bill.findall("actions/item"):
        text = _text(item, "text")
        m = BECAME_LAW_PATTERN.search(text)
        if m:
            became.setdefault((m.group(1), m.group(2)), _text(item, "actionDate"))
        elif text == "Signed by President." and signed is None:
            signed = _text(item, "actionDate")
    # A law counts only when the file names it twice, in <laws> and in a "Became ... Law No:"
    # action (D-053). In a file with no "Became ... Law No:" action at all, a "Signed by
    # President." action is the second evidence for a <laws> entry numbered for the bill's
    # own Congress, dated by the signing (D-056). A law named by only one is set aside, for the record.
    if became:
        signed = None
    laws, laws_set_aside, entered = [], [], set()
    for item in bill.findall("laws/item"):
        law_type, number = _text(item, "type"), _text(item, "number")
        key = (law_type.split(" ")[0], number)
        entered.add(key)
        if key in became:
            laws.append({"type": law_type, "number": number, "date": became[key]})
        elif signed and number.split("-")[0] == str(congress):
            laws.append({"type": law_type, "number": number, "date": signed})
        else:
            laws_set_aside.append({"type": law_type, "number": number})
    for kind, number in became:
        if (kind, number) not in entered:
            laws_set_aside.append({"type": f"{kind} Law", "number": number})

    return {
        "congress": congress,
        # Files still in GovInfo's 1.0.0 layout say <billType> and <billNumber> (D-058).
        "type": (_text(bill, "type") or _text(bill, "billType")).lower(),
        "number": int(_text(bill, "number") or _text(bill, "billNumber")),
        "introduced_date": _text(bill, "introducedDate"),
        "sponsor": sponsor,
        "cosponsors": list(cosponsors.values()),
        "laws": laws,
        "laws_set_aside": laws_set_aside,
    }


# =======================
# Kept files
# =======================
def _zip_name(congress: int, bill_type: str) -> str:
    return f"BILLSTATUS-{congress}-{bill_type}.zip"


def _bill_file_pattern(congress: int, bill_type: str):
    return re.compile(rf"BILLSTATUS-{congress}{bill_type}\d+\.xml")


def _read_json(path: str):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def _write_atomic(path: str, data: bytes) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "wb") as f:
        f.write(data)
    os.replace(tmp, path)


def _write_json(path: str, data) -> None:
    _write_atomic(path, json.dumps(data, indent=1).encode("utf-8"))


def _listed_files(listing: dict, congress: int, bill_type: str) -> list:
    """Bill file names the listing names, sorted (the zip's own entry left out)."""
    pattern = _bill_file_pattern(congress, bill_type)
    return sorted(
        e.get("justFileName") for e in listing.get("files", []) if pattern.fullmatch(e.get("justFileName") or "")
    )


def _zip_entry(listing: dict, congress: int, bill_type: str) -> dict:
    for entry in listing.get("files", []):
        if entry.get("justFileName") == _zip_name(congress, bill_type):
            return entry
    raise CongressBuildError(f"GovInfo's {bill_type} listing for Congress {congress} names no {_zip_name(congress, bill_type)}")


def _govinfo_time(text: str) -> datetime:
    return datetime.strptime(text, GOVINFO_TIME_FORMAT)


def _kept_listings(congress: int, folder: str, stamps: dict, previous) -> dict:
    """--offline: the listings kept beside the zips. Refuses when something is missing or older than the stats file."""
    listings = {}
    for bill_type in COUNTED_TYPES:
        listing_path = os.path.join(folder, f"listing-{bill_type}.json")
        zip_name = _zip_name(congress, bill_type)
        if not (os.path.exists(listing_path) and os.path.exists(os.path.join(folder, zip_name)) and zip_name in stamps):
            raise CongressBuildError(
                f"--offline: no kept {bill_type} zip and listing for Congress {congress} in {folder}; run without --offline first"
            )
        with open(listing_path, "rb") as f:
            listings[bill_type] = f.read()
        built_from = ((previous or {}).get("verification", {}).get("types", {}).get(bill_type) or {}).get("zip_modified")
        if built_from and _govinfo_time(stamps[zip_name]) < _govinfo_time(built_from):
            raise CongressBuildError(
                f"--offline: kept {zip_name} ({stamps[zip_name]}) is older than the one the stats file "
                f"was built from ({built_from}); run without --offline to fetch it"
            )
    if "listings_read_at" not in stamps:
        raise CongressBuildError(f"--offline: {folder}/stamps.json does not say when the listings were read")
    return listings


# =======================
# Build
# =======================
def _new_row() -> dict:
    return {
        "sponsored_total": 0, "primary_sponsor_total": 0,
        "cosponsor_total": 0, "original_cosponsor_total": 0,
        "enacted_total": 0, "public_law_count": 0, "private_law_count": 0,
    }


def _tally(congress: int, folder: str, listings: dict, zip_stamps: dict, verified_at: str) -> dict:
    """Parse every bill file in the kept zips, count, run the checks. Raises CongressBuildError on a failed check."""
    rows = {}           # (bioguide id, chamber) -> counts
    latest = {}         # (bioguide id, chamber) -> (recency key, person) of the member's most recent bill
    seen_as = {}        # bioguide id -> {(party, state)}
    summary = dict.fromkeys(("total_bills", "total_laws", "public_laws", "private_laws", "bills_without_sponsor",
                             "laws_without_sponsor"), 0)
    types, problems = {}, []
    confirmed = set()   # (Public | Private, number) of every law counted, on any bill
    set_aside = []      # laws a file names without the second evidence (D-053, D-056)

    for bill_type in COUNTED_TYPES:
        pattern = _bill_file_pattern(congress, bill_type)
        listed = _listed_files(listings[bill_type], congress, bill_type)
        parsed = []
        # One bill file at a time; only the counts are kept.
        with zipfile.ZipFile(os.path.join(folder, _zip_name(congress, bill_type))) as z:
            for member in z.namelist():
                name = os.path.basename(member)
                if not pattern.fullmatch(name):
                    continue
                parsed.append(name)
                bill = parse_bill_status(z.read(member))
                chamber = "House" if bill["type"].startswith("h") else "Senate"
                recency = (bill["introduced_date"], bill["type"], bill["number"])
                kinds = {law["type"].split(" ")[0] for law in bill["laws"]}
                confirmed.update((law["type"].split(" ")[0], law["number"]) for law in bill["laws"])
                set_aside.extend(
                    {"bill": f"{bill['type']}{bill['number']}", "type": law["type"], "number": law["number"]}
                    for law in bill["laws_set_aside"]
                )

                summary["total_bills"] += 1
                if kinds:
                    summary["total_laws"] += 1
                    summary["public_laws"] += "Public" in kinds
                    summary["private_laws"] += "Private" in kinds

                sponsor = bill["sponsor"]
                if sponsor is None:
                    summary["bills_without_sponsor"] += 1
                    summary["laws_without_sponsor"] += bool(kinds)  # counted as a law, on nobody's row (D-055)
                else:
                    row = rows.setdefault((sponsor["bioguide_id"], chamber), _new_row())
                    row["sponsored_total"] += 1
                    row["primary_sponsor_total"] += 1
                    if kinds:
                        row["enacted_total"] += 1
                        row["public_law_count"] += "Public" in kinds
                        row["private_law_count"] += "Private" in kinds
                for c in bill["cosponsors"]:
                    row = rows.setdefault((c["bioguide_id"], chamber), _new_row())
                    row["cosponsor_total"] += 1
                    row["original_cosponsor_total"] += c["original"]

                for person in ([sponsor] if sponsor else []) + bill["cosponsors"]:
                    key = (person["bioguide_id"], chamber)
                    if key not in latest or recency > latest[key][0]:
                        latest[key] = (recency, person)
                    seen_as.setdefault(person["bioguide_id"], set()).add((person["party"], person["state"]))

        parsed.sort()
        types[bill_type] = {"listed": len(listed), "parsed": len(parsed), "zip_modified": zip_stamps[bill_type]}
        if parsed != listed:
            problems.append(
                f"{bill_type}: listing names {len(listed)} files, zip holds {len(parsed)}; "
                f"only in listing {sorted(set(listed) - set(parsed))[:5]}, only in zip {sorted(set(parsed) - set(listed))[:5]}"
                + (" (a file appears twice in the zip)" if len(set(parsed)) != len(parsed) else "")
            )

    out_rows = []
    for (bioguide, chamber), counts in sorted(rows.items()):
        person = latest[(bioguide, chamber)][1]
        out_rows.append(dict(
            {"bioguideId": bioguide, "sponsorName": person["name"], "party": person["party"],
             "state": person["state"], "chamber": chamber},
            **counts,
        ))
    summary["total_legislators"] = len({bioguide for bioguide, _ in rows})  # people, not rows (D-051)

    sponsored = sum(r["sponsored_total"] for r in out_rows)
    enacted = sum(r["enacted_total"] for r in out_rows)
    # The page writes these fields into HTML and the nightly job ships GovInfo's text unread (D-062).
    marked_up = sorted({r["bioguideId"] for r in out_rows
                        if any(c in r[f] for f in ("bioguideId", "sponsorName", "party", "state") for c in "<>")})
    # A law of this Congress set aside on one bill must be counted on another, or a law may be missing
    # from the count. One numbered for another Congress cannot be this Congress's law (D-057).
    unconfirmed = sorted({law["number"] for law in set_aside
                          if law["number"].split("-")[0] == str(congress)
                          and (law["type"].split(" ")[0], law["number"]) not in confirmed})
    checks = {
        "files_match_listing": not problems,
        "sponsored_add_up": sponsored + summary["bills_without_sponsor"] == summary["total_bills"],
        "enacted_add_up": enacted + summary["laws_without_sponsor"] == summary["total_laws"],
        "laws_confirmed": not unconfirmed,
        "no_markup": not marked_up,
    }
    if unconfirmed:
        problems.append(f"laws named only once and counted on no bill: {', '.join(unconfirmed)}")
    if marked_up:
        problems.append(f"< or > in the text of members {', '.join(marked_up)}")
    if not checks["sponsored_add_up"]:
        problems.append(f"sum(sponsored) {sponsored} + {summary['bills_without_sponsor']} without a sponsor "
                        f"!= total_bills {summary['total_bills']}")
    if not checks["enacted_add_up"]:
        problems.append(f"sum(enacted) {enacted} + {summary['laws_without_sponsor']} without a sponsor "
                        f"!= total_laws {summary['total_laws']}")
    if problems:
        raise CongressBuildError(f"Congress {congress}: check failed, nothing written: " + "; ".join(problems))

    return {
        "congress": congress,
        "generated_at": int(_now().timestamp()),
        "rows": out_rows,
        "summary": summary,
        "verification": {
            "complete": True,
            "verified_at": verified_at,
            "types": types,
            "checks": checks,
            "laws_set_aside": sorted(set_aside, key=lambda law: (law["bill"], law["type"], law["number"])),
            # Members whose party or state differs between bill files; the row takes the most recent bill's.
            "member_conflicts": [
                {"bioguideId": bioguide, "seen_as": [f"{party}-{state}" for party, state in sorted(pairs)]}
                for bioguide, pairs in sorted(seen_as.items()) if len(pairs) > 1
            ],
        },
    }


def build_congress_stats(congress: int, offline: bool = False) -> dict:
    """
    Check GovInfo's four listings for this Congress and write cache/congress/stats_<N>.json.

    A zip is requested only when a rebuild is needed (a zip's timestamp differs from the
    stats file's, or there is no stats file) and the kept copy is missing or differs.
    When nothing changed, only verification.verified_at moves (D-049). offline=True
    requests nothing and rebuilds from the kept zips and listings (D-052).
    """
    folder = os.path.join(GOVINFO_RAW_DIR, str(congress))
    stamps_path = os.path.join(folder, "stamps.json")
    stats_path = congress_cache_path(congress)
    previous = _read_json(stats_path) if os.path.exists(stats_path) else None
    stamps = _read_json(stamps_path) if os.path.exists(stamps_path) else {}

    if offline:
        raw_listings = _kept_listings(congress, folder, stamps, previous)
        verified_at = stamps["listings_read_at"]
    else:
        verified_at = _iso(_now())
        raw_listings = {}
        for bill_type in COUNTED_TYPES:
            try:
                raw_listings[bill_type] = govinfo_get(
                    f"{GOVINFO_BULK}/json/BILLSTATUS/{congress}/{bill_type}", headers={"Accept": "application/json"}
                ).content
            except requests.exceptions.HTTPError as e:
                # A new Congress whose type folder GovInfo has not made yet is not ready; for one
                # already built the 404 stays an error (D-061).
                if previous is None and e.response is not None and e.response.status_code == 404:
                    raise CongressNotReady(f"GovInfo has no {bill_type} folder for Congress {congress} yet") from e
                raise
    listings = {bill_type: json.loads(raw) for bill_type, raw in raw_listings.items()}
    try:
        zip_entries = {bill_type: _zip_entry(listings[bill_type], congress, bill_type) for bill_type in COUNTED_TYPES}
    except CongressBuildError as e:
        # Likewise a new Congress whose listing names no zip yet (D-061).
        if offline or previous is not None:
            raise
        raise CongressNotReady(str(e)) from e
    zip_stamps = {bill_type: entry.get("formattedLastModifiedTime") for bill_type, entry in zip_entries.items()}

    if not offline:
        built_from = ((previous or {}).get("verification") or {}).get("types") or {}
        if previous and all(
            (built_from.get(t) or {}).get("zip_modified") == zip_stamps[t]
            and (built_from.get(t) or {}).get("listed") == len(_listed_files(listings[t], congress, t))
            for t in COUNTED_TYPES
        ):
            # Quiet night: GovInfo's zips and file counts still match the stats file. Record the check, rebuild nothing.
            previous["verification"]["verified_at"] = verified_at
            _write_json(stats_path, previous)
            return previous

        # A zip's address comes from GovInfo's listing; one outside GovInfo's bulk data folder is refused (D-062).
        for bill_type, entry in zip_entries.items():
            if not (entry.get("link") or "").startswith(GOVINFO_BULK + "/"):
                raise CongressBuildError(f"GovInfo's {bill_type} listing for Congress {congress} points its zip "
                                         f"outside {GOVINFO_BULK}/: {entry.get('link')!r}")
        for bill_type in COUNTED_TYPES:
            zip_name = _zip_name(congress, bill_type)
            if stamps.get(zip_name) != zip_stamps[bill_type] or not os.path.exists(os.path.join(folder, zip_name)):
                _write_atomic(os.path.join(folder, zip_name), govinfo_get(zip_entries[bill_type]["link"]).content)
                stamps[zip_name] = zip_stamps[bill_type]
                _write_json(stamps_path, stamps)
        # Every kept zip now matches its listing: keep the listings as served, for the checker and --offline.
        for bill_type in COUNTED_TYPES:
            _write_atomic(os.path.join(folder, f"listing-{bill_type}.json"), raw_listings[bill_type])
        stamps["listings_read_at"] = verified_at
        _write_json(stamps_path, stamps)

    stats = _tally(congress, folder, listings, zip_stamps, verified_at)
    _write_json(stats_path, stats)
    return stats


# =======================
# Reading the committed files (the web routes)
# =======================
# The newest Congress is re-checked nightly; its check older than this is shown as a warning (D-042).
STALE_AFTER = timedelta(hours=36)


def verified_stats(congress: int):
    """The committed stats file for one Congress, or None unless it passed its checks (D-048)."""
    path = congress_cache_path(congress)
    if not os.path.exists(path):
        return None
    stats = _read_json(path)
    return stats if (stats.get("verification") or {}).get("complete") is True else None


def verified_congresses() -> list:
    """Congresses with a verified stats file, newest first. Only the newest can be stale (D-042)."""
    if not os.path.isdir(CONGRESS_CACHE_DIR):
        return []
    found = []
    for name in os.listdir(CONGRESS_CACHE_DIR):
        match = re.fullmatch(r"stats_(\d+)\.json", name)
        stats = verified_stats(int(match.group(1))) if match else None
        if stats:
            found.append({"congress": int(match.group(1)), "verified_at": stats["verification"]["verified_at"], "stale": False})
    found.sort(key=lambda item: item["congress"], reverse=True)
    if found:
        verified = datetime.strptime(found[0]["verified_at"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        found[0]["stale"] = _now() - verified > STALE_AFTER
    return found
