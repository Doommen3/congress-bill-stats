"""
Checks for one loaded Illinois General Assembly session: the data checks of step B3 in
.claude/plans/il-past-sessions.md. Reads the database, the stats file and the kept raw
files. Makes no request unless --public-acts is given, which sends ONE request to ILGA
for that session's Public Acts listing (keep it 10 seconds from any other request) and
keeps the listing in data/ilga/<session>/public_acts.html, so a later run asks nothing.

Usage (from the repo root):
    python backend/scripts/check_il_session.py 101
    IL_FTP_ROOT=https://ftp.ilga.gov python backend/scripts/check_il_session.py 101 --public-acts

Exits 1 when a check fails. The names it lists under "matched to a member whose name
differs" are for reading: a respelling is fine, a different person is not (D-080).
"""
import argparse
import collections
import datetime as dt
import glob
import hashlib
import json
import os
import re
import sqlite3
import subprocess
import sys
import tempfile
import unicodedata

BACKEND = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REPO = os.path.dirname(BACKEND)
sys.path.insert(0, BACKEND)

import illinois_database as il_db  # noqa: E402
import illinois_stats as il  # noqa: E402

failed = []


def check(label: str, ok: bool, detail: str) -> None:
    print(f"{'ok  ' if ok else 'FAIL'} {label}: {detail}")
    if not ok:
        failed.append(label)


def words(name: str) -> list:
    plain = unicodedata.normalize("NFKD", name or "").encode("ascii", "ignore").decode().lower()
    return re.sub(r"[^a-z ]", "", plain.replace("-", " ")).split()


def digest(path: str, table: str, session: int) -> tuple:
    con = sqlite3.connect(path)
    cols = [c[1] for c in con.execute(f"pragma table_info({table})") if c[1] != "updated_at"]
    rows = con.execute(f"select {','.join(cols)} from {table} where ga_session=? order by 1", (session,)).fetchall()
    return len(rows), hashlib.sha256(repr(rows).encode()).hexdigest()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("session", type=int)
    parser.add_argument("--public-acts", action="store_true", help="send one request to ILGA for the Public Acts listing")
    args = parser.parse_args()
    n = args.session
    tag = f"{n:03d}"  # ILGA writes the 99th as 099 in file names and Public Act numbers
    raw = os.path.join(il.IL_RAW_DIR, str(n))
    con = sqlite3.connect(il_db.DB_PATH)
    con.row_factory = sqlite3.Row
    one = lambda sql, *a: con.execute(sql, a).fetchone()[0]

    # Files, timestamps and stored bills
    held = set(os.listdir(os.path.join(raw, "bills")))
    with open(os.path.join(raw, "stamps.json"), encoding="utf-8") as f:
        stamps = json.load(f)
    kinds = collections.Counter(il.BILL_FILE_PATTERN.match(name).group(2).upper() for name in stamps)
    stored = {k: one("select count(*) from il_bills where ga_session=? and bill_id like ?", n, f"{n}-{k.lower()}-%") for k in ("HB", "SB")}
    check("files held, timestamps, stored bills", len(held) == len(stamps) == sum(stored.values()) and held == set(stamps),
          f"{len(held)} files, {len(stamps)} timestamps, {sum(stored.values())} bills")
    check("House and Senate bills", dict(kinds) == stored, f"listing {dict(kinds)}, stored {stored}")
    # A special session's files are numbered 01, 02, ... where the regular session has 00, and bill_id
    # cannot hold their HB or SB. The held files are regular-session ones by construction, so this reads
    # ILGA's folder listing as kept by hand in data/ilga/<session>/listing.html.
    kept_listing = os.path.join(raw, "listing.html")
    if os.path.exists(kept_listing):
        with open(kept_listing, encoding="utf-8") as f:
            listed_names = re.findall(r'<A HREF="[^"]*">([^<]+\.xml)</A>', f.read(), re.IGNORECASE)
        special = sorted(x for x in listed_names if re.match(rf"{tag}(?!00)\d\d(HB|SB)\d+\.xml$", x, re.IGNORECASE))
        check("no special-session HB or SB in ILGA's listing", not special, f"{len(listed_names)} files listed; {special[:3] or 'none'}")
    else:
        print("     special-session HB or SB: NOT CHECKED, no kept listing (listing.html)")

    # Totals
    with open(il.il_cache_path(n), encoding="utf-8") as f:
        stats = json.load(f)
    rows = stats["rows"]
    laws = one("select count(*) from il_laws where ga_session=?", n)
    check("sponsored totals", sum(r["sponsored_total"] for r in rows) == stats["summary"]["total_bills"] == sum(stored.values()),
          f"{sum(r['sponsored_total'] for r in rows)} against {stats['summary']['total_bills']} bills")
    check("enacted totals", sum(r["enacted_total"] for r in rows) == stats["summary"]["total_laws"] == laws,
          f"{sum(r['enacted_total'] for r in rows)} against {laws} Public Acts")
    orphans = one("select count(*) from il_bills where ga_session=? and sponsor_member_id is null", n)
    check("every bill has a sponsor who is a member", orphans == 0 and not stats.get("unmatched_sponsors"),
          f"{orphans} bills without one, {stats.get('unmatched_sponsors')} unmatched names")
    print(f"     rows {len(rows)}, former {sum(1 for r in rows if r.get('former'))}, members at session end {stats['summary']['total_legislators']}")

    # Every sponsor name against the member it is matched to
    fetcher = il.ILDataFetcher(n, offline=True)
    house, senate = fetcher.fetch_members()
    overrides = il._load_roster_overrides(n)
    aliases = {il.normalize_name(k): v for k, v in (overrides.get("aliases") or {}).items()}
    roster = il._build_roster(n, house + senate, overrides.get("former_members") or [], il_db.get_il_legislators_by_session(n), aliases)
    matcher = il.ILNameMatcher(roster)
    seen = collections.Counter()
    for bill in con.execute("select bill_type, primary_sponsor_name, chief_co_sponsors, co_sponsors from il_bills where ga_session=?", (n,)):
        chamber = "house" if bill["bill_type"].lower().startswith("h") else "senate"
        names = [bill["primary_sponsor_name"]] + [x for col in ("chief_co_sponsors", "co_sponsors") for x in json.loads(bill[col] or "[]")]
        seen.update((name, chamber) for name in names if name)
    print(f"     {len(seen)} sponsor names in a counted role; matched to a member whose name differs:")
    for (name, chamber), times in sorted(seen.items(), key=lambda kv: -kv[1]):
        hit = matcher.match(name, chamber)
        if hit and words(aliases.get(il.normalize_name(name), name)) != words(hit["name"]) and words(name) != words(hit["name"]):
            print(f"       {name!r} -> {hit['name']!r} ({chamber} {hit['district']}, {times} times)")

    # Pace, from the timestamped request logs kept with the raw files
    for path in sorted(glob.glob(os.path.join(raw, "fetch*.log"))):
        starts, codes = [], collections.Counter()
        with open(path, encoding="utf-8", errors="replace") as f:
            for line in f:
                if "[il_http] GET" in line:
                    starts.append(dt.datetime.strptime(line[:23], "%Y-%m-%dT%H:%M:%S.%f"))
                elif "[il_http] <- " in line:
                    codes[re.search(r"<- (\d+)", line).group(1)] += 1
        bills = starts[1:]  # the first request is the listing
        span = (bills[-1] - bills[0]).total_seconds()
        j = busiest = 0
        for i, t in enumerate(bills):
            while (t - bills[j]).total_seconds() >= 10:
                j += 1
            busiest = max(busiest, i - j + 1)
        check(f"pace in {os.path.basename(path)}", busiest <= 140 and set(codes) <= {"200"},
              f"{len(starts)} requests {starts[0]:%H:%M:%S} to {starts[-1]:%H:%M:%S} UTC, answers {dict(codes)}, "
              f"{len(bills) / span * 10:.0f} per 10 s on average, busiest 10 s {busiest}")

    # Other sessions against origin/main
    with tempfile.NamedTemporaryFile(suffix=".db") as main_db:
        subprocess.run(["git", "-C", REPO, "show", "origin/main:backend/congress_stats.db"], stdout=main_db, check=True)
        main_db.flush()
        on_main = sqlite3.connect(main_db.name).execute("select distinct ga_session from il_bills where ga_session != ? order by 1", (n,))
        others = [r[0] for r in on_main]  # a session not yet on main has nothing to be compared with
        differs = [(s, t) for s in others for t in ("il_bills", "il_legislators", "il_laws") if digest(il_db.DB_PATH, t, s) != digest(main_db.name, t, s)]
    files = [f"cache/illinois/il_stats_{s}.json" for s in others]
    changed = subprocess.run(["git", "-C", REPO, "diff", "--quiet", "origin/main", "--"] + files).returncode
    check("other sessions equal origin/main", not differs and changed == 0, f"sessions {others}; rows differing {differs or 'none'}; stats files {'differ' if changed else 'same'}")

    # Public Acts against ILGA's list: one request
    if args.public_acts:
        kept = os.path.join(raw, "public_acts.html")  # the listing of a finished session does not change: ask once, keep it
        if not os.path.exists(kept):
            with open(kept, "w", encoding="utf-8") as f:
                f.write(il.il_http_get(f"{il.IL_FTP_ROOT}/Public Acts/{n}/").text)
        with open(kept, encoding="utf-8") as f:
            listing = f.read()
        listed = {int(x) for x in re.findall(rf'HREF="[^"]*/0?{n}-(\d{{4}})\.html?"', listing, re.IGNORECASE)}  # one file per act
        stored = [r[0] for r in con.execute("select public_act_number from il_laws where ga_session=?", (n,))]
        have = {int(x.split("-")[1]) for x in stored if int(x.split("-")[0]) == n}  # the 99th's bill files write 99-0001, its folder 099-0001
        # Acts are numbered from 0001 without a gap. ILGA's 100th folder also holds three files named
        # after a bill number (100-2571 is HB 2571, which is Public Act 100-0668); those are not acts.
        run = 0
        while run + 1 in listed:
            run += 1
        acts = set(range(1, run + 1))
        check("Public Acts against ILGA's list", have == acts and len(have) == len(stored) and bool(acts),
              f"{run} listed in an unbroken run from {n}-0001, {len(stored)} stored, missing {sorted(acts - have)[:8]}, "
              f"extra {sorted(have - acts)[:8]}; listed outside the run (read them): {sorted(listed - acts) or 'none'}")

    print("FAILED: " + "; ".join(failed) if failed else "all checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
