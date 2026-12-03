"""
Check the Congress stats against the GovInfo BILLSTATUS files they were built from.

congress_stats.parse_bill_status() is the parser the site's numbers come from.
This script reads the same kept zips with a second, separately written reader
(read_bill below, which shares no code with the parser) and makes three checks.

  Check 1, parser against the second reader, on every bill file: the same
  measure (Congress, type, number), the same sponsor, the same set of cosponsors
  who have not withdrawn, the same original cosponsors, the same laws, the same
  law evidence set aside. No disagreement is allowed.

  Check 2, the evidence for each law. A measure counts as enacted only when its
  file says so twice: a <laws> entry and a "Became Public Law No: N-N" (or
  Private) action with the same number (D-053). Where a file has no "Became ...
  Law No:" action at all, a "Signed by President." action stands in for it, for
  a <laws> entry numbered for the bill's own Congress (D-056: 112 laws of the
  115th are recorded that way). A law named by only one of the two is set
  aside, not counted. That is accepted when another bill in the same Congress
  confirms the law number (GovInfo's file for H.R. 766 of the 119th names
  Public Law 119-120, which is S. 766) or when the number belongs to another
  Congress and so cannot be one of this Congress's laws (D-057: S. 2499 of the
  110th also names Public Law 108-173). It fails the run when neither holds,
  because a law may then be missing from the count. It also fails when one law
  number is confirmed on two bills, when a law's actions carry different dates,
  or when the parser's law date is not the action's date.

  Check 3, totals:
    a. the bill files in each kept zip are exactly the ones GovInfo's listing
       named (the listing kept beside the zip as listing-<type>.json);
    b. the stats file agrees with a tally made from the second reader: every
       row, the summary, and the two identities
         sum(sponsored) + bills without a sponsor == total bills
         sum(enacted) + laws without a sponsor == total laws (D-055);
    c. with CONGRESS_API_KEY set, the bill count per type and the public and
       private law counts are compared with Congress.gov's pagination.count
       (6 requests). Without a key this is reported as not checked. The API is
       live and the zips are as old as the last download, so on a sitting day a
       small difference is expected; it fails the run only with --strict-api.

Usage:
    python backend/scripts/reconcile_congress.py data/govinfo/119 --congress 119
        [--stats cache/congress/stats_119.json] [--show 20] [--strict-api]

Exit status is 0 when every file parsed, checks 1 and 2 show no disagreement and
checks 3a and 3b pass; otherwise 1. It reads files only, apart from the six
optional Congress.gov requests.
"""
import argparse
import collections
import json
import os
import re
import sys
import time
import xml.etree.ElementTree as ET
import zipfile

BACKEND = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REPO = os.path.dirname(BACKEND)
TYPES = ("hr", "s", "hjres", "sjres")
BECAME = re.compile(r"Became (Public|Private) Law No:\s*(\d+-\d+)")
SIGNED = re.compile(r"Signed by President\b")


def kids(element, tag):
    return [e for e in element if e.tag == tag]


def text(element, tag):
    for e in element:
        if e.tag == tag:
            return (e.text or "").strip()
    return ""


def read_bill(raw):
    """The second reader. Looks only at direct children of <bill>, by name."""
    root = ET.fromstring(raw)
    (bill,) = kids(root, "bill")
    # Files still in the 1.0.0 layout say <billType> and <billNumber> (D-058).
    bill_type = (text(bill, "type") or text(bill, "billType")).lower()
    congress = text(bill, "congress")

    sponsor = None
    for block in kids(bill, "sponsors"):
        for item in kids(block, "item"):
            if sponsor is None:
                sponsor = text(item, "bioguideId") or None

    signed, original = collections.defaultdict(list), set()
    for block in kids(bill, "cosponsors"):
        for item in kids(block, "item"):
            who = text(item, "bioguideId")
            withdrew = bool(text(item, "sponsorshipWithdrawnDate"))
            signed[who].append(withdrew)
            if not withdrew and text(item, "isOriginalCosponsor").lower() == "true":
                original.add(who)
    active = {who for who, entries in signed.items() if not all(entries)} - {sponsor}

    laws = sorted(
        (text(item, "type"), text(item, "number"))
        for block in kids(bill, "laws") for item in kids(block, "item")
    )
    became = collections.defaultdict(set)   # (Public|Private, number) -> dates
    signed = set()                          # dates of "Signed by President." actions
    for block in kids(bill, "actions"):
        for item in kids(block, "item"):
            words = text(item, "text")
            m = BECAME.search(words)
            if m:
                became[(m.group(1), m.group(2))].add(text(item, "actionDate"))
            elif SIGNED.match(words):
                signed.add(text(item, "actionDate"))

    named = {(kind.split()[0], number): kind for kind, number in laws}   # from <laws>
    for kind, number in became:                                          # from the actions
        named.setdefault((kind, number), f"{kind} Law")
    both = {key for key in named if key in became and (named[key], key[1]) in laws}
    dates = {key: became[key] for key in both}
    if not became and signed:
        # D-056: no "Became ... Law No:" action anywhere in the file; the signing is the second evidence.
        for key in named:
            if key[1].split("-")[0] == congress:
                both.add(key)
                dates[key] = signed

    return {
        "congress": int(congress or 0),
        "type": bill_type,
        "number": int(text(bill, "number") or text(bill, "billNumber") or 0),
        "chamber": "house" if bill_type.startswith("h") else "senate",
        "sponsor": sponsor,
        "cosponsors": active,
        "originals": original & active,
        "laws": sorted((named[key], key[1]) for key in both),                 # counted
        "set_aside": sorted((named[key], key[1]) for key in set(named) - both),  # one half of the evidence only
        "law_dates": dates,   # counted law -> the dates its second evidence carries
    }


def compare_with_parser(parsed, mine):
    """Check 1 for one file: a list of (problem, detail)."""
    problems = []
    for key in ("congress", "type", "number"):
        if parsed.get(key) != mine[key]:
            problems.append((f"{key}_differs", f"{parsed.get(key)!r} vs {mine[key]!r}"))
    theirs = (parsed.get("sponsor") or {}).get("bioguide_id")
    if theirs != mine["sponsor"]:
        problems.append(("sponsor_differs", f"{theirs} vs {mine['sponsor']}"))
    listed = [c["bioguide_id"] for c in parsed.get("cosponsors") or []]
    if len(listed) != len(set(listed)):
        problems.append(("cosponsor_listed_twice", sorted(x for x in set(listed) if listed.count(x) > 1)))
    if set(listed) != mine["cosponsors"]:
        problems.append(("cosponsors_differ", sorted(set(listed) ^ mine["cosponsors"])))
    originals = {c["bioguide_id"] for c in parsed.get("cosponsors") or [] if c.get("original")}
    if originals != mine["originals"]:
        problems.append(("original_cosponsors_differ", sorted(originals ^ mine["originals"])))
    laws = sorted((law.get("type"), law.get("number")) for law in parsed.get("laws") or [])
    if laws != mine["laws"]:
        problems.append(("laws_differ", f"{laws} vs {mine['laws']}"))
    aside = sorted((law.get("type"), law.get("number")) for law in parsed.get("laws_set_aside") or [])
    if aside != mine["set_aside"]:
        problems.append(("laws_set_aside_differ", f"{aside} vs {mine['set_aside']}"))
    return problems


def compare_law_evidence(parsed, mine):
    """Check 2 for one file (dates): a list of (problem, detail). The rest of check 2 needs every file."""
    problems = []
    for (kind, number), dates in sorted(mine["law_dates"].items()):
        if len(dates) > 1:
            problems.append(("became_dates_differ", f"{number}: {sorted(dates)}"))
    for law in parsed.get("laws") or []:
        kind = (law.get("type") or "?").split()[0]
        dates = mine["law_dates"].get((kind, law.get("number")))
        if not law.get("date"):
            problems.append(("law_without_date", str(law.get("number"))))
        elif dates and law["date"] not in dates:
            problems.append(("law_date_differs", f"{law.get('number')}: {law['date']} vs {sorted(dates)}"))
    return problems


def bill_files(folder, congress, bill_type):
    """Yield (file name, bytes) for every bill file in the kept zip of one type."""
    wanted = re.compile(rf"BILLSTATUS-{congress}{bill_type}\d+\.xml")
    with zipfile.ZipFile(os.path.join(folder, f"BILLSTATUS-{congress}-{bill_type}.zip")) as z:
        for member in sorted(z.namelist()):
            name = os.path.basename(member)
            if wanted.fullmatch(name):
                yield name, z.read(member)


def listed_files(folder, congress, bill_type):
    """Bill file names in the kept listing of one type, or None when no listing is kept."""
    path = os.path.join(folder, f"listing-{bill_type}.json")
    if not os.path.exists(path):
        return None
    with open(path, encoding="utf-8") as f:
        entries = json.load(f).get("files", [])
    wanted = re.compile(rf"BILLSTATUS-{congress}{bill_type}\d+\.xml")
    return {e.get("justFileName") for e in entries if wanted.fullmatch(e.get("justFileName") or "")}


COUNTS = ("sponsored_total", "primary_sponsor_total", "cosponsor_total", "original_cosponsor_total",
          "enacted_total", "public_law_count", "private_law_count")


def tally(bills):
    """Per-member counts and summary totals from the second reader's bills."""
    members = collections.defaultdict(lambda: dict.fromkeys(COUNTS, 0))
    totals = collections.Counter()
    for bill in bills:
        totals["total_bills"] += 1
        kinds = {kind.split()[0] for kind, _ in bill["laws"]}
        if kinds:
            totals["total_laws"] += 1
            totals["public_laws"] += "Public" in kinds
            totals["private_laws"] += "Private" in kinds
        if bill["sponsor"] is None:
            totals["bills_without_sponsor"] += 1
            totals["laws_without_sponsor"] += bool(kinds)
        else:
            row = members[(bill["sponsor"], bill["chamber"])]
            row["sponsored_total"] += 1
            row["primary_sponsor_total"] += 1
            if kinds:
                row["enacted_total"] += 1
                row["public_law_count"] += "Public" in kinds
                row["private_law_count"] += "Private" in kinds
        for who in bill["cosponsors"]:
            members[(who, bill["chamber"])]["cosponsor_total"] += 1
        for who in bill["originals"]:
            members[(who, bill["chamber"])]["original_cosponsor_total"] += 1
    return members, totals


def compare_with_stats(stats, members, totals, per_type, set_aside):
    """Check 3b: a list of problem strings."""
    problems = []
    summary = stats.get("summary") or {}
    for key in ("total_bills", "total_laws", "public_laws", "private_laws", "bills_without_sponsor",
                "laws_without_sponsor"):
        if summary.get(key) != totals[key]:
            problems.append(f"summary {key}: file {summary.get(key)} vs tally {totals[key]}")
    people = len({who for who, _ in members})
    if summary.get("total_legislators") != people:
        problems.append(f"summary total_legislators: file {summary.get('total_legislators')} vs tally {people}")

    rows = {}
    for r in stats.get("rows") or []:
        key = (r.get("bioguideId"), (r.get("chamber") or "").lower())
        if key in rows:
            problems.append(f"row listed twice: {key}")
        rows[key] = r
    for key in sorted(set(members) - set(rows), key=str):
        problems.append(f"member missing from the file: {key}")
    for key in sorted(set(rows) - set(members), key=str):
        problems.append(f"row with no bills behind it: {key}")
    for key in sorted(set(rows) & set(members), key=str):
        for count in COUNTS:
            if rows[key].get(count) != members[key][count]:
                problems.append(f"{key} {count}: file {rows[key].get(count)} vs tally {members[key][count]}")

    sponsored = sum(r.get("sponsored_total") or 0 for r in rows.values())
    if sponsored + (summary.get("bills_without_sponsor") or 0) != summary.get("total_bills"):
        problems.append(f"sum(sponsored) {sponsored} + bills without a sponsor != total_bills {summary.get('total_bills')}")
    enacted = sum(r.get("enacted_total") or 0 for r in rows.values())
    if enacted + (summary.get("laws_without_sponsor") or 0) != summary.get("total_laws"):
        problems.append(f"sum(enacted) {enacted} + laws without a sponsor != total_laws {summary.get('total_laws')}")

    recorded = (stats.get("verification") or {}).get("types") or {}
    for bill_type, count in per_type.items():
        got = recorded.get(bill_type) or {}
        if (got.get("listed"), got.get("parsed")) != (count, count):
            problems.append(f"verification {bill_type}: file says listed {got.get('listed')} parsed {got.get('parsed')}, zip holds {count}")
    if (stats.get("verification") or {}).get("complete") is not True:
        problems.append("verification.complete is not true")
    aside = sorted((x.get("bill"), x.get("type"), x.get("number"))
                   for x in (stats.get("verification") or {}).get("laws_set_aside") or [])
    if aside != sorted(set_aside):
        problems.append(f"verification laws_set_aside: file {aside} vs tally {sorted(set_aside)}")
    return problems


def api_counts(congress, key):
    """Congress.gov's own counts: bills per type and public and private laws (6 requests, 1 second apart)."""
    import requests

    counts = {}
    for path in [f"bill/{congress}/{t}" for t in TYPES] + [f"law/{congress}/pub", f"law/{congress}/priv"]:
        resp = requests.get(
            f"https://api.congress.gov/v3/{path}", params={"format": "json", "limit": 1},
            headers={"X-Api-Key": key, "Accept": "application/json"}, timeout=30,
        )
        resp.raise_for_status()
        counts[path.split("/", 1)[0] + ":" + path.rsplit("/", 1)[-1]] = int(resp.json()["pagination"]["count"])
        time.sleep(1)
    return counts


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("folder", help="folder holding the kept zips and listings, e.g. data/govinfo/119")
    parser.add_argument("--congress", type=int, required=True)
    parser.add_argument("--stats", help="stats file to check (default: cache/congress/stats_<N>.json in the repo)")
    parser.add_argument("--show", type=int, default=20, help="how many disagreeing files to print")
    parser.add_argument("--strict-api", action="store_true", help="fail when Congress.gov's counts differ")
    args = parser.parse_args(argv)
    stats_path = args.stats or os.path.join(REPO, "cache", "congress", f"stats_{args.congress}.json")

    sys.path.insert(0, BACKEND)
    import congress_stats

    unparsed, disagree, evidence = [], [], []
    classes = collections.Counter()
    bills, per_type, listing_problems = [], {}, []
    confirmed = collections.defaultdict(list)   # (law type, number) -> bills whose files say it twice
    set_aside = []                              # (bill, law type, number): named by one half of the evidence

    for bill_type in TYPES:
        names = set()
        for name, raw in bill_files(args.folder, args.congress, bill_type):
            names.add(name)
            try:
                mine = read_bill(raw)
                parsed = congress_stats.parse_bill_status(raw)
            except Exception as e:  # a file neither reader can open is reported, not skipped
                unparsed.append(f"{name}: {type(e).__name__}: {e}")
                continue
            if not parsed:
                unparsed.append(f"{name}: parser returned nothing")
                continue
            bills.append(mine)
            label = f"{mine['type']}{mine['number']}"
            for law in mine["laws"]:
                confirmed[law].append(label)
            set_aside += [(label, kind, number) for kind, number in mine["set_aside"]]
            if name != f"BILLSTATUS-{mine['congress']}{mine['type']}{mine['number']}.xml":
                disagree.append((name, [("file_name_differs_from_contents", f"{mine['type']} {mine['number']}")]))
                classes["check1:file_name_differs_from_contents"] += 1
            problems = compare_with_parser(parsed, mine)
            if problems:
                disagree.append((name, problems))
                for kind in {p for p, _ in problems}:
                    classes["check1:" + kind] += 1
            problems = compare_law_evidence(parsed, mine)
            if problems:
                evidence.append((name, problems))
                for kind in {p for p, _ in problems}:
                    classes["check2:" + kind] += 1
        per_type[bill_type] = len(names)
        listed = listed_files(args.folder, args.congress, bill_type)
        if listed is None:
            listing_problems.append(f"{bill_type}: no kept listing (listing-{bill_type}.json)")
        elif listed != names:
            listing_problems.append(
                f"{bill_type}: listing names {len(listed)} files, zip holds {len(names)}; "
                f"only in listing {sorted(listed - names)[:5]}, only in zip {sorted(names - listed)[:5]}"
            )

    # Check 2, across files: what was set aside must be explained, and a law belongs to one bill.
    accepted = []
    for label, kind, number in set_aside:
        if confirmed.get((kind, number)):
            accepted.append(f"{label}: {kind} {number} set aside, confirmed on {', '.join(confirmed[(kind, number)])}")
        elif number.split("-")[0] != str(args.congress):
            accepted.append(f"{label}: {kind} {number} set aside, numbered for another Congress")
        else:
            evidence.append((label, [("law_evidence_no_bill_confirms", f"{kind} {number}")]))
            classes["check2:law_evidence_no_bill_confirms"] += 1
    for (kind, number), holders in sorted(confirmed.items()):
        if len(holders) > 1:
            evidence.append((holders[0], [("law_confirmed_on_two_bills", f"{kind} {number}: {holders}")]))
            classes["check2:law_confirmed_on_two_bills"] += 1

    members, totals = tally(bills)
    if os.path.exists(stats_path):
        with open(stats_path, encoding="utf-8") as f:
            stats_problems = compare_with_stats(json.load(f), members, totals, per_type, set_aside)
    else:
        stats_problems = [f"no stats file at {stats_path}"]

    files = sum(per_type.values())
    print(f"Congress {args.congress}: bill files {files} "
          f"({', '.join(f'{t} {n}' for t, n in per_type.items())}) | read by both: {len(bills)}")
    print(f"tally: {totals['total_bills']} bills, {totals['total_laws']} laws "
          f"({totals['public_laws']} public, {totals['private_laws']} private), "
          f"{totals['bills_without_sponsor']} bills without a sponsor "
          f"({totals['laws_without_sponsor']} of them laws), {len(members)} member rows")
    print(f"check 1, parser vs second reader: agree {len(bills) - len(disagree)} | disagree {len(disagree)}")
    print(f"check 2, evidence for each law: {totals['total_laws']} laws confirmed twice | "
          f"set aside and explained {len(accepted)} | problems {len(evidence)}")
    for line in accepted[: args.show]:
        print(f"  {line}")
    for kind, count in sorted(classes.items()):
        print(f"  {count:6d}  {kind}")
    for name, problems in (disagree + evidence)[: args.show]:
        print(f"  {name}: {problems}")
    print(f"check 3a, zip vs GovInfo's listing: {'agree' if not listing_problems else 'DISAGREE'}")
    for line in listing_problems:
        print(f"  {line}")
    print(f"check 3b, stats file vs tally ({stats_path}): {'agree' if not stats_problems else 'DISAGREE'}")
    for line in stats_problems[: args.show]:
        print(f"  {line}")
    if len(stats_problems) > args.show:
        print(f"  ... and {len(stats_problems) - args.show} more")

    api_ok = True
    key = os.environ.get("CONGRESS_API_KEY")
    if not key:
        print("check 3c, Congress.gov counts: not checked (CONGRESS_API_KEY is not set)")
    else:
        try:
            theirs = api_counts(args.congress, key)
        except Exception as e:
            print(f"check 3c, Congress.gov counts: not checked ({type(e).__name__})")
            api_ok = False
        else:
            ours = {f"bill:{t}": n for t, n in per_type.items()}
            ours["law:pub"], ours["law:priv"] = totals["public_laws"], totals["private_laws"]
            differs = {k: (ours[k], theirs[k]) for k in ours if ours[k] != theirs[k]}
            api_ok = not differs
            print(f"check 3c, Congress.gov counts: {'agree' if api_ok else 'differ'} "
                  + ", ".join(f"{k} {ours[k]}/{theirs[k]}" for k in ours) + " (ours/theirs)")
    if unparsed:
        print(f"could not parse {len(unparsed)}: {unparsed[: args.show]}")

    ok = not (unparsed or disagree or evidence or listing_problems or stats_problems)
    if args.strict_api and not api_ok:
        ok = False
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
