"""
Refresh the Illinois General Assembly data: fetch new or changed ILGA bill files,
store them, and rebuild the stats file the site serves. Writes nothing when ILGA
has nothing new.

Usage (from the repo root):
    python backend/refresh_illinois.py [--session 104] [--full] [--offline] [--kept-members]

A bill file is requested from ILGA only when the copy kept in data/ilga/ is missing
or older than ILGA's. --offline requests nothing and rebuilds from the kept files.

Exit status is 0 on success and 1 on any error (the traceback is printed).
"""
import argparse
import json
import os
import sys
import traceback


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Refresh the Illinois General Assembly data from ILGA.")
    parser.add_argument("--session", type=int, default=104, help="GA session number (default: 104)")
    parser.add_argument(
        "--full", action="store_true",
        help="re-parse every bill file, not only new or changed ones (needed for alias changes to reach stored bills)",
    )
    parser.add_argument(
        "--offline", action="store_true",
        help="request nothing from ILGA: use the member files, bill list and bill files kept in data/ilga/",
    )
    parser.add_argument(
        "--kept-members", action="store_true",
        help="read a member file from data/ilga/ when it is held and request it only when it is not "
        "(for a finished session, whose roster no longer changes)",
    )
    args = parser.parse_args(argv)

    # Imported after argument parsing: importing illinois_stats initialises the database.
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    try:
        import illinois_stats

        before = None
        if os.path.exists(illinois_stats.il_cache_path(args.session)):
            with open(illinois_stats.il_cache_path(args.session), encoding="utf-8") as f:
                before = json.load(f).get("generated_at")

        stats = illinois_stats.build_il_stats(
            args.session, incremental=not args.full, offline=args.offline, kept_members=args.kept_members
        )
    except Exception:
        traceback.print_exc()
        return 1

    summary = stats.get("summary", {})
    changed = "no change" if stats.get("generated_at") == before else "updated"
    print(
        f"Illinois GA {args.session}: {summary.get('total_legislators')} current legislators, "
        f"{summary.get('total_bills')} bills, {summary.get('total_laws')} laws, "
        f"{stats.get('unmatched_sponsors')} unmatched sponsor names; {changed}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
