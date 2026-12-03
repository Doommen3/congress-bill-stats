"""
Refresh the U.S. Congress data: read GovInfo's BILLSTATUS listings for one Congress,
download only the zips that changed, check the counts, and write the stats file the
site serves (cache/congress/stats_<N>.json). When nothing changed, only the file's
check time moves.

Usage (from the repo root):
    python backend/refresh_congress.py --congress 119 [--offline]

Zips are kept in data/govinfo/<N>/; a zip held unchanged is never requested again.
--offline requests nothing and rebuilds from the kept zips and listings.

Exit status is 0 on success and 1 on any error, including a failed check (the
traceback is printed and the stats file is left as it was).
"""
import argparse
import sys
import traceback

import congress_stats


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Refresh the U.S. Congress data from GovInfo's BILLSTATUS bulk files.")
    parser.add_argument("--congress", type=int, required=True, help="Congress number, e.g. 119")
    parser.add_argument(
        "--offline", action="store_true",
        help="request nothing from GovInfo: rebuild from the zips and listings kept in data/govinfo/",
    )
    args = parser.parse_args(argv)

    try:
        stats = congress_stats.build_congress_stats(args.congress, offline=args.offline)
    except Exception:
        traceback.print_exc()
        return 1

    summary, check = stats["summary"], stats["verification"]
    print(
        f"Congress {args.congress}: {summary['total_legislators']} legislators, {summary['total_bills']} bills, "
        f"{summary['total_laws']} laws ({summary['public_laws']} public, {summary['private_laws']} private), "
        f"{summary['bills_without_sponsor']} bills without a sponsor; verified {check['verified_at']}, "
        f"{len(check['member_conflicts'])} member conflicts"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
