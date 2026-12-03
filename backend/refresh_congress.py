"""
Refresh the U.S. Congress data: read GovInfo's BILLSTATUS listings for one Congress,
download only the zips that changed, check the counts, and write the stats file the
site serves (cache/congress/stats_<N>.json). When nothing changed, only the file's
check time moves.

Usage (from the repo root):
    python backend/refresh_congress.py --congress 119 [--offline]
    python backend/refresh_congress.py --newest 2

Zips are kept in data/govinfo/<N>/; a zip held unchanged is never requested again.
--offline requests nothing and rebuilds from the kept zips and listings (with --congress only).
--newest K refreshes the K newest Congresses GovInfo lists, each on its own (the nightly
job, D-047, D-061). A Congress never built that GovInfo does not yet serve in full is
skipped with a message; any other failure is printed and the next Congress still runs.

Exit status is 0 on success and 1 on any error, including a failed check (the
traceback is printed and the stats file is left as it was).
"""
import argparse
import sys
import traceback

import congress_stats


def _refresh(congress: int, offline: bool = False) -> None:
    stats = congress_stats.build_congress_stats(congress, offline=offline)
    summary, check = stats["summary"], stats["verification"]
    print(
        f"Congress {congress}: {summary['total_legislators']} legislators, {summary['total_bills']} bills, "
        f"{summary['total_laws']} laws ({summary['public_laws']} public, {summary['private_laws']} private), "
        f"{summary['bills_without_sponsor']} bills without a sponsor; verified {check['verified_at']}, "
        f"{len(check['member_conflicts'])} member conflicts"
    )


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Refresh the U.S. Congress data from GovInfo's BILLSTATUS bulk files.")
    which = parser.add_mutually_exclusive_group(required=True)
    which.add_argument("--congress", type=int, help="Congress number, e.g. 119")
    which.add_argument("--newest", type=int, metavar="K", help="the K newest Congresses GovInfo lists, e.g. 2")
    parser.add_argument(
        "--offline", action="store_true",
        help="request nothing from GovInfo: rebuild from the zips and listings kept in data/govinfo/ (with --congress only)",
    )
    args = parser.parse_args(argv)
    if args.offline and args.congress is None:
        parser.error("--offline needs --congress")
    if args.newest is not None and args.newest < 1:
        parser.error("--newest needs a number of 1 or more")

    if args.congress is not None:
        try:
            _refresh(args.congress, offline=args.offline)
        except Exception:
            traceback.print_exc()
            return 1
        return 0

    try:
        congresses = congress_stats.newest_congresses(args.newest)
    except Exception:
        traceback.print_exc()
        return 1
    failed = False
    for congress in congresses:
        try:
            _refresh(congress)
        except congress_stats.CongressNotReady as e:
            print(f"Congress {congress}: skipped, GovInfo does not serve it in full yet ({e})")
        except Exception:
            print(f"Congress {congress}: failed", file=sys.stderr, flush=True)
            traceback.print_exc()
            failed = True
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
