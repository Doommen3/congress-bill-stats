"""
Check the Illinois sponsor parser against two independent readings of the same
ILGA bill-status files.

Every ILGA bill file says who sponsors the bill twice: a summary line listing
the current sponsors (<sponsors> for the chamber of origin, <altsponsors> for
the second chamber) and the action log ("Added Co-Sponsor Rep. X", ...). In
the summary line the first name is the chief sponsor, and the mark before each
later name gives its role: a hyphen means chief co-sponsor, a comma or "and"
means co-sponsor.

parse_bill_xml() reads the summary line. This script runs it over a folder of
bill files and makes two checks.

  Check 1, against the summary text: every name the parser returned is found
  in the summary with the right mark before it, nothing in the summary is left
  over, and no "name" is a single word (a sign a hyphenated name was split).

  Check 2, against the action log: an independent replay of the add, remove
  and change actions should give the same lists. On the 104th GA (10,089
  bills, 2 Dec 2026) the two disagreed on 39 bills, all cases where ILGA
  corrected its sponsor record without logging an action or logged same-day
  actions out of order. A jump in this number means ILGA has started using a
  sponsor wording the replay does not know, or the summary reader has broken.

Usage:
    python backend/scripts/reconcile_il_sponsors.py <folder of *.xml> [--session 104] [--show 20] [--max-replay-diff 60]

Exit status is 0 when check 1 is clean, every file parsed, and check 2 differs
on no more than --max-replay-diff bills; otherwise 1. It reads files only and
does not touch the project database.
"""
import argparse
import collections
import os
import re
import sys
import tempfile
import xml.etree.ElementTree as ET

# Importing illinois_stats initialises a database; point it at a throwaway one.
_scratch = tempfile.mkdtemp(prefix="il-reconcile-")
os.environ["DATABASE_PATH"] = os.path.join(_scratch, "scratch.db")
os.environ["IL_DATABASE_PATH"] = os.path.join(_scratch, "scratch.db")
os.environ["IL_CACHE_DIR"] = os.path.join(_scratch, "cache")

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import illinois_stats  # noqa: E402

CONTROL_CHARS = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")
NOT_PEOPLE = re.compile(r"all (senators|representatives|other (\w+ )?members of the (house|senate))")


def norm(name):
    name = re.sub(r",\s*(Jr\.?|Sr\.?|II|III|IV|V)\b", r" \1", name or "")
    return " ".join(name.split()).lower()


def read_text(path):
    raw = open(path, "rb").read()
    try:
        return raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        return raw.decode("latin-1")


TITLED_NAME = re.compile(r"\b(Rep|Sen)\.\s+(.+)$")


def _drop(names, name):
    for i, existing in enumerate(names):
        if norm(existing) == norm(name):
            del names[i]
            return True
    return False


def _add(names, name):
    if not any(norm(existing) == norm(name) for existing in names):
        names.append(name)


def replay(actions, bill_chamber):
    """Rebuild the sponsor lists from the action log alone (independent of the summary line)."""
    s = {"primary": None, "filed": None, "chief_co": [], "co": [],
         "alt_chief": None, "alt_chief_co": [], "alt_co": []}
    for text in actions:
        m = TITLED_NAME.search(text)
        if not m:
            continue
        chamber = "house" if m.group(1) == "Rep" else "senate"
        name = m.group(2).split(";")[0].strip()
        head = text[:m.start()].strip().lower()
        alt = chamber != bill_chamber
        chief_co, co = (s["alt_chief_co"], s["alt_co"]) if alt else (s["chief_co"], s["co"])
        if re.search(r"^(pre)?filed with (the )?(clerk|secretary) by$", head):
            if not alt and s["filed"] is None:
                s["filed"] = name
        elif re.search(r"chief sponsor changed to$", head):
            s["alt_chief" if alt else "primary"] = name
            _drop(chief_co, name)
            _drop(co, name)
        elif re.search(r"^chief (senate|house) sponsor$", head):
            s["alt_chief"] = name
            _drop(chief_co, name)
            _drop(co, name)
        elif re.search(r"chief sponsor removed$", head):
            if alt and s["alt_chief"] and norm(s["alt_chief"]) == norm(name):
                s["alt_chief"] = None
        elif re.search(r"^(added (as )?)?(alternate )?chief co-?sponsor( changed to)?$", head):
            _add(chief_co, name)
            _drop(co, name)
        elif re.search(r"^added (as )?(alternate )?co-?sponsor$", head):
            if not any(norm(existing) == norm(name) for existing in chief_co):
                _add(co, name)
        elif "remove" in head and "sponsor" in head:
            if "chief co" in head:
                _drop(chief_co, name)
            elif "co-sponsor" in head or "cosponsor" in head:
                _drop(co, name)
            else:  # "Sponsor Removed Sen. X"
                _drop(chief_co, name) or _drop(co, name)
    if s["primary"] is None:
        s["primary"] = s["filed"]
    return s


def same_people(parsed, replayed):
    def key(chief, chief_co, co):
        people = sorted(n for n in map(norm, chief_co or []) if not NOT_PEOPLE.fullmatch(n))
        others = sorted(n for n in map(norm, co or []) if not NOT_PEOPLE.fullmatch(n))
        return norm(chief or ""), people, others
    return (
        key(parsed.get("primary_sponsor_name"), parsed.get("chief_co_sponsors"), parsed.get("co_sponsors"))
        == key(replayed["primary"], replayed["chief_co"], replayed["co"])
        and key(parsed.get("alt_chief_sponsor"), parsed.get("alt_chief_co_sponsors"), parsed.get("alt_co_sponsors"))
        == key(replayed["alt_chief"], replayed["alt_chief_co"], replayed["alt_co"])
    )


def compare(summary, chief, chief_co, co):
    """Return a list of (problem, detail) for one side of one bill."""
    problems = []
    text = norm(re.sub(r"^\(|\)$", "", (summary or "").strip()))
    text = re.sub(r"^(rep|sen)\.\s+", "", text)

    spans = []
    for role, names in (("chief", [chief] if chief else []), ("chief_co", chief_co or []), ("co", co or [])):
        for name in names:
            key = norm(name)
            if len(key.split()) < 2:
                problems.append(("one_word_name", name))
            at = text.find(key)
            while at != -1 and any(a <= at < b for a, b, _ in spans):
                at = text.find(key, at + 1)
            if at == -1:
                problems.append((f"{role}_not_in_ilga_summary", name))
            else:
                spans.append((at, at + len(key), role))

    spans.sort()
    pos = 0
    gaps = []
    for start, end, role in spans:
        gap = text[pos:start]
        gaps.append(gap)
        if role == "chief" and start != 0:
            problems.append(("chief_is_not_first", text[start:end]))
        if role == "chief_co" and not gap.endswith("-"):
            problems.append(("listed_chief_co_but_ilga_says_co", text[start:end]))
        if role == "co" and not re.search(r"(,| and)\s*$", gap):
            problems.append(("listed_co_but_ilga_says_chief_co", text[start:end]))
        pos = end
    gaps.append(text[pos:])

    for gap in gaps:
        left = re.sub(r"^(\s|,|-|\band\b)+|(\s|,|-|\band\b)+$", "", NOT_PEOPLE.sub("", gap))
        if left:
            problems.append(("ilga_name_we_do_not_have", left))
    return problems


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("folder")
    parser.add_argument("--session", type=int, default=104)
    parser.add_argument("--show", type=int, default=20, help="how many disagreeing bills to print")
    parser.add_argument("--max-replay-diff", type=int, default=60,
                        help="fail when the summary line and the action log disagree on more bills than this")
    args = parser.parse_args()

    files = sorted(
        f for f in os.listdir(args.folder)
        if re.match(r"\d{3}00(HB|SB)\d+\.xml$", f, re.IGNORECASE)
    )
    unparsed = []
    disagreeing = []
    classes = collections.Counter()
    names_checked = 0
    replay_differs = []

    for filename in files:
        text = read_text(os.path.join(args.folder, filename))
        bill = illinois_stats.parse_bill_xml(text, filename, args.session)
        if not bill:
            unparsed.append(filename)
            continue
        root = ET.fromstring(CONTROL_CHARS.sub("", re.sub(r"^\s*<\?xml[^>]*\?>", "", text)))
        own = " ".join((root.findtext(".//sponsor/sponsors") or "").split())
        alt = " ".join((root.findtext(".//sponsor/altsponsors") or "").split())

        own_lists = (bill.get("primary_sponsor_name"), bill.get("chief_co_sponsors"), bill.get("co_sponsors"))
        alt_lists = (bill.get("alt_chief_sponsor"), bill.get("alt_chief_co_sponsors"), bill.get("alt_co_sponsors"))
        names_checked += sum(len(x or []) for x in (own_lists[1], own_lists[2], alt_lists[1], alt_lists[2]))
        names_checked += bool(own_lists[0]) + bool(alt_lists[0])

        problems = [("own:" + p, d) for p, d in compare(own, *own_lists)]
        if alt or any(alt_lists):
            problems += [("alt:" + p, d) for p, d in compare(alt, *alt_lists)]
        if problems:
            disagreeing.append((filename, problems))
            for kind in {p for p, _ in problems}:
                classes[kind] += 1

        log = root.find(".//actions")
        actions = [" ".join((a.text or "").split()) for a in log.iter("action")] if log is not None else []
        bill_chamber = "house" if filename[5:7].upper() == "HB" else "senate"
        if not same_people(bill, replay(actions, bill_chamber)):
            replay_differs.append(filename[5:11].upper())

    parsed = len(files) - len(unparsed)
    print(f"bill files: {len(files)} | parsed: {parsed} | sponsor names checked: {names_checked}")
    print(f"check 1, parser vs ILGA's summary line: agree {parsed - len(disagreeing)} | disagree {len(disagreeing)}")
    for kind, count in classes.most_common():
        print(f"  {count:6d}  {kind}")
    for filename, problems in disagreeing[: args.show]:
        print(f"  {filename}: {problems}")
    print(f"check 2, parser vs replay of the action log: agree {parsed - len(replay_differs)} | "
          f"differ {len(replay_differs)} (limit {args.max_replay_diff})")
    if replay_differs:
        print("  " + " ".join(replay_differs[: max(args.show, 60)]))
    if unparsed:
        print(f"could not parse: {unparsed[: args.show]}")

    ok = not disagreeing and not unparsed and len(replay_differs) <= args.max_replay_diff
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
