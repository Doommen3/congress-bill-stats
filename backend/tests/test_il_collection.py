"""
Illinois data-collection tests: sponsor parsing against real ILGA files,
timeline month grouping, the refresh cycle, the roster (former members,
aliases, chamber scoping) and the HTTP settings ILGA needs.

Expected sponsor lists come from ILGA's own summary line in each fixture
(<sponsors> / <altsponsors>), read on 2026-12-02.
"""
import hashlib
import json
import os
import re
import sqlite3
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import illinois_database as il_db
import illinois_stats as il

FIXTURES = os.path.join(os.path.dirname(__file__), "fixtures", "ilga")
BACKEND = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REPO = os.path.dirname(BACKEND)


def norm(name):
    """Compare names without caring about case, spacing or the comma before Jr./II."""
    name = re.sub(r",\s*(Jr\.?|Sr\.?|II|III|IV|V)\b", r" \1", name or "")
    return " ".join(name.split()).lower()


def norms(names):
    return sorted(norm(n) for n in (names or []))


def parse_fixture(bill, session=104):
    filename = f"{session}00{bill}.xml"
    raw = open(os.path.join(FIXTURES, filename), "rb").read()
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = raw.decode("latin-1")
    return il.parse_bill_xml(text, filename, session)


# =======================
# Sponsor parsing (real ILGA files)
# =======================
class TestParser:
    def test_alternate_chief_sponsor_change_does_not_replace_primary(self):
        bill = parse_fixture("HB0022")
        assert norm(bill["primary_sponsor_name"]) == "daniel didech"
        assert norms(bill["chief_co_sponsors"]) == ["laura faver dias"]
        assert bill["co_sponsors"] == []  # two were added, then removed
        assert bill["public_act_number"] == "104-0162"
        assert bill["enactment_date"] == "8/15/2025"
        assert bill["filing_date"] == "12/5/2024"

    def test_second_chamber_sponsors_are_collected_separately(self):
        bill = parse_fixture("HB0022")
        assert norm(bill["alt_chief_sponsor"]) == "adriane l. johnson"
        assert bill["alt_chief_co_sponsors"] == []
        assert norms(bill["alt_co_sponsors"]) == norms(
            ["Mark L. Walker", "Karina Villa", "Michael W. Halpin"]
        )

    def test_senate_wording_for_co_sponsors(self):
        bill = parse_fixture("SB0008")
        assert norm(bill["primary_sponsor_name"]) == "laura ellman"
        # "Chief Co-Sponsor Sen. X" at filing and "Added as Chief Co-Sponsor Sen. X"
        assert norms(bill["chief_co_sponsors"]) == norms(
            ["Ram Villivalam", "Mike Simmons", "Graciela Guzmán"]
        )
        # "Added as Co-Sponsor Sen. X"
        assert norms(bill["co_sponsors"]) == norms([
            "Laura Fine", "Laura M. Murphy", "Karina Villa", "Celina Villanueva",
            "Adriane L. Johnson", "Mary Edly-Allen", "Mark L. Walker", "Willie Preston",
            "Michael E. Hastings", "Sara Feigenholtz", "Cristina Castro", "Kimberly A. Lightford",
        ])

    def test_house_alternates_on_a_senate_bill(self):
        bill = parse_fixture("SB0008")
        assert norm(bill["alt_chief_sponsor"]) == "maura hirschauer"
        assert norms(bill["alt_chief_co_sponsors"]) == norms(
            ["Kevin John Olickal", "Bob Morgan", "Nabeela Syed", "Rita Mayfield"]
        )
        alt_co = norms(bill["alt_co_sponsors"])
        assert len(alt_co) == 31
        for name in ("Terra Costa Howard", "Edgar González, Jr.", "Debbie Meyers-Martin", "Diane Blair-Sherlock"):
            assert norm(name) in alt_co
        # Nabeela Syed was removed as alternate co-sponsor and re-added as alternate chief co-sponsor
        assert norm("Nabeela Syed") not in alt_co
        # No alternate name leaks into the own-chamber lists
        own = norms(bill["chief_co_sponsors"]) + norms(bill["co_sponsors"])
        assert norm("Maura Hirschauer") not in own and norm("Bob Morgan") not in own

    def test_ilga_summary_line_settles_roles(self):
        # "Chief Co-Sponsor Changed to Rep. Yolonda Morris" displaced Lisa Davis, who is now a co-sponsor.
        bill = parse_fixture("HB1607")
        assert norms(bill["chief_co_sponsors"]) == norms(
            ["Edgar González, Jr.", "La Shawn K. Ford", "Carol Ammons", "Yolonda Morris"]
        )
        co = norms(bill["co_sponsors"])
        assert norm("Lisa Davis") in co
        assert norm("Yolonda Morris") not in co
        assert len(co) == 17
        assert norm(bill["alt_chief_sponsor"]) == "mattie hunter"
        assert norms(bill["alt_chief_co_sponsors"]) == ["david koehler"]
        assert norms(bill["alt_co_sponsors"]) == norms(["Mike Porfirio", "Graciela Guzmán", "Rachel Ventura"])

    def test_removal_listed_before_the_add_on_the_same_day(self):
        # ILGA lists "Removed Co-Sponsor Rep. Maura Hirschauer" ahead of her add; she is not a sponsor.
        bill = parse_fixture("HB5503")
        assert norm(bill["primary_sponsor_name"]) == norm("Edgar González, Jr.")
        assert norms(bill["chief_co_sponsors"]) == ["sharon chung"]
        assert norms(bill["co_sponsors"]) == norms(
            ["Justin Cochran", "Joyce Mason", "Norma Hernandez", "Michael Crawford", "La Shawn K. Ford"]
        )

    def test_remove_chief_co_sponsor_wording(self):
        # "Remove Chief Co-Sponsor Rep. Yolonda Morris", later re-added as a plain co-sponsor.
        bill = parse_fixture("HB0033")
        assert norm(bill["primary_sponsor_name"]) == "bob morgan"
        assert bill["chief_co_sponsors"] == []
        assert norms(bill["co_sponsors"]) == norms(["Michael Crawford", "Laura Faver Dias", "Yolonda Morris"])

    def test_sponsor_removed_wording_and_latest_chief_sponsor_change(self):
        bill = parse_fixture("HB0957")
        assert norm(bill["primary_sponsor_name"]) == "rita mayfield"
        assert bill["chief_co_sponsors"] == [] and bill["co_sponsors"] == []
        assert norm(bill["alt_chief_sponsor"]) == "mike simmons"
        assert norms(bill["alt_chief_co_sponsors"]) == norms(["Mattie Hunter", "Rachel Ventura"])
        alt_co = norms(bill["alt_co_sponsors"])
        assert len(alt_co) == 9
        assert norm("Emil Jones, III") in alt_co
        # "Sponsor Removed Sen. X" in the second chamber
        everyone = alt_co + norms(bill["alt_chief_co_sponsors"])
        assert norm("Michael W. Halpin") not in everyone
        assert norm("Christopher Belt") not in everyone

    def test_alternate_chief_sponsor_removed_then_replaced(self):
        bill = parse_fixture("SB0405")
        assert norm(bill["primary_sponsor_name"]) == "adriane l. johnson"
        assert norms(bill["co_sponsors"]) == ["mike simmons"]
        assert norm(bill["alt_chief_sponsor"]) == "abdelnasser rashid"
        assert norms(bill["alt_chief_co_sponsors"]) == ["daniel didech"]
        assert bill["public_act_number"] == "104-0353"

    def test_all_senators_is_not_a_person(self):
        bill = parse_fixture("SB3241")
        assert norm(bill["primary_sponsor_name"]) == "sue rezin"
        assert norms(bill["co_sponsors"]) == norms(["Sally J. Turner", "Darby A. Hills"])

    def test_all_other_members_of_a_caucus_is_not_a_person(self):
        bill = parse_fixture("HB4063", session=103)  # "Rep. Tony M. McCombie and All Other Republican Members of the House"
        assert norm(bill["primary_sponsor_name"]) == "tony m. mccombie"
        assert bill["chief_co_sponsors"] == [] and bill["co_sponsors"] == []

    def test_act_signed_with_item_reductions_is_a_public_act(self):
        # ILGA logs "Governor Item/Reduction Veto PA 103-0006", not "Public Act . . . 103-0006".
        bill = parse_fixture("SB0250", session=103)
        assert bill["public_act_number"] == "103-0006"
        assert bill["enactment_date"] == "6/7/2023"

    def test_trailing_junk_after_the_filer_name_is_dropped(self):
        # "Filed with Secretary by Sen. David Koehler;  3450-3600"
        bill = parse_fixture("SB3450")
        assert norm(bill["primary_sponsor_name"]) == "david koehler"

    def test_file_with_a_stray_control_character_still_parses(self):
        bill = parse_fixture("HB3350")
        assert bill is not None
        assert norm(bill["primary_sponsor_name"]) == "anna moeller"
        assert norms(bill["chief_co_sponsors"]) == norms(
            ["Dagmara Avelar", "Lindsey LaPointe", 'Robert "Bob" Rita', "Ryan Spain"]
        )


# =======================
# Helpers: a fake ILGA and a temp database
# =======================
def bill_xml(sponsors, actions, altsponsors=None):
    """Build a bill-status file in ILGA's layout. actions: [(date, chamber, text), ...]"""
    last = actions[-1]
    alt = f"<sponsorhead2>Other Sponsors</sponsorhead2><altsponsors>{altsponsors}</altsponsors>" if altsponsors else ""
    rows = "\n".join(
        f"<statusdate>{d}</statusdate><chamber>{c}</chamber><action>{t}</action>" for d, c, t in actions
    )
    return (
        "<?xml version='1.0' encoding='UTF-8'?>\n<xml>\n<title>Bill Status</title>\n<shortdesc>TEST</shortdesc>\n"
        f"<sponsor>\n<sponsorhead1>Sponsors</sponsorhead1><sponsors>{sponsors}</sponsors>{alt}\n</sponsor>\n"
        f"<lastaction>\n<statusdate>{last[0]}</statusdate><chamber>{last[1]}</chamber><action>{last[2]}</action>\n</lastaction>\n"
        "<synopsis>\n<SynopsisText>Test.</SynopsisText>\n</synopsis>\n"
        f"<actions>\n{rows}\n</actions>\n</xml>\n"
    ).encode("utf-8")


def members_xml(members):
    """members: [(name, party, district), ...]"""
    body = ""
    for name, party, district in members:
        first, last = name.split()[0], name.split()[-1]
        body += (
            f"<Member><Name>{name}</Name><Party>{party}</Party><District>{district}</District>"
            f"<FirstName>{first}</FirstName><MiddleName></MiddleName><LastName>{last}</LastName>"
            "<Suffix></Suffix><Title>Member</Title></Member>"
        )
    return ("﻿<?xml version=\"1.0\" encoding=\"utf-8\"?><Members>" + body + "</Members>").encode("utf-8")


class FakeResponse:
    def __init__(self, content):
        self.content = content
        self.text = content.decode("utf-8", errors="replace")
        self.status_code = 200


class FakeILGA:
    """Stands in for ilga.gov/ftp. Every request the code makes must go through il_http_get."""

    def __init__(self):
        self.house = [("Alice Adams", "D", 1), ("Bob Brown", "R", 2), ("Carol Clark", "D", 3)]
        self.senate = [("Sam Stone", "D", 1), ("Tina Trent", "R", 2)]
        self.bills = {}   # filename -> (content, stamp)
        self.calls = []

    def put(self, filename, content, stamp):
        self.bills[filename] = (content, stamp)

    def listing(self):
        rows = "".join(
            f' {stamp}         {len(content)} <A HREF="/ftp/legislation/104/BillStatus/XML/{name}">{name}</A><br>'
            for name, (content, stamp) in sorted(self.bills.items())
        )
        return (
            "<html><head><title>ilga.gov - /ftp/legislation/104/BillStatus/XML/</title></head><body><H1>x</H1><hr>\n\n"
            '<pre><A HREF="/ftp/legislation/104/BillStatus/">[To Parent Directory]</A><br><br>'
            ' 1/23/2025 11:21 PM         1198 <A HREF="/ftp/legislation/104/BillStatus/XML/10400AM1030332.xml">10400AM1030332.xml</A><br>'
            f"{rows}</pre><hr></body></html>"
        ).encode("utf-8")

    def get(self, url, *args, **kwargs):
        self.calls.append(url)
        tail = url.rstrip("/").rsplit("/", 1)[-1]
        if tail == "104HouseMembers.xml":
            return FakeResponse(members_xml(self.house))
        if tail == "104SenateMembers.xml":
            return FakeResponse(members_xml(self.senate))
        if tail == "XML":
            return FakeResponse(self.listing())
        for name, (content, _stamp) in self.bills.items():
            if name.lower() == tail.lower():
                return FakeResponse(content)
        raise RuntimeError(f"FakeILGA has no {url}")

    def bill_fetches(self):
        return sorted(
            u.rsplit("/", 1)[-1].upper().replace(".XML", "")
            for u in self.calls
            if re.search(r"/10400(HB|SB)\d+\.xml$", u, re.I)
        )


HB1 = bill_xml(
    "Rep. Alice Adams and Bob Brown",
    [
        ("1/9/2025", "House", "Filed with the Clerk by Rep. Alice Adams"),
        ("2/3/2025", "House", "Added Co-Sponsor Rep. Bob Brown"),
        ("4/1/2025", "Senate", "Chief Senate Sponsor Sen. Tina Trent"),
        ("4/2/2025", "Senate", "Alternate Chief Sponsor Changed to Sen. Sam Stone"),
        ("4/3/2025", "Senate", "Added as Alternate Co-Sponsor Sen. Tina Trent"),
        ("8/1/2025", "House", "Public Act . . . . . . . . . 104-0001"),
    ],
    altsponsors="(Sen. Sam Stone and Tina Trent)",
)
SB1 = bill_xml(
    "Sen. Sam Stone-Tina Trent",
    [
        ("1/13/2025", "Senate", "Filed with Secretary by Sen. Sam Stone"),
        ("1/20/2025", "Senate", "Added as Chief Co-Sponsor Sen. Tina Trent"),
    ],
)
HB2 = bill_xml("Rep. Bob Brown", [("2/7/2026", "House", "Filed with the Clerk by Rep. Bob Brown")])
HB2_UPDATED = bill_xml(
    "Rep. Bob Brown and Carol Clark",
    [
        ("2/7/2026", "House", "Filed with the Clerk by Rep. Bob Brown"),
        ("2/20/2026", "House", "Added Co-Sponsor Rep. Carol Clark"),
        ("3/1/2026", "House", "Public Act . . . . . . . . . 104-0002"),
    ],
)


@pytest.fixture
def ilga(tmp_path, monkeypatch):
    """A fake ILGA with three bills, wired to a temp database, cache dir and overrides file."""
    fake = FakeILGA()
    fake.put("10400HB0001.xml", HB1, "8/1/2025 11:21 PM")
    fake.put("10400SB0001.xml", SB1, "1/20/2025 11:21 PM")
    fake.put("10400HB0002.xml", HB2, "2/7/2026 11:21 PM")

    overrides = tmp_path / "overrides.json"
    overrides.write_text("{}", encoding="utf-8")
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir()

    monkeypatch.setattr(il_db, "DB_PATH", str(tmp_path / "il.db"))
    il_db.init_il_database()
    monkeypatch.setattr(il, "il_http_get", fake.get)
    monkeypatch.setattr(il, "IL_CACHE_DIR", str(cache_dir))
    monkeypatch.setattr(il, "IL_ROSTER_OVERRIDES_PATH", str(overrides))
    monkeypatch.setattr(il, "IL_RAW_DIR", str(tmp_path / "raw"))
    monkeypatch.setattr(il, "IL_REQUEST_DELAY", 0)
    monkeypatch.setattr(il, "IL_MAX_WORKERS", 1)
    monkeypatch.setattr(il, "IL_MAX_FETCH_PER_RUN", 0)
    monkeypatch.delenv("REMOTE_IL_CACHE_BASE_URL", raising=False)
    monkeypatch.delenv("REMOTE_CACHE_BASE_URL", raising=False)
    fake.overrides = overrides
    return fake


def run_refresh(fake):
    fake.calls.clear()
    return il.build_il_stats(104)


def row(stats, name):
    matches = [r for r in stats["rows"] if r["sponsorName"] == name]
    assert len(matches) == 1, f"expected one row for {name}, got {len(matches)}"
    return matches[0]


def db_bill(bill_id):
    conn = sqlite3.connect(il_db.DB_PATH)
    conn.row_factory = sqlite3.Row
    try:
        found = conn.execute("SELECT * FROM il_bills WHERE bill_id = ?", (bill_id,)).fetchone()
        return dict(found) if found else None
    finally:
        conn.close()


def fingerprints():
    """Hashes of the database file and the stats file the site serves."""
    out = []
    for path in (il_db.DB_PATH, il.il_cache_path(104)):
        with open(path, "rb") as f:
            out.append(hashlib.sha256(f.read()).hexdigest())
    return out


# =======================
# Refresh cycle
# =======================
class TestRefresh:
    def test_first_run_stores_every_bill_in_full(self, ilga):
        stats = run_refresh(ilga)

        assert ilga.bill_fetches() == ["10400HB0001", "10400HB0002", "10400SB0001"]
        assert stats["summary"]["total_bills"] == 3
        assert stats["summary"]["total_laws"] == 1

        alice, bob, sam, tina = (row(stats, n) for n in ("Alice Adams", "Bob Brown", "Sam Stone", "Tina Trent"))
        assert (alice["primary_sponsor_total"], alice["enacted_total"]) == (1, 1)
        assert (bob["primary_sponsor_total"], bob["co_sponsor_total"]) == (1, 1)
        assert sam["primary_sponsor_total"] == 1
        assert tina["chief_co_sponsor_total"] == 1

        hb1 = db_bill("104-hb-1")
        assert hb1["sponsor_member_id"] == alice["memberId"]
        assert json.loads(hb1["co_sponsors"]) == ["Bob Brown"]
        assert hb1["public_act_number"] == "104-0001"
        assert hb1["enactment_date"] == "8/1/2025"
        assert hb1["filing_date"] == "1/9/2025"
        assert hb1["source_modified"]

        with open(il.il_cache_path(104), encoding="utf-8") as f:
            assert json.load(f)["summary"] == stats["summary"]

    def test_second_chamber_sponsors_are_stored_but_not_counted(self, ilga):
        stats = run_refresh(ilga)

        hb1 = db_bill("104-hb-1")
        assert hb1["alt_chief_sponsor"] == "Sam Stone"
        assert json.loads(hb1["alt_chief_co_sponsors"]) == []
        assert json.loads(hb1["alt_co_sponsors"]) == ["Tina Trent"]

        # Sam and Tina sponsored HB 1 in the Senate; that earns no credit on their rows yet.
        sam, tina = row(stats, "Sam Stone"), row(stats, "Tina Trent")
        assert (sam["primary_sponsor_total"], sam["chief_co_sponsor_total"], sam["co_sponsor_total"]) == (1, 0, 0)
        assert (tina["primary_sponsor_total"], tina["chief_co_sponsor_total"], tina["co_sponsor_total"]) == (0, 1, 0)
        assert sam["enacted_total"] == 0

    def test_run_with_no_changes_fetches_no_bills_and_writes_nothing(self, ilga):
        first = run_refresh(ilga)
        before = fingerprints()

        second = run_refresh(ilga)

        assert ilga.bill_fetches() == []
        assert fingerprints() == before
        assert second["summary"] == first["summary"]
        assert second["generated_at"] == first["generated_at"]

    def test_changed_and_new_files_are_fetched_and_the_whole_record_replaced(self, ilga):
        run_refresh(ilga)
        ilga.put("10400HB0002.xml", HB2_UPDATED, "3/1/2026 11:20 PM")
        ilga.put("10400HB0003.xml", bill_xml(
            "Rep. Carol Clark", [("3/2/2026", "House", "Filed with the Clerk by Rep. Carol Clark")]
        ), "3/2/2026 11:20 PM")

        stats = run_refresh(ilga)

        assert ilga.bill_fetches() == ["10400HB0002", "10400HB0003"]
        hb2 = db_bill("104-hb-2")
        assert json.loads(hb2["co_sponsors"]) == ["Carol Clark"]
        assert hb2["public_act_number"] == "104-0002"
        assert hb2["enactment_date"] == "3/1/2026"
        assert stats["summary"]["total_bills"] == 4
        assert stats["summary"]["total_laws"] == 2
        carol = row(stats, "Carol Clark")
        assert (carol["primary_sponsor_total"], carol["co_sponsor_total"]) == (1, 1)
        assert row(stats, "Bob Brown")["enacted_total"] == 1

    def test_withdrawn_public_act_leaves_the_laws_table(self, ilga):
        def stored_laws():
            conn = sqlite3.connect(il_db.DB_PATH)
            try:
                return sorted(r[0] for r in conn.execute(
                    "SELECT public_act_number FROM il_laws WHERE ga_session = 104"))
            finally:
                conn.close()

        ilga.put("10400HB0002.xml", HB2_UPDATED, "3/1/2026 11:20 PM")   # enacted as 104-0002
        run_refresh(ilga)
        assert stored_laws() == ["104-0001", "104-0002"]

        ilga.put("10400HB0002.xml", HB2, "3/5/2026 11:20 PM")            # ILGA takes the public act back
        stats = run_refresh(ilga)

        assert stats["summary"]["total_laws"] == 1
        assert stored_laws() == ["104-0001"]

    def test_fetch_cap_defers_the_rest_to_later_runs(self, ilga, monkeypatch):
        monkeypatch.setattr(il, "IL_MAX_FETCH_PER_RUN", 2)

        run_refresh(ilga)
        assert len(ilga.bill_fetches()) == 2
        run_refresh(ilga)
        assert len(ilga.bill_fetches()) == 1
        stats = run_refresh(ilga)
        assert ilga.bill_fetches() == []
        assert stats["summary"]["total_bills"] == 3

    def test_refuses_to_run_when_one_chamber_roster_is_empty(self, ilga):
        run_refresh(ilga)
        before = fingerprints()
        ilga.senate = []

        with pytest.raises(RuntimeError):
            run_refresh(ilga)

        assert fingerprints() == before

    def test_bills_total_counts_enacted_bills_with_unknown_sponsors(self, ilga):
        ilga.put("10400HB0009.xml", bill_xml(
            "Rep. Nobody Known",
            [
                ("1/9/2025", "House", "Filed with the Clerk by Rep. Nobody Known"),
                ("8/1/2025", "House", "Public Act . . . . . . . . . 104-0009"),
            ],
        ), "8/1/2025 11:21 PM")

        stats = run_refresh(ilga)

        assert stats["summary"]["total_bills"] == 4
        assert stats["summary"]["total_laws"] == 2
        assert stats["unmatched_sponsors"] >= 1
        # An unknown name is reported, not turned into a legislator.
        assert not [r for r in stats["rows"] if "Nobody" in r["sponsorName"]]
        assert db_bill("104-hb-9")["sponsor_member_id"] is None

    @staticmethod
    def refuse(ilga, monkeypatch, refused):
        """Make ILGA fail on the bill files named in `refused`, as il_http_get does once its retries run out."""
        answer = ilga.get

        def get(url, *args, **kwargs):
            if url.rsplit("/", 1)[-1].upper().replace(".XML", "") in refused:
                ilga.calls.append(url)
                raise RuntimeError("ILGA FTP error: HTTPError")
            return answer(url, *args, **kwargs)

        monkeypatch.setattr(il, "il_http_get", get)

    @staticmethod
    def put_house_bills(ilga, numbers):
        for n in numbers:
            ilga.put(f"10400HB{n:04d}.xml", bill_xml(
                "Rep. Bob Brown", [("2/7/2026", "House", "Filed with the Clerk by Rep. Bob Brown")]
            ), "2/7/2026 11:21 PM")

    def test_run_stops_after_five_failed_files_in_a_row(self, ilga, monkeypatch):
        self.put_house_bills(ilga, range(3, 11))   # HB 3 to HB 10: eleven files listed with the fixture's three
        # ILGA starts refusing at HB 3 and does not stop.
        self.refuse(ilga, monkeypatch, {f"10400HB{n:04d}" for n in range(3, 11)} | {"10400SB0001"})

        ilga.calls.clear()
        with pytest.raises(RuntimeError, match="in a row"):
            il.build_il_stats(104)

        # HB 1 and HB 2 arrive, HB 3 to HB 7 are the five refusals, and nothing after them is requested.
        assert ilga.bill_fetches() == [f"10400HB{n:04d}" for n in range(1, 8)]

        # What did arrive is kept: once ILGA answers again, only the files we lack are requested.
        monkeypatch.setattr(il, "il_http_get", ilga.get)
        stats = run_refresh(ilga)
        assert ilga.bill_fetches() == [f"10400HB{n:04d}" for n in range(3, 11)] + ["10400SB0001"]
        assert stats["summary"]["total_bills"] == 11

    def test_scattered_failures_do_not_stop_the_run(self, ilga, monkeypatch):
        self.put_house_bills(ilga, range(3, 12))   # HB 3 to HB 11
        # Four refusals, one file that arrives, four more refusals: never five in a row.
        self.refuse(ilga, monkeypatch, {f"10400HB{n:04d}" for n in (3, 4, 5, 6, 8, 9, 10, 11)})

        stats = run_refresh(ilga)

        assert len(ilga.bill_fetches()) == 12            # every listed file was tried
        assert stats["summary"]["total_bills"] == 4      # HB 1, HB 2, HB 7 and SB 1

    def test_two_digit_session_files_and_acts(self, ilga, monkeypatch):
        """The 99th's files are named 09900HB0001.xml, and they write its acts with two digits: 99-0001."""
        ilga.bills.clear()
        ilga.put("09900HB0001.xml", HB1.replace(b"104-0001", b"99-0001"), "8/1/2015 11:21 PM")
        ilga.put("09900HB0002.xml", bill_xml("Rep. Bob Brown", [   # HB 4166 of the 99th: an act with an item veto
            ("2/7/2015", "House", "Filed with the Clerk by Rep. Bob Brown"),
            ("6/30/2015", "House", "Governor Item Veto PA 99-0007"),
            ("7/16/2015", "House", "Item Veto Stands 99-0007"),
        ]), "7/16/2015 11:21 PM")
        ilga.put("09900SB0001.xml", SB1, "1/20/2015 11:21 PM")
        members = {"99HouseMembers.xml": "104HouseMembers.xml", "99SenateMembers.xml": "104SenateMembers.xml"}

        def get(url, *args, **kwargs):
            head, tail = url.rstrip("/").rsplit("/", 1)
            return ilga.get(f"{head}/{members.get(tail, tail)}", *args, **kwargs)

        monkeypatch.setattr(il, "il_http_get", get)
        stats = il.build_il_stats(99)

        assert (stats["summary"]["total_bills"], stats["summary"]["total_laws"]) == (3, 2)
        assert db_bill("99-hb-1")["public_act_number"] == "99-0001"  # kept as the bill file writes it
        assert db_bill("99-hb-2")["public_act_number"] == "99-0007"
        assert db_bill("99-sb-1")["ga_session"] == 99
        assert stats["years"] == "2015-2016"



# =======================
# Raw files: kept, and never requested twice
# =======================
class TestRawFiles:
    """Raw ILGA files are kept, and a file we hold unchanged is never requested again."""

    def raw(self, tmp_path, name):
        return tmp_path / "raw" / "104" / name

    def test_fetched_files_are_kept_with_ilgas_timestamps(self, ilga, tmp_path):
        run_refresh(ilga)

        assert self.raw(tmp_path, "bills/10400HB0001.xml").read_bytes() == HB1
        assert self.raw(tmp_path, "104HouseMembers.xml").read_bytes() == members_xml(ilga.house)
        assert self.raw(tmp_path, "104SenateMembers.xml").read_bytes() == members_xml(ilga.senate)
        stamps = json.loads(self.raw(tmp_path, "stamps.json").read_text(encoding="utf-8"))
        assert stamps == {
            "10400HB0001.xml": "8/1/2025 11:21 PM",
            "10400HB0002.xml": "2/7/2026 11:21 PM",
            "10400SB0001.xml": "1/20/2025 11:21 PM",
        }

    def test_full_run_reparses_kept_files_without_requesting_them(self, ilga):
        run_refresh(ilga)
        ilga.calls.clear()

        stats = il.build_il_stats(104, incremental=False)

        assert ilga.bill_fetches() == []
        assert stats["summary"]["total_bills"] == 3
        assert db_bill("104-hb-1")["source_modified"] == "8/1/2025 11:21 PM"

    def test_only_a_changed_file_is_requested_and_its_kept_copy_replaced(self, ilga, tmp_path):
        run_refresh(ilga)
        ilga.put("10400HB0002.xml", HB2_UPDATED, "3/1/2026 11:21 PM")
        ilga.calls.clear()

        il.build_il_stats(104, incremental=False)

        assert ilga.bill_fetches() == ["10400HB0002"]
        assert self.raw(tmp_path, "bills/10400HB0002.xml").read_bytes() == HB2_UPDATED
        stamps = json.loads(self.raw(tmp_path, "stamps.json").read_text(encoding="utf-8"))
        assert stamps["10400HB0002.xml"] == "3/1/2026 11:21 PM"

    def test_a_kept_file_that_has_gone_missing_is_requested_again(self, ilga, tmp_path):
        run_refresh(ilga)
        self.raw(tmp_path, "bills/10400SB0001.xml").unlink()
        ilga.calls.clear()

        il.build_il_stats(104, incremental=False)

        assert ilga.bill_fetches() == ["10400SB0001"]

    def test_fetch_cap_limits_requests_not_reparsing_of_kept_files(self, ilga, monkeypatch):
        run_refresh(ilga)
        ilga.put("10400HB0003.xml", HB2, "4/1/2026 11:21 PM")
        ilga.put("10400HB0004.xml", HB2, "4/2/2026 11:21 PM")
        monkeypatch.setattr(il, "IL_MAX_FETCH_PER_RUN", 1)
        ilga.calls.clear()

        il.build_il_stats(104, incremental=False)

        assert ilga.bill_fetches() == ["10400HB0003"]  # one request, the cap
        for kept in ("104-hb-1", "104-hb-2", "104-sb-1"):  # all three kept files re-parsed
            assert db_bill(kept)["source_modified"]
        assert db_bill("104-hb-4") is None  # left for the next run

    def test_offline_run_makes_no_request_at_all(self, ilga):
        online = run_refresh(ilga)
        ilga.calls.clear()

        offline = il.build_il_stats(104, incremental=False, offline=True)

        assert ilga.calls == []
        assert offline["summary"] == online["summary"]
        assert [r["memberId"] for r in offline["rows"]] == [r["memberId"] for r in online["rows"]]

    def test_offline_run_refuses_kept_files_older_than_the_database(self, ilga):
        run_refresh(ilga)
        # The database moved on (a nightly run elsewhere); our kept copy of HB 2 did not.
        conn = sqlite3.connect(il_db.DB_PATH)
        conn.execute("UPDATE il_bills SET source_modified = '9/9/2026 11:21 PM' WHERE bill_id = '104-hb-2'")
        conn.commit()
        conn.close()
        before = fingerprints()
        ilga.calls.clear()

        with pytest.raises(RuntimeError, match="older than the database"):
            il.build_il_stats(104, incremental=False, offline=True)

        assert fingerprints() == before
        assert ilga.calls == []

    def test_offline_run_with_nothing_kept_fails_before_writing(self, ilga):
        with pytest.raises(RuntimeError):
            il.build_il_stats(104, offline=True)
        assert ilga.calls == []

    @staticmethod
    def member_requests(ilga):
        return [u.rsplit("/", 1)[-1] for u in ilga.calls if "/Members/" in u]

    def test_kept_member_files_are_not_requested_again(self, ilga):
        ilga.calls.clear()
        il.build_il_stats(104, kept_members=True)    # nothing held yet: each file is requested once
        assert self.member_requests(ilga) == ["104HouseMembers.xml", "104SenateMembers.xml"]

        ilga.calls.clear()
        stats = il.build_il_stats(104, kept_members=True)
        assert self.member_requests(ilga) == []      # held: read from the kept copies
        assert stats["summary"]["total_legislators"] == 5

        run_refresh(ilga)                            # without it, as the nightly job runs, the roster is read afresh
        assert len(self.member_requests(ilga)) == 2

    def test_kept_members_flag_on_the_command_line(self, ilga):
        import refresh_illinois

        run_refresh(ilga)
        ilga.calls.clear()

        assert refresh_illinois.main(["--session", "104", "--kept-members"]) == 0
        assert self.member_requests(ilga) == []


# =======================
# Roster: departed members, seeded former members, aliases, chamber scoping
# =======================
class TestRoster:
    def test_member_who_leaves_keeps_their_bills(self, ilga):
        run_refresh(ilga)
        # District 1 changes hands; the successor files a bill of their own.
        ilga.house = [("Dana Drew", "D", 1), ("Bob Brown", "R", 2), ("Carol Clark", "D", 3)]
        ilga.put("10400HB0004.xml", bill_xml(
            "Rep. Dana Drew", [("5/1/2026", "House", "Filed with the Clerk by Rep. Dana Drew")]
        ), "5/1/2026 11:20 PM")

        stats = run_refresh(ilga)

        alice, dana = row(stats, "Alice Adams"), row(stats, "Dana Drew")
        assert alice["former"] is True
        assert (alice["party"], alice["district"], alice["chamber"]) == ("D", 1, "house")
        assert (alice["primary_sponsor_total"], alice["enacted_total"]) == (1, 1)
        assert dana["former"] is False
        assert (dana["primary_sponsor_total"], dana["enacted_total"]) == (1, 0)
        assert alice["memberId"] != dana["memberId"]
        assert db_bill("104-hb-1")["sponsor_member_id"] == alice["memberId"]
        assert db_bill("104-hb-4")["sponsor_member_id"] == dana["memberId"]

        # The departure is settled: the next quiet run changes nothing.
        before = fingerprints()
        run_refresh(ilga)
        assert ilga.bill_fetches() == []
        assert fingerprints() == before

    def test_respelled_name_of_a_sitting_member_is_not_a_departure(self, ilga):
        # ILGA listed "Dan Ugaste" in May 2026 and "Daniel J. Ugaste" in December, same seat.
        run_refresh(ilga)
        ilga.house = [("Alice B. Adams", "D", 1), ("Robert Brown", "R", 2), ("Carol Clark", "D", 3)]

        stats = run_refresh(ilga)

        assert ilga.bill_fetches() == []
        assert [r["sponsorName"] for r in stats["rows"] if r["former"]] == []
        assert len(stats["rows"]) == 5
        alice, bob = row(stats, "Alice B. Adams"), row(stats, "Robert Brown")
        assert (alice["primary_sponsor_total"], alice["enacted_total"]) == (1, 1)
        assert (bob["primary_sponsor_total"], bob["co_sponsor_total"]) == (1, 1)

    def test_same_surname_in_another_seat_is_still_a_departure(self, ilga):
        run_refresh(ilga)
        # Alice Adams leaves district 1; an unrelated Adams now holds district 3.
        ilga.house = [("Dana Drew", "D", 1), ("Bob Brown", "R", 2), ("Amy Adams", "R", 3)]

        stats = run_refresh(ilga)

        alice, amy = row(stats, "Alice Adams"), row(stats, "Amy Adams")
        assert alice["former"] is True and alice["primary_sponsor_total"] == 1
        assert amy["former"] is False and amy["primary_sponsor_total"] == 0
        assert row(stats, "Carol Clark")["former"] is True

    def test_roster_change_alone_updates_the_stats(self, ilga):
        run_refresh(ilga)
        ilga.house = [("Dana Drew", "D", 1), ("Bob Brown", "R", 2), ("Carol Clark", "D", 3)]

        stats = run_refresh(ilga)

        assert ilga.bill_fetches() == []
        assert row(stats, "Alice Adams")["former"] is True
        assert row(stats, "Alice Adams")["primary_sponsor_total"] == 1

    def test_seeded_former_member_and_alias(self, ilga):
        ilga.overrides.write_text(json.dumps({"104": {
            "aliases": {"Allie Adams-Smith": "Alice Adams"},
            "former_members": [{"name": "Fred Former", "chamber": "house", "district": 9, "party": "R"}],
        }}), encoding="utf-8")
        ilga.put("10400HB0005.xml", bill_xml(
            "Rep. Fred Former and Allie Adams-Smith",
            [
                ("1/9/2025", "House", "Filed with the Clerk by Rep. Fred Former"),
                ("2/1/2025", "House", "Added Co-Sponsor Rep. Allie Adams-Smith"),
            ],
        ), "2/1/2025 11:21 PM")

        stats = run_refresh(ilga)

        fred, alice = row(stats, "Fred Former"), row(stats, "Alice Adams")
        assert fred["former"] is True
        assert (fred["party"], fred["district"], fred["chamber"]) == ("R", 9, "house")
        assert fred["primary_sponsor_total"] == 1
        assert alice["co_sponsor_total"] == 1
        assert not [r for r in stats["rows"] if "Allie" in r["sponsorName"]]

        # The co-sponsor graph sees the same people.
        network = il_db.get_il_network_data(104, min_connections=1)
        ids = {n["id"] for n in network["nodes"]}
        assert {fred["memberId"], alice["memberId"]} <= ids
        assert any({l["source"], l["target"]} == {fred["memberId"], alice["memberId"]} for l in network["links"])

    def test_seeded_former_member_whose_seat_went_to_a_namesake(self, ilga):
        # The 102nd: Sen. Scott M. Bennett's seat was held at session end by Stacy M. Bennett.
        # Same surname, same district, two people; the seed says which one left.
        before = row(run_refresh(ilga), "Bob Brown")["primary_sponsor_total"]
        ilga.overrides.write_text(json.dumps({"104": {"former_members": [
            {"name": "Barry Brown", "chamber": "house", "district": 2, "party": "R"},   # Bob Brown now sits in district 2
            {"name": "Alice Adams", "chamber": "house", "district": 1, "party": "D"},   # a stale seed: she still sits
        ]}}), encoding="utf-8")
        ilga.put("10400HB0005.xml", bill_xml(
            "Rep. Barry Brown", [("1/9/2025", "House", "Filed with the Clerk by Rep. Barry Brown")]
        ), "2/1/2025 11:21 PM")

        stats = run_refresh(ilga)

        barry = row(stats, "Barry Brown")
        assert barry["former"] is True and barry["district"] == 2
        assert barry["primary_sponsor_total"] == 1                               # his bill is his ...
        assert row(stats, "Bob Brown")["primary_sponsor_total"] == before        # ... and not his successor's
        alices = [r for r in stats["rows"] if r["sponsorName"] == "Alice Adams"]
        assert len(alices) == 1 and not alices[0]["former"]                      # the same full name in the seat is the same person

    def test_member_who_changed_chamber_gets_one_row_per_chamber(self, ilga):
        ilga.overrides.write_text(json.dumps({"104": {
            "former_members": [{"name": "Pat Mover", "chamber": "house", "district": 7, "party": "R"}],
        }}), encoding="utf-8")
        ilga.senate = [("Sam Stone", "D", 1), ("Tina Trent", "R", 2), ("Pat Mover", "R", 3)]
        ilga.put("10400HB0007.xml", bill_xml(
            "Rep. Pat Mover", [("1/9/2025", "House", "Filed with the Clerk by Rep. Pat Mover")]
        ), "1/9/2025 11:21 PM")
        ilga.put("10400SB0007.xml", bill_xml(
            "Sen. Pat Mover", [("3/9/2026", "Senate", "Filed with Secretary by Sen. Pat Mover")]
        ), "3/9/2026 11:21 PM")

        stats = run_refresh(ilga)

        rows = sorted((r for r in stats["rows"] if r["sponsorName"] == "Pat Mover"), key=lambda r: r["chamber"])
        assert [(r["chamber"], r["former"], r["district"], r["primary_sponsor_total"]) for r in rows] == [
            ("house", True, 7, 1),
            ("senate", False, 3, 1),
        ]

    def test_member_file_without_first_and_last_name(self):
        # ILGA's member files for the 98th to 102nd GA carry Name, Party and District only.
        members = il.parse_members_xml(
            "<Members>"
            "<Member><Name>Jaime M. Andrade, Jr.</Name><Party>D</Party><District>40</District></Member>"
            "<Member><Name>Carol Ammons</Name><Party>D</Party><District>103</District></Member>"
            "</Members>",
            "house", 102,
        )

        assert [(m["first_name"], m["last_name"]) for m in members] == [("Jaime", "Andrade"), ("Carol", "Ammons")]
        matcher = il.ILNameMatcher(members)
        assert matcher.match("Rep. Jaime Andrade", "house")["district"] == 40    # first + last
        assert matcher.match("Rep. C. Ammons", "house")["district"] == 103        # the only Ammons

        # Where ILGA gives the fields, they are kept as given.
        own = il.parse_members_xml(
            "<Members><Member><Name>Terra Costa Howard</Name><Party>D</Party><District>42</District>"
            "<FirstName>Terra</FirstName><LastName>Costa Howard</LastName></Member></Members>",
            "house", 104,
        )
        assert (own[0]["first_name"], own[0]["last_name"]) == ("Terra", "Costa Howard")

    def test_build_prints_unmatched_sponsor_names(self, ilga, capsys):
        for n in (3, 4):   # two bills carrying two names that are on no roster
            ilga.put(f"10400HB{n:04d}.xml", bill_xml(
                "Rep. Zed Zimmer and Yan Young",
                [
                    ("1/9/2025", "House", "Filed with the Clerk by Rep. Zed Zimmer"),
                    ("2/1/2025", "House", "Added Co-Sponsor Rep. Yan Young"),
                ],
            ), "2/1/2025 11:21 PM")

        run_refresh(ilga)

        lines = [l for l in capsys.readouterr().out.splitlines() if "Zed Zimmer" in l or "Yan Young" in l]
        assert len(lines) == 2                                 # one line a name, however many bills carry it
        assert all("house" in l.lower() for l in lines)        # with the chamber it was looked for in

    def test_shipped_overrides_file_is_well_formed(self):
        with open(os.path.join(BACKEND, "il_roster_overrides.json"), encoding="utf-8") as f:
            data = json.load(f)
        assert data["104"]["aliases"]["Anne Stava-Murray"] == "Anne Stava"
        for key in ("103", "104"):
            for member in data[key]["former_members"]:
                assert member["chamber"] in ("house", "senate")
                assert member["party"] in ("D", "R")
                assert isinstance(member["district"], int) and member["name"]


# =======================
# Timeline
# =======================
class TestTimeline:
    def test_months_are_grouped_by_year_and_month(self, tmp_path, monkeypatch):
        monkeypatch.setattr(il_db, "DB_PATH", str(tmp_path / "timeline.db"))
        il_db.init_il_database()
        bills = [
            # (number, filing_date, enactment_date, public_act_number)
            (1, "12/2/2024", None, None),
            (2, "2/7/2025", "8/1/2025", "104-0001"),
            (3, "2/7/2026", "8/1/2026", "104-0500"),   # same month and day, a year later
            (4, "2/17/2026", None, None),
            (5, "10/15/2025", None, None),
            (6, "10/15/2026", None, None),
        ]
        il_db.save_il_bills_batch(104, [
            {"bill_type": "hb", "bill_number": n, "filing_date": filed, "enactment_date": enacted,
             "public_act_number": pa}
            for n, filed, enacted, pa in bills
        ])

        data = il_db.get_il_timeline_data(104)

        assert dict(zip(data["months"], data["filed"])) == {
            "2024-12": 1, "2025-02": 1, "2025-08": 0, "2025-10": 1, "2026-02": 2, "2026-08": 0, "2026-10": 1,
        }
        assert dict(zip(data["months"], data["enacted"])) == {
            "2024-12": 0, "2025-02": 0, "2025-08": 1, "2025-10": 0, "2026-02": 0, "2026-08": 1, "2026-10": 0,
        }


# =======================
# HTTP settings ILGA needs
# =======================
class TestHttp:
    def test_requests_identify_themselves_and_trust_ilgas_missing_intermediate(self, monkeypatch):
        seen = {}

        def fake_get(url, **kwargs):
            seen.update(kwargs)
            return FakeResponse(b"ok")

        monkeypatch.setattr(il._il_session, "get", fake_get)

        il.il_http_get("https://ilga.gov/ftp/Members/104HouseMembers.xml")

        agent = seen["headers"]["User-Agent"]
        assert agent and not agent.lower().startswith("python-requests")  # ILGA answers 403 to that name

        bundle = seen["verify"]
        assert isinstance(bundle, str) and os.path.isfile(bundle)  # verification stays on
        with open(bundle, encoding="utf-8") as f:
            trusted = f.read()
        with open(os.path.join(BACKEND, "certs", "ilga_intermediates.pem"), encoding="utf-8") as f:
            pem = f.read()
        body_line = pem.split("-----BEGIN CERTIFICATE-----")[1].strip().splitlines()[0]
        assert body_line in trusted
        assert trusted.count("BEGIN CERTIFICATE") > 50  # certifi's roots are still there

    def test_default_pacing_follows_ilgas_robots_file(self):
        source = open(os.path.join(BACKEND, "illinois_stats.py"), encoding="utf-8").read()
        assert re.search(r'IL_REQUEST_DELAY"\s*,\s*"10"', source)
        assert re.search(r'IL_MAX_WORKERS"\s*,\s*"1"', source)
        assert re.search(r'IL_REQUEST_INTERVAL"\s*,\s*"0"', source)  # the start-to-start pace is off unless asked for

    @pytest.fixture
    def paced(self, monkeypatch):
        """A fake clock and a scripted ILGA. Returns (log, script): log gets the (start, end)
        time of every request; script holds the answers to give, 200 once it runs out."""
        clock = {"now": 5000.0}
        log, script = [], []

        def fake_sleep(seconds):
            clock["now"] += seconds

        def fake_get(url, **kwargs):
            start = clock["now"]
            clock["now"] += 0.4  # the response takes time
            log.append((start, clock["now"]))
            answer = script.pop(0) if script else 200
            if isinstance(answer, Exception):
                raise answer
            resp = FakeResponse(b"ok")
            resp.status_code = answer

            def raise_for_status():
                if answer >= 400:
                    raise il.requests.exceptions.HTTPError(str(answer))

            resp.raise_for_status = raise_for_status
            return resp

        monkeypatch.setattr(il.time, "sleep", fake_sleep)
        monkeypatch.setattr(il.time, "monotonic", lambda: clock["now"])
        monkeypatch.setattr(il._il_session, "get", fake_get)
        monkeypatch.setattr(il, "IL_REQUEST_DELAY", 10.0)
        monkeypatch.setattr(il, "IL_REQUEST_INTERVAL", 0.0, raising=False)
        monkeypatch.setattr(il, "_il_last_response_at", None, raising=False)
        monkeypatch.setattr(il, "_il_last_request_at", None, raising=False)
        return log, script

    @staticmethod
    def waits(log):
        """Seconds between the end of each request and the start of the next."""
        return [log[i + 1][0] - log[i][1] for i in range(len(log) - 1)]

    def test_each_request_waits_the_full_delay_after_the_last_response(self, paced):
        log, _ = paced
        folder = "https://ilga.gov/ftp/legislation/104/BillStatus/XML"

        il.il_http_get(folder)  # the listing, then the first bills straight after it
        il.il_http_get(f"{folder}/10400HB0001.xml")
        il.il_http_get(f"{folder}/10400HB0002.xml")

        assert len(log) == 3
        assert min(self.waits(log)) >= 10

    def test_a_retry_waits_the_full_delay(self, paced):
        log, script = paced
        script.extend([500, il.requests.exceptions.Timeout("slow"), 200])

        il.il_http_get("https://ilga.gov/ftp/Members/104HouseMembers.xml")

        assert len(log) == 3
        assert min(self.waits(log)) >= 10

    def test_a_failed_request_is_still_followed_by_the_full_delay(self, paced):
        log, script = paced
        script.extend([404, 404, 404])
        folder = "https://ilga.gov/ftp/legislation/104/BillStatus/XML"

        with pytest.raises(RuntimeError):
            il.il_http_get(f"{folder}/10400HB0001.xml")
        il.il_http_get(f"{folder}/10400HB0002.xml")

        assert len(log) == 4
        assert min(self.waits(log)) >= 10

    @pytest.fixture
    def rated(self, monkeypatch):
        """The pace of a past-session load (D-066, D-077): no wait after an answer, requests started
        0.0715 s apart. Returns (starts, took): starts gets the start time of every request; took[0]
        is how long ILGA takes to answer."""
        clock = {"now": 9000.0}
        starts, took = [], [0.03]

        def fake_get(url, **kwargs):
            starts.append(clock["now"])
            clock["now"] += took[0]
            return FakeResponse(b"ok")

        monkeypatch.setattr(il.time, "sleep", lambda seconds: clock.__setitem__("now", clock["now"] + seconds))
        monkeypatch.setattr(il.time, "monotonic", lambda: clock["now"])
        monkeypatch.setattr(il._il_session, "get", fake_get)
        monkeypatch.setattr(il, "IL_REQUEST_DELAY", 0.0)
        monkeypatch.setattr(il, "IL_REQUEST_INTERVAL", 0.0715)
        monkeypatch.setattr(il, "_il_last_response_at", None, raising=False)
        monkeypatch.setattr(il, "_il_last_request_at", None, raising=False)
        return starts, took

    def test_past_session_pace_sends_140_requests_every_ten_seconds(self, rated):
        starts, _ = rated
        for n in range(281):
            il.il_http_get(f"https://ftp.ilga.gov/legislation/102/BillStatus/XML/10200HB{n:04d}.xml")

        gaps = [b - a for a, b in zip(starts, starts[1:])]
        assert min(gaps) >= 0.0715 - 1e-9   # never closer than 10 s / 140 ...
        assert max(gaps) <= 0.0715 + 1e-9   # ... and no slower: the 0.03 s an answer takes is not added on top
        for first in (0, 70, 140):          # any 10 seconds holds 140 requests, not 141
            assert sum(1 for t in starts if starts[first] <= t < starts[first] + 10) == 140

    def test_a_slow_answer_adds_no_wait(self, rated):
        starts, took = rated
        took[0] = 0.2   # ILGA answers slower than the interval
        for n in range(5):
            il.il_http_get(f"https://ftp.ilga.gov/legislation/102/BillStatus/XML/10200HB{n:04d}.xml")

        gaps = [b - a for a, b in zip(starts, starts[1:])]
        assert all(abs(g - 0.2) < 1e-9 for g in gaps)   # the next starts when the answer is in, with no wait added

    def test_requests_reuse_one_connection(self, monkeypatch):
        monkeypatch.setenv("NO_PROXY", "127.0.0.1")   # a proxy set on this machine must not carry the local request
        monkeypatch.setenv("no_proxy", "127.0.0.1")
        import http.server
        import threading

        ports = set()

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_GET(self):
                ports.add(self.client_address[1])
                self.send_response(200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"ok")

            def log_message(self, *args):
                pass

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            for n in range(3):
                assert il.il_http_get(f"http://127.0.0.1:{server.server_port}/{n}.xml").status_code == 200
        finally:
            server.shutdown()
            server.server_close()

        assert len(ports) == 1   # one connection kept open, not a new one (and a new handshake) for every file


# =======================
# Test isolation
# =======================
class TestIsolation:
    def test_suite_does_not_point_at_repo_data(self):
        for path in (il.IL_CACHE_DIR, il.IL_RAW_DIR, os.environ["DATABASE_PATH"], il_db.DB_PATH):
            assert not os.path.abspath(path).startswith(REPO + os.sep), path

    def test_illinois_database_does_not_follow_the_congress_setting(self):
        # The host keeps the Congress database on a persistent disk through DATABASE_PATH.
        # Illinois data ships with the code, so its tables must be read from the committed
        # file unless IL_DATABASE_PATH says otherwise.
        source = open(os.path.join(BACKEND, "illinois_database.py"), encoding="utf-8").read()
        assert re.search(r'os\.environ\.get\(\s*"IL_DATABASE_PATH"', source)
        assert not re.search(r'os\.environ\.get\(\s*"DATABASE_PATH"', source)
        assert os.environ["IL_DATABASE_PATH"] != os.environ["DATABASE_PATH"]
        assert os.path.abspath(il_db.DB_PATH) == os.path.abspath(os.environ["IL_DATABASE_PATH"])
