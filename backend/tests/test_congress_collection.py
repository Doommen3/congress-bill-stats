"""
Congress data-collection tests: parsing real GovInfo BILLSTATUS files, the
counting rules (D-040, D-046), the refresh cycle against a fake GovInfo, the
kept zips, and request pacing.

The eight files in fixtures/billstatus/ are real BILLSTATUS files of the 119th
Congress, copied unchanged from the GovInfo snapshot of 2026-02-03. Expected
values were read from each file by hand on 2026-12-03:

  hr10      "Reserved for the Speaker"; sponsor only
  hr4401    5 cosponsors, 1 of them withdrawn
  s201      Public Law 119-32; 3 cosponsors on the bill, 1 on an amendment
  s1356     2 cosponsors, 1 of them withdrawn
  s1383     a cosponsor who withdrew and later signed on again (2 entries)
  s2844     introduced by request, with an "on behalf of" member
  hjres133  Public Law 119-46 (an enacted joint resolution)
  sjres59   no cosponsors on the resolution; 3 on its amendments, one of them
            the resolution's own sponsor

Three more are from GovInfo's zips of 2026-12-03 and are added only by the
tests that name them:

  s766      Public Law 119-120, with its "Became Public Law" actions
  hr766     never left committee, yet its file carries a <laws> entry for Public
            Law 119-120. Congress.gov (read 2026-12-03) gives that law to S. 766
            and lists no law for H.R. 766: an error in GovInfo's file (D-053)
  hr3377    Private Law 119-1

Five more are from GovInfo's zips of 2026-12-03 for older Congresses, each the
first of its kind met when the 108th to 118th were loaded (TestOlderCongresses):

  113hr4200   still in GovInfo's 1.0.0 layout (<billType>, <billNumber>); a
              sponsor and 9 cosponsors
  117hr9      "Reserved for the Speaker.", 1.0.0 layout, no sponsor
  110hjres43  Public Law 110-91; the file names no sponsor (its actions say the
              resolution "is considered passed House" under a budget resolution)
  115hr228    Public Law 115-93: a <laws> entry and "Signed by President."
              twice, but no "Became Public Law No:" action (D-056)
  110s2499    Public Law 110-173, and a second <laws> entry for Public Law
              108-173, which no action in the file mentions (D-057)
"""
import hashlib
import io
import json
import os
import re
import shutil
import subprocess
import sys
import zipfile
from datetime import datetime, timedelta, timezone

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import congress_stats as cs

FIXTURES = os.path.join(os.path.dirname(__file__), "fixtures", "billstatus")
BACKEND = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REPO = os.path.dirname(BACKEND)

COUNTED = ("hr", "s", "hjres", "sjres")
NOT_COUNTED = ("hres", "sres", "hconres", "sconres")
REAL_FILES = (
    "BILLSTATUS-119hr10.xml", "BILLSTATUS-119hr4401.xml",
    "BILLSTATUS-119s201.xml", "BILLSTATUS-119s1356.xml", "BILLSTATUS-119s1383.xml", "BILLSTATUS-119s2844.xml",
    "BILLSTATUS-119hjres133.xml", "BILLSTATUS-119sjres59.xml",
)
ROW_FIELDS = {  # what frontend/static/app.js reads from a Congress row
    "bioguideId", "sponsorName", "party", "state", "chamber",
    "sponsored_total", "primary_sponsor_total", "cosponsor_total", "original_cosponsor_total",
    "enacted_total", "public_law_count", "private_law_count",
}


def fixture_bytes(name):
    with open(os.path.join(FIXTURES, name), "rb") as f:
        return f.read()


def parse_fixture(name, congress=119):
    return cs.parse_bill_status(fixture_bytes(f"BILLSTATUS-{congress}{name}.xml"))


def ids(people):
    return [p["bioguide_id"] for p in people]


# =======================
# Parsing (real GovInfo files)
# =======================
class TestParser:
    def test_identity_and_sponsor_fields(self):
        bill = parse_fixture("hr10")
        assert (bill["congress"], bill["type"], bill["number"]) == (119, "hr", 10)
        assert bill["introduced_date"] == "2025-01-03"
        sponsor = bill["sponsor"]
        assert sponsor["bioguide_id"] == "J000299"
        assert sponsor["name"] == "Rep. Johnson, Mike [R-LA-4]"
        assert (sponsor["party"], sponsor["state"]) == ("R", "LA")
        assert bill["cosponsors"] == [] and bill["laws"] == []

    def test_cosponsors_of_an_amendment_are_not_cosponsors_of_the_measure(self):
        # The file's first <cosponsors> element belongs to S.Amdt. 2359. The old
        # reader credited those people to the resolution.
        bill = parse_fixture("sjres59")
        assert bill["sponsor"]["bioguide_id"] == "K000384"
        assert bill["cosponsors"] == []

    def test_a_bill_with_cosponsors_of_its_own_and_on_an_amendment(self):
        # Tom Cotton cosponsors both S. 201 and its amendment: one entry, from the bill.
        bill = parse_fixture("s201")
        assert ids(bill["cosponsors"]) == ["C001095", "B001299", "W000805"]
        assert [c["original"] for c in bill["cosponsors"]] == [True, False, False]
        cotton = bill["cosponsors"][0]
        assert (cotton["name"], cotton["party"], cotton["state"]) == ("Sen. Cotton, Tom [R-AR]", "R", "AR")

    def test_withdrawn_cosponsors_are_left_out(self):
        senate = parse_fixture("s1356")       # Shaheen signed on 2025-04-08, withdrew 2025-04-09
        assert ids(senate["cosponsors"]) == ["V000128"]
        assert senate["cosponsors"][0]["original"] is False

        house = parse_fixture("hr4401")       # Blake Moore withdrew 2025-07-23
        assert ids(house["cosponsors"]) == ["E000235", "M001212", "N000193", "B001327"]
        assert [c["original"] for c in house["cosponsors"]] == [True, False, False, False]

    def test_a_member_who_withdrew_and_signed_on_again_counts_once(self):
        # Warnock: 2025-07-10 (withdrawn 2025-07-14), then 2025-09-18 with no withdrawal.
        bill = parse_fixture("s1383")
        found = ids(bill["cosponsors"])
        assert sorted(found) == sorted(
            ["G000555", "M000934", "B001277", "M001244", "K000383", "H001076", "W000790"]
        )
        assert found.count("W000790") == 1
        originals = sorted(c["bioguide_id"] for c in bill["cosponsors"] if c["original"])
        assert originals == ["B001277", "G000555", "M000934"]

    def test_by_request_sponsor_is_the_sponsor_and_on_behalf_of_is_nobody(self):
        bill = parse_fixture("s2844")
        assert bill["sponsor"]["bioguide_id"] == "L000577"
        assert bill["sponsor"]["by_request"] is True
        assert parse_fixture("hr10")["sponsor"]["by_request"] is False
        # <onBehalfOfSponsor> names Roger Marshall; he neither sponsors nor cosponsors S. 2844.
        assert bill["cosponsors"] == []

    def test_law_number_type_and_date(self):
        # Both files log "Became Public Law No: ..." twice (action codes E40000 and 36000): one law each.
        assert parse_fixture("hjres133")["laws"] == [
            {"type": "Public Law", "number": "119-46", "date": "2025-12-02"}
        ]
        assert parse_fixture("s201")["laws"] == [
            {"type": "Public Law", "number": "119-32", "date": "2025-08-14"}
        ]

    def test_private_law(self):
        # Logged as "Became Private Law No: 119-1." (action codes E40000 and 41000).
        bill = parse_fixture("hr3377")
        assert bill["laws"] == [{"type": "Private Law", "number": "119-1", "date": "2026-03-26"}]
        assert bill["laws_set_aside"] == []

    def test_a_law_entry_with_no_became_law_action_is_not_a_law(self):
        # D-053: a measure is enacted only when its file says so twice, in <laws> and in a
        # "Became ... Law No:" action. H.R. 766 has the entry alone and was never enacted.
        wrong = parse_fixture("hr766")
        assert wrong["laws"] == []
        assert wrong["laws_set_aside"] == [{"type": "Public Law", "number": "119-120"}]

        right = parse_fixture("s766")
        assert right["laws"] == [{"type": "Public Law", "number": "119-120", "date": "2026-10-07"}]
        assert right["laws_set_aside"] == []

    def test_a_became_law_action_with_no_law_entry_is_not_a_law_either(self):
        raw = make_bill("s", 9000, sponsor=person("S000001", "Sen. Stone, Sam [D-OH]", "D", "OH"),
                        law=("Public Law", "119-98", "2026-11-30"))
        raw = re.sub(rb"<laws>.*?</laws>", b"", raw, flags=re.S)
        bill = cs.parse_bill_status(raw)
        assert bill["laws"] == []
        assert bill["laws_set_aside"] == [{"type": "Public Law", "number": "119-98"}]

    def test_a_bill_with_no_sponsor_still_parses(self):
        # No file in the 2026-02-03 snapshot lacks a sponsor, so this one is hr10 with the element cut out.
        raw = re.sub(rb"<sponsors>.*?</sponsors>", b"", fixture_bytes("BILLSTATUS-119hr10.xml"), flags=re.S)
        bill = cs.parse_bill_status(raw)
        assert bill["sponsor"] is None
        assert (bill["type"], bill["number"]) == ("hr", 10)

    def test_the_sponsor_is_never_listed_as_a_cosponsor_of_the_same_bill(self):
        me = person("S000001", "Rep. Stone, Sam [D-OH-1]", "D", "OH")
        bill = cs.parse_bill_status(make_bill("hr", 9000, sponsor=me, cosponsors=[
            cosponsor(me), cosponsor(person("T000001", "Rep. Trent, Tina [R-OH-2]", "R", "OH")),
        ]))
        assert ids(bill["cosponsors"]) == ["T000001"]


# =======================
# Helpers: bill files in GovInfo's layout, a fake GovInfo, a clock
# =======================
def person(bioguide, name, party, state):
    return {"bioguide": bioguide, "name": name, "party": party, "state": state}


def cosponsor(who, original=False, date="2025-03-03", withdrawn=None):
    return dict(who, original=original, date=date, withdrawn=withdrawn)


def make_bill(bill_type, number, sponsor=None, cosponsors=(), introduced="2025-03-03", law=None, congress=119):
    """A bill-status file in the layout of the real fixtures (BILLSTATUS 3.0.0). law: ("Public Law", "119-99", date)."""
    def who(p):
        last, first = p["name"].split(" [")[0].split(". ", 1)[1].split(", ")
        return (
            f"<bioguideId>{p['bioguide']}</bioguideId><fullName>{p['name']}</fullName>"
            f"<firstName>{first}</firstName><lastName>{last}</lastName>"
            f"<party>{p['party']}</party><state>{p['state']}</state>"
        )

    sponsors = f"<sponsors><item>{who(sponsor)}<isByRequest>N</isByRequest></item></sponsors>" if sponsor else ""
    co_items = "".join(
        f"<item>{who(c)}<sponsorshipDate>{c['date']}</sponsorshipDate>"
        f"<isOriginalCosponsor>{'True' if c['original'] else 'False'}</isOriginalCosponsor>"
        + (f"<sponsorshipWithdrawnDate>{c['withdrawn']}</sponsorshipWithdrawnDate>" if c["withdrawn"] else "")
        + "</item>"
        for c in cosponsors
    )
    actions = f"<item><actionDate>{introduced}</actionDate><text>Introduced.</text><type>IntroReferral</type></item>"
    laws = ""
    if law:
        law_type, law_number, law_date = law
        became = f"Became {law_type} No: {law_number}."
        actions = "".join(
            f"<item><actionDate>{law_date}</actionDate><text>{became}</text><type>{kind}</type>"
            f"<actionCode>{code}</actionCode></item>"
            for kind, code in (("President", "E40000"), ("BecameLaw", "36000"))
        ) + actions
        laws = f"<laws><item><type>{law_type}</type><number>{law_number}</number></item></laws>"
    chamber = "House" if bill_type.startswith("h") else "Senate"
    return (
        '<?xml version="1.0" encoding="utf-8" standalone="no"?>\n<billStatus>\n<version>3.0.0</version>\n<bill>\n'
        f"<number>{number}</number><updateDate>2026-01-05T10:00:00Z</updateDate>"
        f"<originChamber>{chamber}</originChamber><originChamberCode>{chamber[0]}</originChamberCode>"
        f"<type>{bill_type.upper()}</type><introducedDate>{introduced}</introducedDate><congress>{congress}</congress>\n"
        f"<actions>{actions}</actions>\n{sponsors}\n"
        + (f"<cosponsors>{co_items}</cosponsors>\n" if co_items else "")
        + f"{laws}\n<title>Test measure {number}</title>\n</bill>\n</billStatus>\n"
    ).encode("utf-8")


class FakeResponse:
    def __init__(self, content, status_code=200):
        self.content = content
        self.text = content.decode("utf-8", errors="replace")
        self.status_code = status_code
        self.headers = {}

    def json(self):
        return json.loads(self.content)

    def raise_for_status(self):
        if self.status_code >= 400:
            raise cs.requests.exceptions.HTTPError(f"HTTP {self.status_code}")

    def iter_content(self, chunk_size=65536):
        for start in range(0, len(self.content), chunk_size):
            yield self.content[start:start + chunk_size]


class FakeGovInfo:
    """
    Stands in for govinfo.gov/bulkdata. Every request the code makes must go through
    congress_stats.govinfo_get. The listing has the shape GovInfo served for
    /bulkdata/json/BILLSTATUS/119/sjres on 2026-12-03: {"files": [...]}, one entry per
    bill file plus one for the zip of that type, each with the ten keys below.
    """

    def __init__(self, congress=119):
        self.congress = congress
        self.files = {t: {} for t in COUNTED + NOT_COUNTED}   # type -> {file name: bytes}
        self.zip_stamps = {t: "01-Dec-2026 12:31" for t in COUNTED + NOT_COUNTED}
        self.left_out_of_zip = set()
        self.zipless = set()   # types whose listing names no zip
        self.zip_links = {}    # type -> the address its listing gives for the zip, when not GovInfo's own
        self.calls = []

    def put(self, raw, stamp=None, name=None):
        """Add or replace a bill file; its type's zip gets the new timestamp. name: a real file's own name."""
        if name:
            bill_type = re.fullmatch(rf"BILLSTATUS-{self.congress}([a-z]+)\d+\.xml", name).group(1)
        else:
            number = re.search(rb"<number>(\d+)</number>", raw).group(1).decode()
            bill_type = re.search(rb"<type>(\w+)</type>", raw).group(1).decode().lower()
            name = f"BILLSTATUS-{self.congress}{bill_type}{number}.xml"
        self.files[bill_type][name] = raw
        if stamp:
            self.zip_stamps[bill_type] = stamp

    def zip_name(self, bill_type):
        return f"BILLSTATUS-{self.congress}-{bill_type}.zip"

    def zip_bytes(self, bill_type):
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
            for name, raw in sorted(self.files[bill_type].items()):
                if name not in self.left_out_of_zip:
                    z.writestr(zipfile.ZipInfo(name, date_time=(2026, 12, 1, 12, 31, 0)), raw)
        return buf.getvalue()

    def _entry(self, bill_type, name, size, stamp):
        ext = name.rsplit(".", 1)[-1]
        return {
            "displayLabel": name, "fileExtension": ext, "folder": False,
            "formattedLastModifiedTime": stamp, "formattedSize": f"{size / 1024:.1f} KB",
            "justFileName": name,
            "link": f"https://www.govinfo.gov/bulkdata/BILLSTATUS/{self.congress}/{bill_type}/{name}",
            "mimeType": f"application/{ext}", "name": name, "size": size,
        }

    def listing(self, bill_type):
        entries = [
            self._entry(bill_type, name, len(raw), "10-Nov-2026 12:22")
            for name, raw in sorted(self.files[bill_type].items())
        ]
        if bill_type not in self.zipless:
            entry = self._entry(
                bill_type, self.zip_name(bill_type), len(self.zip_bytes(bill_type)), self.zip_stamps[bill_type]
            )
            entry["link"] = self.zip_links.get(bill_type, entry["link"])
            entries.append(entry)
        return json.dumps({"files": entries}).encode("utf-8")

    def get(self, url, *args, **kwargs):
        self.calls.append(url)
        m = re.fullmatch(rf"https://www\.govinfo\.gov/bulkdata/json/BILLSTATUS/{self.congress}/(\w+)/?", url)
        if m and m.group(1) in self.files:
            return FakeResponse(self.listing(m.group(1)))
        m = re.fullmatch(
            rf"https://www\.govinfo\.gov/bulkdata/BILLSTATUS/{self.congress}/(\w+)/BILLSTATUS-{self.congress}-(\w+)\.zip",
            url,
        )
        if m and m.group(1) == m.group(2) and m.group(1) in self.files:
            return FakeResponse(self.zip_bytes(m.group(1)))
        raise RuntimeError(f"FakeGovInfo has no {url}")

    def listings_requested(self):
        return sorted(u.rstrip("/").rsplit("/", 1)[-1] for u in self.calls if "/bulkdata/json/" in u)

    def zips_requested(self):
        return sorted(u.rsplit("-", 1)[-1][:-4] for u in self.calls if u.endswith(".zip"))


@pytest.fixture
def clock(monkeypatch):
    """congress_stats takes every timestamp from _now(); tests move it by hand."""
    state = {"now": datetime(2026, 12, 3, 9, 40, 0, tzinfo=timezone.utc)}
    monkeypatch.setattr(cs, "_now", lambda: state["now"])
    return state


@pytest.fixture
def govinfo(tmp_path, monkeypatch, clock):
    """A fake GovInfo holding the eight real files, wired to a temp cache folder and raw-file folder."""
    fake = FakeGovInfo()
    for name in REAL_FILES:
        fake.put(fixture_bytes(name))
    monkeypatch.setattr(cs, "govinfo_get", fake.get)
    monkeypatch.setattr(cs, "CONGRESS_CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.setattr(cs, "GOVINFO_RAW_DIR", str(tmp_path / "raw"))
    monkeypatch.setattr(cs, "GOVINFO_REQUEST_DELAY", 0)
    return fake


def run_refresh(fake, **kwargs):
    fake.calls.clear()
    return cs.build_congress_stats(119, **kwargs)


def rows_for(stats, bioguide):
    return [r for r in stats["rows"] if r["bioguideId"] == bioguide]


def row(stats, bioguide):
    matches = rows_for(stats, bioguide)
    assert len(matches) == 1, f"expected one row for {bioguide}, got {len(matches)}"
    return matches[0]


def stored(congress=119):
    with open(cs.congress_cache_path(congress), encoding="utf-8") as f:
        return json.load(f)


def fingerprint(congress=119):
    with open(cs.congress_cache_path(congress), "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def as_time(text):
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


# =======================
# Refresh cycle and counting rules
# =======================
class TestBuild:
    def test_first_run_reads_four_listings_and_four_zips(self, govinfo):
        govinfo.put(make_bill("hres", 5, sponsor=person("X000001", "Rep. Extra, Ed [D-IL-1]", "D", "IL")))
        govinfo.put(make_bill("sconres", 7, sponsor=person("X000002", "Sen. Extra, Eve [R-IL]", "R", "IL")))

        stats = run_refresh(govinfo)

        # Simple and concurrent resolutions are not counted (D-040) and not even asked for.
        assert govinfo.listings_requested() == sorted(COUNTED)
        assert govinfo.zips_requested() == sorted(COUNTED)
        assert len(govinfo.calls) == 8
        assert stats["congress"] == 119
        assert stats["summary"]["total_bills"] == 8
        assert rows_for(stats, "X000001") == [] and rows_for(stats, "X000002") == []

    def test_totals_from_the_real_files(self, govinfo):
        stats = run_refresh(govinfo)
        summary, rows = stats["summary"], stats["rows"]

        assert summary["total_bills"] == 8
        assert summary["bills_without_sponsor"] == 0
        assert (summary["total_laws"], summary["public_laws"], summary["private_laws"]) == (2, 2, 0)
        assert summary["laws_without_sponsor"] == 0
        assert summary["total_legislators"] == 25
        assert len(rows) == 25
        for r in rows:
            assert ROW_FIELDS <= set(r), r
            assert r["sponsored_total"] == r["primary_sponsor_total"]
            assert r["enacted_total"] == r["public_law_count"] + r["private_law_count"]

        # Acceptance 2 of the plan.
        assert sum(r["sponsored_total"] for r in rows) + summary["bills_without_sponsor"] == summary["total_bills"]
        assert sum(r["enacted_total"] for r in rows) + summary["laws_without_sponsor"] == summary["total_laws"]
        # 4 on hr4401, 3 on s201, 1 on s1356, 7 on s1383, 3 on hjres133, none on sjres59.
        assert sum(r["cosponsor_total"] for r in rows) == 18
        assert sum(r["original_cosponsor_total"] for r in rows) == 8

    def test_rows_of_sponsors_and_cosponsors(self, govinfo):
        stats = run_refresh(govinfo)

        scott = row(stats, "S001217")      # sponsors s1356 and s1383
        assert scott["sponsorName"] == "Sen. Scott, Rick [R-FL]"
        assert (scott["party"], scott["state"], scott["chamber"].lower()) == ("R", "FL", "senate")
        assert (scott["sponsored_total"], scott["cosponsor_total"], scott["enacted_total"]) == (2, 0, 0)

        aderholt = row(stats, "A000055")   # sponsors hjres133, Public Law 119-46
        assert aderholt["chamber"].lower() == "house"
        assert (aderholt["sponsored_total"], aderholt["enacted_total"]) == (1, 1)
        assert (aderholt["public_law_count"], aderholt["private_law_count"]) == (1, 0)

        kelly = row(stats, "K000377")      # sponsors s201, Public Law 119-32
        assert (kelly["sponsored_total"], kelly["enacted_total"], kelly["public_law_count"]) == (1, 1, 1)

        cotton = row(stats, "C001095")     # original cosponsor of s201; his amendment cosponsorship adds nothing
        assert (cotton["sponsored_total"], cotton["cosponsor_total"], cotton["original_cosponsor_total"]) == (0, 1, 1)

        warnock = row(stats, "W000790")    # withdrew from s1383 and signed on again
        assert (warnock["cosponsor_total"], warnock["original_cosponsor_total"]) == (1, 0)

        kaine = row(stats, "K000384")      # sponsors sjres59 and cosponsors an amendment to it
        assert (kaine["sponsored_total"], kaine["cosponsor_total"]) == (1, 0)

        lee = row(stats, "L000577")        # by-request bills count for the sponsor (D-046)
        assert lee["sponsored_total"] == 1

        # Seen only as a withdrawn cosponsor, an amendment cosponsor, or "on behalf of": no row.
        for nobody in ("M001213", "S001181", "K000394", "M001198"):
            assert rows_for(stats, nobody) == [], nobody

    def test_stats_file_is_written_with_its_verification_record(self, govinfo, clock):
        stats = run_refresh(govinfo)

        on_disk = stored()
        assert on_disk == stats
        assert os.path.basename(cs.congress_cache_path(119)) == "stats_119.json"
        assert on_disk["generated_at"] == int(clock["now"].timestamp())

        check = on_disk["verification"]
        assert check["complete"] is True
        assert as_time(check["verified_at"]) == clock["now"]
        assert check["checks"] and all(check["checks"].values())
        assert check["member_conflicts"] == []
        assert check["laws_set_aside"] == []
        assert set(check["types"]) == set(COUNTED)
        counts = {t: (check["types"][t]["listed"], check["types"][t]["parsed"]) for t in COUNTED}
        assert counts == {"hr": (2, 2), "s": (4, 4), "hjres": (1, 1), "sjres": (1, 1)}
        assert all(check["types"][t]["zip_modified"] == "01-Dec-2026 12:31" for t in COUNTED)

    def test_quiet_night_requests_no_zip_and_moves_only_the_check_time(self, govinfo, clock):
        # D-049: the file is not rebuilt, but it records that GovInfo was read and still matches.
        run_refresh(govinfo)
        before = stored()
        clock["now"] += timedelta(days=1)

        second = run_refresh(govinfo)

        assert govinfo.zips_requested() == []
        assert govinfo.listings_requested() == sorted(COUNTED)
        after = stored()
        assert second == after
        assert as_time(after["verification"]["verified_at"]) == clock["now"]
        assert after["generated_at"] == before["generated_at"]
        before["verification"].pop("verified_at")
        after["verification"].pop("verified_at")
        assert after == before

    def test_a_listing_that_names_a_file_the_zip_does_not_hold_is_not_a_quiet_night(self, govinfo, clock):
        # GovInfo lists a new bill file but the zip keeps its old timestamp. The stats file no
        # longer matches the listing, so it must not be marked as checked.
        run_refresh(govinfo)
        before = fingerprint()
        clock["now"] += timedelta(days=1)
        govinfo.put(make_bill("hr", 9001, sponsor=person("J000299", "Rep. Johnson, Mike [R-LA-4]", "R", "LA")))
        govinfo.left_out_of_zip.add("BILLSTATUS-119hr9001.xml")

        with pytest.raises(cs.CongressBuildError):
            run_refresh(govinfo)

        assert fingerprint() == before
        assert govinfo.zips_requested() == []   # the kept zip is the one GovInfo still serves

    def test_only_the_changed_zip_is_requested(self, govinfo, clock):
        run_refresh(govinfo)
        clock["now"] += timedelta(days=1)
        govinfo.put(make_bill(
            "s", 9001, sponsor=person("S001217", "Sen. Scott, Rick [R-FL]", "R", "FL"), introduced="2026-11-30",
            law=("Public Law", "119-99", "2026-12-01"),
        ), stamp="02-Dec-2026 23:05")

        stats = run_refresh(govinfo)

        assert govinfo.zips_requested() == ["s"]
        assert stats["summary"]["total_bills"] == 9
        assert stats["summary"]["total_laws"] == 3
        assert (row(stats, "S001217")["sponsored_total"], row(stats, "S001217")["enacted_total"]) == (3, 1)
        assert stats["generated_at"] == int(clock["now"].timestamp())
        senate = stats["verification"]["types"]["s"]
        assert (senate["listed"], senate["parsed"], senate["zip_modified"]) == (5, 5, "02-Dec-2026 23:05")
        assert stored() == stats

    def test_a_zip_that_does_not_hold_what_the_listing_names_writes_nothing(self, govinfo):
        govinfo.left_out_of_zip.add("BILLSTATUS-119s1356.xml")

        with pytest.raises(cs.CongressBuildError):
            run_refresh(govinfo)

        assert not os.path.exists(cs.congress_cache_path(119))

    def test_a_failed_check_leaves_the_last_good_file_alone(self, govinfo, clock):
        run_refresh(govinfo)
        before = fingerprint()
        clock["now"] += timedelta(days=1)
        govinfo.put(make_bill("hr", 9001, sponsor=person("J000299", "Rep. Johnson, Mike [R-LA-4]", "R", "LA")),
                    stamp="02-Dec-2026 23:05")
        govinfo.left_out_of_zip.add("BILLSTATUS-119hr9001.xml")

        with pytest.raises(cs.CongressBuildError):
            run_refresh(govinfo)

        assert fingerprint() == before

    @pytest.mark.parametrize("where", ["sponsor name", "cosponsor name", "party", "state", "bioguide id"])
    def test_markup_in_a_members_text_writes_nothing(self, govinfo, where):
        # D-062: the page writes these fields into its table as HTML, and the nightly job carries
        # GovInfo's text to the live site with nobody reading it first.
        markup = "&lt;img src=x onerror=alert(1)&gt;"   # in the file as XML; read back as <img ...>
        marked = {
            "sponsor name": person("X000001", f"Rep. Extra, Ed {markup} [D-IL-1]", "D", "IL"),
            "cosponsor name": person("X000001", f"Rep. Extra, Ed {markup} [D-IL-1]", "D", "IL"),
            "party": person("X000001", "Rep. Extra, Ed [D-IL-1]", markup, "IL"),
            "state": person("X000001", "Rep. Extra, Ed [D-IL-1]", "D", markup),
            "bioguide id": person("X000001&lt;b&gt;", "Rep. Extra, Ed [D-IL-1]", "D", "IL"),
        }[where]
        if where == "cosponsor name":
            govinfo.put(make_bill("hr", 9001, sponsor=person("J000299", "Rep. Johnson, Mike [R-LA-4]", "R", "LA"),
                                  cosponsors=[cosponsor(marked)]))
        else:
            govinfo.put(make_bill("hr", 9001, sponsor=marked))

        with pytest.raises(cs.CongressBuildError):
            run_refresh(govinfo)

        assert not os.path.exists(cs.congress_cache_path(119))

    def test_quotes_apostrophes_and_ampersands_in_a_name_are_ordinary_text(self, govinfo):
        # Real names carry them; only < and > are refused (D-062).
        govinfo.put(make_bill("hr", 9001, sponsor=person("X000001", 'Rep. O\'Extra, Ed "Eddie" &amp; Co [D-IL-1]', "D", "IL")))

        stats = run_refresh(govinfo)

        assert row(stats, "X000001")["sponsorName"] == 'Rep. O\'Extra, Ed "Eddie" & Co [D-IL-1]'

    def test_law_named_on_two_bills_counts_for_the_one_with_the_action(self, govinfo):
        for name in ("hr766", "s766", "hr3377"):
            govinfo.put(fixture_bytes(f"BILLSTATUS-119{name}.xml"))

        stats = run_refresh(govinfo)
        summary = stats["summary"]

        assert summary["total_bills"] == 11
        # s201 and hjres133, plus S. 766 (public) and H.R. 3377 (private). H.R. 766 adds none.
        assert (summary["total_laws"], summary["public_laws"], summary["private_laws"]) == (4, 3, 1)
        assert sum(r["enacted_total"] for r in stats["rows"]) == 4
        garcia, ernst, norman = (row(stats, who) for who in ("G000598", "E000295", "N000190"))
        assert (garcia["sponsored_total"], garcia["enacted_total"], garcia["public_law_count"]) == (1, 0, 0)
        assert (ernst["sponsored_total"], ernst["enacted_total"], ernst["public_law_count"]) == (1, 1, 1)
        assert (norman["enacted_total"], norman["public_law_count"], norman["private_law_count"]) == (1, 0, 1)
        # What was not counted is on the record, and explained: S. 766 confirms that law number.
        assert stats["verification"]["laws_set_aside"] == [
            {"bill": "hr766", "type": "Public Law", "number": "119-120"}
        ]
        assert all(stats["verification"]["checks"].values())

    def test_half_the_evidence_for_a_law_no_other_bill_confirms_writes_nothing(self, govinfo):
        # Without S. 766 nothing says which measure became Public Law 119-120: a law may be
        # missing from the count, so the build must not pass its checks.
        govinfo.put(fixture_bytes("BILLSTATUS-119hr766.xml"))

        with pytest.raises(cs.CongressBuildError, match="119-120"):
            run_refresh(govinfo)

        assert not os.path.exists(cs.congress_cache_path(119))

    def test_bill_without_a_sponsor_is_counted_as_a_bill(self, govinfo):
        govinfo.put(make_bill("hr", 9002, sponsor=None, cosponsors=[
            cosponsor(person("F000481", "Rep. Figures, Shomari [D-AL-2]", "D", "AL")),
        ]))

        stats = run_refresh(govinfo)
        summary = stats["summary"]

        assert (summary["total_bills"], summary["bills_without_sponsor"]) == (9, 1)
        assert sum(r["sponsored_total"] for r in stats["rows"]) == 8
        assert row(stats, "F000481")["cosponsor_total"] == 1

    def test_party_state_and_name_come_from_the_members_most_recent_bill(self, govinfo):
        # A member who left their party in mid-2025. The most recent bill is neither the
        # first nor the last one read.
        def doe(party):
            return person("D000999", f"Rep. Doe, Jane [{party}-NJ-2]", party, "NJ")

        govinfo.put(make_bill("hr", 9001, sponsor=doe("R"), introduced="2025-02-01"))
        govinfo.put(make_bill("hr", 9002, sponsor=person("J000299", "Rep. Johnson, Mike [R-LA-4]", "R", "LA"),
                              cosponsors=[cosponsor(doe("I"), date="2025-09-02")], introduced="2025-09-01"))
        govinfo.put(make_bill("hr", 9003, sponsor=doe("R"), introduced="2025-05-01"))

        stats = run_refresh(govinfo)

        jane = row(stats, "D000999")
        assert (jane["party"], jane["state"], jane["sponsorName"]) == ("I", "NJ", "Rep. Doe, Jane [I-NJ-2]")
        assert (jane["sponsored_total"], jane["cosponsor_total"]) == (2, 1)
        conflicts = stats["verification"]["member_conflicts"]
        assert [c["bioguideId"] for c in conflicts] == ["D000999"]

    def test_member_of_both_chambers_gets_one_row_per_chamber(self, govinfo):
        govinfo.put(make_bill("hr", 9004, sponsor=person("R000999", "Rep. Roe, Sam [D-MI-8]", "D", "MI"),
                              introduced="2025-01-10"))
        govinfo.put(make_bill("s", 9004, sponsor=person("R000999", "Sen. Roe, Sam [D-MI]", "D", "MI"),
                              introduced="2025-11-05"))

        stats = run_refresh(govinfo)

        by_chamber = {r["chamber"].lower(): r for r in rows_for(stats, "R000999")}
        assert set(by_chamber) == {"house", "senate"}
        assert by_chamber["house"]["sponsorName"] == "Rep. Roe, Sam [D-MI-8]"
        assert by_chamber["senate"]["sponsorName"] == "Sen. Roe, Sam [D-MI]"
        assert (by_chamber["house"]["sponsored_total"], by_chamber["senate"]["sponsored_total"]) == (1, 1)
        assert len(stats["rows"]) == 27
        assert stats["summary"]["total_legislators"] == 26   # people, not rows


# =======================
# Older Congresses (real files from GovInfo's zips of 2026-12-03)
# =======================
def fake_congress(congress, names, monkeypatch, tmp_path):
    """A fake GovInfo for one older Congress holding the named real files, wired as the govinfo fixture is."""
    fake = FakeGovInfo(congress)
    for name in names:
        fake.put(fixture_bytes(f"BILLSTATUS-{name}.xml"), name=f"BILLSTATUS-{name}.xml")
    monkeypatch.setattr(cs, "govinfo_get", fake.get)
    monkeypatch.setattr(cs, "CONGRESS_CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.setattr(cs, "GOVINFO_RAW_DIR", str(tmp_path / "raw"))
    monkeypatch.setattr(cs, "GOVINFO_REQUEST_DELAY", 0)
    return fake


class TestOlderCongresses:
    def test_a_file_in_the_old_layout_reads_like_any_other(self):
        # D-058: 13 files of the 113th, 115th and 117th still say <billType>HR</billType> and <billNumber>.
        bill = parse_fixture("hr4200", congress=113)
        assert (bill["congress"], bill["type"], bill["number"]) == (113, "hr", 4200)
        assert bill["introduced_date"] == "2014-03-11"
        sponsor = bill["sponsor"]
        assert (sponsor["bioguide_id"], sponsor["name"]) == ("L000569", "Rep. Luetkemeyer, Blaine [R-MO-3]")
        assert (sponsor["party"], sponsor["state"], sponsor["by_request"]) == ("R", "MO", False)
        assert ids(bill["cosponsors"]) == [
            "P000594", "M000087", "M001156", "H001047", "M001160", "M001191", "R000598", "F000454", "S001190",
        ]
        assert not any(c["original"] for c in bill["cosponsors"])
        assert bill["laws"] == [] and bill["laws_set_aside"] == []

    def test_a_reserved_number_in_the_old_layout_has_no_sponsor(self):
        # "Reserved for the Speaker.": an empty <sponsors/> element.
        bill = parse_fixture("hr9", congress=117)
        assert (bill["congress"], bill["type"], bill["number"]) == (117, "hr", 9)
        assert bill["sponsor"] is None
        assert bill["cosponsors"] == [] and bill["laws"] == []

    def test_a_measure_with_no_sponsor_can_be_a_law(self):
        # The file has no <sponsors> element at all, and both halves of the evidence for Public Law 110-91.
        bill = parse_fixture("hjres43", congress=110)
        assert (bill["congress"], bill["type"], bill["number"]) == (110, "hjres", 43)
        assert bill["sponsor"] is None
        assert bill["laws"] == [{"type": "Public Law", "number": "110-91", "date": "2007-09-29"}]
        assert bill["laws_set_aside"] == []

    def test_signing_stands_in_when_the_file_has_no_became_law_action(self):
        # D-056: 112 public laws of the 115th are recorded this way. The date is the signing date.
        bill = parse_fixture("hr228", congress=115)
        assert bill["laws"] == [{"type": "Public Law", "number": "115-93", "date": "2017-12-18"}]
        assert bill["laws_set_aside"] == []

    def test_signing_does_not_stand_in_for_a_law_number_of_another_congress(self):
        raw = make_bill("hr", 9000, sponsor=person("S000001", "Rep. Stone, Sam [D-OH-1]", "D", "OH"),
                        law=("Public Law", "118-98", "2026-11-30"))
        raw = raw.replace(b"Became Public Law No: 118-98.", b"Signed by President.")
        assert b"Became Public Law" not in raw and raw.count(b"Signed by President.") == 2
        bill = cs.parse_bill_status(raw)
        assert bill["laws"] == []
        assert bill["laws_set_aside"] == [{"type": "Public Law", "number": "118-98"}]

    def test_signing_does_not_stand_in_when_the_file_has_a_became_law_action(self):
        # The action names 119-98. A second entry for 119-97 has only the signing behind it: set aside.
        raw = make_bill("hr", 9000, sponsor=person("S000001", "Rep. Stone, Sam [D-OH-1]", "D", "OH"),
                        law=("Public Law", "119-98", "2026-11-30"))
        raw = raw.replace(b"</laws>", b"<item><type>Public Law</type><number>119-97</number></item></laws>")
        raw = raw.replace(
            b"<actions>",
            b"<actions><item><actionDate>2026-11-30</actionDate><text>Signed by President.</text><type>President</type></item>",
        )
        bill = cs.parse_bill_status(raw)
        assert bill["laws"] == [{"type": "Public Law", "number": "119-98", "date": "2026-11-30"}]
        assert bill["laws_set_aside"] == [{"type": "Public Law", "number": "119-97"}]

    def test_a_second_law_entry_numbered_for_another_congress_is_set_aside(self):
        bill = parse_fixture("s2499", congress=110)
        assert bill["sponsor"]["bioguide_id"] == "B000243"
        assert ids(bill["cosponsors"]) == ["G000386"]
        assert bill["laws"] == [{"type": "Public Law", "number": "110-173", "date": "2007-12-29"}]
        assert bill["laws_set_aside"] == [{"type": "Public Law", "number": "108-173"}]

    def test_build_counts_a_law_with_no_sponsor_on_nobodys_row(self, monkeypatch, tmp_path, clock):
        fake_congress(110, ("110hjres43", "110s2499"), monkeypatch, tmp_path)

        stats = cs.build_congress_stats(110)
        summary, rows = stats["summary"], stats["rows"]

        assert (summary["total_bills"], summary["bills_without_sponsor"]) == (2, 1)
        assert (summary["total_laws"], summary["public_laws"], summary["private_laws"]) == (2, 2, 0)
        # D-055: the law with no sponsor is counted, and the totals still add up.
        assert summary["laws_without_sponsor"] == 1
        assert sum(r["enacted_total"] for r in rows) == 1
        assert sum(r["enacted_total"] for r in rows) + summary["laws_without_sponsor"] == summary["total_laws"]
        baucus = row(stats, "B000243")
        assert (baucus["sponsored_total"], baucus["enacted_total"], baucus["public_law_count"]) == (1, 1, 1)
        assert summary["total_legislators"] == 2
        # D-057: Public Law 108-173 cannot be a law of the 110th. It is on the record and fails nothing.
        assert stats["verification"]["laws_set_aside"] == [
            {"bill": "s2499", "type": "Public Law", "number": "108-173"}
        ]
        assert all(stats["verification"]["checks"].values())
        assert stored(110) == stats

    def test_build_reads_a_file_in_the_old_layout(self, monkeypatch, tmp_path, clock):
        fake_congress(113, ("113hr4200",), monkeypatch, tmp_path)

        stats = cs.build_congress_stats(113)

        assert stats["congress"] == 113
        assert (stats["summary"]["total_bills"], stats["summary"]["bills_without_sponsor"]) == (1, 0)
        sponsor = row(stats, "L000569")
        assert (sponsor["chamber"].lower(), sponsor["sponsored_total"], sponsor["cosponsor_total"]) == ("house", 1, 0)
        assert sum(r["cosponsor_total"] for r in stats["rows"]) == 9
        assert stats["summary"]["total_legislators"] == 10
        check = stats["verification"]["types"]["hr"]
        assert (check["listed"], check["parsed"]) == (1, 1)

    def test_build_counts_a_reserved_number_as_a_bill_without_a_sponsor(self, monkeypatch, tmp_path, clock):
        fake_congress(117, ("117hr9",), monkeypatch, tmp_path)

        stats = cs.build_congress_stats(117)

        assert (stats["summary"]["total_bills"], stats["summary"]["bills_without_sponsor"]) == (1, 1)
        assert stats["summary"]["laws_without_sponsor"] == 0
        assert stats["rows"] == [] and stats["summary"]["total_legislators"] == 0
        assert all(stats["verification"]["checks"].values())


# =======================
# Kept zips and offline runs
# =======================
class TestRawFiles:
    """GovInfo's zips are kept (D-044), and a zip we hold unchanged is never requested again."""

    def test_zips_listings_and_timestamps_are_kept(self, govinfo, tmp_path):
        run_refresh(govinfo)

        kept = tmp_path / "raw" / "119"
        stamps = json.loads((kept / "stamps.json").read_text(encoding="utf-8"))
        for t in COUNTED:
            assert (kept / f"BILLSTATUS-119-{t}.zip").read_bytes() == govinfo.zip_bytes(t)
            assert stamps[f"BILLSTATUS-119-{t}.zip"] == "01-Dec-2026 12:31"
            # The listing as GovInfo served it; reconcile_congress.py compares it with the zip.
            assert json.loads((kept / f"listing-{t}.json").read_text(encoding="utf-8")) == json.loads(govinfo.listing(t))

    @pytest.mark.parametrize("link", [
        "http://169.254.169.254/latest/meta-data/BILLSTATUS-119-s.zip",
        "https://www.govinfo.gov.example.net/bulkdata/BILLSTATUS/119/s/BILLSTATUS-119-s.zip",
        "http://www.govinfo.gov/bulkdata/BILLSTATUS/119/s/BILLSTATUS-119-s.zip",
    ])
    def test_a_zip_is_requested_only_from_govinfos_bulk_data_folder(self, govinfo, link):
        # D-062: the zip's address comes from GovInfo's listing. One that points anywhere but
        # https://www.govinfo.gov/bulkdata/ is refused, not followed.
        govinfo.zip_links["s"] = link

        with pytest.raises(cs.CongressBuildError):
            run_refresh(govinfo)

        assert link not in govinfo.calls
        assert not os.path.exists(cs.congress_cache_path(119))

    def test_nothing_is_downloaded_when_the_stats_file_already_matches_the_listing(self, govinfo, tmp_path, clock):
        # The nightly job starts with the committed stats file and no kept zips.
        run_refresh(govinfo)
        shutil.rmtree(tmp_path / "raw")
        clock["now"] += timedelta(days=1)

        stats = run_refresh(govinfo)

        assert govinfo.zips_requested() == []
        assert as_time(stats["verification"]["verified_at"]) == clock["now"]

    def test_a_rebuild_with_no_kept_zips_downloads_all_four(self, govinfo, tmp_path):
        run_refresh(govinfo)
        shutil.rmtree(tmp_path / "raw")
        govinfo.put(make_bill("sjres", 9001, sponsor=person("K000384", "Sen. Kaine, Tim [D-VA]", "D", "VA")),
                    stamp="02-Dec-2026 23:05")

        stats = run_refresh(govinfo)

        assert govinfo.zips_requested() == sorted(COUNTED)
        assert stats["summary"]["total_bills"] == 9

    def test_stats_file_is_rebuilt_from_kept_zips_when_it_is_missing(self, govinfo):
        first = run_refresh(govinfo)
        os.remove(cs.congress_cache_path(119))

        second = run_refresh(govinfo)

        assert govinfo.zips_requested() == []
        assert second["summary"] == first["summary"] and second["rows"] == first["rows"]
        assert os.path.exists(cs.congress_cache_path(119))

    def test_offline_run_makes_no_request_at_all(self, govinfo, clock):
        online = run_refresh(govinfo)
        clock["now"] += timedelta(days=3)

        offline = run_refresh(govinfo, offline=True)

        assert govinfo.calls == []
        assert offline["summary"] == online["summary"]
        assert offline["rows"] == online["rows"]
        # Nothing was checked against GovInfo today, so the check time is the kept listing's.
        assert offline["verification"]["verified_at"] == online["verification"]["verified_at"]
        assert stored() == offline

    def test_offline_run_with_nothing_kept_fails_before_writing(self, govinfo):
        with pytest.raises(cs.CongressBuildError):
            run_refresh(govinfo, offline=True)

        assert govinfo.calls == []
        assert not os.path.exists(cs.congress_cache_path(119))

    def test_offline_run_refuses_kept_zips_older_than_the_stats_file(self, govinfo):
        run_refresh(govinfo)
        # The committed file moved on (the nightly job, elsewhere); our kept Senate zip did not.
        newer = stored()
        newer["verification"]["types"]["s"]["zip_modified"] = "09-Dec-2026 08:00"
        with open(cs.congress_cache_path(119), "w", encoding="utf-8") as f:
            json.dump(newer, f)
        before = fingerprint()

        with pytest.raises(cs.CongressBuildError, match="older"):
            run_refresh(govinfo, offline=True)

        assert fingerprint() == before
        assert govinfo.calls == []


# =======================
# Command line
# =======================
class TestCommand:
    def test_success_exits_zero_and_writes_the_file(self, govinfo):
        import refresh_congress

        assert refresh_congress.main(["--congress", "119"]) == 0
        assert stored()["summary"]["total_bills"] == 8

    def test_failed_check_exits_non_zero_and_writes_nothing(self, govinfo):
        import refresh_congress

        govinfo.left_out_of_zip.add("BILLSTATUS-119hjres133.xml")

        assert refresh_congress.main(["--congress", "119"]) != 0
        assert not os.path.exists(cs.congress_cache_path(119))

    def test_offline_flag_requests_nothing(self, govinfo):
        import refresh_congress

        assert refresh_congress.main(["--congress", "119"]) == 0
        govinfo.calls.clear()

        assert refresh_congress.main(["--congress", "119", "--offline"]) == 0
        assert govinfo.calls == []


# =======================
# The nightly command: the newest Congresses GovInfo lists (D-047, D-061)
# =======================
TOP_LISTING = "https://www.govinfo.gov/bulkdata/json/BILLSTATUS"


def not_found(url):
    """What govinfo_get raises for a folder GovInfo does not have (it answered HTTP 404 on 2026-12-03)."""
    response = FakeResponse(b"The Requested Resource could not be found.", status_code=404)
    return cs.requests.exceptions.HTTPError(f"404 Client Error: Not Found for url: {url}", response=response)


class FakeGovInfoSite:
    """
    Several Congresses behind the one door. The top listing has what GovInfo served for
    /bulkdata/json/BILLSTATUS on 2026-12-03: a folder entry per Congress, a folder named
    "resources" and one file. Only the three keys recorded that day are given. A Congress
    folder or type folder that does not exist answers 404.
    """

    def __init__(self, *fakes):
        self.congresses = {fake.congress: fake for fake in fakes}
        self.calls = []
        self.headers = []

    def add(self, fake):
        self.congresses[fake.congress] = fake

    def clear(self):
        self.calls.clear()
        self.headers.clear()
        for fake in self.congresses.values():
            fake.calls.clear()

    def top_listing(self):
        # Not in GovInfo's order (newest first), so the order served cannot stand in for the numbers.
        entries = [{"justFileName": "resources", "folder": True, "displayLabel": "Resources"}]
        entries += [
            {"justFileName": str(n), "folder": True, "displayLabel": f"{n}th Congress"}
            for n in sorted(self.congresses)
        ]
        entries.append({"justFileName": "BILLSTATUS-DCTM-vs-BULKDATA", "folder": False,
                        "displayLabel": "BILLSTATUS-DCTM-vs-BULKDATA"})
        return json.dumps({"files": entries}).encode("utf-8")

    def get(self, url, *args, **kwargs):
        self.calls.append(url)
        self.headers.append(kwargs.get("headers") or (args[0] if args else None) or {})
        if url.rstrip("/") == TOP_LISTING:
            return FakeResponse(self.top_listing())
        m = re.match(r"https://www\.govinfo\.gov/bulkdata/(?:json/)?BILLSTATUS/(\d+)/(\w+)", url)
        fake = self.congresses.get(int(m.group(1))) if m else None
        if fake is None or m.group(2) not in fake.files:
            raise not_found(url)
        return fake.get(url, *args, **kwargs)

    def zips_requested(self):
        return [u for u in self.calls if u.endswith(".zip")]


SOMEBODY = person("J000299", "Rep. Johnson, Mike [R-LA-4]", "R", "LA")
SOMEBODY_ELSE = person("S001217", "Sen. Scott, Rick [R-FL]", "R", "FL")


@pytest.fixture
def site(tmp_path, monkeypatch, clock):
    """GovInfo with three Congresses: the 119th holds the eight real files, the 118th and 117th two bills each."""
    fakes = [FakeGovInfo(119)]
    for name in REAL_FILES:
        fakes[0].put(fixture_bytes(name))
    for congress in (118, 117):
        fake = FakeGovInfo(congress)
        fake.put(make_bill("hr", 1, sponsor=SOMEBODY, congress=congress, introduced="2023-01-09"))
        fake.put(make_bill("s", 1, sponsor=SOMEBODY_ELSE, congress=congress, introduced="2023-01-10"))
        fakes.append(fake)
    fake_site = FakeGovInfoSite(*fakes)
    monkeypatch.setattr(cs, "govinfo_get", fake_site.get)
    monkeypatch.setattr(cs, "CONGRESS_CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.setattr(cs, "GOVINFO_RAW_DIR", str(tmp_path / "raw"))
    monkeypatch.setattr(cs, "GOVINFO_REQUEST_DELAY", 0)
    return fake_site


def new_congress(site, gap):
    """The 120th as it may look in its first days: one House bill, and one type GovInfo does not serve in full."""
    fake = FakeGovInfo(120)
    fake.put(make_bill("hr", 1, sponsor=SOMEBODY, congress=120, introduced="2027-01-05"))
    if gap == "a type folder is missing":
        del fake.files["sjres"]
    else:
        fake.zipless.add("sjres")
    site.add(fake)
    return fake


GAPS = ("a type folder is missing", "a type listing names no zip")


class TestNewest:
    def test_newest_congresses_are_the_highest_numbered_folders(self, site):
        assert cs.newest_congresses(2) == [119, 118]

        assert [u.rstrip("/") for u in site.calls] == [TOP_LISTING]
        assert site.headers[0].get("Accept") == "application/json"
        assert cs.newest_congresses(5) == [119, 118, 117]

    def test_the_two_newest_are_built_and_a_quiet_night_moves_both_check_times(self, site, clock):
        import refresh_congress

        assert refresh_congress.main(["--newest", "2"]) == 0

        # One listing of Congresses, then four listings and four zips for each of the two.
        assert len(site.calls) == 17
        assert site.calls[0].rstrip("/") == TOP_LISTING
        assert not any("/117/" in u for u in site.calls)
        assert (stored(119)["summary"]["total_bills"], stored(118)["summary"]["total_bills"]) == (8, 2)
        assert not os.path.exists(cs.congress_cache_path(117))

        built = {n: stored(n)["generated_at"] for n in (119, 118)}
        site.clear()
        clock["now"] += timedelta(days=1)

        assert refresh_congress.main(["--newest", "2"]) == 0

        assert site.zips_requested() == []
        assert len(site.calls) == 9
        for n in (119, 118):
            assert as_time(stored(n)["verification"]["verified_at"]) == clock["now"]
            assert stored(n)["generated_at"] == built[n]

    @pytest.mark.parametrize("gap", GAPS)
    def test_a_new_congress_govinfo_does_not_yet_serve_in_full_is_skipped(self, site, gap, clock, capsys):
        # Early January 2027: the 120th has a folder and bills, but not yet all four types.
        # That is not a failure of the nightly job, and the 119th must still be refreshed.
        import refresh_congress

        new = new_congress(site, gap)

        assert refresh_congress.main(["--newest", "2"]) == 0

        assert not os.path.exists(cs.congress_cache_path(120))
        assert new.zips_requested() == []
        assert "120" in capsys.readouterr().out
        assert stored(119)["summary"]["total_bills"] == 8
        assert as_time(stored(119)["verification"]["verified_at"]) == clock["now"]
        # The two newest GovInfo lists are the 120th and 119th; the 118th is not part of this run.
        assert not os.path.exists(cs.congress_cache_path(118))

    @pytest.mark.parametrize("gap", GAPS)
    def test_asked_for_by_number_a_congress_that_is_not_ready_is_an_error(self, site, gap):
        import refresh_congress

        new = new_congress(site, gap)

        assert issubclass(cs.CongressNotReady, cs.CongressBuildError)
        with pytest.raises(cs.CongressNotReady):
            cs.build_congress_stats(120)
        assert refresh_congress.main(["--congress", "120"]) == 1
        assert not os.path.exists(cs.congress_cache_path(120))
        assert new.zips_requested() == []

    def test_a_congress_that_fails_its_check_does_not_stop_the_other(self, site, clock):
        import refresh_congress

        assert refresh_congress.main(["--newest", "2"]) == 0
        before = fingerprint(119)
        clock["now"] += timedelta(days=1)
        # The 119th, the first of the two, now fails: its listing names a file its new zip does not hold.
        site.congresses[119].put(make_bill("hr", 9001, sponsor=SOMEBODY), stamp="02-Dec-2026 23:05")
        site.congresses[119].left_out_of_zip.add("BILLSTATUS-119hr9001.xml")
        # The 118th has a new bill.
        site.congresses[118].put(make_bill("s", 2, sponsor=SOMEBODY_ELSE, congress=118), stamp="02-Dec-2026 23:05")

        assert refresh_congress.main(["--newest", "2"]) == 1

        assert fingerprint(119) == before
        assert stored(118)["summary"]["total_bills"] == 3
        assert as_time(stored(118)["verification"]["verified_at"]) == clock["now"]

    def test_a_congress_with_a_stats_file_whose_folder_is_gone_is_an_error_not_a_skip(self, site, clock):
        # Only a Congress never built may be skipped. If GovInfo stops serving one the site lists,
        # the job must fail where Devin can see it, not go quiet.
        import refresh_congress

        assert refresh_congress.main(["--newest", "2"]) == 0
        before = fingerprint(119)
        clock["now"] += timedelta(days=1)
        del site.congresses[119].files["sjres"]

        with pytest.raises(Exception) as caught:
            cs.build_congress_stats(119)
        assert not isinstance(caught.value, cs.CongressNotReady)
        assert refresh_congress.main(["--newest", "2"]) == 1
        assert fingerprint(119) == before
        assert as_time(stored(118)["verification"]["verified_at"]) == clock["now"]

    def test_a_listing_that_names_no_congress_is_an_error_not_a_quiet_night(self, site):
        # If GovInfo changes the shape of its listing, the job must fail where Devin can see it,
        # not finish green having checked nothing.
        import refresh_congress

        site.congresses.clear()

        assert refresh_congress.main(["--newest", "2"]) == 1

    @pytest.mark.parametrize("argv", [
        [],
        ["--congress", "119", "--newest", "2"],
        ["--newest", "2", "--offline"],
        ["--newest", "0"],
    ])
    def test_a_wrong_command_line_requests_nothing(self, site, argv):
        import refresh_congress

        with pytest.raises(SystemExit) as stop:
            refresh_congress.main(argv)

        assert stop.value.code == 2
        assert site.calls == []


# =======================
# Requests to GovInfo
# =======================
class TestHttp:
    def test_default_pacing_is_two_seconds(self):
        source = open(os.path.join(BACKEND, "congress_stats.py"), encoding="utf-8").read()
        assert re.search(r'GOVINFO_REQUEST_DELAY"\s*,\s*"2"', source)

    @pytest.fixture
    def paced(self, monkeypatch):
        """A fake clock and a scripted GovInfo. Returns (log, script): log gets the (start, end)
        time of every request; script holds the answers to give, 200 once it runs out."""
        now = {"t": 5000.0}
        log, script = [], []

        def fake_sleep(seconds):
            now["t"] += seconds

        def fake_get(url, **kwargs):
            start = now["t"]
            now["t"] += 0.4  # the response takes time
            log.append((start, now["t"]))
            answer = script.pop(0) if script else 200
            if isinstance(answer, Exception):
                raise answer
            return FakeResponse(b'{"files": []}', status_code=answer)

        monkeypatch.setattr(cs.time, "sleep", fake_sleep)
        monkeypatch.setattr(cs.time, "monotonic", lambda: now["t"])
        monkeypatch.setattr(cs.requests, "get", fake_get)
        monkeypatch.setattr(cs, "GOVINFO_REQUEST_DELAY", 2.0)
        return log, script

    @staticmethod
    def waits(log):
        """Seconds between the end of each request and the start of the next."""
        return [log[i + 1][0] - log[i][1] for i in range(len(log) - 1)]

    def test_each_request_waits_the_delay_after_the_last_response(self, paced):
        log, _ = paced
        folder = "https://www.govinfo.gov/bulkdata/json/BILLSTATUS/119"

        for bill_type in ("hr", "s", "hjres"):
            cs.govinfo_get(f"{folder}/{bill_type}")

        assert len(log) == 3
        assert min(self.waits(log)) >= 2

    def test_a_request_that_fails_is_an_error_not_an_empty_answer(self, paced):
        # The old build swallowed failed calls and went on with partial data.
        log, script = paced
        script.extend([404] * 10)

        with pytest.raises(Exception):
            cs.govinfo_get("https://www.govinfo.gov/bulkdata/json/BILLSTATUS/119/hr")

        assert len(log) >= 1
        assert all(wait >= 2 for wait in self.waits(log))


# =======================
# Where the data lives
# =======================
class TestLocation:
    def test_suite_does_not_point_at_repo_data(self):
        for path in (cs.CONGRESS_CACHE_DIR, cs.GOVINFO_RAW_DIR):
            assert not os.path.abspath(path).startswith(REPO + os.sep), path

    def test_default_folders_are_the_repos_own_whatever_the_working_directory(self):
        # D-045: the stats file ships with the code and is read by absolute path. It must not
        # follow the host's CACHE_DIR or the folder the server was started from.
        env = {k: v for k, v in os.environ.items() if k not in ("CONGRESS_CACHE_DIR", "GOVINFO_RAW_DIR")}
        env["CACHE_DIR"] = "/somewhere/else"
        out = subprocess.run(
            [sys.executable, "-c",
             "import sys; sys.path.insert(0, sys.argv[1]); import congress_stats as c; "
             "print(c.CONGRESS_CACHE_DIR); print(c.GOVINFO_RAW_DIR); print(c.congress_cache_path(119))",
             BACKEND],
            cwd="/", env=env, capture_output=True, text=True, check=True,
        ).stdout.split()
        assert out == [
            os.path.join(REPO, "cache", "congress"),
            os.path.join(REPO, "data", "govinfo"),
            os.path.join(REPO, "cache", "congress", "stats_119.json"),
        ]
