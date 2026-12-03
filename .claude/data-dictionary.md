# Data dictionary

Structure of the durable datasets in this repo. Check here before profiling; if this file and the data disagree, verify, fix the entry and say so. Totals and their ground truth are in `docs/il-103-load-report.md` and `docs/il-data-fix-report.md`.

The Illinois tables and the Congress stats files are recorded. The committed database still holds the tables of the retired Congress build (`bills` with 3,250 rows; `bill_cosponsors`, `legislators`, `laws` and `cache_metadata` empty; counted 2026-12-03). No code reads them and they have no entry here; removing them is `BACKLOG.md` B-15.

## il_bills
- **Where:** `backend/congress_stats.db` (SQLite, committed; path set by `IL_DATABASE_PATH`) · **Format:** SQLite table
- **Rows:** 69,799 (as of 2026-12-03): 10,008 for session 98, 10,091 for session 99, 9,649 for session 100, 9,913 for session 101, 10,123 for session 102, 9,926 for session 103, 10,089 for session 104 · **Grain:** one row per House or Senate bill per General Assembly
- **Columns:**
  - `bill_id` (TEXT, primary key) — `{session}-{hb|sb}-{number}`, number not zero-padded
  - `ga_session` (INTEGER), `bill_type` (TEXT, `hb` or `sb`), `bill_number` (INTEGER)
  - `sponsor_member_id` (TEXT, nullable) — derived: primary sponsor matched to `il_legislators` in the bill's own chamber
  - `sponsor_name_raw`, `primary_sponsor_name` (TEXT) — names after alias mapping
  - `chief_co_sponsors`, `co_sponsors`, `alt_chief_co_sponsors`, `alt_co_sponsors` (TEXT) — JSON arrays of names
  - `alt_chief_sponsor` (TEXT, nullable) — second-chamber sponsor; stored, never counted
  - `title`, `synopsis`, `latest_action_text` (TEXT)
  - `latest_action_date`, `filing_date`, `enactment_date` (TEXT) — `M/D/YYYY`, not ISO
  - `public_act_number` (TEXT, nullable) — `NNN-NNNN`; NULL unless the bill became law
  - `source_modified` (TEXT) — ILGA's listing timestamp for the file; drives incremental refresh
  - `updated_at` (INTEGER, Unix seconds)
- **Natural key:** `bill_id`; also (`ga_session`, `bill_type`, `bill_number`) — both verified unique 2026-12-03
- **Joins:** `il_legislators` ON `sponsor_member_id = member_id` (N:1; 0 orphans, 0 nulls in session 103 as of 2026-12-03). Co-sponsor lists hold names, not ids; match them with `ILNameMatcher` in the bill's chamber, never by string equality
- **Quirks:** dates are text in US order, so they do not sort as strings. Sessions never share a `bill_id`. Resolutions and other file types are not stored. Collective entries such as "All Senators" are dropped at parse time
- **Provenance / refresh:** `backend/refresh_illinois.py`, parsed from the raw files below. Session 104 nightly (GitHub Actions); session 103 loaded once on 2026-12-02 and not refreshed

## ILGA raw files
- **Where:** `data/ilga/<session>/` on Devin's Mac (ignored by git, not pushed; path set by `IL_RAW_DIR`) · **Format:** XML files plus one JSON file per session
- **Rows:** 10,008 bill files for session 98, 10,091 for session 99, 9,649 for session 100, 9,913 for session 101, 10,123 for session 102, 9,926 for session 103 and 10,089 for session 104 (as of 2026-12-03); two member files per session; sessions 98 to 102 also hold their request logs (`fetch*.log`, one timestamped line per request); sessions 98, 99 and 100 also hold `public_acts.html`, ILGA's Public Acts folder listing as kept by `check_il_session.py --public-acts`; sessions 98 to 101 also hold `listing.html`, ILGA's bill folder listing as read on 2026-12-03, which `check_il_session.py` reads for special-session files. The 98th's and 99th's files are named with three digits (`09900HB0001.xml`) · **Grain:** one file per House or Senate bill per General Assembly, exactly as ILGA served it
- **Columns:** `bills/{session}00{HB|SB}{NNNN}.xml` (bill number zero-padded to 4); `{session}HouseMembers.xml`, `{session}SenateMembers.xml`; `stamps.json` maps each bill filename to ILGA's listing timestamp for the kept copy
- **Natural key:** filename; maps to `il_bills.bill_id` as `{session}-{hb|sb}-{number without padding}` — verified 1:1 for both sessions 2026-12-03
- **Joins:** `il_bills` ON filename to `bill_id` (1:1); `stamps.json` value equals `il_bills.source_modified` (equal for all 20,015 bills, 2026-12-03)
- **Quirks:** mostly UTF-8 with a BOM, some files Latin-1; a few fail a strict XML parser (stray control characters) and must go through `parse_bill_xml`. The 103rd member file spells some names with accents that the bill files omit. A file is requested from ILGA only when its `stamps.json` entry differs from ILGA's listing
- **Provenance / refresh:** written by `ILDataFetcher` whenever a file is requested on this machine. The nightly job's copies are not kept, so session 104's kept files fall behind the database as ILGA changes bills; `--offline` refuses to run then and an online run requests only the changed files. Session 103 and 104 copies come from the bulk downloads of 2026-12-02. No backup exists outside this Mac

## il_legislators
- **Where:** `backend/congress_stats.db` · **Format:** SQLite table
- **Rows:** 1,343 (as of 2026-12-03): 188 for session 98 (11 former), 192 for session 99 (15 former), 202 for session 100 (27 former), 198 for session 101 (22 former), 191 for session 102 (14 former), 189 for session 103 (12 former), 183 for session 104 (6 former) · **Grain:** one row per member per chamber per General Assembly
- **Session 102 and earlier:** ILGA's member files give `Name`, `Party` and `District` only, so `first_name` and `last_name` are taken from `name`: the first word, and the last word after dropping a suffix (D-071). A seeded former member is kept unless a sitting member with the same full name holds that seat (D-080).
- **Columns:** `member_id` (TEXT, primary key), `ga_session` (INTEGER), `chamber` (TEXT, `house` or `senate`), `district` (INTEGER), `name`, `first_name`, `last_name` (TEXT), `party` (TEXT, `D` or `R`), `title` (TEXT, nullable), `is_former` (INTEGER, 0 or 1), `updated_at` (INTEGER)
- **Natural key:** `member_id` — verified unique 2026-12-03. Current members: `{session}-{chamber}-{district}`. Former members: `{session}-{chamber}-former-{name-slug}`
- **Joins:** `il_bills` ON `member_id = sponsor_member_id` (1:N); `il_laws` ON `member_id = sponsor_member_id` (1:N)
- **Quirks:** a member who changed chamber mid-session has two rows. A current member's id is the seat, so the id passes to a successor in the same seat; the departed member moves to a `former` id. The table is replaced whole for a session on each refresh. Former members come from `backend/il_roster_overrides.json` or from the previously stored roster
- **Provenance / refresh:** ILGA's `Members/{session}HouseMembers.xml` and `SenateMembers.xml` plus the overrides file, written by the same refresh

## il_laws
- **Where:** `backend/congress_stats.db` · **Format:** SQLite table
- **Rows:** 7,056 (as of 2026-12-03): 1,175 for session 98, 938 for session 99, 1,190 for session 100, 673 for session 101, 1,144 for session 102, 1,082 for session 103, 854 for session 104 · **Grain:** one row per Public Act
- **Columns:** `law_id` (TEXT, primary key, `PA-NNN-NNNN`), `ga_session` (INTEGER), `public_act_number` (TEXT), `bill_id` (TEXT), `sponsor_member_id` (TEXT, nullable), `effective_date` (TEXT; not populated, 0 of 1,082 rows for session 103), `updated_at` (INTEGER)
- **Natural key:** `law_id` — verified unique 2026-12-03
- **Joins:** `il_bills` ON `bill_id` (1:1; 0 orphans as of 2026-12-03); `il_legislators` ON `sponsor_member_id = member_id` (N:1)
- **Quirks:** derived from `il_bills.public_act_number`, replaced whole for a session on each refresh. Session 103 matches ILGA's list of 1,082 acts. Acts signed with item reductions are logged by ILGA as "Governor Item/Reduction Veto PA NNN-NNNN" and count as laws (D-029, D-036); the 98th and 99th log theirs as "Governor Item Veto PA 99-0007" (three acts in the 98th, one in the 99th), and their act numbers are stored with two digits (`99-0001`), as their bill files write them (D-091)
- **Provenance / refresh:** computed in `compute_il_stats` during the refresh

## il_cache_metadata
- **Where:** `backend/congress_stats.db` · **Format:** SQLite table
- **Rows:** 7 (one per session) · **Grain:** one row per General Assembly
- **Columns:** `ga_session` (INTEGER), `last_full_refresh` (INTEGER), `total_bills`, `total_laws`, `total_members`, `unmatched_sponsors` (INTEGER), `stats_json` (TEXT, the full stats payload)
- **Quirks:** the same payload is written to `cache/illinois/il_stats_{session}.json`. The stats route (`load_il_cache`) reads that file first and this table only as a fallback

## Congress stats file
- **Where:** `cache/congress/stats_<N>.json` (committed; folder set by `CONGRESS_CACHE_DIR`) · **Format:** JSON, one file per Congress, written with one-space indent so nightly changes diff by line
- **Rows:** 6,624 rows in twelve files, the 108th to the 119th, 544 to 560 a file (555 for the 119th; as of 2026-12-03) · **Grain:** one row per member per chamber per Congress
- **Columns (each row):** `bioguideId` (text), `sponsorName` (text, GovInfo's `fullName`, e.g. "Rep. Johnson, Mike [R-LA-4]"), `party`, `state`, `chamber` (`House` or `Senate`), `sponsored_total` and `primary_sponsor_total` (int, always equal), `cosponsor_total`, `original_cosponsor_total`, `enacted_total`, `public_law_count`, `private_law_count` (int)
- **Other top-level keys:** `congress` (int); `generated_at` (Unix seconds, moves only on a rebuild); `summary` (`total_legislators` = distinct Bioguide ids, `total_bills`, `total_laws`, `public_laws`, `private_laws`, `bills_without_sponsor`, `laws_without_sponsor`); `verification` (`complete`, `verified_at` ISO UTC, `types.<hr|s|hjres|sjres>.listed/parsed/zip_modified`, `checks`, `member_conflicts`, `laws_set_aside`)
- **Natural key:** (`bioguideId`, `chamber`) — unique in all twelve files, checked by `reconcile_congress.py` check 3b on 2026-12-03. `bioguideId` alone is not unique: a member who served in both chambers has two rows (none to two members a Congress; 1 in the 119th)
- **Joins:** none stored. Bill-level data is not kept; totals are re-derived from the raw zips below
- **Quirks:** counts cover hr, s, hjres and sjres only (D-040). Name, party and state are those on the member's most recent bill in that chamber. A law is counted only when the bill file names it twice: a `<laws>` entry and a "Became ... Law No:" action, or a signing action where the file has no such action (D-053, D-056). `enacted_total` = `public_law_count` + `private_law_count`. Totals: `sum(sponsored_total) + bills_without_sponsor = total_bills` and `sum(enacted_total) + laws_without_sponsor = total_laws`; four enacted measures in the 108th to 111th name no sponsor and sit on no row (D-055). Reserved House numbers count as bills where GovInfo publishes a file (D-059). `verified_at` moves every night the listing still matches; `generated_at` does not (D-049)
- **Provenance / refresh:** `backend/refresh_congress.py --congress N` (`congress_stats.build_congress_stats`). The 108th to 118th are finished Congresses, built once on 2026-12-03. `.github/workflows/refresh-congress.yml` runs `--newest 2` every night at 09:43 UTC: the two newest Congresses GovInfo lists are checked, and rebuilt when a zip changed (D-061). The workflow reached `main` on 2026-12-03 04:15 UTC; its first scheduled run is due 09:43 UTC that day

## GovInfo raw files
- **Where:** `data/govinfo/<N>/` on Devin's Mac (ignored by git, not pushed; folder set by `GOVINFO_RAW_DIR`) · **Format:** four zips of XML, four JSON listings, one JSON stamps file per Congress
- **Rows:** 146,231 bill files in twelve Congresses, the 108th to the 119th, 8,621 to 17,440 a Congress (119th: hr 11,177; s 5,820; hjres 222; sjres 221; as of 2026-12-03), 523 MB zipped · **Grain:** one XML file per bill or joint resolution, exactly as GovInfo served it
- **Columns:** `BILLSTATUS-<N>-<type>.zip` holds `BILLSTATUS-<N><type><number>.xml`, flat; `listing-<type>.json` is GovInfo's listing as served (`files[]` with `justFileName`, `formattedLastModifiedTime`, `link`, `size`); `stamps.json` maps each zip name to GovInfo's timestamp and holds `listings_read_at`
- **Natural key:** file name inside the zip = (Congress, type, number) — equal to the file's own `congress`, `type`, `number` for all 146,231 (checker check 1, 2026-12-03)
- **Joins:** listing to zip by file name (1:1, checker check 3a)
- **Quirks:** each file is `billStatus` version 3.0.0, except 13 still in the 1.0.0 layout, which says `billType` and `billNumber` (11 reserved numbers in the 117th, H.R. 3354 of the 115th, H.R. 4200 of the 113th; D-058); sponsors, cosponsors, laws and actions of the bill are direct children of `<bill>`, while amendments carry their own `sponsors`, `cosponsors` and `actions`. A cosponsor who withdrew has `sponsorshipWithdrawnDate` and may appear a second time without it. Files can be wrong: H.R. 766 of the 119th names a law that is S. 766's (D-053), and three files of the 109th and 110th carry a second `<laws>` entry numbered for an older Congress (D-057). 112 laws of the 115th have a `<laws>` entry and "Signed by President." actions but no "Became Public Law No:" action (D-056). Five joint resolutions of the 108th to 111th have no `<sponsors>` element. Every cosponsor entry in all twelve Congresses has a Bioguide id, party, state and `isOriginalCosponsor`. GovInfo publishes no file for 60 reserved House numbers that Congress.gov counts (D-059)
- **Provenance / refresh:** written by `congress_stats.build_congress_stats` when it downloads a zip on this machine; a zip is requested only when GovInfo's timestamp differs from `stamps.json`. Simple and concurrent resolutions are not downloaded. No backup outside this Mac; all of it can be downloaded again
