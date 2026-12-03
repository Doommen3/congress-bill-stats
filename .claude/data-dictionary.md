# Data dictionary

Structure of the durable datasets in this repo. Check here before profiling; if this file and the data disagree, verify, fix the entry and say so. Totals and their ground truth are in `docs/il-103-load-report.md` and `docs/il-data-fix-report.md`.

Only the Illinois tables are recorded so far. The Congress tables in the same file (`bills`, `bill_cosponsors`, `legislators`, `laws`, `cache_metadata`) have no entry yet.

## il_bills
- **Where:** `backend/congress_stats.db` (SQLite, committed; path set by `IL_DATABASE_PATH`) · **Format:** SQLite table
- **Rows:** 20,015 (as of 2026-12-03): 9,926 for session 103, 10,089 for session 104 · **Grain:** one row per House or Senate bill per General Assembly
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
- **Rows:** 9,926 bill files for session 103 and 10,089 for session 104 (as of 2026-12-03); two member files per session; session 102 holds member files only · **Grain:** one file per House or Senate bill per General Assembly, exactly as ILGA served it
- **Columns:** `bills/{session}00{HB|SB}{NNNN}.xml` (bill number zero-padded to 4); `{session}HouseMembers.xml`, `{session}SenateMembers.xml`; `stamps.json` maps each bill filename to ILGA's listing timestamp for the kept copy
- **Natural key:** filename; maps to `il_bills.bill_id` as `{session}-{hb|sb}-{number without padding}` — verified 1:1 for both sessions 2026-12-03
- **Joins:** `il_bills` ON filename to `bill_id` (1:1); `stamps.json` value equals `il_bills.source_modified` (equal for all 20,015 bills, 2026-12-03)
- **Quirks:** mostly UTF-8 with a BOM, some files Latin-1; a few fail a strict XML parser (stray control characters) and must go through `parse_bill_xml`. The 103rd member file spells some names with accents that the bill files omit. A file is requested from ILGA only when its `stamps.json` entry differs from ILGA's listing
- **Provenance / refresh:** written by `ILDataFetcher` whenever a file is requested on this machine. The nightly job's copies are not kept, so session 104's kept files fall behind the database as ILGA changes bills; `--offline` refuses to run then and an online run requests only the changed files. Session 103 and 104 copies come from the bulk downloads of 2026-12-02. No backup exists outside this Mac

## il_legislators
- **Where:** `backend/congress_stats.db` · **Format:** SQLite table
- **Rows:** 372 (as of 2026-12-03): 189 for session 103 (12 former), 183 for session 104 (6 former) · **Grain:** one row per member per chamber per General Assembly
- **Columns:** `member_id` (TEXT, primary key), `ga_session` (INTEGER), `chamber` (TEXT, `house` or `senate`), `district` (INTEGER), `name`, `first_name`, `last_name` (TEXT), `party` (TEXT, `D` or `R`), `title` (TEXT, nullable), `is_former` (INTEGER, 0 or 1), `updated_at` (INTEGER)
- **Natural key:** `member_id` — verified unique 2026-12-03. Current members: `{session}-{chamber}-{district}`. Former members: `{session}-{chamber}-former-{name-slug}`
- **Joins:** `il_bills` ON `member_id = sponsor_member_id` (1:N); `il_laws` ON `member_id = sponsor_member_id` (1:N)
- **Quirks:** a member who changed chamber mid-session has two rows. A current member's id is the seat, so the id passes to a successor in the same seat; the departed member moves to a `former` id. The table is replaced whole for a session on each refresh. Former members come from `backend/il_roster_overrides.json` or from the previously stored roster
- **Provenance / refresh:** ILGA's `Members/{session}HouseMembers.xml` and `SenateMembers.xml` plus the overrides file, written by the same refresh

## il_laws
- **Where:** `backend/congress_stats.db` · **Format:** SQLite table
- **Rows:** 1,936 (as of 2026-12-03): 1,082 for session 103, 854 for session 104 · **Grain:** one row per Public Act
- **Columns:** `law_id` (TEXT, primary key, `PA-NNN-NNNN`), `ga_session` (INTEGER), `public_act_number` (TEXT), `bill_id` (TEXT), `sponsor_member_id` (TEXT, nullable), `effective_date` (TEXT; not populated, 0 of 1,082 rows for session 103), `updated_at` (INTEGER)
- **Natural key:** `law_id` — verified unique 2026-12-03
- **Joins:** `il_bills` ON `bill_id` (1:1; 0 orphans as of 2026-12-03); `il_legislators` ON `sponsor_member_id = member_id` (N:1)
- **Quirks:** derived from `il_bills.public_act_number`, replaced whole for a session on each refresh. Session 103 matches ILGA's list of 1,082 acts. Acts signed with item reductions are logged by ILGA as "Governor Item/Reduction Veto PA NNN-NNNN" and count as laws (D-029, D-036)
- **Provenance / refresh:** computed in `compute_il_stats` during the refresh

## il_cache_metadata
- **Where:** `backend/congress_stats.db` · **Format:** SQLite table
- **Rows:** 2 (one per session) · **Grain:** one row per General Assembly
- **Columns:** `ga_session` (INTEGER), `last_full_refresh` (INTEGER), `total_bills`, `total_laws`, `total_members`, `unmatched_sponsors` (INTEGER), `stats_json` (TEXT, the full stats payload)
- **Quirks:** the same payload is written to `cache/illinois/il_stats_{session}.json`. The stats route (`load_il_cache`) reads that file first and this table only as a fallback
