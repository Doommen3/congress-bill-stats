# Congress pipeline: rebuild it on GovInfo bulk files, verify it, schedule it

Approved by Devin on 2026-12-03. Status and resume notes are at the end.

## Context

Devin's to-do (backlog B-08 to B-11): check that the Congress data on the site is accurate and current, check that the parsing code is correct, refresh it automatically, and list a Congress only when its data is verified.

The check is done, and the answer is no on all counts (read 2026-12-03 UTC):

| Finding | Evidence |
|---|---|
| Live data is ten months old | Live `/api/stats?congress=119`: `generated_at` 2026-02-04, 13,041 "bills" |
| It is short by about 7,200 measures | GovInfo's listing today, all 8 types: 20,268 |
| The 118th fails for visitors | Live returns 503 "Cache not ready" |
| Nothing refreshes Congress | No workflow or cron; the only build is an admin request to the web server |
| The build cannot finish under the API's limit | About 2 requests per bill (26,000+) against 5,000 per hour (API README); a 429 is not retried and failed calls are swallowed (`main.py:311, 895, 987`), so bills silently lose sponsors and cosponsors |
| Withdrawn cosponsors are counted on the API path | Code checks `withdrawnDate` (`main.py:522`); the API documents `sponsorshipWithdrawnDate` |
| Amendment cosponsors are credited to bills on the bulk path | `_find_first(root, "cosponsors")` (`bulk_bill_status.py:78`); 11 bills in the local snapshot, H.R. 1 among them |
| Law number and date are wrong or missing | `law_number` takes the bill's number (`main.py:810`); no law date stored; law fetch errors swallowed |
| Party and chamber depend on thread order | First record seen wins (`main.py:1015`); bulk sponsors get no chamber |
| The Congress tests prove nothing about real data | Every fixture is hand-written; the law fixture is a placeholder |
| Placeholders are committed | `cache/stats_119.json` and `backend/cache/stats_119.json`: no rows, dated 2009 |

## Devin's decisions (2026-12-03)

1. **Source:** GovInfo BILLSTATUS bulk files. The API build in the web server is retired once the new numbers are checked.
2. **What counts as a bill:** House and Senate bills and joint resolutions (hr, s, hjres, sjres). Simple and concurrent resolutions are not counted.
3. **Congresses:** all twelve that GovInfo publishes, 108th to 119th.
4. **Stale data:** a Congress whose check is older than yesterday stays listed, with a "Last verified <date>" warning.

## Design

Congress becomes a second copy of the Illinois shape: built offline from official bulk files, committed as a small file, served from the repo, refreshed nightly.

- **Fetch.** Per Congress: 4 listing requests and 4 zip downloads (`BILLSTATUS-<N>-<type>.zip`), one at a time, 2 seconds apart. Zips are kept in `data/govinfo/<N>/` with a `stamps.json` of GovInfo's timestamps; a zip is requested only when its timestamp changed. That folder is ignored by git (same rule as `data/ilga/`, D-037). GovInfo's `robots.txt` sets no crawl delay.
- **Parse.** New module `backend/congress_stats.py`, reading only bill-level elements (`bill/sponsors`, `bill/cosponsors`, `bill/laws`, `bill/actions`), never the first match anywhere in the file.
- **Counting rules.**
  - Sponsor: first bill-level sponsor.
  - Cosponsor: bill-level items without `sponsorshipWithdrawnDate`, once per member per bill, never the bill's own sponsor; original cosponsors tallied from `isOriginalCosponsor`.
  - Law: bill-level `laws` item (type and number); date from the "Became Public/Private Law" action.
  - Member: keyed by bioguide id; party and state from the member's most recent bill; chamber from the bill type; conflicts listed in the verification record.
- **Output.** `cache/congress/stats_<N>.json`, committed, with the row fields the page reads today plus a `verification` block: listing read time, per-type listed and parsed counts, check results, `complete`. A build whose checks fail writes nothing and exits non-zero. No SQLite for Congress.
- **Serve.** `/api/stats` reads that file by absolute repo path (the D-022 lesson: no dependence on the host's `CACHE_DIR` or `REMOTE_CACHE_BASE_URL`). New `/api/congresses` lists only Congresses whose file says `complete`, each with its verified date and a `stale` flag (older than 36 hours for the newest Congress).
- **Page.** The free number box becomes a list filled from `/api/congresses`; "Data as of" shows the verified date, styled as a warning when stale.
- **Nightly job.** New `.github/workflows/refresh-congress.yml`, copied from the Illinois one (schedule and manual only, bot commit, no empty commit), at a different minute. It checks the two newest Congresses GovInfo lists, rebuilds any whose zips changed, and commits `cache/congress/` only. On a night with no changes it downloads and rebuilds nothing but rewrites the check time in each stats file it checked, so there is one small commit every night (D-049, changed 2026-12-03 from "writes nothing"). This also covers the change to the 120th Congress in January 2027 and late signings in the 119th. Free: public repo.
- **Independent check.** `backend/scripts/reconcile_congress.py`, modelled on `reconcile_il_sponsors.py`:
  - Check 1: the product parser against a separately written minimal reader, on every file (sponsor, active cosponsors, original flags, law numbers). Zero disagreements required.
  - Check 2: second evidence inside each file (a `laws` item must have a matching "Became ... Law No:" action, and the reverse).
  - Check 3: totals. Parsed files per type equal GovInfo's listing; row sums equal the summary; law and bill counts equal Congress.gov's `pagination.count` when an API key is available (otherwise reported as "not checked").

Reused: the Illinois plan and report structure, `FakeILGA` test pattern and `fingerprints()` (`backend/tests/test_il_collection.py`), the workflow file, the raw-store and stamps idea from `ILDataFetcher`. Real test files come first from the 13,035 BILLSTATUS files already on disk in `cache/billstatus/` (no request needed).

## Steps

Branch `feat/congress-bulk-pipeline`. Local commits on the branch are part of this plan; pushing is not.

| # | Step | Verify |
|---|---|---|
| 0 | Copy this plan to `.claude/plans/congress-pipeline.md`; journal the four decisions and the open design choices in `docs/decisions.md`; correct B-08 to B-11 in `BACKLOG.md` (Congress has no timeline or graph; the selector is a number box) | files exist |
| 1 | Tests and checker first, written by the orchestrator: real fixtures in `backend/tests/fixtures/billstatus/` (H.R. 1 with amendment cosponsors, a withdrawn cosponsor, a by-request bill, an enacted joint resolution, a bill with no sponsor); `backend/tests/test_congress_collection.py` with a fake GovInfo server; `reconcile_congress.py` | `cd backend && python -m pytest -q tests/test_congress_collection.py` is red for the right reasons |
| 2 | Implement `congress_stats.py` and `backend/refresh_congress.py` (`--congress`, `--offline`) | step 1 tests green; full suite green |
| 3 | Load the 119th (8 requests, about 47 MB), build, reconcile | `reconcile_congress.py data/govinfo/119 --congress 119` exits 0; counts equal the listing |
| 4 | `/api/congresses`, `/api/stats` on the new file, page list and stale warning | tests; run the app locally and load the 119th |
| **A** | **Checkpoint: show Devin the 119th numbers** (before and after, and the effect of the new counting rules measured on the February snapshot) | Devin's OK |
| 5 | Load the 108th to 118th (88 requests, roughly 550 MB kept locally), build and reconcile each. A Congress whose files do not fit the parser is reported and left unlisted, not guessed | reconcile exits 0 per Congress; one old-format fixture added |
| 6 | Retire the API build as its own commit: the build and admin-refresh code in `main.py`, `database.py`, `bulk_bill_status.py`, `govinfo_bulk_sync.py`, `sync_billstatus_bulk.py`, `cron_refresh.py`, their tests, the placeholder files | full suite green; app runs |
| 7 | Nightly workflow; README, `CLAUDE.md`, `.env.example`, `.claude/data-dictionary.md` (Congress entries); report in `docs/congress-pipeline-report.md` | workflow passes `actionlint` if installed; docs match the code |
| **B** | **Checkpoint: ask before pushing.** The push deploys the site and adds the nightly job | Devin's OK |
| 8 | After deploy: live totals equal the committed files; first scheduled run succeeds | `curl` the live `/api/congresses` and `/api/stats`; `gh run list` |

## Acceptance (machine-checkable)

1. For each of the twelve Congresses, parsed files per type equal GovInfo's listing, and the reconcile script exits 0, or the Congress is reported as not listed with the reason.
2. `sum(sponsored) + bills without a sponsor == total_bills` and `sum(enacted) == total_laws` in every stats file.
3. Tests on real files pin: bill-level cosponsors only, withdrawn excluded, law number and date, the four counted types, a failed check writes nothing, an unchanged zip is not requested again, a quiet night requests no zip and changes only the check time (D-049).
4. `/api/congresses` omits a placeholder or incomplete file and flags a stale one; `/api/stats` for an unlisted Congress returns 404.
5. Live site after deploy: the 119th's verified date is within a day and its totals equal the committed file; the 118th loads.
6. One scheduled run of the new workflow succeeds.

## How it runs

- **Route (task-router):** loop with two human checkpoints (A and B). Criteria are checkable; the push touches the live site, so it waits for Devin; the four open questions are answered.
- **Roles:** main session plans, writes step 1 and re-runs every verify command; one engineer agent implements steps 2 to 7, stopping at each; a controller watches the budget. Serial: `main.py` is a single-writer file and GovInfo requests go one at a time.
- **Budget:** about 5 to 6 hours of agent time.
- **Caps:** two fix attempts per failing check, then stop and report. Budget checks at 50, 100 and 150% of 6 hours. Never push without Devin's OK (checkpoint B).

## Needed from Devin

- **At the start:** where the Congress.gov API key is. Answered 2026-12-03: `.env` at the repo root (ignored by git) holds `CONGRESS_API_KEY` and `CONGRESS_API_KEY_2`; both answered 200 that day. The checker reads `CONGRESS_API_KEY` from the environment, so pass it on the command line of that one run. Never print either value.
- **Checkpoint A:** a look at the new 119th numbers.
- **Checkpoint B:** approval to push (deploy plus the new nightly job, which is free).
- **Only if step 8 fails:** a look at the host's environment settings.

## Not in this plan

- Resolutions on the page, and members with no bills or cosponsorships (they do not appear today either).
- The Bipartisan and Fastest-to-Enact tabs, which are empty for Congress today. Proposed as a new backlog item.
- A Congress timeline or network graph.
- Illinois items B-02 to B-06 and B-12.

## Could flip under scrutiny

- Older Congresses (108th to about the 112th) may use an older file layout or lack `isOriginalCosponsor`. Not checked yet; step 5 finds out.
- Party and state in a bill file may reflect the member at filing time, not today. Rule above is deterministic; conflicts are reported.
- The 119th ends 2027-01-03 (from memory, not checked against a source); the two-newest rule is meant to make the date irrelevant.

## Status

| # | Step | State | Evidence |
|---|---|---|---|
| 0 | Plan, decisions, backlog | done 2026-12-03 | the commit that added this file; D-039 to D-048 |
| 1 | Tests and checker first | done 2026-12-03 | 42 of 43 new tests fail, all because nothing is implemented yet (no `congress_stats`, no `refresh_congress`, no new routes); the fake GovInfo and every expected value were checked against the checker's second reader. Changes from the step as written: S.J.Res. 59 (17 KB) stands in for H.R. 1 (2 MB) as the amendment-cosponsor fixture; no real file lacks a sponsor, so that case is H.R. 10 with the element cut out in the test; the route tests for step 4 are written too (`test_congress_api.py`); D-049 to D-052 |
| 2 | `congress_stats.py`, `refresh_congress.py` | done 2026-12-03 | re-run by the main session: `tests/test_congress_collection.py` 35 passed; whole suite without `test_congress_api.py` 197 passed, 4 skipped; new parser and the checker's second reader agree on all 11,311 files of the February snapshot (checks 1 and 2, 0 problems). Known limit: an `--offline` rebuild reports the time this Mac last read the listing, which can be older than the committed file's check time; the next nightly run corrects it |
| 3 | Load and reconcile the 119th | done 2026-12-03 | 8 requests to GovInfo. Re-run by the main session: `reconcile_congress.py data/govinfo/119 --congress 119` exits 0 (check 1: 17,440 agree, 0 disagree; check 2: 151 laws confirmed twice, 1 set aside and explained; 3a and 3b agree; 3c with the key: laws 149/149 public and 2/2 private, bills equal except hr 11,177 against the API's 11,183). Suite without `test_congress_api.py`: 203 passed, 4 skipped. `cache/congress/stats_119.json` committed: 554 people in 555 rows, 17,440 bills, 151 laws. Added on the way: the quiet-night guard on file counts, D-053, fixtures hr766, s766, hr3377 |
| 4 | Endpoints and page | done 2026-12-03 | re-run by the main session: `tests/test_congress_api.py` 8 passed; whole suite 207 passed, 4 skipped (203, less the 4 `test_main.py` tests of the old `/api/stats` behaviour, plus these 8). App run locally: `/api/congresses` lists only the 119th; `/api/stats?congress=119` equals the committed file; the 118th gives 404; `refresh=true` builds nothing. Page rendered in headless Chrome: the list shows 119, the status line reads "Loaded 555 legislators for the 119th Congress. Data as of" the verified time, the summary reads 17,440 bills, 151 laws (149 public, 2 private), 554 legislators; served from a copy of the file dated five days back, the page shows "Last verified <date>" in the warning style. Added on the way: the page's data note and loading message no longer describe the old API build. Removed tests: `test_stats_endpoint_with_cache`, `test_stats_refresh_blocked_for_non_admin`, `test_stats_refresh_allowed_for_admin`, `test_stats_cold_build_blocked_for_non_admin`. Known limits: a Congress number outside 81 to 999 gives 422, not 404; the page's stale branch has no automated test |
| A | Checkpoint: Devin sees the 119th numbers | reached 2026-12-03 03:04 UTC, waiting for Devin | |
| 5 | Load the 108th to 118th | not started | |
| 6 | Retire the API build | not started | |
| 7 | Nightly job, docs, report | not started | |
| B | Checkpoint: ask before pushing | not reached | |
| 8 | Live check, first scheduled run | not started | |

## Resume

1. Read `~/LOOP_ENGINEERING.md`, `~/.claude/agents/fable-architect.md` and this file.
2. `git switch feat/congress-bulk-pipeline`, then continue at the first step not marked done. Step 1 is written by the main session, not delegated.

**Position on 2026-12-03 03:04 UTC: steps 0 to 4 done and committed; stopped at checkpoint A, waiting for Devin.** Run started 02:26:47Z; about 40 minutes of the 6-hour budget used (waiting for Devin does not count). Do not re-run the full suite or the load to re-establish this; the evidence is in the status table. The step 4 handoff notes that stood here are in `congress-pipeline.STATE-ARCHIVE.md`.

Checkpoint A, what Devin is shown: the 119th before and after (live figures and the counting-rule table in "Facts" below; new numbers in `cache/congress/stats_119.json`), the page run locally, and the open decisions D-049 to D-053. Two things to raise with him: the status line says "Loaded 555 legislators" (rows) while the summary says 554 (people, D-051); and the page's data note now says the counts come from GovInfo's BILLSTATUS files and leave out simple and concurrent resolutions.

After Devin's OK, step 5, for a fresh `opus-engineer`:
- One Congress at a time, 118 down to 108: `python backend/refresh_congress.py --congress N` (8 requests each, through `govinfo_get` only, 2 seconds apart), then `python backend/scripts/reconcile_congress.py data/govinfo/N --congress N`. For check 3c pass `CONGRESS_API_KEY` from `.env` on that one command; never print it.
- A Congress whose files do not fit the parser is reported with the reason and left unlisted. Do not loosen the parser or the checker to make one pass; stop and report what the files look like.
- Add one real old-format fixture and a test for each new file shape met (a bill with no sponsor, a file without `isOriginalCosponsor`).
- The main session re-runs every reconcile command and checks acceptance 2 (`sum(sponsored) + bills without a sponsor == total_bills`, `sum(enacted) == total_laws`) on every stats file before committing.
- The page writes "<N>th Congress", which is right for the 108th to the 120th.

Process notes: the controller's baseline check returned ON TRACK; it was not dispatched again at the step 2 and 3 returns because each took minutes against 60 and 30 minute budgets. Step 4 took the engineer 2 minutes against 30, with no edit outside its target files and no failed command in the watchdog log, so the controller was not dispatched for it either. A reviewer pass on the whole branch is due before checkpoint B, not before. `actionlint` is not installed (step 7).

The Congress.gov API keys are in `.env` at the repo root (see "Needed from Devin"); do not ask again.

## Contract pinned by step 1's tests (steps 2 and 4 implement this)

The tests are the authority; this is the summary.

- **`backend/congress_stats.py`** (no database, no import of `main`):
  - Settings as module attributes, read from the environment at import: `CONGRESS_CACHE_DIR` (default `<repo>/cache/congress`), `GOVINFO_RAW_DIR` (default `<repo>/data/govinfo`), `GOVINFO_REQUEST_DELAY` (default `"2"`). Defaults are absolute repo paths.
  - `govinfo_get(url, ...)`: the one door for requests to GovInfo. Uses `requests.get`, one request at a time, waits `GOVINFO_REQUEST_DELAY` after the previous response (`time.monotonic`, `time.sleep`), raises on a failed request.
  - `_now()`: aware UTC datetime; every timestamp the module writes comes from it.
  - `parse_bill_status(raw_bytes)` returns `congress` (int), `type` (lower case), `number` (int), `introduced_date`, `sponsor` (`bioguide_id`, `name`, `party`, `state`, `by_request`; or `None`), `cosponsors` (active only, once per member, never the sponsor, file order; each `bioguide_id`, `name`, `party`, `state`, `original`), `laws` (each `type`, `number`, `date`; only laws the file names twice, in `<laws>` and in a "Became ... Law No:" action, D-053), `laws_set_aside` (each `type`, `number`: named by one of the two only).
  - `build_congress_stats(congress, offline=False)` returns the stats and writes `congress_cache_path(congress)` (`stats_<N>.json`). Raises `CongressBuildError` (a `RuntimeError`) having written nothing when a check fails.
  - Stats file: `congress`, `generated_at` (Unix seconds, moves only when the data is rebuilt), `rows`, `summary` (`total_legislators` = people, `total_bills`, `total_laws`, `public_laws`, `private_laws`, `bills_without_sponsor`), `verification` (`complete`, `verified_at` ISO UTC, `types.<type>.listed/parsed/zip_modified`, `checks` name to bool, `member_conflicts` each with `bioguideId`, `laws_set_aside` each with `bill`, `type`, `number`). The build fails when a set-aside law number is confirmed on no bill of that Congress.
  - Row key is (Bioguide id, chamber). Name, party and state come from the member's most recent bill in that chamber, by `introducedDate`.
  - Raw store `data/govinfo/<N>/`: `BILLSTATUS-<N>-<type>.zip`, `listing-<type>.json` (as served), `stamps.json` (zip name to GovInfo's timestamp).
  - When to request: listings always (4). A zip only when a rebuild is needed (a zip timestamp in the listing differs from the stats file, or there is no stats file) and the kept copy is missing or has a different timestamp. Listing unchanged: only `verified_at` moves.
  - `--offline`: no request; rebuilds from kept zips and listings; `verified_at` is the kept listing's read time; refuses when a kept zip is older than the stats file's.
- **`backend/refresh_congress.py`**: `main(argv)` with `--congress N` and `--offline`; returns 0, or non-zero when the build fails.
- **Routes (step 4):** `/api/congresses` returns `{"congresses": [{"congress", "verified_at", "stale"}]}`, newest first, complete files only; `stale` is true only for the newest listed Congress when `verified_at` is more than 36 hours before `congress_stats._now()`. `/api/stats?congress=N` returns the file, or 404 when N is not listed; `refresh=true` builds nothing.

## Facts gathered while planning (do not re-explore)

- **Test command:** `cd backend && ../.venv/bin/python -m pytest -p no:cacheprovider -q tests` (162 passed, 4 skipped on 2026-12-03).
- **GovInfo listing:** `GET https://www.govinfo.gov/bulkdata/json/BILLSTATUS/<N>/<type>` with header `Accept: application/json`. Each entry has `justFileName`, `formattedLastModifiedTime` (format `%d-%b-%Y %H:%M`), `size` and `link`. One entry per type is the zip, `BILLSTATUS-<N>-<type>.zip`; its timestamp moves when any file of that type changes.
- **119th counts in that listing, read 2026-12-03 02:10 UTC:** hr 11,177; s 5,820; hjres 222; sjres 221 (17,440 counted measures). Not counted: hres 1,682; sres 979; hconres 126; sconres 41. Zip sizes: hr 32.3 MB, s 13.3 MB, hjres 0.7 MB, sjres 0.5 MB. About 200 to 250 files change on a sitting day.
- **Local snapshot:** `cache/billstatus/` (ignored by git) holds 13,035 real BILLSTATUS files of the 119th from 2026-02-03. Use it for fixtures. It contains 37 bills with a withdrawn cosponsor (43 entries), one by-request bill, and 11 bills whose first `cosponsors` element belongs to an amendment (H.R. 1, H.R. 1968, H.R. 5371, S. 2296 and H.Con.Res. 14 among them).
- **Live site before this work:** 119th generated 2026-02-04, 546 rows, 13,041 "bills" (all 8 types), 74 laws (74 public, 0 private). The 118th returns 503.
- **Row fields in today's stats file:** `sponsored_total` (equal to `primary_sponsor_total`), `enacted_total` with a public and private split, `cosponsor_total`, `original_cosponsor_total`, plus name, party, state, chamber. Read `frontend/static/app.js` for the exact names before writing step 1's tests. The page computes success rate as enacted / sponsored (`app.js:91`) and reads "Data as of" from `generated_at` (`app.js:457`).
- **Page:** the Congress selector is a free number input (`frontend/static/index.html:33`); the timeline and network graph are Illinois-only (`app.js:298-309`); the page never sends `refresh=true`.
- **Serving today:** `load_cache` (`backend/main.py:160-185`) reads a remote URL, then `CACHE_DIR/stats_N.json` (`./cache`, relative to the working directory), then the database. The host's settings are not in the repo.
- **Congress.gov API (its README and `Documentation/BillEndpoint.md`, read 2026-12-03):** 5,000 requests an hour, 250 per page; the cosponsor withdrawal field is `sponsorshipWithdrawnDate`; list-level `latestAction` carries no action code; a bill's `laws` item has `type` and `number`.
- **To retire in step 6:** in `backend/main.py` the API build and its helpers (`api_get` at 284 through `build_stats` ending near 1175), `_do_background_refresh`, the admin helpers (111-160), the remote cache helpers (85-110), `is_enacted`; all of `database.py`, `bulk_bill_status.py`, `govinfo_bulk_sync.py`, `sync_billstatus_bulk.py`, `cron_refresh.py`; tests `test_main.py`, `test_congress_cosponsors.py`, `test_bulk_bill_status.py`, `test_govinfo_bulk_sync.py`, `test_law_response_shape.py` and the Congress half of `test_live_factual_accuracy.py`; the placeholders `cache/stats_119.json` and `backend/cache/stats_119.json`. Check what Illinois code imports from these before deleting.
- **`.gitignore`:** add `data/govinfo/` in step 2.
- **Listing shape, confirmed 2026-12-03 02:31 UTC (one request, 119/sjres):** `{"files": [...]}`, 221 bill entries plus the zip entry; every entry has `displayLabel`, `fileExtension`, `folder`, `formattedLastModifiedTime`, `formattedSize`, `justFileName`, `link`, `mimeType`, `name`, `size`. The zip's `link` is `https://www.govinfo.gov/bulkdata/BILLSTATUS/119/sjres/BILLSTATUS-119-sjres.zip`. Whether the zip stores its files flat or under folders is not known until step 3; match by base name.
- **February snapshot, the four counted types only (11,311 files, profiled 2026-12-03):** every file is `billStatus` version 3.0.0 with exactly one bill-level sponsor; 546 members, none with a party or state that differs between files; 104,908 cosponsor entries, 34 withdrawn (31 bills); one member listed twice on one bill (S. 1383, withdrew and signed on again); no sponsor listed as own cosponsor; 9 files whose first `cosponsors` element belongs to an amendment and 23 with any amendment cosponsors; 74 laws, all public, each with two "Became Public Law No:" actions on the same date (codes E40000 and 36000); one by-request bill (S. 2844, which also has an `onBehalfOfSponsor` element); 5 "Reserved for the Speaker" placeholders with a sponsor. The checker's second reader gives 104,874 active cosponsorships, 56,116 of them original, 11,311 sponsored, 74 enacted.
- **Fixtures (`backend/tests/fixtures/billstatus/`, real, unchanged):** hr10, hr4401, s201, s1356, s1383, s2844, hjres133, sjres59. Together: 8 bills, 2 laws, 25 members, 18 active cosponsorships, 8 original.
- **Not yet seen in a real file:** a bill with no sponsor, any Congress before the 119th. Step 5 adds a real fixture for each one it meets.
- **First real load of the 119th (8 requests, 2026-12-03 02:47 UTC):** 17,440 bill files (hr 11,177; s 5,820; hjres 222; sjres 221), listing and zips agree, zips are flat. Zip timestamps: hr and s 03-Dec-2026 00:38, hjres 02-Dec-2026 12:18, sjres 02-Dec-2026 12:31. 554 people in 555 rows (one member, H001082, appears in House and Senate files). One party conflict (K000401, R-CA on 111 entries and I-CA on 35; the later ones say I). No bill without a sponsor. Two private laws (H.R. 3377 = 119-1, H.R. 7194 = 119-2, both 2026-03-26; actions coded E40000 and 41000). One wrong `<laws>` entry: H.R. 766 names Public Law 119-120, which is S. 766 (D-053).
- **Congress.gov, read 2026-12-03 02:51 UTC with the key:** bills hr 11,183, s 5,820, hjres 222, sjres 221; laws 149 public, 2 private. `/law/119/pub/120` is S. 766; `/bill/119/hr/766` has no laws. The API's 6 extra House bills are newer than GovInfo's zip (D-050).
- **Effect of the new counting rules, measured on the February snapshot (for checkpoint A; old = `bulk_bill_status.py` reader with the old tally rule, new = the checker's second reader):**

  | | measures | cosponsorships | original | members |
  |---|---|---|---|---|
  | old reader, all 8 types | 13,035 | 124,546 | 71,295 | 546 |
  | old reader, 4 counted types | 11,311 | 104,889 | 56,129 | 546 |
  | new rule, 4 counted types | 11,311 | 104,874 | 56,116 | 546 |

  Dropping resolutions (D-040) is the large change: 435 of 546 members lose sponsored measures (median 2, largest 27) and 544 lose cosponsorships (median 30, largest 185); nobody disappears. Reading bill-level cosponsors only removes 15 amendment cosponsorships from 12 members (13 of them marked original) and changes no sponsored total. The live site (read 2026-12-03, saved as the "before" picture) shows sums of 13,041 sponsored, 124,546 cosponsorships and 71,295 original: the cosponsor figures equal the old reader's on all 8 types exactly, so the live cosponsors came from this snapshot, and the live site lists 6 more measures than the snapshot holds. 22 of its 546 rows have no chamber, so the page's House and Senate filters leave them out.
