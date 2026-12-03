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
- **Nightly job.** New `.github/workflows/refresh-congress.yml`, copied from the Illinois one (schedule and manual only, bot commit, no empty commit), at a different minute. It checks the two newest Congresses GovInfo lists, rebuilds any whose zips changed, and commits `cache/congress/` only. This also covers the change to the 120th Congress in January 2027 and late signings in the 119th. Free: public repo.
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
3. Tests on real files pin: bill-level cosponsors only, withdrawn excluded, law number and date, the four counted types, a failed check writes nothing, an unchanged zip is not requested again, a quiet night writes nothing.
4. `/api/congresses` omits a placeholder or incomplete file and flags a stale one; `/api/stats` for an unlisted Congress returns 404.
5. Live site after deploy: the 119th's verified date is within a day and its totals equal the committed file; the 118th loads.
6. One scheduled run of the new workflow succeeds.

## How it runs

- **Route (task-router):** loop with two human checkpoints (A and B). Criteria are checkable; the push touches the live site, so it waits for Devin; the four open questions are answered.
- **Roles:** main session plans, writes step 1 and re-runs every verify command; one engineer agent implements steps 2 to 7, stopping at each; a controller watches the budget. Serial: `main.py` is a single-writer file and GovInfo requests go one at a time.
- **Budget:** about 5 to 6 hours of agent time.
- **Caps:** two fix attempts per failing check, then stop and report. Budget checks at 50, 100 and 150% of 6 hours. Never push without Devin's OK (checkpoint B).

## Needed from Devin

- **At the start:** where the Congress.gov API key is, if you want totals cross-checked against the API. Without it that one check is reported as not done.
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
| 1 | Tests and checker first | not started | |
| 2 | `congress_stats.py`, `refresh_congress.py` | not started | |
| 3 | Load and reconcile the 119th | not started | |
| 4 | Endpoints and page | not started | |
| A | Checkpoint: Devin sees the 119th numbers | not reached | |
| 5 | Load the 108th to 118th | not started | |
| 6 | Retire the API build | not started | |
| 7 | Nightly job, docs, report | not started | |
| B | Checkpoint: ask before pushing | not reached | |
| 8 | Live check, first scheduled run | not started | |

## Resume

1. Read `~/LOOP_ENGINEERING.md`, `~/.claude/agents/fable-architect.md` and this file.
2. `git switch feat/congress-bulk-pipeline`, then continue at the first step not marked done. Step 1 is written by the main session, not delegated.

Ask Devin at the start where the Congress.gov API key is (only for the optional totals cross-check).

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
