# Congress pipeline: report

Date: 2026-12-03 UTC (the evening of 2026-12-02 in Chicago). Branch `feat/congress-bulk-pipeline`, **not pushed**: the work waits at checkpoint B for Devin's approval.
Request: backlog B-08 to B-11 (`todo_backlog_inbox/triaged/2026-12-02-congress_todo_120226`). Plan and state: `.claude/plans/congress-pipeline.md`. Decisions: D-039 to D-061 in `docs/decisions.md`.

## Three diffs worth reading yourself

1. **`backend/congress_stats.py`, lines 119 to 186 (`parse_bill_status`).** Every number on the Congress page comes from these lines. The judgment call is the law rule at 155 to 174: a measure is a law only when its file says so twice (D-053, D-056, D-057). It was written after GovInfo's own file for H.R. 766 turned out to carry another bill's law.
2. **`backend/main.py`, all of it.** It is 245 lines; it was 1,370. The two Congress routes are lines 102 to 117 and only read a committed file. What is left of the admin check (lines 50 to 90) now serves Illinois alone, and it has a weakness that was there before this work (backlog B-14).
3. **`.github/workflows/refresh-congress.yml`, 71 lines.** After the push this file writes to `main` every night. It has never run on GitHub, and neither has the Illinois workflow it was copied from (see "Not verified").

## Findings

The to-do asked whether the Congress data on the site is accurate and current and whether the code that parses it is correct. It was neither. Read on 2026-12-03 UTC:

| Finding | Evidence |
|---|---|
| Live data was ten months old | Live `/api/stats?congress=119`: `generated_at` 2026-02-04 |
| The 118th failed for visitors | Live returned 503 "Cache not ready" |
| Nothing refreshed Congress | No workflow or cron; the only build was an admin request to the web server |
| The build could not finish under the API's limit | About 2 requests per bill (26,000+) against 5,000 an hour; a 429 was not retried and failed calls were swallowed, so bills silently lost sponsors and cosponsors |
| Withdrawn cosponsors were counted on the API path | The code checked `withdrawnDate`; the API's field is `sponsorshipWithdrawnDate` |
| Amendment cosponsors were credited to bills on the bulk path | The reader took the first `cosponsors` element anywhere in the file; 11 bills in the February snapshot, H.R. 1 among them |
| Law number and date were wrong or missing | `law_number` took the bill's number; no law date was stored |
| Party and chamber depended on thread order | First record seen won; sponsors read from bulk files got no chamber |
| The Congress tests proved nothing about real data | Every fixture was written by hand |

## Before and after: the 119th Congress

| | Live site (read 2026-12-03) | Built from GovInfo (this branch) |
|---|---|---|
| Data runs to | 2026-02-04 | GovInfo's zips of 2026-12-02 and 2026-12-03; last checked 2026-12-03 03:54 UTC |
| Measures | 13,041 (all 8 types) | 17,440 (bills and joint resolutions only, D-040) |
| Laws | 74 (74 public, 0 private) | 151 (149 public, 2 private) |
| Rows | 546, 22 of them with no chamber | 555, for 554 people (one member served in both chambers) |
| 118th Congress | 503 | listed, 16,565 measures, 274 laws |

How much of the change is the new counting rules and how much is ten months of new data, measured on the February snapshot (13,035 real files):

| | measures | cosponsorships | original | members |
|---|---|---|---|---|
| old reader, all 8 types | 13,035 | 124,546 | 71,295 | 546 |
| old reader, 4 counted types | 11,311 | 104,889 | 56,129 | 546 |
| new rule, 4 counted types | 11,311 | 104,874 | 56,116 | 546 |

Leaving out simple and concurrent resolutions is the large change: 435 of 546 members lose sponsored measures (median 2, largest 27) and 544 lose cosponsorships (median 30, largest 185); nobody disappears. Reading cosponsors from the bill only removes 15 amendment cosponsorships from 12 members.

## The twelve Congresses

All twelve that GovInfo publishes are built and listed. These figures were read back from the committed files on 2026-12-03 03:58 UTC.

| Congress | measures (hr / s / hjres / sjres) | laws (public, private) | people / rows | measures with no sponsor (laws) | law entries set aside |
|---|---|---|---|---|---|
| 119 | 17,440 (11,177 / 5,820 / 222 / 221) | 151 (149, 2) | 554 / 555 | 0 | hr766: 119-120 |
| 118 | 16,565 (10,564 / 5,649 / 230 / 122) | 274 (274, 0) | 553 / 554 | 0 | none |
| 117 | 15,242 (9,709 / 5,357 / 106 / 70) | 365 (362, 3) | 554 / 554 | 11 (0) | none |
| 116 | 14,340 (9,062 / 5,086 / 110 / 82) | 344 (344, 0) | 550 / 550 | 0 | none |
| 115 | 11,414 (7,394 / 3,805 / 146 / 69) | 443 (442, 1) | 558 / 558 | 0 | none |
| 114 | 10,223 (6,526 / 3,548 / 108 / 41) | 329 (329, 0) | 546 / 546 | 0 | none |
| 113 | 9,083 (5,885 / 3,020 / 131 / 47) | 296 (296, 0) | 551 / 552 | 0 | none |
| 112 | 10,612 (6,723 / 3,716 / 122 / 51) | 284 (283, 1) | 550 / 551 | 0 | none |
| 111 | 10,770 (6,562 / 4,059 / 107 / 42) | 385 (383, 2) | 558 / 560 | 1 (1) | none |
| 110 | 11,224 (7,336 / 3,741 / 101 / 46) | 460 (460, 0) | 553 / 554 | 2 (1) | hr6124: 106-246; s2499: 108-173 |
| 109 | 10,697 (6,432 / 4,122 / 102 / 41) | 483 (482, 1) | 545 / 546 | 1 (1) | hr5441: 107-295 |
| 108 | 8,621 (5,429 / 3,035 / 115 / 42) | 504 (498, 6) | 544 / 544 | 1 (1) | none |

Totals: 146,231 measures, 4,318 laws, 6,624 rows.

What the older Congresses forced (each found in the kept files, each with a real fixture and a decision):

- **D-055.** Four debt-limit joint resolutions (108th to 111th) became law and name no sponsor. They count as laws, on nobody's row.
- **D-056.** 112 laws of the 115th have the law entry and "Signed by President." but no "Became Public Law No:" action. Signing stands in, only where the file has no "Became ... Law" action at all.
- **D-057.** Three files of the 109th and 110th carry a second law entry numbered for an older Congress. It is set aside and fails nothing.
- **D-058.** 13 files are still in GovInfo's 1.0.0 layout. They are read like the rest.
- **D-059.** Congress.gov counts 60 reserved House bill numbers, in ten Congresses, that GovInfo publishes no file for. That is the whole difference in House bill counts between the two sources.

## What changed

- **New.** `backend/congress_stats.py` (fetch, parse, count, check, write; also what the routes read), `backend/refresh_congress.py` (`--congress N`, `--offline`, `--newest K`), `backend/scripts/reconcile_congress.py` (the independent check), `.github/workflows/refresh-congress.yml`, twelve files in `cache/congress/`, 16 real BILLSTATUS fixtures, and three test files (`test_congress_collection.py`, `test_congress_api.py`, `test_api_build_retired.py`).
- **Changed.** `backend/main.py`: `/api/stats` returns the committed file, new `/api/congresses`, `/api/refresh-status` gone. The page: the Congress number box is a list filled from `/api/congresses`, and "Data as of" becomes a "Last verified" warning when the newest Congress is stale.
- **Removed (step 6, its own commit `b39061e3`).** The build inside the web server and everything only it used: `database.py`, `bulk_bill_status.py`, `govinfo_bulk_sync.py`, `sync_billstatus_bulk.py`, `cron_refresh.py`, five test files (51 tests), and the two placeholder stats files.
- **Kept on purpose.** The admin-address check, because `/api/il-stats` uses it to stop a visitor starting an Illinois rebuild (D-060).
- **Docs.** `README.md`, `CLAUDE.md`, `backend/.env.example`, `.claude/data-dictionary.md`, `BACKLOG.md` (B-08 to B-11 now "In review"; new B-14 and B-15).

## Verification

Every command below was re-run by the main session, not taken from the agent that wrote the code.

| Check | Result | When (UTC, 2026-12-03) |
|---|---|---|
| Whole test suite | 190 passed, 2 skipped | 03:54 |
| `reconcile_congress.py`, check 1 (parser against a second reader) | 0 disagreements in 146,231 files, twelve Congresses | 03:32 to 03:36 |
| check 2 (two pieces of evidence per law) | 0 problems | same |
| checks 3a and 3b (zips equal the listing; stats file equals the second reader's tally) | agree in all twelve | same |
| check 3c (Congress.gov counts, with the key) | public and private law counts equal in all twelve; Senate bills and both kinds of joint resolution equal; House bills differ by the 60 reserved numbers (D-059) | same |
| `sum(sponsored) + no sponsor = total bills` and `sum(enacted) + laws with no sponsor = total laws`, read from the committed files | hold in all twelve | 03:58 |
| The nightly command against the real GovInfo: `refresh_congress.py --newest 2` | 9 requests, no zip downloaded, the 119th and 118th check times moved, exit 0 | 03:54 |
| App run locally | `/api/congresses` lists twelve; the 119th loads; an unlisted Congress gives 404; every Illinois route still answers with data; the stale warning shows when the file is five days old | during steps 4 and 6 |

Requests made to outside sources while building: to GovInfo, 8 for the 119th, 88 for the 108th to 118th, 3 folder listings and 9 for the nightly command, each through the paced door (the listing reads made while planning are not in this count); Congress.gov's API for check 3c and for the 60 reserved numbers; GitHub's API to read the repository's visibility, its workflow runs and two action tags.

### Not verified

- **The workflow on GitHub.** `actionlint` is not installed. The file parses as YAML, its command line is the one tested, and the tags `actions/checkout@v7` and `actions/setup-python@v7` exist (read from GitHub's API). It has not run. Nor has `refresh-illinois.yml`, which it copies: that workflow was committed on 2026-12-03 00:14 UTC, GitHub shows no run of it yet, and its first scheduled run is due at 09:17 UTC the same day.
- **The live site after deploy** (plan step 8, acceptance 5 and 6).
- **The page's stale warning** has no automated test; it was seen once in headless Chrome.

## Acceptance

| # | Criterion | State |
|---|---|---|
| 1 | Per Congress, parsed files equal GovInfo's listing and the reconcile script exits 0 | met, all twelve |
| 2 | The two sum identities in every stats file | met |
| 3 | Tests on real files pin the counting rules, a failed check writes nothing, an unchanged zip is not requested again, a quiet night moves only the check time | met |
| 4 | `/api/congresses` omits an incomplete file and flags a stale one; an unlisted Congress gives 404 | met |
| 5 | Live site after deploy: verified within a day, totals equal the committed file, the 118th loads | waits for the push |
| 6 | One scheduled run of the new workflow succeeds | waits for the push |

## Waiting for Devin

**Checkpoint B: approval to push.** Deploying means merging this branch into `main` and pushing `main`; the host redeploys from `main`. The push itself starts no workflow. The new nightly job then runs at 09:43 UTC each day on a GitHub-hosted runner. The repository is public (`gh repo view`, 2026-12-03), and GitHub does not bill standard runners on public repositories, so it costs nothing.

**Host settings only Devin can change.**
- If a scheduled job on the host runs `cron_refresh.py`, it will fail after the deploy. Remove it.
- The app no longer reads `DATABASE_PATH`, `CACHE_DIR`, `REMOTE_CACHE_BASE_URL`, `CONGRESS_API_KEY` or `ADMIN_CONGRESS_API_KEY`. They can be removed from the host.
- It still reads `ADMIN_IP_ALLOWLIST`, for Illinois.

**Open decisions**, each to accept, revert or edit in `docs/decisions.md`:

| id | In short |
|---|---|
| D-049 | A quiet night rewrites the check time, so there is one small commit every night |
| D-050 | A difference from Congress.gov's counts fails the checker only with `--strict-api` |
| D-051 | `total_legislators` counts people, not rows; the status line on the page still says "Loaded 555 legislators" (rows) |
| D-052 | Listings are kept beside the zips; `--offline` refuses zips older than the stats file's |
| D-053, D-056, D-057 | The law rule: named twice, signing as the stand-in, entries for another Congress set aside |
| D-055 | Laws with no sponsor are counted, on nobody's row |
| D-058 | Files in the 1.0.0 layout are read like the rest |
| D-059 | Reserved House numbers count where GovInfo publishes a file |
| D-060 | The admin-address check stays, for Illinois |
| D-061 | The nightly job takes the two newest Congresses GovInfo lists; a Congress not yet served in full is skipped |

**New backlog items.** B-16 is "Ready": the page should escape text that comes from source files. Two are "Needs decision": B-14 (a visitor can pass the admin check by setting `X-Forwarded-For`; recommended: remove the rebuild from the web route) and B-15 (the committed database still holds the old build's tables, `bills` with 3,250 rows and four empty ones). B-13, from the audit, still stands: the Bipartisan and Fastest-to-Enact tabs are empty for Congress.

## Known limits

- **Party and state** are those on the member's most recent measure in that chamber. Members whose files disagree are listed in each stats file under `verification.member_conflicts` (none to two a Congress; one in the 119th, K000401, R-CA on 111 entries and I-CA on 35).
- **GovInfo's files can be wrong.** The two-evidence rule caught one wrong law entry in the 119th. An error GovInfo makes in both places would not be caught, except by check 3c's comparison of law counts with Congress.gov, which the nightly job does not run (it has no key).
- **A new Congress.** The 120th is skipped until GovInfo serves all four of its type folders, then built and listed without a code change. If its zip lags its listing on the first nights, the job fails on those nights; that is deliberate. The date the 119th ends (2027-01-03) is [UNVERIFIED]: it is from memory, not checked against a source. The rule does not depend on it.
- **An `--offline` rebuild** records the time this Mac last read the listing, which can be older than the committed file's check time. The next nightly run corrects it.
- **A Congress number outside 81 to 999** gives 422, not 404.
- **The raw zips** (523 MB, `data/govinfo/`) exist only on this Mac. All of them can be downloaded again.
- **The page writes names, parties and states from the stats file into the table without escaping them** (`frontend/static/app.js` line 186 on; the code is older than this work, and the Illinois table does the same). The nightly job now carries GovInfo's text to the live page with nobody reading it first, so the page trusts GovInfo not to publish markup in a name. Backlog B-16.
- `.DS_Store` and `frontend/.DS_Store` are tracked by git although `.gitignore` names them; they show as modified and were left alone.

## Time

The run started at 02:26:47 UTC against a budget of 6 hours. Steps 0 to 7 took about 85 minutes of working time, not counting the wait at checkpoint A.

## Re-running the checks

```bash
cd backend && ../.venv/bin/python -m pytest -p no:cacheprovider -q tests

# From the repo root. No requests: reads the kept zips in data/govinfo/.
python backend/scripts/reconcile_congress.py data/govinfo/119 --congress 119

# The same with check 3c: six requests to Congress.gov. The key is in .env at the repo root.
CONGRESS_API_KEY=... python backend/scripts/reconcile_congress.py data/govinfo/119 --congress 119

# What the nightly job runs: nine requests to GovInfo on a quiet night.
python backend/refresh_congress.py --newest 2
```
