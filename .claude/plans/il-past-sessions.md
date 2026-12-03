# Past Illinois sessions: retrieval at Devin's pace, one General Assembly at a time

## Context

**The item.** It is not in `PLAN.md` (historical) or `BACKLOG.md`. It is the one untriaged
file in the inbox, `todo_backlog_inbox/congress_todo_120226_02`, line 3:

> I want to plan and set up a process that retrieves data for the past ILGA sessions
> following the rules. Lets go one year at a time, and always ask me before starting a new year.

**Today.** The site carries the 104th (nightly) and the 103rd (static). No earlier session
is loaded.

**Status.** Approved by Devin on 2026-12-03 UTC. Progress is in the table at the end.

**Outcome.** A short, repeatable round (fetch, build, check, ship) with two points where
Devin says yes, and the small code changes an older session needs. Approving this plan
approves the setup only. No bill file of the 102nd is requested until Devin says so.

## Devin's ruling on pace (2026-12-03 UTC, this session)

> Do 140 requests every 10 seconds

How it is carried out (lines 2 and 3 are D-067, still OPEN):

1. **Ceiling:** never more than 140 requests to ILGA in any 10 seconds.
2. **Evenly spaced, one at a time, not in bursts.** Each request starts at least 0.0715 s
   (10 s / 140) after the previous response. Same total as a burst of 140 followed by a
   wait, gentler on ILGA, and it uses the pacing already in `il_http_get` with no new code.
3. **Past-session loads only.** The nightly job stays at one request every 10 seconds, and
   one-off requests (a folder listing, a member file) stay 10 s apart.
4. **Duration:** the 102nd's 10,123 files take 20 to 35 minutes. Twelve minutes is the
   floor at the ceiling; each request opens its own connection, so it will run below it.

This replaces the 29-hour detached run of the first draft. The separate fetch-only mode,
the kept listing and the detached launcher are dropped: at this pace they earn nothing.

## How I read the rest of the request

1. **"Year" means one General Assembly** (two calendar years; the 102nd is 2021-2022). ILGA
   publishes one folder per General Assembly. Order: 102, 101, 100, 99, 98.
2. **"The rules"** are now: the pace above (replacing D-024 for past sessions), D-033 (never
   request a file already held) and D-037 (raw files stay in `data/ilga/`, not pushed).
3. **"Always ask me"** is Gate A below, before the first request of each session.
4. A loaded session goes on the site as the 103rd did; each push is approved separately.

## What ILGA publishes about automated access

Read 2026-12-03 04:38 to 04:41 UTC. ILGA never says "one request at a time"; that wording
was this project's (D-024).

- `https://ftp.ilga.gov/robots.txt` and `https://ilga.gov/robots.txt` both say
  `Crawl-delay: 10` under `User-agent: *`, with the comment "Crawl-delay to reduce load".
- `ilga.gov/robots.txt` adds that "Automated / bulk data retrieval" should use
  `https://ftp.ilga.gov/` instead of crawling the website.
- The file repository's front page states no limit on rate or connections.
- Not checked: any terms-of-use page on ilga.gov.

Earlier bulk loads, measured from the download log and the downloaded files' timestamps:
the 103rd was 9,930 requests in 69 s (144 a second, 4 connections, 38 refused with `429`);
the 104th was 10,089 files in 73 s (138 a second). The new pace is 14 a second at most,
a tenth of that.

## What I found

**At ILGA** (seven requests while planning, each at least 11 s after the one before):

| Fact | Detail |
|---|---|
| Bill folders | `Legislation/93` to `Legislation/105` |
| Member files | 98th to 104th only. None for the 93rd to 97th |
| Member files, 98th to 102nd | `Name`, `Party`, `District` only; no first or last name |
| 102nd bill files | 5,867 HB + 4,256 SB = **10,123** (32.6 MB), all last changed 2022 to 2024 |
| 102nd special session | Six resolution files named `10201...`; no HB or SB among them |

**In the code** (`backend/illinois_stats.py`):

| Finding | Where | What it means for a past session |
|---|---|---|
| A 429 or 403 is retried three times, then the run moves to the next file | 154-173, 1031-1033 | If ILGA refuses us, the run keeps sending, now at 14 a second |
| No first/last name in the 98th to 102nd member files, so only exact names match | 743-744, 681-685 | More unmatched sponsors; the graph has the same gap (`illinois_database.py:688-696`) |
| Unmatched sponsor names are collected but never printed | 665, 707-711 | Departed members cannot be found without ad hoc queries |
| Member files are requested on every online run | 973-996 | The 102nd's are already held; this would break D-033 |
| Session list and selector are fixed to 104 and 103 | 1464-1469, `frontend/static/index.html:57-60` | One line each per new session |

Works unchanged: `il_http_get` (pacing, client name, certificate), kept files and
`stamps.json`, resuming an interrupted run, `--full --offline` rebuilds, per-session ids
and tables, and the API bound (sessions from 98 up, `main.py:125`).

## Route and budget

- **Route: hybrid.** Setup and the first round are attended. Each round runs between two
  human gates (A before any request, B before any push): the requests cannot be unmade and
  a push changes the live site. No parallel lanes: one database file, serial requests.
- **Scope: Cross-Component**, small. Fetch loop, roster parsing, command line, docs. No
  schema change.
- **Time.** Part A: 40 to 60 minutes (check at 30, reassess at 60, stop and ask at 90).
  Each round: 20 to 35 minutes of fetching, then 1.5 to 3 hours of roster research, checks
  and report.
- **Needs from Devin:** a yes at Gate A and Gate B of each session. Nothing to install.

## Part A: setup (no request to ILGA)

Branch `feat/il-past-sessions`, cut from local `main`, which was one unpushed commit ahead of
`origin/main` (`c3ba4fdc`, the Congress pipeline close-out).

**A1. Records.**
- Copy this plan to `.claude/plans/il-past-sessions.md`, with a status table (one row per
  session: status, counts, dates, commit).
- `BACKLOG.md`: add B-17 from the inbox file, then move the file to `todo_backlog_inbox/triaged/`.
- `docs/decisions.md`: the rows under "Decisions to record".
- The pace rule, in the same pass: the "ILGA request rules" section of `CLAUDE.md`, the
  pacing paragraph and "Past sessions" in `README.md`, and the session memory note
  `ilga-requests-follow-crawl-delay.md`.

**A2. Tests first** (orchestrator writes them and sees them fail), in
`backend/tests/test_il_collection.py`, on the existing `FakeILGA` and `ilga` fixture:

| Test | Proves |
|---|---|
| `test_run_stops_after_five_failed_files_in_a_row` | The run raises, the files after them are never requested, and what arrived is not requested again |
| `test_scattered_failures_do_not_stop_the_run` | Eight failures that are never five in a row stop nothing |
| `test_member_file_without_first_and_last_name` | A member from the 98th-to-102nd layout matches by unique surname |
| `test_build_prints_unmatched_sponsor_names` | Each distinct unmatched name and chamber is printed once |
| `test_kept_member_files_are_not_requested_again` | With `kept_members`, a held member file is not requested; one not held is requested once |
| `test_kept_members_flag_on_the_command_line` | `refresh_illinois.py --kept-members` passes it through |

**A3. Implementation** (one executor, one pass, about 30 lines):
- `_fetch_and_store_bills` (1297): after 5 failed files in a row, cancel what is queued and
  raise, so the command exits 1. This also applies to the nightly job, where a refusing
  ILGA would then fail the job visibly and commit nothing.
- `parse_members_xml` (718): take first and last name from `Name` when the file has
  neither, with the rule `_build_roster` already uses at 1179.
- `build_il_stats` (1333): print the distinct names in `matcher.unmatched`.
- `ILDataFetcher.fetch_members` (973) and `backend/refresh_illinois.py`: `--kept-members`
  reads a member file from `data/ilga/` when it is held, and requests it only when it is not.

**A4. Docs in the same pass.** `README.md` (the new flag, the past-session command),
the commands block in `CLAUDE.md`, `.claude/data-dictionary.md` if a dataset entry changes.

**A5. Evaluation** (orchestrator, not the executor):
- `cd backend && ../.venv/bin/python -m pytest -q tests`
- Real data, zero requests, committed files untouched: rebuild the 103rd into a scratch
  database with `IL_DATABASE_PATH` and `IL_CACHE_DIR` pointed at the scratchpad and
  `--session 103 --full --offline`. Expected: 9,926 bills, 1,082 laws, 0 unmatched, rows
  equal to `cache/illinois/il_stats_103.json`.
- The held `data/ilga/102/` member files parse to 118 and 59 members, each with a first
  and last name.
- `git status --short backend/congress_stats.db cache/illinois` prints nothing.
- Commit on the branch. The merge and push are asked for together with Gate A of the 102nd.
  A push to `main` starts no workflow.

## Part B: one round per General Assembly (N = 102 first)

**B0. Gate A.** Ask Devin: start the Nth? About 10,000 requests in 20 to 35 minutes.
Record his answer as a `DECIDED` row. No request for session N before it. (Disclosure: the
102nd's folder listing was read once while planning.)

**B1. Fetch and build.** `git pull`; branch `feat/il-<N>-session`; not between 09:10 and
10:00 UTC, when the nightly job runs.

```bash
IL_FTP_ROOT=https://ftp.ilga.gov IL_REQUEST_DELAY=0 IL_REQUEST_INTERVAL=0.0715 IL_MAX_FETCH_PER_RUN=0 \
  caffeinate -i .venv/bin/python backend/refresh_illinois.py --session 102 --kept-members \
  2>&1 | tee data/ilga/102/fetch.log
```

- `0.0715` is 10 s / 140, measured from the start of one request to the start of the next (D-077). `https://ftp.ilga.gov` is the host ILGA's `robots.txt` names for
  bulk retrieval; `data/ilga/` is ignored by git, so the log stays with the raw files.
- Stop and report on: a certificate error (verification is never turned off), a listing
  that is not 200 or names no HB/SB file, any `429`, or the run stopping itself after 5
  failed files in a row. At most two restarts, each after reading the log; then ask Devin.
- An interrupted run resumes with the same command and requests only what is not held.

**B2. Roster.** The build prints the unmatched names. For each: a respelling becomes an
alias; a member who left mid-session becomes a `former_members` entry in
`backend/il_roster_overrides.json` with party and that session's district. Sources, in
order: ILGA's member file of session N-1 (two requests if not held; kept in
`data/ilga/<N-1>/` and reused by the next round), then a cited public source. Anything not
checked against a source is marked `[UNVERIFIED]` in the report. Rebuild with
`--session <N> --full --offline` (no request) until no name is unmatched or each one left
is explained.

**B3. Checks** (all must hold; the orchestrator runs them):

| Check | Passes when |
|---|---|
| Files against ILGA's listing | The log's listed count equals the files in `data/ilga/<N>/bills/` and the entries in `stamps.json`; 0 failed |
| Stored bills | HB and SB counts equal the listing's |
| Public Acts | One request for ILGA's `Public Acts/<N>/` listing; stored set equals listed set |
| Parser against ILGA's sponsor line | `backend/scripts/reconcile_il_sponsors.py data/ilga/<N>/bills --session <N>`: check 1 shows 0 disagreements and 0 unparsed. Check 2's count is reported; its limit waits on B-02 |
| Totals | Sponsored totals sum to the bill count; enacted totals sum to the act count |
| Pace | Requests in the log divided by the run's seconds is 14 a second or less, and no 10 seconds hold more than 140 |
| Sponsor names against matched members | Every sponsor name matched to a member whose name differs is listed and read; none is a different person (D-080) |
| Other sessions | Row counts and stats files for 103 and 104 equal `origin/main` |
| Second build | Writes nothing |
| Tests | `cd backend && ../.venv/bin/python -m pytest -q tests` |
| Local app | `/api/il-sessions`, `/api/il-stats`, `/api/il-timeline`, `/api/il-network` answer 200 for N |

**B4. On the site and in the records.** One entry in `get_available_sessions()`
(`illinois_stats.py:1464`), one `<option>` in `frontend/static/index.html`, the test that
reads the list; `.claude/data-dictionary.md` counts; `README.md`;
`docs/il-<N>-load-report.md` with the 103rd report's sections; `BACKLOG.md`; the status table.

**B5. Gate B.** Devin approves the merge and push; the host redeploys from `main`. If
`main`'s database moved since B1, take `main`'s copy and rebuild with
`--session <N> --full --offline` (minutes, no request).

**B6. Close the round** in the status table. The next session waits at Gate A.

## Verification, end to end

- Part A is proven by A5: the six tests, the zero-request rebuild of the real 103rd files
  into a scratch database, and a clean `git status` for the committed database and stats files.
- A round is proven by the B3 table, written into that session's load report with the
  numbers and the date each ILGA figure was read.

## Limits and what this plan leaves out

- **93rd to 97th.** ILGA publishes no member files for them, so the roster method stops at
  the 98th. A different roster source is a decision for when the 98th is done.
- **99th and 98th.** Three patterns assume a three-digit session (`illinois_stats.py:64-66,
  95, 792`). ILGA's naming is confirmed from that session's own listing in its round;
  `SESSION_YEARS` needs entries for both.
- **Special-session bills.** `bill_id` cannot hold them, and the file filter skips them.
  None in the 102nd or 103rd; each round's listing is checked for `NNN01...` HB/SB names.
- **Database size.** 6.9 MB now, about 3 MB more per session, and the nightly job commits
  the whole file. Reported at each Gate B.
- **Seen while reading, not changed here:** ILGA's `Legislation/105/` folder already exists
  (dated 11/21/2026), which is B-05's trigger; the status line says "103th" and would say
  "102th" (`app.js:514`, `illinois_stats.py:1285`); bill title and synopsis are never stored
  (0 of 20,015 rows; `illinois_stats.py:828-829`); `cache/illinois/*.tmp` is not ignored;
  B-14's admin route would start a build for a session not yet loaded.

## Decisions to record in `docs/decisions.md` (step A1)

| id | decision | alternative not taken | status |
|---|---|---|---|
| D-065 | Past sessions are retrieved one at a time, and Devin is asked before each | Load several in one run | DECIDED (Devin, inbox file) |
| D-066 | Past-session loads send at most 140 requests to ILGA in any 10 seconds ("Do 140 requests every 10 seconds"). Replaces D-024's pace for past sessions | One request every 10 s (29 hours a session); 4 connections with no delay | DECIDED (Devin) |
| D-067 | D-066 is carried out as one request at a time, each at least 0.0715 s after the previous response. The nightly job and one-off requests keep the 10-second gap | Bursts of 140 on parallel connections, then a 10-second wait; applying the new pace to the nightly job | OPEN |
| D-068 | "Year" is read as one General Assembly; order 102 to 98 | One calendar year at a time, which ILGA's folders do not allow | OPEN |
| D-069 | Past-session loads read `https://ftp.ilga.gov`, the host ILGA's `robots.txt` names for automated retrieval (extends D-025). The nightly job is unchanged | `ilga.gov/ftp` | OPEN |
| D-070 | A run stops after 5 failed files in a row, the nightly job included | Keep going through every file | OPEN |
| D-071 | First and last name come from `Name` when a member file has neither | Exact-name matching only for the 98th to 102nd | OPEN |
| D-072 | The process stops at the 98th; the 93rd to 97th wait on a roster source | Lower the API's bound now | OPEN |
| D-073 | Routing: attended work, each round between two human gates | An unattended loop over the sessions | AUTHORIZED |
| D-074 | A finished session's member files are read from the kept copy when held (`--kept-members`) | Request them on every run | OPEN |

The rows as recorded are in `docs/decisions.md`; that file governs if the two differ.

## How the 102nd and 101st rounds were run (use the same for the next)

1. Devin's go-ahead recorded as a `DECIDED` row; branch `feat/il-<N>-session` from `main`.
2. The B1 command, with every output line given a timestamp and written to `data/ilga/<N>/fetch.log`, run in the background. A watcher reads that log and stops the fetch (SIGTERM to the Python process) on a `<- 429` or `<- 403` line or on more than 140 `GET` lines in 10 seconds (3 allowed for timing noise). To stop a run by hand, do it just after `stamps.json` changes, so no held file loses its timestamp.
3. Unmatched names from the build: look each up in ILGA's member files of session N-1 (`ILDataFetcher(N-1, kept_members=True).fetch_members()` with `IL_FTP_ROOT=https://ftp.ilga.gov`, two requests 10 s apart) and find who holds the seat in the final file of N; a public source for anyone not in N-1. Seed them in `backend/il_roster_overrides.json`, rebuild with `--full --offline`.
4. `IL_FTP_ROOT=https://ftp.ilga.gov python backend/scripts/check_il_session.py <N> --public-acts` (one request the first time; the listing is kept in `data/ilga/<N>/public_acts.html` and later runs send none). Read the names it lists as matched to a member whose name differs: a different person there is a departed member the unmatched list did not show (Scott M. Bennett in the 102nd, John J. Cullerton in the 101st, Daniel J. Burke in the 100th). Seed, rebuild, run it again. If it prints Public Act files listed outside the unbroken run, read them before accepting the result (the 100th has three copies named after bill numbers, D-088). A build that prints 0 laws, or acts with a gap in their numbers, means a wording the pattern does not know (the 99th, D-091): count the `Public Act` and `Veto PA` action lines in the kept files before going on. Keep ILGA's bill folder listing as `data/ilga/<N>/listing.html`: the special-session check reads it and cannot be run without it (D-096).
5. `reconcile_il_sponsors.py`, a second build (`--offline`, must say "no change"), the tests, and the four routes on a local copy of the app.
6. Session list in `get_available_sessions()`, the `<option>` in `frontend/static/index.html`, the session-list test, data dictionary, README, `CLAUDE.md`, the load report, this table. Commit, then Gate B.

## Status

| Step | Status | Evidence | Commit |
|---|---|---|---|
| Part A: setup | done 2026-12-03 | Suite: 206 passed, 2 skipped. The 103rd rebuilt offline into a scratch database: 9,926 bills, 1,082 laws, 0 unmatched, equal to the committed stats file. Held 102nd member files: 118 and 59 members, each with a first and last name. Committed database and stats files unchanged. Reviewer: nothing blocking | `0bb4cdf3`, pushed to `main` 2026-12-03 (D-076) |
| 102nd (2021-2022) | done: pushed to `main` 2026-12-03 (D-082) | 10,123 bills, 1,144 Public Acts, 191 rows (14 former), 0 unmatched; report `docs/il-102-load-report.md` | `f888756b` on `feat/il-102-session` |
| Pace fix (D-077 to D-079), made during the 102nd round at Devin's instruction | done 2026-12-03, `8fc60966`. Measured: 132 per 10 s on average, 135 at most | The 102nd load ran at about 50 requests per 10 s, a third of the 140 Devin set. A past-session load must reach 140 per 10 s and not exceed it | |
| 101st (2019-2020) | done: pushed to `main` 2026-12-03 (D-085) | 9,913 bills, 673 Public Acts, 198 rows (22 former), 0 unmatched; 132 requests per 10 s, 135 at most; report `docs/il-101-load-report.md` | on `feat/il-101-session` |
| 100th (2017-2018) | done: pushed to `main` 2026-12-03 (D-089) | 9,649 bills, 1,190 Public Acts, 202 rows (27 former), 0 unmatched; 132 requests per 10 s, 135 at most; report `docs/il-100-load-report.md` | on `feat/il-100-session` |
| 99th (2015-2016) | done: pushed to `main` 2026-12-03 (D-093) | 10,091 bills, 938 Public Acts, 192 rows (15 former), 0 unmatched; 131 requests per 10 s, 135 at most; report `docs/il-99-load-report.md` | on `feat/il-99-session` |
| 98th (2013-2014) | built and checked 2026-12-03; waits at Gate B (push). Last session of this plan (D-072) | 10,008 bills, 1,175 Public Acts, 188 rows (11 former, sourced from Wikipedia and ILGA's final file), 0 unmatched; 132 requests per 10 s, 135 at most; report `docs/il-98-load-report.md` | on `feat/il-98-session` |
