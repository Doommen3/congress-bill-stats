# Backlog

Triaged items only, in the format in `BACKLOG.format.md`. Devin drops new to-do files in
`todo_backlog_inbox/` (ignored by git); `/backlog triage` turns them into items here.

## Items

### B-01 Illinois bill data is collected correctly and refreshed every night
- Status: In review
- Tier: 2
- Priority: -
- Why: "Currently the data is not updating, but I also believe we were not collecting the data correctly. I want you to verify this and set a cron job that updates the data for this anywhere that we used this data." (from todo_backlog_inbox/triaged/2026-12-02-Congress_stats-todo_inbox, line 4)
- Acceptance:
  - Proven 2026-12-02: the parser agrees with ILGA's own sponsor line on every bill of the 104th (10,089) and the 103rd (9,926); `reconcile_il_sponsors.py` check 1 shows 0 disagreements for both
  - Proven 2026-12-03: the live table, timeline and graph read the same stored data (D-022)
  - Not yet proven: a scheduled run of `refresh-illinois.yml` succeeds; the first is due 2026-12-03 09:17 UTC
  - Not yet proven: ILGA answers requests that come from GitHub's runners
- Verify: `gh run list --workflow refresh-illinois.yml --limit 3` shows a successful scheduled run
- Out of scope: Congress data (B-08 to B-11)
- Needs from Devin: OK to mark Done once the first nightly run has succeeded
- Links: `docs/il-data-fix-report.md`; D-002, D-021, D-022; merged to `main`

### B-02 The sponsor check gives the right verdict on a finished session
- Status: Needs decision
- Tier: 0
- Priority: 5
- Why: "Still to check: resolutions (HR, SR, HJR, SJR are not collected at all), any other session, and new wording ILGA introduces later." (from todo_backlog_inbox/triaged/2026-12-02-Congress_stats-todo_inbox, line 9). The 103rd was checked on 2026-12-02: check 1 is clean, but check 2 differs on 79 bills against a fixed limit of 60, so the script exits 1.
- Acceptance:
  - `reconcile_il_sponsors.py` exits 0 on the kept files of the 103rd and of the 104th
  - It still exits 1 when check 2 differs on more bills than the limit (a test)
  - The script's docstring and `docs/il-103-load-report.md` state the limit in force
- Verify: `.venv/bin/python backend/scripts/reconcile_il_sponsors.py data/ilga/103/bills --session 103`
- Out of scope: explaining each of the 79 differing bills; they differ only in co-sponsor lists (see the load report)
- Needs from Devin: Make the check 2 limit a share of bills (1%) instead of a fixed 60? Recommended: yes. The 103rd differs on 0.8% of bills and the 104th on 0.4%.
- Links: `docs/il-103-load-report.md` (open items); D-004, D-005

### B-03 New ILGA sponsor wording is caught when it first appears
- Status: Needs decision
- Tier: 1
- Priority: 6
- Why: "Still to check: ... new wording ILGA introduces later. To re-check, run backend/scripts/reconcile_il_sponsors.py against a folder of ILGA bill XML files." (from todo_backlog_inbox/triaged/2026-12-02-Congress_stats-todo_inbox, lines 9-11)
- Acceptance:
  - The nightly job runs check 1 on the bill files it fetched in that run
  - A file where the parser and ILGA's sponsor line disagree fails the job before anything is committed (a test with a fixture carrying an unknown mark)
  - A night with no disagreement behaves as it does today
- Verify: `cd backend && ../.venv/bin/python -m pytest -p no:cacheprovider -q tests`
- Out of scope: resolutions (B-04); the check 2 limit (B-02)
- Needs from Devin: Run the check inside the nightly job and fail the job on a disagreement, or keep it a check run by hand? Recommended: inside the nightly job.
- Links: D-004, D-005; `backend/scripts/reconcile_il_sponsors.py`

### B-04 Resolutions (HR, SR, HJR, SJR): collect them or leave them out
- Status: Needs decision
- Tier: 2
- Priority: 10
- Why: "Still to check: resolutions (HR, SR, HJR, SJR are not collected at all)" (from todo_backlog_inbox/triaged/2026-12-02-Congress_stats-todo_inbox, line 9)
- Acceptance:
  - The decision is recorded in `docs/decisions.md`
  - If yes: a new item with a spec replaces this one. If no: the README says resolutions are not collected
- Verify: `grep -n "esolution" README.md docs/decisions.md`
- Out of scope: building the collection
- Needs from Devin: Collect resolutions? Recommended: no for now. No page uses them, and their sponsor wording only matters once they are collected. The 103rd folder holds 3,465 files that are not House or Senate bills (resolutions, appointment messages, executive orders).
- Links: `docs/il-103-load-report.md` (open items)

### B-05 The app and the nightly job move to the 105th General Assembly
- Status: Needs spec
- Tier: 2
- Priority: 4
- Why: "LATER, time-sensitive (added 2026-12-02): the 104th General Assembly ends in January 2027 and the 105th begins. The app and the nightly job are fixed to session 104 ... Switch them to 105 once ILGA publishes /ftp/legislation/105/. Exact start date not verified." (from todo_backlog_inbox/triaged/2026-12-02-Congress_stats-todo_inbox, lines 13-16)
- Acceptance:
  - Once ILGA publishes the 105th folder, `/api/il-sessions` lists 103, 104 and 105, and 105 is the default
  - The nightly job refreshes the 105th
  - The 104th gets one last paced refresh after it ends, then is static like the 103rd and stays selectable
  - Every request for the first 105th load is 10 seconds apart (D-024)
  - Members who left during the 104th keep their bills
- Verify: `cd backend && ../.venv/bin/python -m pytest -p no:cacheprovider -q tests`
- Out of scope: any session before the 103rd
- Needs from Devin: approve the spec (not written yet). Its main question: switch by hand when the folder appears, or have the job detect the newest session. Start date: the second Wednesday of January 2027 would be 2027-01-13 [UNVERIFIED: from memory of the Illinois Constitution, art. IV, sec. 5; not checked against a source].
- Links: D-015, D-024; `backend/main.py:42` (`DEFAULT_IL_SESSION`)

### B-06 Second-chamber ("alternate") sponsors are put to use
- Status: Needs decision
- Tier: 1
- Priority: 8
- Why: "LATER (added 2026-12-02): decide how to use second-chamber ("alternate") sponsors. They are now collected and stored per bill but not counted in any total, score or graph." (from todo_backlog_inbox/triaged/2026-12-02-Congress_stats-todo_inbox, lines 18-19)
- Acceptance:
  - The decision is recorded in `docs/decisions.md`
  - The table shows what was decided, with a test on a bill that has an alternate chief sponsor
  - Existing totals change only if the decision says so
- Verify: `cd backend && ../.venv/bin/python -m pytest -p no:cacheprovider -q tests`
- Out of scope: the graph redesign (B-12), which may use the result
- Needs from Devin: Show them as their own column ("carried in the other chamber") and leave totals, score and graph as they are? Recommended: yes. Carrying a bill in the second chamber is a different act from sponsoring it.
- Links: D-001

### B-07 The 103rd Illinois General Assembly is on the site
- Status: Done
- Tier: 2
- Priority: -
- Why: "Add 103rd session" (from todo_backlog_inbox/triaged/2026-12-02-Congress_stats-todo_inbox, line 22)
- Acceptance:
  - Proven: 9,926 bills (5,929 House, 3,997 Senate), equal to ILGA's listing
  - Proven: 1,082 Public Acts, the same set as ILGA's list
  - Proven 2026-12-03: the live site serves the 103rd (table, timeline, graph)
  - Not checked: the page as rendered in a browser
- Verify: `curl -s "https://congress-bill-stats.onrender.com/api/il-stats?session=103"`
- Out of scope: resolutions (B-04)
- Needs from Devin: nothing
- Links: `docs/il-103-load-report.md`; D-023 to D-037; merged to `main` on Devin's instruction (D-032)

### B-08 The Congress data we hold and show is checked against the source and is current
- Status: In review
- Tier: 1
- Priority: 2
- Why: "We need to check the data that we have for congress ... and make sure that the data we are displaying now is up to date" (from todo_backlog_inbox/triaged/2026-12-02-congress_todo_120226, line 6)
- Acceptance:
  - For every Congress the site offers, stored bill counts by type equal the count in GovInfo's BILLSTATUS bulk listing, read on a stated date
  - Stored laws equal the source's count of bills that became law
  - The live site's totals equal the stored totals, and the report states the date the live data runs to
  - A report in `docs/` lists every mismatch, and `.claude/data-dictionary.md` gains entries for the Congress stats files and raw zips
- Verify: the comparison command the item adds, plus `cd backend && ../.venv/bin/python -m pytest -p no:cacheprovider -q tests`
- Out of scope: the scheduled refresh (B-10); fixing parser faults (B-09)
- Needs from Devin: approval to push (checkpoint B). The third acceptance line can only be checked after the deploy (plan step 8)
- Links: `docs/congress-pipeline-report.md`; `.claude/plans/congress-pipeline.md`; branch `feat/congress-bulk-pipeline` (steps 3 and 5); D-039 to D-041

### B-09 The code that parses and charts Congress data is verified correct
- Status: In review
- Tier: 1
- Priority: 1
- Why: "we need to verify the code we have to parse and visualize data is correct" (from todo_backlog_inbox/triaged/2026-12-02-congress_todo_120226, line 7)
- Acceptance:
  - A script compares the parser's sponsor, cosponsors and became-law result with an independent reading of the same BILLSTATUS files over one full Congress, and prints agree and disagree counts
  - Each fault found is fixed with a test on a real file
  - For each Congress, the rows' sponsored and enacted sums equal the summary totals (Congress has no timeline or graph)
  - Findings and fixes are in a report in `docs/`
- Verify: `cd backend && ../.venv/bin/python -m pytest -p no:cacheprovider -q tests`, plus the script
- Out of scope: redesigning any chart; a fault that needs more than one module comes back as a new item
- Needs from Devin: approval to push (checkpoint B)
- Links: `docs/congress-pipeline-report.md`; `backend/scripts/reconcile_congress.py`; `.claude/plans/congress-pipeline.md`; branch `feat/congress-bulk-pipeline` (steps 1 to 3 and 5); the Illinois version of this work: `docs/il-data-fix-report.md`

### B-10 Congress data refreshes on a schedule and the page follows
- Status: In review
- Tier: 2
- Priority: 3
- Why: "make a cron job that updates it automatically" (from todo_backlog_inbox/triaged/2026-12-02-congress_todo_120226, line 6) and "We need to make sure we verify that with the cron job and after we update the data that the visualizations and tables on the page update" (line 9)
- Acceptance:
  - A scheduled job refreshes the current Congress every day with nobody starting it
  - After a run, the live table, cards and leaderboards show the new data with no manual step (the Illinois version failed this once: D-022)
  - A run with no upstream change downloads and rebuilds nothing and rewrites only the file's check time, so there is one small commit a night (changed from "writes nothing" by D-049, which is still OPEN); a failed run is visible
  - No billed CI runs
- Verify: a successful scheduled run, then the live site's totals against the source
- Out of scope: past Congresses that no longer change
- Needs from Devin: approval to push (checkpoint B). The spec is the plan approved on 2026-12-03: a GitHub Actions job that commits `cache/congress/`, built from GovInfo bulk files, with no key
- Links: `docs/congress-pipeline-report.md`; `.github/workflows/refresh-congress.yml`; `.claude/plans/congress-pipeline.md`; branch `feat/congress-bulk-pipeline` (steps 7 and 8); D-002, D-015, D-022, D-039, D-047, D-049, D-061

### B-11 The Congress selector lists only Congresses whose data is verified
- Status: In review
- Tier: 2
- Priority: 7
- Why: "We need to make sure that the drop down selector for which congress only shows a congress if we verified that we have all the data for it, and for the current congress if we verified we have all data up to yesterday" (from todo_backlog_inbox/triaged/2026-12-02-congress_todo_120226, line 8)
- Acceptance:
  - A Congress appears in the selector only when a stored check shows its data complete against the source
  - The current Congress stays listed with a "Last verified <date>" warning when its check is older than yesterday (D-042)
  - A Congress that fails the check is absent (a test)
  - The Congress number box becomes a list filled from the API
  - The check's result and date are stored and can be read from the API
- Verify: `cd backend && ../.venv/bin/python -m pytest -p no:cacheprovider -q tests`
- Out of scope: the Illinois session selector
- Needs from Devin: approval to push (checkpoint B); the spec is the plan approved on 2026-12-03
- Links: `docs/congress-pipeline-report.md`; `.claude/plans/congress-pipeline.md`; branch `feat/congress-bulk-pipeline` (step 4); B-08, B-10; D-041, D-042, D-048

### B-12 The General Assembly network graph is intuitive and useful
- Status: Needs spec
- Tier: 2
- Priority: 9
- Why: "we need to explore ways to make the network analysis graph type more intuitive and more useful to a user. We can launch an interview to do a design exploration for how best this kind of graph can be displayed and actually be usable" (from todo_backlog_inbox/triaged/2026-12-02-congress_todo_120226, line 14)
- Acceptance:
  - A design interview with mock-ups of 2 to 4 alternatives is held, and the choice is recorded in `docs/decisions.md`
  - A one-page spec says what a user should be able to learn from the graph and how that is tested
  - No code before the spec is approved
- Verify: the spec file exists and its decision row is DECIDED
- Out of scope: the Congress graph, unless the interview says otherwise
- Needs from Devin: the design interview
- Links: B-06

### B-13 The Bipartisan and Fastest-to-Enact tabs show something for Congress, or are hidden
- Status: Needs decision
- Tier: 1
- Priority: 11
- Why: found during the Congress audit on 2026-12-03, not from a to-do file. Both tabs rely on fields the Congress build never produces, so they are empty for Congress.
- Acceptance:
  - The decision is recorded in `docs/decisions.md`
  - For Congress, each tab either shows data that reconciles to the table or does not appear (checked by loading the page)
- Verify: load the page with Congress selected
- Out of scope: the Illinois tabs
- Needs from Devin: Hide both tabs for Congress now, and fill them later from the bulk files? Recommended: yes.
- Links: `.claude/plans/congress-pipeline.md` ("Not in this plan")

### B-14 A visitor cannot pass the admin check by sending a header
- Status: Needs decision
- Tier: 1
- Priority: 12
- Why: found while retiring the old Congress build on 2026-12-03, not from a to-do file. `/api/il-stats?refresh=true` starts an Illinois rebuild, and the requests to ILGA that go with it, for any address in `ADMIN_IP_ALLOWLIST`. The address is taken from the first value of the `X-Forwarded-For` header (`_get_client_ip` in `backend/main.py`), which the visitor's own request can set. The weakness was there before the Congress work and was not changed by it. The rebuild is also a plain GET, so any page open in an allowed admin's browser can start one (security review, 2026-12-03).
- Acceptance:
  - A request that sets `X-Forwarded-For` to an allowed address from outside starts no rebuild (a test)
  - The nightly job and `refresh_illinois.py` still refresh Illinois
  - The decision is recorded in `docs/decisions.md`
- Verify: `cd backend && ../.venv/bin/python -m pytest -p no:cacheprovider -q tests`
- Out of scope: any other change to the Illinois routes
- Needs from Devin: Remove the rebuild from the web route altogether, now that the nightly job and the command line do it, instead of repairing the address check? Recommended: yes. It also removes the need for `ADMIN_IP_ALLOWLIST`.
- Links: D-060; `backend/tests/test_api_build_retired.py`

### B-15 The committed database holds no tables of the retired Congress build
- Status: Needs decision
- Tier: 1
- Priority: 13
- Why: found on 2026-12-03, not from a to-do file. `backend/congress_stats.db` ships with the code for the Illinois tables, and still carries the old Congress build's tables: `bills` with 3,250 rows, and `bill_cosponsors`, `legislators`, `laws` and `cache_metadata` empty. No code reads them since the build was removed.
- Acceptance:
  - The five tables are gone from the committed database and the `il_*` tables are unchanged (row counts before and after)
  - The Illinois routes return what they returned before
  - `.claude/data-dictionary.md` no longer mentions the old tables
- Verify: `cd backend && ../.venv/bin/python -m pytest -p no:cacheprovider -q tests`, plus the row counts
- Out of scope: renaming the database file
- Needs from Devin: Drop the five old tables from the committed database? Recommended: yes; git keeps the earlier file. Pull first: the Illinois nightly job commits to the same file
- Links: `.claude/data-dictionary.md`; D-039

### B-16 The page escapes text that comes from source files
- Status: Ready
- Tier: 1
- Priority: 14
- Why: found on 2026-12-03 while reviewing the Congress pipeline, not from a to-do file. `frontend/static/app.js` builds the Congress and Illinois tables and the leaderboard as HTML strings and puts names, parties, states and districts into them as they come from the stats files. The nightly jobs now carry text from GovInfo and ILGA to the live page with nobody reading it first, so markup in a member's name at the source would run in a visitor's browser.
- Acceptance:
  - A row whose name contains `<img src=x onerror=alert(1)>` shows that text and creates no element (checked by loading the page with such a stats file)
  - The Congress table, the Illinois table and the leaderboard look the same as before for real data
- Verify: load the page locally with a doctored stats file; `cd backend && ../.venv/bin/python -m pytest -p no:cacheprovider -q tests`
- Out of scope: the network graph and timeline, unless they write source text as HTML too (check and say)
- Needs from Devin: nothing
- Links: `docs/congress-pipeline-report.md` ("Known limits")

### B-17 Past Illinois General Assemblies are retrieved one at a time, at the pace Devin set
- Status: In review (the 102nd to the 98th are loaded and pushed, D-097; waiting for Devin's OK to call it done)
- Tier: 2
- Priority: 15
- Why: "I want to plan and set up a process that retrieves data for the past ILGA sessions following the rules. Lets go one year at a time, and always ask me before starting a new year." (from todo_backlog_inbox/triaged/2026-12-02-congress_todo_120226_02, line 3)
- Acceptance:
  - A refresh stops after 5 failed bill files in a row; a member file without first and last names still matches by surname; the build prints each unmatched sponsor name; `--kept-members` requests no member file already held (tests)
  - No bill file of a session is requested before Devin's go-ahead for that session is a `DECIDED` row in `docs/decisions.md`
  - A past-session load never sends more than 140 requests in any 10 seconds (D-066): requests in `data/ilga/<N>/fetch.log` divided by the run's seconds is 14 or less
  - For each loaded session: stored HB and SB counts equal ILGA's listing, stored Public Acts equal ILGA's list, `reconcile_il_sponsors.py` check 1 shows 0 disagreements, and `docs/il-<N>-load-report.md` exists
  - A session is in `/api/il-sessions` and the selector only after those checks pass
- Verify: `cd backend && ../.venv/bin/python -m pytest -p no:cacheprovider -q tests`, plus the checks table in the spec for each session
- Out of scope: the 93rd to 97th, which have no member files at ILGA (D-072); resolutions (B-04); the check 2 limit (B-02); the 105th (B-05)
- Needs from Devin: a go-ahead before each session's first request (Gate A) and before each push (Gate B)
- Links: spec `.claude/plans/il-past-sessions.md`, approved 2026-12-03; branches `feat/il-past-sessions` and `feat/il-102-session`; D-065 to D-096; reports `docs/il-<session>-load-report.md` for the 102nd to the 98th; checks `backend/scripts/check_il_session.py`
