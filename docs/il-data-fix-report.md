# Illinois data fix: report

Date: 2026-12-02 (work ran into 2026-12-03 UTC). Branch `fix/il-data-collection`, merged to `main` and pushed 2026-12-03 (D-021).
Request: `to_do/Congress_stats-todo_inbox`, first item. Decisions: `docs/decisions.md`.

## Findings

Both suspicions in the to-do were right.

**The data was not updating.** The site serves two files committed to git,
`backend/congress_stats.db` and `cache/illinois/il_stats_104.json`. The
committed database is a snapshot from 2026-02-04. The committed stats file was
a one-row stub that the test suite had written over the real file. Nothing was
scheduled to refresh either. A refresh would also have failed: ilga.gov does
not send its intermediate certificate, so Python rejects the connection, and
it answers 403 to Python's default client name.

**The data was collected incorrectly.** Measured against ILGA's own sponsor
line in each bill file, the old parser was wrong on 2,392 of 10,089 bills and
could not read one.

| | Live site (Feb 2026 snapshot) | Local copy (May 2026) | Rebuilt (ILGA files of 1 Dec 2026) |
|---|---|---|---|
| Bills stored | 8,256 | 9,968 | 10,089 |
| Bills that became law | 458 | 459 | 852 |
| Bills with no matched primary sponsor | 47 | 48 | 0 |
| Primary sponsor credited to a member of the other chamber | 132 | 154 | 0 |
| ... of those, enacted | 91 | 91 | 0 |
| Senate bills with any co-sponsor | 0 | 0 | 1,549 |
| Co-sponsor entries | 7,351 | 8,603 | 18,089 |
| Chief co-sponsor entries | 1,391 | 1,699 | 3,392 |
| Second-chamber sponsor entries | not collected | not collected | 6,565 (stored, not counted) |
| Legislators (former) | 177 (0) | 177 (0) | 183 (6) |
| Timeline, bills filed Feb 2025: shown / correct | 2,914 / 2,709 | 4,522 / 2,709 | 2,710 / 2,710 |
| Timeline, bills filed Feb 2026: shown / correct | 209 / 414 | 230 / 2,043 | 2,043 / 2,043 |

Causes:

- Senate actions are worded "Added as Co-Sponsor Sen."; the parser only knew
  the House wording, so no Senate bill had a co-sponsor.
- "Alternate Chief Sponsor Changed to" (the second chamber's sponsor) was read
  as a change of primary sponsor, which moved 91 enacted bills to a member of
  the other chamber.
- The timeline grouped `M/D/YYYY` dates by their first seven characters, which
  merges the same month of different years.
- The incremental refresh re-downloaded every non-enacted bill and saved three
  fields, so sponsors and enactment dates went stale.
- Members who left mid-session were dropped with their bills, and laws by
  unmatched sponsors were left out of the total.
- Tests wrote into the real cache files.

## What changed

- **Parser.** Sponsors are read from ILGA's own sponsor line in each bill file
  instead of decoding action wordings (30 distinct wordings exist in the
  104th GA). Second-chamber sponsors are stored in new columns and counted
  nowhere (D-001).
- **Refresh.** A run fetches only files whose ILGA timestamp changed and
  replaces the whole record. A run with nothing new writes nothing.
- **Roster.** Departed members keep their bills and show as "(former)".
  Names are matched within the bill's own chamber.
- **Timeline.** Grouped by parsed year and month.
- **Connection.** Certificate verification stays on, with ILGA's missing
  intermediate shipped in the repo; a named User-Agent; 10 seconds between
  requests as ILGA's `robots.txt` asks.
- **Schedule.** `.github/workflows/refresh-illinois.yml` runs nightly at
  09:17 UTC and commits the data when it changed. It runs on its schedule or
  by hand only. Standard runners are free for public repositories.
- **Tests.** The suite no longer touches the repo's data files.
- **Data.** Session 104 rebuilt from all 10,089 House and Senate bill files.

## Verification

| Check | Result |
|---|---|
| Test suite (`pytest -m "not live_factual"`) | 149 passed, 2 skipped (both pre-existing: a placeholder fixture and a test that needs a Congress API key) |
| New collection tests (`test_il_collection.py`) | 32 passed; 26 of the first 28 failed before the fix |
| Parser vs ILGA's sponsor line, all 10,089 bills, 38,135 names | 0 disagreements (2,392 before) |
| Parser vs independent replay of the action log | agree on 10,050; differ on 39 (see below) |
| Bills stored vs bill files | 10,089 = 10,089, ids identical |
| Public acts stored vs files | 852 = 852, numbers identical |
| Per-legislator primary and enacted totals vs a recount from stored bills | identical for all 183 rows |
| Average days to enactment vs a recount | identical for all 156 rows with an enacted bill |
| Co-sponsor credit on rows vs entries stored | 18,089 = 18,089; chief co 3,392 = 3,392 |
| Graph link weight (at minimum 1) vs co-sponsor entries | 21,481 = 21,481 |
| Timeline per month vs an independent count from the files | identical, 25 months |
| Second refresh with nothing changed | database and stats file byte-identical, 0 bill requests |
| App started locally on the rebuilt data | `/api/il-stats`, `/api/il-timeline`, `/api/il-network` return 200 with the rebuilt numbers |
| Congress tables in the database | unchanged from the committed file |

The independent recount used its own reader of the raw files, not the project
parser. Its first run flagged four things. Three were mistakes in my check
(four bills whose log starts with a sponsor action dated a day before filing,
one empty alternate line, two bills that log their Public Act twice). One was
a real bug: the first rebuild split two sitting members, Dan Ugaste (47 bills)
and Adriane Johnson (87 bills), into "former" twins because ILGA now spells
them "Daniel J. Ugaste" and "Adriane L. Johnson". That is fixed (D-019) and
the rebuild was redone.

**Independent review.** A separate reviewer with no access to my conclusions
re-derived the numbers from the raw files and the rebuilt database: sponsor
lines for all 10,089 bills, every per-legislator total, the bipartisan score
inputs, the graph links and the timeline. It found no wrong number or name.
It raised four minor points: the two roster limits listed below (3 and 4), a
withdrawn public act lingering in the internal `il_laws` table (fixed, with a
test), and Paul Jacobs appearing twice by design (D-012).

**After the first push (2026-12-03 00:22 UTC, D-021).** The live site
redeployed within two minutes. Its table then showed the rebuilt data (10,089
bills, 852 laws, 183 rows), but its timeline and graph still showed February's
8,256 bills. Cause: the host keeps its database on a persistent disk through
`DATABASE_PATH`, and the Illinois code read that same setting, so the database
committed to git never reached those two views. Fix (D-022, commit f63f188 on
`fix/il-database-path`): Illinois tables are read from the file that ships
with the code, set by `IL_DATABASE_PATH`. Checked locally by starting the app
with `DATABASE_PATH` pointing at a copy of February's database: timeline
10,089 filed and 852 enacted, graph with both chambers, 149 tests pass.

Not verified: a run from a GitHub-hosted runner (ILGA may refuse those
addresses), and the page in a browser.

## Coverage

- Collected: all House bills (5,844) and Senate bills (4,245) of the 104th GA,
  as ILGA published them on the night of 1 December 2026, and both member lists.
- Not collected: 3,148 other files in the same ILGA folder: resolutions
  (HR 1,121; SR 1,015; HJ 72; SJ 69; HC 28; SC 11; JS 3), appointment messages
  (AM 813) and executive orders (EO 16). No other session: 103 is offered in
  the site's dropdown and has no data.

## Known limits

1. **39 bills** where ILGA's sponsor line and its action log disagree. The
   sponsor line is used (D-005). HB1353 HB1581 HB1588 HB1607 HB1619 HB1710
   HB2418 HB2490 HB2683 HB2714 HB2774 HB3698 HB3711 HB4247 HB5090 HB5095
   HB5472 HB5503 SB0028 SB0033 SB0090 SB0315 SB1226 SB1245 SB1281 SB1368
   SB1605 SB1647 SB1693 SB1723 SB1773 SB1939 SB1988 SB2028 SB2033 SB2818
   SB2961 SB3262 SB3901.
2. **SB 1560** logs its Public Act twice (7/31/2025 and 8/4/2025). The later
   date is kept (D-020).
3. **Same-surname successor.** If a member is replaced in the same seat by
   someone with the same last name, the two would be merged. Add the departed
   member to `backend/il_roster_overrides.json` if that happens.
4. **Respelled member who shares a last name.** If ILGA respells a sitting
   member whose last name another member of the same chamber shares (House:
   Davis, Hernandez, Williams; Senate: Turner), that member appears twice, once
   as "(former)", until an alias is added to `il_roster_overrides.json` and a
   `--full` run is made. The nightly log prints a `Now former:` line when it
   happens. Members with a unique last name are handled automatically.
5. **Paul Jacobs appears twice**, as a former House member (19 bills) and as a
   current senator, because he changed chamber mid-session (D-012).
6. **ILGA's certificate.** The certificate ilga.gov served on 2026-12-02
   expires 23 December 2026. If the renewal comes from a different
   intermediate, the nightly job fails with a certificate error until
   `backend/certs/ilga_intermediates.pem` is replaced (README has the steps).
7. **Scheduled workflows are disabled by GitHub after 60 days without
   repository activity** in a public repository (GitHub Actions documentation).
8. **Session change.** The 104th GA ends in January 2027. The app and the
   nightly job are fixed to session 104.
9. **Repository size.** Each night with changes commits a new copy of the
   4.1 MB database.
10. **My one-time download** of the 10,089 files used 4 parallel connections,
   faster than the 10-second delay ILGA's `robots.txt` asks for. The nightly
   job honours the delay.

## Re-running the checks

```bash
cd backend
python -m pytest -q -m "not live_factual"
python scripts/reconcile_il_sponsors.py <folder of ILGA bill XML files>
```
