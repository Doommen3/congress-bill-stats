# Congress pipeline: state archive

Superseded resume notes moved here word for word from `congress-pipeline.md`. Newest batch first. Nothing here is edited after it is added.

## Batch 2026-12-03 04:20 UTC: the position at the push, superseded when the live check was done

**Position on 2026-12-03 04:15 UTC: steps 0 to 7 done, checkpoint B passed (D-064); `main` is fast-forwarded to this branch and pushed in the step after this note. Next is step 8: items 3 to 5 of the list below.** If `git status` shows `main` ahead of `origin/main`, the push did not happen: push `main` (Devin approved it, D-064; a push starts no workflow). Run started 02:26:47Z; about 105 minutes of the 6-hour budget used (waits at checkpoints not counted). Do not re-run the suite, the loads, the reconciles or the reviews to re-establish this; the evidence is in the status table and in `docs/congress-pipeline-report.md`. Earlier resume notes are in `congress-pipeline.STATE-ARCHIVE.md`.

## Batch 2026-12-03 04:15 UTC: the position while waiting at checkpoint B, superseded when Devin approved the push (D-064)

**Position on 2026-12-03 04:10 UTC: steps 0 to 7 done and committed (code and docs end at `4ce39245`; this note is the commit after it); stopped at checkpoint B, waiting for Devin's approval to push.** Nothing has been pushed. Run started 02:26:47Z; about 100 minutes of the 6-hour budget used (waits at checkpoints not counted). Do not re-run the suite, the loads, the reconciles or the reviews to re-establish this; the evidence is in the status table and in `docs/congress-pipeline-report.md`. Earlier resume notes are in `congress-pipeline.STATE-ARCHIVE.md`.

## Batch 2026-12-03 04:05 UTC: the step 6 position, the step 7 handoff and the checkpoint B notes as they stood, superseded when step 7 was done

**Position on 2026-12-03 03:47 UTC: steps 0 to 6 done and committed (step 6 is `b39061e3`), checkpoint A passed; next is step 7.** Run started 02:26:47Z; about 70 minutes of the 6-hour budget used (waiting at checkpoint A not counted). Do not re-run the full suite, the loads or the reconciles to re-establish this; the evidence is in the status table and in "Older Congresses" under Facts. Earlier resume notes are in `congress-pipeline.STATE-ARCHIVE.md`. The session was handed over here because its context had passed the 300K soft ceiling.

Step 7, in this order:
1. **Nightly command, tests first (main session writes them).** The workflow needs the two newest Congresses GovInfo lists, so `refresh_congress.py` gets `--newest K` beside `--congress N` (exactly one of the two; `--offline` only with `--congress`). Design, not built yet, to be journaled as D-061 when built:
   - `congress_stats.newest_congresses(count)` reads `https://www.govinfo.gov/bulkdata/json/BILLSTATUS` through `govinfo_get` (`Accept: application/json`) and returns the highest-numbered Congress folders, newest first.
   - Each Congress is refreshed on its own. One that fails is reported and the run exits 1, but the others are still refreshed and written.
   - A Congress that has no stats file yet and that GovInfo does not yet serve in full (a type listing answers 404, or names no zip) is skipped with a message and does not fail the run: a new exception `CongressNotReady(CongressBuildError)`, raised before any zip is downloaded. This is the 120th in early January 2027. With an explicit `--congress N` it stays an error.
   - Tests need a fake GovInfo holding several Congresses: the top listing, a 404 (`requests.exceptions.HTTPError` whose `response.status_code` is 404, as `govinfo_get` raises it) for a folder that does not exist. Cases: picks the two highest and ignores `resources` and the file entry; both built, then a quiet night moves both check times; an incomplete new Congress is skipped and the other still refreshed, exit 0; a Congress with a stats file that now fails gives exit 1 while the other is still written; `--congress` and `--newest` together or neither is a usage error.
   - Then the `opus-engineer` implements it in `congress_stats.py` and `refresh_congress.py` only.
2. **Workflow.** Drafted, untracked, not committed: `.github/workflows/refresh-congress.yml` (schedule 09:43 UTC and manual start only, `contents: write`, runs `python backend/refresh_congress.py --newest 2`, commits `cache/congress/` only, the commit step runs even when the refresh step failed, three push attempts because the Illinois job commits to the same branch). Check it against the final command line. `actionlint` is not installed.
3. **Docs to match the code** (main session): `README.md` (Congress section, the endpoint list still names `/api/refresh-status`, the settings table still says `CONGRESS_API_KEY` is required and describes `DATABASE_PATH`), `CLAUDE.md` (the Congress paragraph under Architecture still describes the build inside the web process and says nothing refreshes Congress; add the Congress commands and the GovInfo request rule: one at a time, 2 seconds apart, never a zip already held), `backend/.env.example` (the key is now used only by the checker's optional check 3c), `.claude/data-dictionary.md` (the stats file's provenance line says "Not yet scheduled"), `BACKLOG.md` (B-08 to B-11; new items below).
4. **Report:** `docs/congress-pipeline-report.md`, leading with the two or three diffs most worth Devin's reading (`congress_stats.py` law rule and tally; `main.py` after the deletion; the workflow).
5. **Reviewer pass on the whole branch** (`reviewer`; decide whether `security-reviewer` is justified for the public routes and the workflow's write permission), then checkpoint B.

For checkpoint B, to tell Devin with the ask to push:
- Deploying means merging this branch into `main` and pushing `main` (the host redeploys from `main`). Pull first: the Illinois job commits to `main` every night. A push starts no workflow. The new nightly job is free only if the repository is public: check with `gh repo view --json visibility` and state the result (rule 12).
- Host settings only Devin can change: if a scheduled job on the host runs `cron_refresh.py`, it will fail after the deploy and should be removed; `DATABASE_PATH`, `CACHE_DIR`, `REMOTE_CACHE_BASE_URL`, `CONGRESS_API_KEY` and `ADMIN_CONGRESS_API_KEY` are no longer read by the app; `ADMIN_IP_ALLOWLIST` still is, for Illinois.
- Proposed backlog items: the Bipartisan and Fastest-to-Enact tabs are empty for Congress; the admin check trusts the first `X-Forwarded-For` value, which the client can set (present before this work, not changed by it); whether reserved bill numbers should count (D-059); whether the committed `backend/congress_stats.db` still holds the old Congress tables (not checked).
- The app is running locally on port 8123 from this session (`kill $(lsof -tiTCP:8123 -sTCP:LISTEN)` stops it); it does not survive a restart of the Mac.

## Batch 2026-12-03 03:47 UTC: the step 5 position and the step 6 handoff, superseded when step 6 was done

**Position on 2026-12-03 03:40 UTC: steps 0 to 5 done and committed, checkpoint A passed; next is step 6.** Run started 02:26:47Z; about 65 minutes of the 6-hour budget used (the 10 minutes waiting at checkpoint A do not count). Do not re-run the full suite, the loads or the reconciles to re-establish this; the evidence is in the status table and in "Older Congresses" under Facts. Earlier resume notes are in `congress-pipeline.STATE-ARCHIVE.md`.

Open for Devin, none of them blocking: D-049 to D-053 and D-055 to D-059 (accept, revert or edit each); whether the status line should say rows or people (D-051).

Step 6, for the `opus-engineer` (a fresh one if the session is new):
- Retire the old API build as its own commit. What goes is listed under "To retire in step 6" in Facts; since step 4 `/api/stats` no longer calls any of it. `/api/refresh-status` goes too, and whatever in `frontend/static/app.js` still calls it.
- Before deleting, grep what the Illinois code imports from `main.py`, `database.py` and the other files on the list; anything Illinois uses stays, and the report says what and why.
- `backend/congress_stats.db` and the `il_*` tables are Illinois data: never touched. `IL_DATABASE_PATH` and `DATABASE_PATH` stay separate settings (D-022) unless nothing reads `DATABASE_PATH` any more, in which case report it and leave the decision to the main session.
- Verify: whole suite green; the main session runs the app and loads both the 119th and an Illinois session.

## Batch 2026-12-03 03:40 UTC: the checkpoint A position and the step 5 handoff, superseded when step 5 was done

**Position on 2026-12-03 03:04 UTC: steps 0 to 4 done and committed; stopped at checkpoint A, waiting for Devin.** Run started 02:26:47Z; about 40 minutes of the 6-hour budget used (waiting for Devin does not count). Do not re-run the full suite or the load to re-establish this; the evidence is in the status table. The step 4 handoff notes that stood here are in `congress-pipeline.STATE-ARCHIVE.md`.

Checkpoint A, what Devin is shown: the 119th before and after (live figures and the counting-rule table in "Facts" below; new numbers in `cache/congress/stats_119.json`), the page run locally, and the open decisions D-049 to D-053. Two things to raise with him: the status line says "Loaded 555 legislators" (rows) while the summary says 554 (people, D-051); and the page's data note now says the counts come from GovInfo's BILLSTATUS files and leave out simple and concurrent resolutions.

After Devin's OK, step 5, for a fresh `opus-engineer`:
- One Congress at a time, 118 down to 108: `python backend/refresh_congress.py --congress N` (8 requests each, through `govinfo_get` only, 2 seconds apart), then `python backend/scripts/reconcile_congress.py data/govinfo/N --congress N`. For check 3c pass `CONGRESS_API_KEY` from `.env` on that one command; never print it.
- A Congress whose files do not fit the parser is reported with the reason and left unlisted. Do not loosen the parser or the checker to make one pass; stop and report what the files look like.
- Add one real old-format fixture and a test for each new file shape met (a bill with no sponsor, a file without `isOriginalCosponsor`).
- The main session re-runs every reconcile command and checks acceptance 2 (`sum(sponsored) + bills without a sponsor == total_bills`, `sum(enacted) == total_laws`) on every stats file before committing.
- The page writes "<N>th Congress", which is right for the 108th to the 120th.

## Batch 2026-12-03 03:04 UTC: the step 4 handoff, superseded when step 4 was done

**Position on 2026-12-03 02:56 UTC: steps 0 to 3 done and committed; next is step 4.** Run started 02:26:47Z; about 30 minutes of the 6-hour budget used. Do not re-run the full suite or the load to re-establish this; the evidence is in the status table.

Step 4, ready to hand to a fresh `opus-engineer` (the earlier engineer's context does not survive a new session):
- Tests already written and red: `backend/tests/test_congress_api.py` (8 tests). The engineer must not edit them, the other Congress tests, the fixtures, `conftest.py` or the checker.
- `backend/main.py`: add `/api/congresses`; make `/api/stats` serve only the committed file through `congress_stats` (read `CONGRESS_CACHE_DIR` and `_now()` through the module at request time), 404 for a Congress that is not listed, `refresh=true` builds nothing. Leave the old build code in place (step 6 removes it); remove only the tests in `test_main.py` for `/api/stats` behaviour that no longer exists, and list them in the report.
- Page: `frontend/static/index.html` line 33, the number box `congressInput` becomes a list filled from `/api/congresses` (newest selected); in `frontend/static/app.js` the status line near line 457 shows the verified date ("Data as of"), and "Last verified <date>" in a warning style when `stale` is true. The page sends no `refresh`.
- Verify: `tests/test_congress_api.py` 8 passed; whole suite green; then the main session runs the app and loads the 119th.
- Then checkpoint A: show Devin the 119th before and after (tables in "Facts" below, new numbers in `cache/congress/stats_119.json`) and the open decisions D-049 to D-053.
