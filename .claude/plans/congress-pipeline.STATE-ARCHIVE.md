# Congress pipeline: state archive

Superseded resume notes moved here word for word from `congress-pipeline.md`. Newest batch first. Nothing here is edited after it is added.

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
