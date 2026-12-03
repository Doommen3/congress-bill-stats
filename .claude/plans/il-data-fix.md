# Plan: fix Illinois data collection and schedule the refresh

Branch `fix/il-data-collection` (from `origin/main`). Source request:
`to_do/Congress_stats-todo_inbox`, plus Devin's decisions D-001 to D-004 in
`docs/decisions.md`. Scope class: Cross-Component. Never push; the human
approves the push.

## What is wrong today (measured 2026-12-02)

- The live site serves data committed to git: `backend/congress_stats.db`
  (snapshot of 2026-02-04) and `cache/illinois/il_stats_104.json` (a one-row
  test stub the test suite wrote and that was then committed). Nothing
  refreshes them.
- Any Python refresh fails today: ilga.gov omits its intermediate certificate
  (`CERTIFICATE_VERIFY_FAILED`) and answers 403 to the `python-requests`
  User-Agent.
- The sponsor parser disagrees with ILGA's own sponsor line on 2,392 of 10,089
  bills and cannot parse one (`reconcile_il_sponsors.py`, before the fix):
  Senate wording ("Added as Co-Sponsor Sen.") is not recognised, "Alternate
  Chief Sponsor Changed to" overwrites the primary sponsor, second-chamber
  sponsors are not collected.
- Timeline groups `M/D/YYYY` dates by their first 7 characters, merging years.
- Incremental refresh re-downloads every non-enacted bill and saves 3 fields.
- Members who left mid-session lose their bills; laws by unmatched sponsors
  are dropped from the totals.

## Design (binding)

### Sponsors come from ILGA's summary line

Each bill file has `<sponsor><sponsors>` (chamber of origin) and, once the
bill reaches the other chamber, `<sponsor><altsponsors>` (in parentheses).
Read left to right after stripping parentheses and the leading `Rep. ` or
`Sen. `: the first name is the chief sponsor; for every later name the mark
before it gives the role: `-` chief co-sponsor, `, ` or ` and ` co-sponsor.
Roles are not grouped: `Sen. A, B-C, D and E` means B and D and E are
co-sponsors and C is a chief co-sponsor. Keep ILGA's order.

- A comma before `Jr.`, `Sr.`, `II`, `III`, `IV` belongs to the name. Store
  names as ILGA writes them (`Edgar González, Jr.`).
- Hyphens also occur inside names, first (`Eva-Dina Delgado`) and last
  (`Diane Blair-Sherlock`). Resolve with the names in the bill's own action
  lines: collect every `Rep. X` / `Sen. X` that ends an action (cut X at `;`),
  per chamber. Within a run of hyphen-joined pieces take the longest join that
  is one of those names. If none is: a one-word piece that starts the run
  joins the next piece, and one-word pieces after a name join that name.
- `All Senators` / `All Representatives` is not a person: drop it.
- Strip control characters `[\x00-\x08\x0b\x0c\x0e-\x1f]` before XML parsing
  (HB3350 has a U+0002).
- Fallback when a bill has no `<sponsors>` text (0 of 10,089 today): primary
  sponsor from the "Filed/Prefiled ... by" action as now, name cut at `;`,
  and "Alternate Chief Sponsor Changed to" must not match. Lists stay empty.
- The add/remove action replay in `illinois_stats.py` becomes unused: delete
  it and the tests that only exercised it. (An independent replay lives in
  `backend/scripts/reconcile_il_sponsors.py` as the cross-check; do not import
  it from product code.)

`parse_bill_xml()` keeps its signature and existing keys and adds
`alt_chief_sponsor` (str or None), `alt_chief_co_sponsors`, `alt_co_sponsors`
(lists). Alternates are stored and never counted, scored or graphed (D-001).

### Storage

- `il_bills` gains `alt_chief_sponsor TEXT`, `alt_chief_co_sponsors TEXT`
  (JSON list), `alt_co_sponsors TEXT` (JSON list), `source_modified TEXT`
  (ILGA's listing timestamp for the file as last fetched).
- `il_legislators` gains `is_former INTEGER DEFAULT 0`.
- Add columns through the existing `_ensure_table_columns` mechanism.

### HTTP

- `il_http_get` calls `requests.get(url, headers={"User-Agent": ...},
  verify=<bundle path>, timeout=...)`. User-Agent from `IL_USER_AGENT`,
  default `il-bill-stats/1.0`. The bundle is a file holding certifi's roots
  plus `backend/certs/ilga_intermediates.pem`, built once per process.
  Verification is never disabled. Add `certifi` to `backend/requirements.txt`.
- Defaults: `os.environ.get("IL_REQUEST_DELAY", "10")`,
  `os.environ.get("IL_MAX_WORKERS", "1")`, `IL_MAX_FETCH_PER_RUN` default
  `1500` (0 means no cap). ILGA's robots.txt sets `Crawl-delay: 10`.
- `IL_CACHE_DIR` default is `<repo root>/cache/illinois` resolved from the
  module's own path, not the working directory.
  `IL_ROSTER_OVERRIDES_PATH` default is `backend/il_roster_overrides.json`.

### Refresh cycle: `build_il_stats(ga_session, incremental=True)`

1. Fetch both member files. If either chamber has no members, raise
   `RuntimeError` before writing anything.
2. Fetch the bill directory listing and read each HB/SB file's timestamp. A
   listing row looks like
   ` 2/18/2025 11:22 PM         1568 <A HREF="/ftp/.../10400HB0001.xml">10400HB0001.xml</A><br>`.
3. Roster = current members plus former members. Former members are (a) the
   session's `former_members` in the overrides file and (b) any stored
   legislator, former or not, who is no longer a current member; (b) keeps the
   stored party and district, and (a) wins over (b) for the same chamber and
   name. "Still a current member" is decided by seat, not spelling: the stored
   name (after alias mapping), matched within its chamber against the current
   roster by the normal matcher (exact, first + last, unique last name), must
   resolve to a member in the same district. ILGA respells sitting members
   ("Dan Ugaste" became "Daniel J. Ugaste" between May and December 2026), and
   that is not a departure. Log each member newly marked former. Former ids
   are `{session}-{chamber}-former-{slug of name}`; current ids stay
   `{session}-{chamber}-{district}`.
4. Bills to fetch: listed files whose timestamp differs from the stored
   `source_modified`, plus files not stored; sorted; at most
   `IL_MAX_FETCH_PER_RUN`. `incremental=False` treats every stored bill as
   stale (clear the session's `source_modified` first so a capped run resumes).
5. Parse each fetched file, map names through the session's `aliases` (all
   six sponsor fields), and replace the whole stored row, with
   `source_modified` set. A file that fails stays stale and is retried next run.
6. Resolve `sponsor_member_id` for every stored bill of the session with a
   chamber-scoped matcher (HB to House, SB to Senate): exact name, then
   first + last, then last name if unique in that chamber. `ILNameMatcher`'s
   exact and first+last lookups are chamber-blind today; scope them.
   Co-sponsor credit uses the same matcher with the bill's chamber.
7. Compute stats from stored bills and the roster in one function (today two
   copies exist: `_rebuild_stats_from_db` and inline in `build_il_stats`).
   Every roster member gets a row; rows carry `former: true|false`.
   `summary.total_bills` = stored bills; `summary.total_laws` = stored bills
   with a public act number, whether or not the sponsor matched;
   `summary.total_legislators` = current members only.
8. Persist only what changed. If no bill was fetched, the roster equals the
   stored one, no `sponsor_member_id` changed and the computed stats (ignoring
   `generated_at`) equal the stored stats, then write nothing: no database
   write transaction, JSON file untouched, return the stored stats. Otherwise
   save legislators, laws, the stats cache and the JSON file with a new
   `generated_at`. `build_il_stats` owns this persistence; remove the
   `save_il_cache` calls that follow it in `main.py` and
   `do_il_background_refresh`. Leave `cron_refresh.py` alone (D-015).

Delete `get_pending_bills_for_update`, `update_il_bill` and their tests.

## Steps

| # | Step | Owner | Target files | Verification command (from repo root) |
|---|---|---|---|---|
| 0 | Tests, fixtures, checker, cert, overrides, decisions | orchestrator | `backend/tests/conftest.py`, `backend/tests/test_il_collection.py`, `backend/tests/fixtures/ilga/`, `backend/scripts/reconcile_il_sponsors.py`, `backend/certs/`, `backend/il_roster_overrides.json`, `docs/decisions.md` | red observed: 15 failed, 11 errors, 2 passed |
| 1 (M1) | Parser, schema columns, timeline, HTTP settings, cache-dir anchor | opus-engineer | `backend/illinois_stats.py`, `backend/illinois_database.py`, `backend/requirements.txt`, `backend/tests/test_illinois*.py` | `cd backend && ../.venv/bin/python -m pytest -p no:cacheprovider -q -k "TestParser or TestTimeline or TestHttp or TestIsolation" tests/test_il_collection.py` all pass; `../.venv/bin/python scripts/reconcile_il_sponsors.py "$MIRROR"` exits 0 |
| 2 (M2) | Refresh cycle, roster, chamber-scoped matching, single stats function, remove dead code | opus-engineer | `backend/illinois_stats.py`, `backend/illinois_database.py`, `backend/main.py` (two `save_il_cache` calls only), `backend/tests/` | `cd backend && ../.venv/bin/python -m pytest -p no:cacheprovider -q -m "not live_factual"` all pass, none of `test_il_collection.py` skipped; `git status --short` shows no cache or database file changed by the test run |
| 3 (M3) | Illinois-only entry point, "(former)" in the Illinois table, README | opus-engineer | `backend/refresh_illinois.py` (new), `frontend/static/app.js`, `README.md`; `git rm backend/cache/illinois/il_stats_104.json` | step 2 command still green; `../.venv/bin/python backend/refresh_illinois.py --help` exits 0 |
| 4 | Rebuild session 104 from the local mirror and reconcile | orchestrator | `backend/congress_stats.db`, `cache/illinois/il_stats_104.json` | 10,089 bills stored; reconcile exit 0; second run is byte-identical; totals reconciled in `docs/il-data-fix-report.md` |
| 5 | Nightly GitHub Actions workflow and its README section | orchestrator | `.github/workflows/refresh-illinois.yml`, `README.md` | YAML parses; triggers are `schedule` and `workflow_dispatch` only |
| 6 | Phase gate: independent data review, full suite, report | orchestrator + data-integrity-specialist | `docs/il-data-fix-report.md` | full suite green; review findings classified |
| 7 | Ask Devin before pushing | Devin | | |

`$MIRROR` = `/private/tmp/claude-501/-Users-devin-congress-bill-stats/9382c3ee-daa0-43bf-8e23-5f92b4719e40/scratchpad/mirror/ftp/legislation/104/BillStatus/XML`
(all 10,089 HB/SB files downloaded from ILGA on 2026-12-02; read-only).

### Rules for the engineer

- Do not send any request to ilga.gov. Use the fixtures and `$MIRROR`.
- Do not edit `backend/tests/test_il_collection.py`, `backend/tests/conftest.py`,
  `backend/scripts/reconcile_il_sponsors.py`, `backend/tests/fixtures/ilga/`,
  `backend/certs/`, `backend/il_roster_overrides.json`. If one looks wrong,
  stop and report it.
- Do not touch Congress code (`main.py` beyond the two named lines,
  `database.py`, `cron_refresh.py`, `govinfo_bulk.py`), `backend/.venv`, the
  committed database or the cache JSON files.
- Existing tests: adapt those whose behaviour survives; delete only tests of
  code this plan removes, and list each deleted or rewritten test with the
  reason in the milestone report.
- One commit per milestone on `fix/il-data-collection`, after its verification
  command passes. Never push. Stop after each milestone and report.
- README: describe only what is built, in the same milestone that builds it.

## Acceptance criteria

1. `test_il_collection.py`: 28 passed. Whole suite green.
2. Reconcile check on `$MIRROR`: check 1 disagreements 0, unparsed 0, check 2
   differs on at most 60 bills (39 expected).
3. Rebuilt database: 10,089 bills for session 104; no House bill with a
   Senate primary sponsor or the reverse; Senate bills have co-sponsors.
4. Timeline months equal an independent count from the bill files.
5. A second refresh with nothing changed leaves the database and JSON file
   byte-identical.
6. Running the suite leaves `git status` clean of cache and database changes.
7. Workflow runs only on `schedule` and `workflow_dispatch`.

## Budget

Start 2026-12-02T23:27Z. Budget 150 min. Thresholds: 50% 00:42Z, 100% 01:57Z,
150% 03:12Z.

## Status

| Step | State | Evidence |
|---|---|---|
| 0 | done | 801a831; red observed 2026-12-02T23:45Z |
| 1 | done | c18159a; orchestrator re-ran: 16 passed, reconcile 10089/0/39 |
| 2 | done | c8a2483; orchestrator re-ran: suite green, reconcile exit 0 |
| 3 | done | 7e48e8c; `--help` exit 0, app.js syntax ok |
| 2b | done | 88878f7; fix-cycle 1 of the roster rule (D-019), 30 collection tests pass |
| 4 | done | rebuilt 2026-12-03T00:12Z from the mirror; independent recount all pass; second run byte-identical; `docs/il-data-fix-report.md` |
| 5 | done | workflow parses; triggers `schedule`, `workflow_dispatch` only |
| 6 | done | independent review: no blocking findings; 822d208 fixes the one code finding (laws table); final suite 148 passed, 2 skipped; reconcile exit 0; final code is a no-op on the committed data |
| 7 | done | Devin chose "Merge to main and push" on 2026-12-03 (D-021) |

## Sponsor action wordings seen in the 104th GA (HB and SB, 2026-12-02)

Used only by the cross-check replay. Own chamber: Added Co-Sponsor Rep.
(12,112); Added as Co-Sponsor Sen. (6,405); Added Chief Co-Sponsor Rep.
(2,294); Added as Chief Co-Sponsor Sen. (1,192); Removed Co-Sponsor Rep.
(345); Chief Sponsor Changed to Rep. (315) / Sen. (194); Remove Chief
Co-Sponsor Rep. (88); Sponsor Removed Sen. (86); Chief Co-Sponsor Changed to
Rep. (50) / Sen. (19); Chief Co-Sponsor Sen. (6) / Rep. (1); Added as
Co-Sponsor All Senators (3). Other chamber: Added Alternate Co-Sponsor Rep.
(2,521); Added as Alternate Co-Sponsor Sen. (2,002); Chief Senate Sponsor Sen.
(733); Added Alternate Chief Co-Sponsor Rep. (576); Chief House Sponsor Rep.
(455); Added as Alternate Chief Co-Sponsor Sen. (441); Alternate Chief Sponsor
Changed to Sen. (226) / Rep. (155); Alternate Co-Sponsor Removed Rep. (98);
Alternate Chief Co-Sponsor Removed Rep. (29); Alternate Chief Co-Sponsor
Changed to Rep. (16) / Sen. (9); Alternate Chief Sponsor Removed Rep. (4);
Substitute House Sponsorship Request (2, ignored). Filing: Filed with the
Clerk by Rep. (4,657); Filed with Secretary by Sen. (4,241); Prefiled with
Clerk by Rep. (1,186).
