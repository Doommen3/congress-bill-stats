# 98th Illinois General Assembly: load report

Loaded 2026-12-03 (UTC). Branch `feat/il-98-session`. Devin's go-ahead: D-094. This is the last session ILGA publishes member files for (D-072).

## Result

| What | Stored | ILGA's figure | Source of ILGA's figure |
|---|---|---|---|
| House bills | 6,329 | 6,329 | Directory listing of `ftp.ilga.gov/legislation/98/BillStatus/XML`, read 2026-12-03 06:40 and 06:55 UTC; the second reading is kept as `data/ilga/98/listing.html` |
| Senate bills | 3,679 | 3,679 | Same listing |
| Bills in total | 10,008 | 10,008 | Same listing |
| Public Acts | 1,175 | 1,175 (098-0001 to 098-1175) | Directory listing of `ftp.ilga.gov/Public Acts/98/`, read 2026-12-03 06:55 UTC and kept as `data/ilga/98/public_acts.html` |
| Members at session end | 177 (118 House, 59 Senate) | 177 | `Members/98HouseMembers.xml`, `98SenateMembers.xml`. Every seat has a member |
| Members who left a seat mid-session | 11 | not published as a list | See "Departed members" |
| Sponsor names matching no member | 0 | | |

Every stored bill has a primary sponsor matched to a member. The stats file's sponsored totals add up to 10,008 and its enacted totals to 1,175. The table has 188 rows: 177 members at session end and 11 former members.

## How the files were collected

- One run, 06:40:46 to 06:53:27 UTC on 2026-12-03, against `https://ftp.ilga.gov` (D-069): 1 listing and 10,008 bill files, one request at a time on one kept-open connection, started 0.0715 s apart (D-079).
- **Pace: 132 requests per 10 seconds on average, 135 in the busiest 10 seconds.** The limit is 140 (D-066). Every answer was 200; ILGA refused none, and no bill file was requested twice.
- A watcher would have stopped the run on a 429, a 403, or more than 140 requests in 10 seconds. It never fired.
- Other requests in this round, 4 in all, each at least 10 seconds from any other:
  - The Public Acts listing at 06:55:07, once.
  - The bill folder listings of the 98th, the 100th and the 101st at 06:55:34, 06:55:44 and 06:55:55, to look for special-session bills (see "A check that could not fail"). The 98th's listing was therefore requested twice, once by the fetch and once to keep.
- The 98th's own member files were already held from the 99th round and were not requested again (`--kept-members`). No member file of an earlier session was requested: ILGA publishes none.
- Requests in this round: 10,013.

The raw files are kept in `data/ilga/98/` on Devin's Mac (51 MB of bill files), with ILGA's timestamp for each in `stamps.json` and the request log `fetch.log`. Git ignores that folder and the files are not pushed (D-037).

```bash
IL_FTP_ROOT=https://ftp.ilga.gov IL_REQUEST_DELAY=0 IL_REQUEST_INTERVAL=0.0715 IL_MAX_FETCH_PER_RUN=0 \
  caffeinate -i .venv/bin/python -u backend/refresh_illinois.py --session 98 --kept-members
```

## Checks

The first eight rows are `backend/scripts/check_il_session.py 98 --public-acts`, which exits 0.

| Check | Outcome |
|---|---|
| Files on disk against ILGA's listing | 10,008 listed, 10,008 files held, 10,008 timestamps saved; 0 failed |
| Stored bills against the listing | 6,329 HB and 3,679 SB, equal to the listing |
| Special-session bills in ILGA's listing | 14,140 files listed. 17 belong to special sessions and all are resolutions; no HB or SB |
| Stored Public Acts against ILGA's list | ILGA lists 098-0001 to 098-1175 without a gap and nothing else; the stored set is the same 1,175 numbers |
| Totals | Sponsored totals sum to 10,008; enacted totals sum to 1,175; no bill or act without a sponsor |
| Every sponsor name against the member it was matched to | 185 names in a counted role; none matched to a member whose name differs |
| Pace | Never more than 135 requests in any 10 seconds |
| 99th to 104th rows and stats files | Unchanged (compared with `origin/main`) |
| Act wording in the kept files, read before the build was trusted | "Public Act . . . 98-NNNN" on 1,172 bills and "Governor Item Veto PA 98-NNNN" on 3 (98-0050, 98-0064, 98-0675): 1,175 distinct numbers, 1 to 1,175 with no gap, none on two bills. The pattern of D-091 reads both |
| Parser against ILGA's own sponsor line (`reconcile_il_sponsors.py`, check 1) | 10,008 bills agree, 0 disagree, 0 unparsed; 30,845 sponsor names checked |
| Parser against a replay of the action log (same script, check 2) | 9,980 agree, 28 differ (limit 60); the script exits 0 |
| Second build with nothing changed | Writes nothing ("no change") |
| Backend tests | 211 passed, 2 skipped (the skipped ones are the live checks) |
| Local app, session 98 | `/api/il-sessions`, `/api/il-stats`, `/api/il-timeline`, `/api/il-network` (both views) return 200. Table: 188 rows. Timeline: 10,008 filed and 1,175 enacted over 2012-12 to 2015-04. Graph: 181 nodes, 1,886 links |

Not checked: the page as rendered in a browser.

## A check that could not fail

The check "no special-session bill files" in `check_il_session.py` looked at the files held on disk. Those are chosen by a pattern that only takes regular-session names, so the check could never fail. The reports of the 101st and the 100th stated its result as a finding. That was not verified at the time.

It is verified now. The bill folder listings were read from ILGA for the 98th, 100th and 101st (the 99th's was already kept, and the 102nd's was read while planning):

| Session | Files listed | Special-session files | Special-session HB or SB |
|---|---|---|---|
| 98th | 14,140 | 17, all resolutions | none |
| 99th | 15,266 | none | none |
| 100th | 14,439 | 82, all resolutions | none |
| 101st | 13,590 | 7, all resolutions | none |

The statements in the two earlier reports hold, and both reports now say where the answer comes from. The check reads the kept listing (`data/ilga/<session>/listing.html`) and prints "NOT CHECKED" when there is none (D-096). The 102nd, 103rd and 104th have no kept listing.

## Departed members

ILGA's 98th member file is the roster at session end. Eleven members who sponsored bills are not in it. They are seeded as former members in `backend/il_roster_overrides.json` (D-095, following D-030).

ILGA has no 97th member file, so party and district come from each member's Wikipedia article, read 2026-12-03. Each was then checked against ILGA: the successor Wikipedia names holds that seat in ILGA's final 98th file, for all eleven.

| Member | Seat left | Party | Successor per Wikipedia | In that seat in ILGA's final 98th file | Wikipedia article |
|---|---|---|---|---|---|
| Renée Kosel | House 37 (inferred, see below) | R | Margo McDermed | Margo McDermed | [Renée Kosel](https://en.wikipedia.org/wiki/Ren%C3%A9e_Kosel) |
| Deborah Mell | House 40 | D | Jaime Andrade Jr. | Jaime M. Andrade, Jr. | [Deb Mell](https://en.wikipedia.org/wiki/Deb_Mell) |
| Keith Farnham | House 43 | D | Anna Moeller | Anna Moeller | [Keith Farnham](https://en.wikipedia.org/wiki/Keith_Farnham) |
| JoAnn D. Osmond | House 61 | R | Sheri Jesiel | Sheri L Jesiel | [JoAnn D. Osmond](https://en.wikipedia.org/wiki/JoAnn_D._Osmond) |
| Timothy L. Schmitz | House 65 | R | Steven Andersson | Steven A. Andersson | [Timothy L. Schmitz](https://en.wikipedia.org/wiki/Timothy_L._Schmitz) |
| Charles E. Jefferson | House 67 | D | Litesa Wallace | Litesa E. Wallace | [Charles E. Jefferson](https://en.wikipedia.org/wiki/Charles_E._Jefferson) |
| Pam Roth | House 75 | R | John D. Anthony | John D. Anthony | [Pam Roth](https://en.wikipedia.org/wiki/Pam_Roth) |
| Jim Sacia | House 89 | R | Brian Stewart | Brian W. Stewart | [Jim Sacia](https://en.wikipedia.org/wiki/Jim_Sacia) |
| Mike Bost | House 115 | R | Terri Bryant | Terri Bryant | [Mike Bost](https://en.wikipedia.org/wiki/Mike_Bost) |
| Kirk W. Dillard | Senate 24 | R | Chris Nybo | Chris Nybo | [Kirk Dillard](https://en.wikipedia.org/wiki/Kirk_Dillard) |
| Michael W. Frerichs | Senate 52 | D | Scott Bennett | Scott M Bennett | [Mike Frerichs](https://en.wikipedia.org/wiki/Mike_Frerichs) |

How sure:
- **Ten rows:** the article gives the district and party, and ILGA's file has the named successor in that district. Two independent sources agree. High confidence.
- **Renée Kosel's district is inferred.** Her article's infobox names no district; a link caption on the page says "81st District", which was her number before 2013. ILGA's 98th file has Ron Sandack in House 81 and Margo McDermed, whom the article names as her successor, in House 37. So she is seeded in House 37. No source read here states "37th district" for her in words. Her party and successor are from the article.
- The articles were read for district, party, dates in office and successor only. Why each member left was not checked and is not recorded here.
- The party is as Wikipedia gives it; ILGA's 98th file cannot confirm it, because these members are not in it.

## Open items

- **The 98th is the last session this process can load.** The 93rd to 97th have bill files at ILGA but no member files, so there is no roster at session end to match sponsors against (D-072). Going further back needs a different roster source and Devin's decision.
- **Check 2** differed on 28 bills against a limit of 60.
- **Not collected**, as in the other sessions: resolutions (special-session ones included), appointment messages and executive orders.
- **Database size.** `backend/congress_stats.db` is now 21.7 MB (18.9 MB before this session; 6.9 MB before the 102nd). The nightly job commits the whole file when the 104th changes.
