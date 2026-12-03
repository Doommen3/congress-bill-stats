# 101st Illinois General Assembly: load report

Loaded 2026-12-02 (US Central; 2026-12-03 UTC). Branch `feat/il-101-session`. Devin's go-ahead: D-083.

## Result

| What | Stored | ILGA's figure | Source of ILGA's figure |
|---|---|---|---|
| House bills | 5,879 | 5,879 | Directory listing of `ftp.ilga.gov/legislation/101/BillStatus/XML`, read 2026-12-03 05:41 UTC |
| Senate bills | 4,034 | 4,034 | Same listing |
| Bills in total | 9,913 | 9,913 | Same listing |
| Public Acts | 673 | 673 (101-0001 to 101-0673) | Directory listing of `ftp.ilga.gov/Public Acts/101/`, read 2026-12-03 05:56 UTC |
| Members at session end | 176 (118 House, 58 Senate) | 176 | `Members/101HouseMembers.xml`, `101SenateMembers.xml`. Senate district 44 has nobody in the file |
| Members who left a seat mid-session | 22 | not published as a list | See "Departed members" |
| Sponsor names matching no member | 0 | | |

Every stored bill has a primary sponsor matched to a member. The stats file's sponsored totals add up to 9,913 and its enacted totals to 673. The table has 198 rows: 176 members at session end and 22 former members.

## How the files were collected

- One run, 05:41:45 to 05:54:18 UTC on 2026-12-03, against `https://ftp.ilga.gov` (D-069): 1 listing and 9,913 bill files, one request at a time on one kept-open connection, started 0.0715 s apart (D-079, D-083).
- **Pace: 132 requests per 10 seconds on average, 135 in the busiest 10 seconds.** The limit is 140 (D-066). Every answer was 200; ILGA refused none, and no file was requested twice.
- A watcher would have stopped the run on a 429, a 403, or more than 140 requests in 10 seconds. It never fired.
- Other requests in this round, each at least 10 seconds from any other: the two member files of the 100th (the source for departed members, kept in `data/ilga/100/`) and the Public Acts listing. The 101st's own member files were already held from the 102nd round and were not requested again (`--kept-members`).
- Requests in this round: 9,917.

The raw files are kept in `data/ilga/101/` on Devin's Mac (48 MB of bill files), with ILGA's timestamp for each in `stamps.json` and the request log `fetch.log`. Git ignores that folder and the files are not pushed (D-037).

```bash
IL_FTP_ROOT=https://ftp.ilga.gov IL_REQUEST_DELAY=0 IL_REQUEST_INTERVAL=0.0715 IL_MAX_FETCH_PER_RUN=0 \
  caffeinate -i .venv/bin/python -u backend/refresh_illinois.py --session 101 --kept-members
```

## Checks

The first seven rows are `backend/scripts/check_il_session.py 101 --public-acts`, which exits 0.

| Check | Outcome |
|---|---|
| Files on disk against ILGA's listing | 9,913 listed, 9,913 files held, 9,913 timestamps saved; 0 failed |
| Stored bills against the listing | 5,879 HB and 4,034 SB, equal to the listing. No special-session HB or SB: ILGA's listing, read again 2026-12-03 06:55 UTC, has 7 special-session files, all resolutions. As first run, the check could not fail on this point (D-096; see `docs/il-98-load-report.md`) |
| Stored Public Acts against ILGA's list | The two sets are identical: 673 acts, none missing, none extra |
| Totals | Sponsored totals sum to 9,913; enacted totals sum to 673; no bill or act without a sponsor |
| Every sponsor name against the member it was matched to | 193 names in a counted role. One was matched to a different person and is fixed (see below); after the fix, none |
| Pace | Never more than 135 requests in any 10 seconds |
| 102nd, 103rd and 104th rows and stats files | Unchanged (compared with `origin/main`) |
| Parser against ILGA's own sponsor line (`reconcile_il_sponsors.py`, check 1) | 9,913 bills agree, 0 disagree, 0 unparsed; 32,016 sponsor names checked |
| Parser against a replay of the action log (same script, check 2) | 9,875 agree, 38 differ (limit 60); the script exits 0 |
| Second build with nothing changed | Writes nothing ("no change") |
| Backend tests | 210 passed, 2 skipped (the skipped ones are the live checks) |
| Local app, session 101 | `/api/il-sessions`, `/api/il-stats`, `/api/il-timeline`, `/api/il-network` (both views) return 200. Table: 198 rows. Timeline: 9,913 filed and 673 enacted over 2018-11 to 2021-04. Graph: 186 nodes, 2,134 links |

Not checked: the page as rendered in a browser.

**The name check caught John J. Cullerton.** He is not in ILGA's final 101st roster, and Thomas Cullerton was then the only Cullerton in the Senate, so the matcher's unique-surname rule credited John J. Cullerton's 16 sponsorships to Thomas Cullerton without reporting an unmatched name. He is now seeded as a former member (Senate 6). No code change was needed; this is the case the check was added for (D-080).

## Departed members

ILGA's 101st member file is the roster at session end. Twenty-two members who sponsored bills are not in it for the chamber concerned. They are seeded as former members in `backend/il_roster_overrides.json` (D-084, following D-030).

| Member | Seat left | Party | In that seat in ILGA's final 101st file | Source of party and district |
|---|---|---|---|---|
| Luis Arroyo | House 3 | D | Eva Dina Delgado | ILGA's 100th House member file |
| Arthur Turner | House 9 | D | Lakesia Collins | ILGA's 100th House member file |
| Melissa Conyears-Ervin | House 10 | D | Jawaharial Williams | ILGA's 100th House member file |
| Sara Feigenholtz | House 12 (in Senate 6 at session end) | D | Margaret Croke | ILGA's 100th House member file |
| Jonathan "Yoni" Pizer | House 12 | D | Margaret Croke | [Wikipedia](https://en.wikipedia.org/wiki/Yoni_Pizer), read 2026-12-03 |
| Robert Martwick | House 19 (in Senate 10 at session end) | D | Lindsey LaPointe | ILGA's 100th House member file |
| Michael P. McAuliffe | House 20 | R | Bradley Stephens | ILGA's 100th House member file |
| Celina Villanueva | House 21 (in Senate 11 at session end) | D | Edgar Gonzalez, Jr. | ILGA's 100th House member file |
| Margo McDermed | House 37 | R | Tim Ozinga | ILGA's 100th House member file |
| Allen Skillicorn | House 66 | R | Gary Daugherty | ILGA's 100th House member file |
| Lindsay Parkhurst | House 79 | R | Jackie Haas | ILGA's 100th House member file |
| Linda Chapa LaVia | House 83 | D | Barbara Hernandez | ILGA's 100th House member file |
| Jerry Costello, II | House 116 | D | Nathan D. Reitz | ILGA's 100th House member file |
| John J. Cullerton | Senate 6 | D | Sara Feigenholtz | ILGA's 100th Senate member file |
| John G. Mulroe | Senate 10 | D | Robert F. Martwick | ILGA's 100th Senate member file |
| Martin A. Sandoval | Senate 11 | D | Celina Villanueva | ILGA's 100th Senate member file |
| Iris Y. Martinez | Senate 20 | D | Cristina H. Pacione-Zayas | ILGA's 100th Senate member file |
| Terry Link | Senate 30 | D | Adriane Johnson | ILGA's 100th Senate member file |
| Chuck Weaver | Senate 37 | R | Win Stoller | ILGA's 100th Senate member file |
| Toi W. Hutchinson | Senate 40 | D | Patrick J. Joyce | ILGA's 100th Senate member file |
| William E. Brady | Senate 44 | R | nobody | ILGA's 100th Senate member file |
| Jennifer Bertino-Tarrant | Senate 49 | D | Meg Loughran Cappel | ILGA's 100th Senate member file |

How sure:
- **Twenty-one rows rest on two ILGA files.** The member is in the 100th file in that chamber and seat, and a different person (or nobody) is in the seat in the final 101st file. That the member still held the same seat in the 101st is inferred from those two facts and from their sponsoring 101st bills in that chamber; it was not checked against a list of 101st seats. Party is as the 100th file gives it. High confidence.
- **Jonathan "Yoni" Pizer** is not in the 100th file. Wikipedia's infobox: "Member of the Illinois House of Representatives from the 12th district", February 9, 2020 to December 31, 2020, preceded by Sara Feigenholtz, succeeded by Margaret Croke. ILGA's final 101st file has Margaret Croke in House 12, which agrees.
- Feigenholtz, Martwick and Villanueva each have two rows, a former House row and a current Senate row (D-012).
- Why or when each member left is not recorded here and was not checked.

## Open items

- **"101th" in the stats file's note and the page's status line**, as with "102th" and "103th". Not changed here.
- **Not collected**, as in the other sessions: resolutions, appointment messages and executive orders.
- **Database size.** `backend/congress_stats.db` is now 13.1 MB (10.2 MB before this session).
- **The 100th** waits for Devin's go-ahead (D-065). Its two member files are already held.
