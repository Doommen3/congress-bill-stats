# 99th Illinois General Assembly: load report

Loaded 2026-12-03 (UTC). Branch `feat/il-99-session`. Devin's go-ahead: D-090.

## Result

| What | Stored | ILGA's figure | Source of ILGA's figure |
|---|---|---|---|
| House bills | 6,632 | 6,632 | Directory listing of `ftp.ilga.gov/legislation/99/BillStatus/XML`, read 2026-12-03 06:19 and 06:20 UTC |
| Senate bills | 3,459 | 3,459 | Same listing |
| Bills in total | 10,091 | 10,091 | Same listing |
| Public Acts | 938 | 938 (099-0001 to 099-0938) | Directory listing of `ftp.ilga.gov/Public Acts/99/`, read 2026-12-03 06:36 UTC and kept as `data/ilga/99/public_acts.html` |
| Members at session end | 177 (118 House, 59 Senate) | 177 | `Members/99HouseMembers.xml`, `99SenateMembers.xml`. Every seat has a member |
| Members who left a seat mid-session | 15 | not published as a list | See "Departed members" |
| Sponsor names matching no member | 0 | | |

Every stored bill has a primary sponsor matched to a member. The stats file's sponsored totals add up to 10,091 and its enacted totals to 938. The table has 192 rows: 177 members at session end and 15 former members.

## What the first two-digit session needed

- **File names carry three digits, act numbers two.** ILGA names the 99th's files `09900HB0001.xml` and its Public Act pages `099-0001.htm`, but the bill files themselves write "Public Act . . . . . . . . . 99-0001". The code read the file names as they were. It expected three digits in the act number, so **the first build stored 10,091 bills and 0 laws.** Nothing was pushed in that state.
- **One act has a wording not seen before.** HB 4166 is logged as "Governor Item Veto PA 99-0007", where the 103rd and 104th say "Governor Item/Reduction Veto PA". Without it the acts ran 1 to 938 with 7 missing. ILGA's Public Acts folder lists 099-0007, so it is an act.
- **The fix** (D-091): the pattern accepts a two- or three-digit number and both veto wordings. Test first: `test_two_digit_session_files_and_acts` failed with 0 laws, then passed. Run over every action line of the kept 100th to 104th files (771,531 lines), the old and new patterns give the same answer on all of them.
- Act numbers are stored as the bill files write them: `99-0001`, not `099-0001`.
- `SESSION_YEARS` gained the 99th. The check script now reads the session as ILGA writes it in file names (`099`) and compares act numbers as numbers.
- **A correction to what I told Devin while the fetch ran:** I said the acts were written `099-0001` and that the existing patterns already read them. That came from the file names and from a test I had written with the wording I assumed, not from a 99th bill file. It was wrong, and the 0 laws showed it.

## How the files were collected

- One run, 06:20:44 to 06:33:34 UTC on 2026-12-03, against `https://ftp.ilga.gov` (D-069): 1 listing and 10,091 bill files, one request at a time on one kept-open connection, started 0.0715 s apart (D-079).
- **Pace: 131 requests per 10 seconds on average, 135 in the busiest 10 seconds.** The limit is 140 (D-066). Every answer was 200; ILGA refused none, and no bill file was requested twice.
- A watcher would have stopped the run on a 429, a 403, or more than 140 requests in 10 seconds. It never fired.
- Other requests in this round, 4 in all, each at least 10 seconds from any other:
  - The bill folder's listing at 06:19:01, read before the code step to see how the files are named (kept as `data/ilga/99/listing.html`). The fetch read the listing again at 06:20:44, so it was requested twice.
  - The two member files of the 98th, the source for departed members, kept in `data/ilga/98/` (06:35:36 and 06:35:46).
  - The Public Acts listing at 06:36:34, once.
- The 99th's own member files were already held from the 100th round and were not requested again (`--kept-members`).
- Requests in this round: 10,096.

The raw files are kept in `data/ilga/99/` on Devin's Mac (51 MB of bill files), with ILGA's timestamp for each in `stamps.json` and the request log `fetch.log`. Git ignores that folder and the files are not pushed (D-037).

```bash
IL_FTP_ROOT=https://ftp.ilga.gov IL_REQUEST_DELAY=0 IL_REQUEST_INTERVAL=0.0715 IL_MAX_FETCH_PER_RUN=0 \
  caffeinate -i .venv/bin/python -u backend/refresh_illinois.py --session 99 --kept-members
```

## Checks

The first seven rows are `backend/scripts/check_il_session.py 99 --public-acts`, which exits 0.

| Check | Outcome |
|---|---|
| Files on disk against ILGA's listing | 10,091 listed, 10,091 files held, 10,091 timestamps saved; 0 failed |
| Stored bills against the listing | 6,632 HB and 3,459 SB, equal to the listing. No special-session files of any kind in the listing |
| Stored Public Acts against ILGA's list | ILGA lists 099-0001 to 099-0938 without a gap and nothing else; the stored set is the same 938 numbers |
| Totals | Sponsored totals sum to 10,091; enacted totals sum to 938; no bill or act without a sponsor |
| Every sponsor name against the member it was matched to | 188 names in a counted role. Two were matched to a different person and are fixed (below); after the fix, none |
| Pace | Never more than 135 requests in any 10 seconds |
| 100th to 104th rows and stats files | Unchanged (compared with `origin/main`) |
| Parser against ILGA's own sponsor line (`reconcile_il_sponsors.py`, check 1) | 10,091 bills agree, 0 disagree, 0 unparsed; 32,588 sponsor names checked |
| Parser against a replay of the action log (same script, check 2) | 10,043 agree, 48 differ (limit 60); the script exits 0 |
| Second build with nothing changed | Writes nothing ("no change") |
| Backend tests | 211 passed, 2 skipped (the skipped ones are the live checks) |
| Local app, session 99 | `/api/il-sessions`, `/api/il-stats`, `/api/il-timeline`, `/api/il-network` (both views) return 200. Table: 192 rows. Timeline: 10,091 filed and 938 enacted over 2015-01 to 2017-03. Graph: 182 nodes, 2,078 links |

Not checked: the page as rendered in a browser.

**The name check caught two members.** Neither is in ILGA's final 99th roster, and each shared a surname with exactly one member of the chamber, so the matcher credited their sponsorships to that member without reporting an unmatched name:
- Monique D. Davis (House 27) was credited to William Davis (House 30): 119 sponsor lines.
- Matt Murphy (Senate 27) was credited to Laura M. Murphy (Senate 28): 39 sponsor lines.

Both are now seeded as former members. After the fix William Davis has 36 bills as primary sponsor and Monique D. Davis 31; Laura M. Murphy 9 and Matt Murphy 21. This is the fourth session in a row where the check found such a member (D-080).

## Departed members

ILGA's 99th member file is the roster at session end. Fifteen members who sponsored bills are not in it. They are seeded as former members in `backend/il_roster_overrides.json` (D-092, following D-030).

| Member | Seat left | Party | In that seat in ILGA's final 99th file | Source of party and district |
|---|---|---|---|---|
| Esther Golar | House 6 | D | Sonya M. Harper | ILGA's 98th House member file |
| Pamela Reaves-Harris | House 10 | D | Melissa Conyears | [Wikipedia](https://en.wikipedia.org/wiki/Pamela_Reaves-Harris), read 2026-12-03 |
| Monique D. Davis | House 27 | D | Justin Slaughter | ILGA's 98th House member file |
| Ed Sullivan | House 51 | R | Nicholas Sauer | ILGA's 98th House member file (as "Ed Sullivan, Jr.") |
| John D. Anthony | House 75 | R | David A. Welter | ILGA's 98th House member file |
| Frank J. Mautino | House 76 | D | Andrew F Skoog | ILGA's 98th House member file |
| Ron Sandack | House 81 | R | David S. Olsen | ILGA's 98th House member file |
| Rich Brauer | House 87 | R | Tim Butler | ILGA's 98th House member file |
| Raymond Poe | House 99 | R | Sara Wojcicki Jimenez | ILGA's 98th House member file |
| John Bradley | House 117 | D | Jim Kirkpatrick | ILGA's 98th House member file (as "John E. Bradley") |
| William Delgado | Senate 2 | D | Omar Aquino | ILGA's 98th Senate member file |
| Dan Duffy | Senate 26 | R | Dan McConchie | ILGA's 98th Senate member file |
| Matt Murphy | Senate 27 | R | Tom Rooney | ILGA's 98th Senate member file |
| Dan Kotowski | Senate 28 | D | Laura M. Murphy | ILGA's 98th Senate member file |
| Darin M. LaHood | Senate 37 | R | Chuck Weaver | ILGA's 98th Senate member file |

How sure:
- **Fourteen rows rest on two ILGA files.** The member is in the 98th file in that chamber and seat, and a different person is in the seat in the final 99th file. That the member still held the same seat in the 99th is inferred from those two facts and from their sponsoring 99th bills in that chamber; it was not checked against a list of 99th seats. Party is as the 98th file gives it. High confidence.
- **Pamela Reaves-Harris** is not in the 98th file. Wikipedia's infobox: "from the 10th district", Democratic, in office January 2015 to January 2017, "Preceded by Derrick Smith", "Succeeded by Melissa Conyears". ILGA's 98th file has Derrick Smith in House 10 and its final 99th file has Melissa Conyears there, which agrees on both sides.
- Why or when each member left is not recorded here and was not checked.
- This answers the open note in the 100th's report about Nick Sauer: ILGA's final 99th file has him in House 51, where its 98th file has Ed Sullivan, Jr.

## Open items

- **Check 2** differed on 48 bills against a limit of 60 (47 in the 100th). The limit waits on B-02.
- **Not collected**, as in the other sessions: resolutions, appointment messages and executive orders.
- **Database size.** `backend/congress_stats.db` is now 18.9 MB (16.1 MB before this session).
- **The 98th** waits for Devin's go-ahead (D-065). It is the last session with member files at ILGA (D-072). Its two member files are already held. There is no 97th member file, so its departed members need another source for party and district. It needs its years in `SESSION_YEARS`, and its act wording should be read from the first bill files before the build is trusted.
