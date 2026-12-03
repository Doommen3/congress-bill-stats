# 102nd Illinois General Assembly: load report

Loaded 2026-12-02 (US Central; 2026-12-03 UTC). Branch `feat/il-102-session`. Devin's go-ahead: D-075.

## Result

| What | Stored | ILGA's figure | Source of ILGA's figure |
|---|---|---|---|
| House bills | 5,867 | 5,867 | Directory listing of `ftp.ilga.gov/legislation/102/BillStatus/XML`, read 2026-12-03 05:01 and 05:15 UTC |
| Senate bills | 4,256 | 4,256 | Same listing |
| Bills in total | 10,123 | 10,123 | Same listing |
| Public Acts | 1,144 | 1,144 (102-0001 to 102-1144) | Directory listing of `ftp.ilga.gov/Public Acts/102/`, read 2026-12-03 05:27 UTC |
| Members at session end | 177 (118 House, 59 Senate) | 177 | `Members/102HouseMembers.xml`, `102SenateMembers.xml` |
| Members who left a seat mid-session | 14 | not published as a list | See "Departed members" |
| Sponsor names matching no member | 0 | | |

Every stored bill has a primary sponsor matched to a member. The stats file's sponsored totals add up to 10,123 and its enacted totals to 1,144. The table has 191 rows: 177 members at session end and 14 former members.

## How the files were collected

All requests went to `https://ftp.ilga.gov` (D-069), one at a time, through `il_http_get`. Every answer was 200; ILGA refused none.

| Run | Time (UTC) | Requests | Average per 10 s | Busiest 10 s |
|---|---|---|---|---|
| 1 | 05:01:39 to 05:13:10 | 1 listing, 3,501 bill files | 51 | 55 |
| 2 | 05:15:50 to 05:24:12 | 1 listing, 6,623 bill files | 132 | 135 |

- **Run 1 was slower than the pace Devin set.** D-066 is 140 requests every 10 seconds. Run 1 waited 0.0715 s after each answer and opened a new connection per file, which gave about 51. Devin stopped it (D-078). It was stopped just after a save, with 3,500 files held and stamped.
- **Run 2 used the corrected pace** (D-079): one kept-open connection, requests started 0.0715 s apart (`IL_REQUEST_DELAY=0 IL_REQUEST_INTERVAL=0.0715`). It averaged 132 per 10 seconds and never passed 135. It stays under 140 because a request waits for the previous answer, and an answer plus reading the file sometimes takes longer than 0.0715 s.
- **One file was requested twice**: `10200HB3501.xml` was in flight when run 1 was stopped, so its answer was not kept. No held file was requested again.
- A watcher stopped either run on a 429 or 403 (and run 2 on more than 140 requests in 10 seconds). It never fired.
- Other requests in this round, each at least 10 seconds from any other: the two member files of the 101st (the source for departed members, kept in `data/ilga/101/`) and the Public Acts listing. The 102nd's own member files were already held and were not requested (`--kept-members`, D-074).
- Requests in this round: 10,129. Seven more were made while planning, to read ILGA's `robots.txt`, front page and folder listings.

The raw files are kept in `data/ilga/102/` on Devin's Mac (52 MB of bill files), with ILGA's timestamp for each in `stamps.json` and the two request logs, `fetch.log` and `fetch-2.log`. Git ignores that folder and the files are not pushed (D-037).

Command of run 2:

```bash
IL_FTP_ROOT=https://ftp.ilga.gov IL_REQUEST_DELAY=0 IL_REQUEST_INTERVAL=0.0715 IL_MAX_FETCH_PER_RUN=0 \
  caffeinate -i .venv/bin/python -u backend/refresh_illinois.py --session 102 --kept-members
```

Each output line was given a timestamp before it was written to the log; the pace figures above are counted from those.

## Checks

| Check | Outcome |
|---|---|
| Files on disk against ILGA's listing | 10,123 listed, 10,123 files held, 10,123 timestamps saved; 0 failed |
| Stored bills against the listing | 5,867 HB and 4,256 SB, equal to the listing. No special-session HB or SB in the listing |
| Stored Public Acts against ILGA's list | The two sets are identical: 1,144 acts, none missing, none extra |
| Parser against ILGA's own sponsor line (`reconcile_il_sponsors.py`, check 1) | 10,123 bills agree, 0 disagree, 0 unparsed; 38,486 sponsor names checked |
| Parser against a replay of the action log (same script, check 2) | 10,094 agree, 29 differ (limit 60); the script exits 0 |
| Totals | Sponsored totals sum to 10,123; enacted totals sum to 1,144; no bill or act without a sponsor |
| Every sponsor name against the member it was matched to | 190 names in a counted role. One was matched to a different person and is fixed (see "Fixes"); after the fix, none |
| Pace | Never more than 135 requests in any 10 seconds (limit 140) |
| 103rd and 104th rows in `il_bills`, `il_legislators`, `il_laws`, and their stats files | Unchanged (compared with `origin/main`). The 103rd rebuilt from kept files with the changed code equals its committed stats file |
| Second build with nothing changed | Writes nothing ("no change"; database and stats file byte-identical) |
| Backend tests | 210 passed, 2 skipped (the skipped ones are the live checks) |
| Local app, session 102 | `/api/il-sessions`, `/api/il-stats`, `/api/il-timeline`, `/api/il-network` (both views) return 200. Table: 191 rows. Timeline: 10,123 filed and 1,144 enacted over 2021-01 to 2023-03. Graph: 179 nodes, 2,678 links |

Not checked: the page as rendered in a browser. The check above reads the same responses the page requests.

## Fixes made during the load

1. **The pace (D-077 to D-079).** See above. Tests: `test_past_session_pace_sends_140_requests_every_ten_seconds`, `test_a_slow_answer_adds_no_wait`, `test_requests_reuse_one_connection`. The nightly job now reuses its connection too; its 10 seconds after each answer is unchanged.
2. **A former member merged with a namesake successor (D-080).** Sen. Scott M. Bennett is not in ILGA's final 102nd roster; Stacy M. Bennett holds his seat there. The matcher's "only member with that surname" rule took the two for one person, dropped the seeded former member, and credited his 16 bills and 16 acts to her. A seeded former member is now dropped only when the same full name holds the seat. Test: `test_seeded_former_member_whose_seat_went_to_a_namesake`. This kind of error does not show up as an unmatched name, so the check "every sponsor name against the member it was matched to" is now part of each round.
3. **From the setup (Part A), used here for the first time:** first and last names taken from `Name` for the 98th to 102nd member files (D-071), the stop after 5 failed files in a row (D-070), the printed list of unmatched names, and `--kept-members` (D-074).

## Departed members

ILGA's 102nd member file is the roster at session end. Fourteen members who sponsored bills are not in it. They are seeded as former members in `backend/il_roster_overrides.json` so their bills stay credited to them (D-081, following D-030).

| Member | Seat left | Party | In that seat in ILGA's final 102nd file | Source of party and district |
|---|---|---|---|---|
| André Thapedi | House 32 | D | Cyril Nichols | ILGA's 101st House member file |
| Deb Conroy | House 46 | D | Diane Blair-Sherlock | ILGA's 101st House member file |
| Delia C. Ramirez | House 4 | D | Lilian Jimenez | ILGA's 101st House member file |
| John C. D'Amico | House 15 | D | Michael Kelly | ILGA's 101st House member file |
| Keith P. Sommer | House 88 | R | William E Hauter | ILGA's 101st House member file |
| Michael J. Madigan | House 22 | D | Angelica Guerrero-Cuellar | ILGA's 101st House member file |
| Mike Murphy | House 99 | R | Sandra Hamilton | ILGA's 101st House member file |
| Tim Butler | House 87 | R | Jason Huffman | ILGA's 101st House member file |
| Antonio Muñoz | Senate 1 | D | Javier L Cervantes | ILGA's 101st Senate member file |
| Thomas Cullerton | Senate 23 | D | Diane Pappas | ILGA's 101st Senate member file |
| Melinda Bush | Senate 31 | D | Terry Hall | ILGA's 101st Senate member file |
| John Connor | Senate 43 | D | Eric Mattson | [Wikipedia](https://en.wikipedia.org/wiki/John_Connor_(Illinois_politician)), read 2026-12-03 |
| Scott M. Bennett | Senate 52 | D | Stacy M. Bennett | ILGA's 101st Senate member file |
| Rachelle Crowe | Senate 56 | D | Kris Tharp | ILGA's 101st Senate member file |

How sure:
- **Thirteen rows rest on two ILGA files.** The member is in the 101st file in that chamber and seat, and a different person is in the seat in the final 102nd file. That the member still held the same seat in the 102nd is inferred from those two facts and from their sponsoring 102nd bills in that chamber; it was not checked against a list of 102nd seats. Party is as the 101st file gives it. High confidence.
- **John Connor** was a House member in the 101st (House 85 in ILGA's file), so his Senate seat comes from Wikipedia: "Member of the Illinois Senate from the 43rd district", in office January 13, 2021 to April 29, 2022, replaced by Eric Mattson. ILGA's final 102nd file has Eric Mattson in Senate 43, which agrees.
- Why or when each member left is not recorded here and was not checked.
- A member who left mid-session and sponsored no House or Senate bill has no row. That is the same for every session.
- Wikipedia's page for the 102nd General Assembly was read first and lists no members, so it confirmed nothing.

## Open items

- **The pace reached 132 per 10 seconds, not 140** (D-079, open). Closing the gap would mean reading files off the request path, or a second connection. Devin's decision before the 101st. The reviewer notes the margin is thin: the interval is timed from just before a request is handed to the connection, and 139.86 starts fit in 10 seconds; 0.075 s would leave more room if ILGA counts strictly.
- **"102th" in the stats file's note and the page's status line** (`illinois_stats.py`, `app.js`). The 103rd already reads "103th" on the live site. Not changed here.
- **The same-name check on the 104th** lists four names, all the same person respelled (for example "Dan Ugaste" and "Daniel J. Ugaste"). Nothing to fix.
- **Not collected**, as in the 103rd and 104th: resolutions, appointment messages and executive orders.
- **Database size.** `backend/congress_stats.db` grew from 6.9 MB to 10.2 MB. The nightly job commits the whole file when the 104th changes.
- **The 101st** waits for Devin's go-ahead (D-065). Its two member files are already held.
