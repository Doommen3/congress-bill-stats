# 100th Illinois General Assembly: load report

Loaded 2026-12-03 (UTC). Branch `feat/il-100-session`. Devin's go-ahead: D-086.

## Result

| What | Stored | ILGA's figure | Source of ILGA's figure |
|---|---|---|---|
| House bills | 6,000 | 6,000 | Directory listing of `ftp.ilga.gov/legislation/100/BillStatus/XML`, read 2026-12-03 05:58 UTC |
| Senate bills | 3,649 | 3,649 | Same listing |
| Bills in total | 9,649 | 9,649 | Same listing |
| Public Acts | 1,190 | 1,190 (100-0001 to 100-1190) | Directory listing of `ftp.ilga.gov/Public Acts/100/`, read 2026-12-03 06:12 UTC and kept as `data/ilga/100/public_acts.html`. The folder also holds three files that are not acts (see "Checks") |
| Members at session end | 175 (116 House, 59 Senate) | 175 | `Members/100HouseMembers.xml`, `100SenateMembers.xml`. House districts 1 and 16 have nobody in the file |
| Members who left a seat mid-session | 27 | not published as a list | See "Departed members" |
| Sponsor names matching no member | 0 | | |

Every stored bill has a primary sponsor matched to a member. The stats file's sponsored totals add up to 9,649 and its enacted totals to 1,190. The table has 202 rows: 175 members at session end and 27 former members.

## How the files were collected

- One run, 05:58:24 to 06:10:35 UTC on 2026-12-03, against `https://ftp.ilga.gov` (D-069): 1 listing and 9,649 bill files, one request at a time on one kept-open connection, started 0.0715 s apart (D-079).
- **Pace: 132 requests per 10 seconds on average, 135 in the busiest 10 seconds.** The limit is 140 (D-066). Every answer was 200; ILGA refused none, and no bill file was requested twice.
- A watcher would have stopped the run on a 429, a 403, or more than 140 requests in 10 seconds. It never fired.
- Other requests in this round, 7 in all, at the ordinary pace:
  - The two member files of the 99th, the source for departed members, kept in `data/ilga/99/` (06:11:08 and 06:11:18 UTC, the first 32 seconds after the last bill file).
  - **The Public Acts listing, twice.** The check script did not keep the first answer, so a second run asked again. It now keeps the listing (`public_acts.html`) and a later run asks nothing.
  - Three files from the Public Acts folder, read to find out what they are (see "Checks"), 10 seconds apart. They were not kept.
  - The times of the first listing request and of the three act files were not logged; each was sent by a separate command after the one before had finished.
- The 100th's own member files were already held from the 101st round and were not requested again (`--kept-members`).
- Requests in this round: 9,657.

The raw files are kept in `data/ilga/100/` on Devin's Mac (52 MB of bill files), with ILGA's timestamp for each in `stamps.json` and the request log `fetch.log`. Git ignores that folder and the files are not pushed (D-037).

```bash
IL_FTP_ROOT=https://ftp.ilga.gov IL_REQUEST_DELAY=0 IL_REQUEST_INTERVAL=0.0715 IL_MAX_FETCH_PER_RUN=0 \
  caffeinate -i .venv/bin/python -u backend/refresh_illinois.py --session 100 --kept-members
```

## Checks

The first seven rows are `backend/scripts/check_il_session.py 100 --public-acts`, which exits 0.

| Check | Outcome |
|---|---|
| Files on disk against ILGA's listing | 9,649 listed, 9,649 files held, 9,649 timestamps saved; 0 failed |
| Stored bills against the listing | 6,000 HB and 3,649 SB, equal to the listing. No special-session HB or SB: ILGA's listing, read again 2026-12-03 06:55 UTC, has 82 special-session files, all resolutions. As first run, the check could not fail on this point (D-096; see `docs/il-98-load-report.md`) |
| Stored Public Acts against ILGA's list | ILGA lists 100-0001 to 100-1190 without a gap, and the stored set is the same 1,190. Three more files are listed and are not acts (below) |
| Totals | Sponsored totals sum to 9,649; enacted totals sum to 1,190; no bill or act without a sponsor |
| Every sponsor name against the member it was matched to | 189 names in a counted role. One was matched to a different person and is fixed (below); after the fix, none |
| Pace | Never more than 135 requests in any 10 seconds |
| 101st to 104th rows and stats files | Unchanged (compared with `origin/main`) |
| Parser against ILGA's own sponsor line (`reconcile_il_sponsors.py`, check 1) | 9,649 bills agree, 0 disagree, 0 unparsed; 36,886 sponsor names checked |
| Parser against a replay of the action log (same script, check 2) | 9,602 agree, 47 differ (limit 60); the script exits 0 |
| Second build with nothing changed | Writes nothing ("no change") |
| Backend tests | 210 passed, 2 skipped (the skipped ones are the live checks) |
| Local app, session 100 | `/api/il-sessions`, `/api/il-stats`, `/api/il-timeline`, `/api/il-network` (both views) return 200. Table: 202 rows. Timeline: 9,649 filed and 1,190 enacted over 2016-12 to 2019-04. Graph: 183 nodes, 2,401 links |

Not checked: the page as rendered in a browser.

**Three files in ILGA's Public Acts folder are not acts.** The folder lists 1,193 files: 100-0001 to 100-1190, and `100-2571.htm`, `100-4268.htm` and `100-5342.htm`. Each of the three is headed "Public Act 100-" followed by a bill number, and its text is that bill as enrolled (HB 2571, HB 4268, HB 5342). ILGA's own bill files give those bills the act numbers 100-0668, 100-0670 and 100-1144, and those three acts are stored. So the three are extra copies named after the bill, not acts 2571, 4268 and 5342. Confidence: high. It rests on ILGA's bill files and on the act numbers running to 1190 without a gap; the pages for 100-0668, 100-0670 and 100-1144 were not opened to compare the text.

The check first failed on these three. Its rule is now: the acts are the unbroken run of numbers from 0001, the stored set must equal that run, and any file listed outside the run is printed to be read (D-088). The new rule was run on the 100th's listing only; the 101st's and 102nd's listings were not requested again.

**The name check caught Daniel J. Burke.** He is not in ILGA's final 100th roster (House 1 is empty there), and Kelly M. Burke was then the only Burke in the House, so the matcher's unique-surname rule credited his sponsorships to her without reporting an unmatched name (92 sponsor lines, 16 of them as primary sponsor). He is now seeded as a former member. This is the third session in a row where that check found one such member (D-080).

## Departed members

ILGA's 100th member file is the roster at session end. Twenty-seven members who sponsored bills are not in it for the chamber concerned. They are seeded as former members in `backend/il_roster_overrides.json` (D-087, following D-030).

| Member | Seat left | Party | In that seat in ILGA's final 100th file | Source of party and district |
|---|---|---|---|---|
| Daniel J. Burke | House 1 | D | nobody | ILGA's 99th House member file |
| Cynthia Soto | House 4 | D | Delia Ramirez | ILGA's 99th House member file |
| Juliana Stratton | House 5 | D | Lamont J. Robinson, Jr. | [Wikipedia](https://en.wikipedia.org/wiki/Juliana_Stratton), read 2026-12-03 |
| Lou Lang | House 16 | D | nobody | ILGA's 99th House member file |
| Laura Fine | House 17 (in Senate 9 at session end) | D | Jennifer Gong-Gershowitz | ILGA's 99th House member file |
| Silvana Tabares | House 21 | D | Celina Villanueva | ILGA's 99th House member file |
| Elgie R. Sims, Jr. | House 34 (in Senate 17 at session end) | D | Nicholas K Smith | ILGA's 99th House member file |
| Patricia R. Bellock | House 47 | R | Deanne M. Mazzochi | ILGA's 99th House member file |
| Nick Sauer | House 51 | R | Helene Miller Walsh | ILGA's 99th House member file (as "Nicholas Sauer") and [Wikipedia](https://en.wikipedia.org/wiki/Nick_Sauer), read 2026-12-03 |
| Elaine Nekritz | House 57 | D | Jonathan Carroll | ILGA's 99th House member file |
| Robert W. Pritchard | House 70 | R | Jeff Keicher | ILGA's 99th House member file |
| Emily McAsey | House 85 | D | John Connor | ILGA's 99th House member file |
| Brian W. Stewart | House 89 (in Senate 45 at session end) | R | Andrew S. Chesney | ILGA's 99th House member file |
| Chad Hays | House 104 | R | Michael T. Marron | ILGA's 99th House member file |
| Daniel V. Beiser | House 111 | D | Monica Bristow | ILGA's 99th House member file |
| Brandon W. Phelps | House 118 | D | Natalie Phelps Finnie | ILGA's 99th House member file |
| Ira I. Silverstein | Senate 8 | D | Ram Villivalam | ILGA's 99th Senate member file |
| Daniel Biss | Senate 9 | D | Laura Fine | ILGA's 99th Senate member file |
| Kwame Raoul | Senate 13 | D | Robert Peters | ILGA's 99th Senate member file |
| Donne E. Trotter | Senate 17 | D | Elgie R. Sims, Jr. | ILGA's 99th Senate member file |
| Michael Connelly | Senate 21 | R | John J. Fisher, Jr. | ILGA's 99th Senate member file |
| Chris Nybo | Senate 24 | R | Yadav Nathwani | ILGA's 99th Senate member file |
| Pamela J. Althoff | Senate 32 | R | Craig Wilcox | ILGA's 99th Senate member file |
| Karen McConnaughay | Senate 33 | R | Donald P. DeWitte | ILGA's 99th Senate member file |
| Christine Radogno | Senate 41 | R | John F. Curran | ILGA's 99th Senate member file |
| Tim Bivins | Senate 45 | R | Brian W. Stewart | ILGA's 99th Senate member file |
| James F. Clayborne, Jr. | Senate 57 | D | Christopher R. Belt | ILGA's 99th Senate member file |

How sure:
- **Twenty-six rows rest on two ILGA files.** The member is in the 99th file in that chamber and seat, and a different person (or nobody) is in the seat in the final 100th file. That the member still held the same seat in the 100th is inferred from those two facts and from their sponsoring 100th bills in that chamber; it was not checked against a list of 100th seats. Party is as the 99th file gives it. High confidence.
- **Juliana Stratton** is not in the 99th file. Wikipedia's infobox: "Member of the Illinois House of Representatives from the 5th district", in office January 11, 2017 to January 2, 2019, "Succeeded by Lamont Robinson". ILGA's final 100th file has Lamont J. Robinson, Jr. in House 5, which agrees.
- **Nick Sauer** is in ILGA's 99th file as "Nicholas Sauer", House 51, Republican. Wikipedia's infobox gives the same district and party, in office January 11, 2017 to August 1, 2018, "Succeeded by Helene Walsh"; ILGA's final 100th file has Helene Miller Walsh in House 51. One thing does not fit and was not looked into: Wikipedia's start date is after the 99th ended, yet ILGA's 99th file lists him. It does not change his seat or party. (Added in the 99th's round: ILGA's 98th file has Ed Sullivan, Jr. in House 51 and its final 99th file has Sauer, so by ILGA's files he held the seat before the 99th ended.)
- Fine, Sims and Stewart each have two rows, a former House row and a current Senate row (D-012).
- Why or when each member left is not recorded here and was not checked.

## Open items

- **Check 2 is closer to its limit.** The action-log replay differed on 47 bills against a limit of 60 (38 in the 101st, 29 in the 102nd). An older session may pass 60; the limit waits on B-02.
- **Not collected**, as in the other sessions: resolutions, appointment messages and executive orders.
- **Database size.** `backend/congress_stats.db` is now 16.1 MB (13.1 MB before this session).
- **The 99th** waits for Devin's go-ahead (D-065). Its two member files are already held. It needs code first: `SESSION_YEARS` has no entry for the 99th or 98th, and how ILGA names a two-digit session's files and Public Acts has to be read from its listing before the patterns that expect three digits are trusted.
