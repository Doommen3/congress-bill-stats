# Backlog format

Two places, two jobs:

- **`todo_backlog_inbox/`** (ignored by git): Devin's drop folder. Any file, any format: notes,
  lists, user stories, in his own words. Claude reads these files and never edits them. Once all
  of a file's items are in `BACKLOG.md`, triage moves the file to `todo_backlog_inbox/triaged/`.
- **`BACKLOG.md`** (in git): one entry per item, in the format below. The status is on the item.

## Item

```
### B-07 Short title of the outcome
- Status: Ready
- Tier: 1
- Priority: 2
- Why: Devin's own words (from todo_backlog_inbox/<file>, line N)
- Acceptance:
  - A line that a test, a command or a screenshot can prove
  - 2 to 6 of them
- Verify: the command that proves it (the repo's test command from its CLAUDE.md, or narrower)
- Out of scope: what this item does not do
- Needs from Devin: nothing, or the one question with a recommended answer
- Links: source file, spec, decision, branch, PR
```

Ids are `B-NN`, numbered in order and never reused.

## Status

| Status | Meaning | Who moves it on |
|---|---|---|
| (inbox) | still in a file in `todo_backlog_inbox/`; no entry yet | triage |
| Needs decision | "Needs from Devin" holds one question and a recommended answer | Devin |
| Needs spec | Tier 2 or 3 with no approved spec; Links names the draft once there is one | Devin approves the spec |
| Ready | passes the ready check: acceptance lines that can be proven, a Verify line, nothing needed from Devin | a session, via `/backlog next` |
| In progress | Links carries the branch | that session |
| In review | Links carries the PR; waiting for Devin's merge or his OK | Devin |
| Blocked | the entry says what was tried (two failed attempts, or an outside blocker) | Devin |
| Done | merged, or accepted by Devin | |

## Tiers

| Tier | What it is | Paperwork before code |
|---|---|---|
| 0 | Trivial and reversible: copy, a constant, hiding something behind a flag | none |
| 1 | Standard: one module or screen; the behavior is obvious once stated | the acceptance lines |
| 2 | Design first: several modules, new state, anything periodic, real-time or multi-user, or two reasonable designs exist | a one-page spec Devin approves |
| 3 | Gated: anything a CLAUDE.md gate covers (privacy, data deletion, migrations, releases, money, anything sent outside the repo) | a spec, plus Devin's written go-ahead in the repo's decisions file (or on the item's Links line if the repo has none) |
