# Falcon Whatsapp External Ratings (Waxmallow) — QF

| | |
|---|---|
| Codename | Waxmallow |
| Segment | QF (ADAP ratings) |
| Status | Blocked - Issue |
| Methodology | Audits (ratings compared with a fixed gold set) |
| Scoring basis | Each rating is compared with a reference ("gold") score |
| Headline metric | Accuracy (pass rate) |
| Mercury Project ID | `a01TR000011RENbYAO` |
| Pipeline Project ID | `a01TR000011RENbYAO-1` |

## In one paragraph

A fixed set of videos was scored once by experts and reconciled into a reference ("gold") score on a numeric scale. Whenever a contributor rates one of those videos, the rating **passes** if it is within 1 point of the gold score (a gap of exactly 1 still passes) and **fails** if the gap is larger. The score is the pass rate: passed ratings divided by all ratings. This segment keeps only ratings made on the ADAP platform; the other platform is the sibling segment, and the project overall is the pooled pass rate of the two.


## Where the data comes from

- A weekly file produced by the project manager's own QA review script, dropped into the week folder: normally a "pipeline" CSV, one file per platform, with one row per rating. An older Excel workbook format (both platforms in one file) is still accepted for past weeks.
- One row is one contributor rating of one gold video. The **rater** is the contributor (identified by their SRT ID). The "**auditor**" is not a person: it is the gold reference of the phase (for example GOLD_V5).
- A **job** is the video file. The single **label** is the platform (ADAP).
- The files are **cumulative** over a phase: each week's file repeats earlier weeks' ratings.

## Step by step

1. Only production ratings are kept (test rows are dropped).
2. Only ratings on the ADAP platform are kept. A file dropped in the wrong segment's folder is emptied here instead of polluting the other platform; if nothing is left the file fails with a clear error.
3. Ratings with no video, no contributor score or no gold score are dropped. Damaged contributor IDs are dropped.
4. If the same contributor rated the same video more than once, every rating counts: the repeats are numbered (video, video #2, ...) so none is lost. A true duplicate row (same phase, video, contributor and platform) is removed.
5. Pass or fail: the file's own "Result" column is used when present. Otherwise the pass/fail is worked out as "gap between contributor score and gold score is at most 1" (the configured tolerance). If the two ever disagree, the file's Result is used and the number of disagreements is reported.
6. **Weekly increment**: ratings already found in any earlier week's file are dropped. A rating belongs to the week where it first appears and keeps the result it had then; a later gold correction does not rewrite the past. A skipped week loses nothing, its ratings appear in the next delivered week.
7. Every rating has weight 1. Score of a job = 1 or 0 (pass or fail). Score of a contributor = passes divided by ratings in the week.

## Worked example

Illustrative data. Gold scores and ratings are on the numeric scale used by the file.

| Video | Contributor | Rating | Gold | Gap | Result |
|---|---|---|---|---|---|
| v1 | 7001 | 4 | 3 | 1 | Pass |
| v2 | 7001 | 5 | 3 | 2 | Fail |
| v3 | 7001 | 3 | 3.5 | 0.5 | Pass |
| v1 | 7002 | 2 | 3 | 1 | Pass |
| v2 | 7002 | 1 | 3 | 2 | Fail |

Contributor 7001: 2 passes out of 3 = 66.7%. Contributor 7002: 1 out of 2 = 50%.
Market (project objective) with both: 3 out of 5 = **60%**. The average of 66.7% and 50% (58.3%) is not used.

## Headline metric and target

The score shown is **Accuracy**, which for this project is the pass rate. Each project objective (market) has its own target from the objective lookup. A contributor is "above target" when their score is greater than or equal to the target; with no target the answer is empty.

## Views you will see

- Per rating, per video, per contributor, per project objective / market, per segment (this segment is the ADAP score), and whole project (both platforms pooled).
- There is also a family of views split by platform (label).
- Totals always sum passes and ratings, then divide. This matches the project manager's "overall" figure, which is the two platform rates weighted by their rating counts. Distinct counts are not additive.

## Good to know

- The contributor-level view counts **ratings**, not distinct videos: repeated ratings of one video each count.
- A week with no new ratings fails with "no new ratings this week" rather than producing an empty table.
- Weeks up to WE 2026-08-28 on the Main segment came from a different, older audit method and are not re-processed with this one.
- Rating queue is not available for this project.
- A weekly `_exclusion` file removes listed contributors from that week (all projects).
