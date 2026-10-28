# Restricted Topics Classification V4 3PD — Main

| | |
|---|---|
| Codename | Stonecoal v4 3PD |
| Segment | Main |
| Status | Active |
| Methodology | Golden Sets |
| Scoring basis | Right/wrong classification against the auditor-corrected answer (pre-computed in the source workbook) |
| Headline metric | Accuracy |
| Mercury Project ID | `a01TR00000Eb8KdYAJ` |
| Pipeline Project ID | `a01TR00000Eb8KdYAJ-0` |

## In one paragraph

The source is a weekly Excel workbook with one row per evaluated job. Each row already says whether the contributor's classification was a true positive, false positive, true negative or false negative compared with the auditor's corrected label. The score is simply the share of right classifications: (true positives + true negatives) divided by all classified jobs. Bigger views add the four counts together and divide once, never averaging percentages.

## Where the data comes from

- A workbook named `RTC ... .xlsx`, sheet "Calculator" (as set in the project configuration). It is cumulative: it holds all weeks so far, each row tagged with its week-commencing date.
- One row = one job evaluated for one contributor (a golden-set check). It carries the contributor, the auditor, the rating queue, and four 0/1 flags for the corrected-label comparison (true positive, false positive, true negative, false negative).
- The "rater" is the contributor; the "auditor" is the person who corrected the label. A "job" is one row. There is no separate label breakdown: each job counts as one label.
- The source's own "category match rate" column is deliberately ignored.

## Step by step

1. Keep only rows whose week-commencing date plus six days equals the reporting week end. All other weeks in the workbook are ignored.
2. Empty flags are treated as 0.
3. Group by contributor and add the four flags.
4. Right = true positives + true negatives. Classified = all four added. A row with no flag set carries no signal: it is counted as a job seen, but not in the score.
5. Contributor score (Accuracy) = right / classified. If nothing was classified, the score is empty.
6. The objective is found per row from contributor and queue. A contributor working queues that map to different objectives still gets one row: counts are summed over all their rows and one objective is reported (the highest id of those found).
7. Special rules: none beyond this. Precision, recall and F1 are also shown (from the same counts); exact/relative agreement are empty.

## Worked example

Illustrative data, not real. Rows kept for the week (TP = true positive etc.):

| Contributor | Queue | Job | Result |
|---|---|---|---|
| 501 | RTC-EN | 1 | TP |
| 501 | RTC-EN | 2 | TN |
| 501 | RTC-EN | 3 | FP |
| 501 | RTC-EN | 4 | TP |
| 501 | RTC-EN | 5 | no flag set |
| 502 | RTC-EN | 6-10 | TN, TN, TN, FN, TP |

- 501: TP 2, TN 1, FP 1, FN 0. Classified 4, right 3. Accuracy = 3 / 4 = 75.0%. (The unflagged job is seen but not scored.)
- 502: TP 1, TN 3, FP 0, FN 1. Classified 5, right 4. Accuracy = 4 / 5 = 80.0%.
- Objective: TP 3, TN 4, FP 1, FN 1 = 9 classified, 7 right. Accuracy = 7 / 9 = **77.8%**. (Averaging 75% and 80% would give 77.5%.) F1 here = 2 x 3 / (2 x 3 + 1 + 1) = 75.0%.

With an illustrative target of 78%: 502 is above, 501 is not; 1 of 2 contributors (50%).

## Headline metric and target

The score shown is **Accuracy**, as described above (the pipeline's "accuracy" rule on audit-type data is job-based). Targets are set per project objective and looked up there. A contributor is "above target" when their score is greater than or equal to their objective's target; with no target the answer is empty.

## Views you will see

- **Contributor**: one row per contributor.
- **Objective (market)**, **segment** and **project**: built by adding the four counts of the level below, then recomputing the ratios. Number of contributors and of objectives is recounted exactly; counts of jobs, auditors and queues are simply summed and can slightly overstate.
- Raters above target at segment and project level are the sum of the objective-level counts, so a contributor in two objectives counts twice there (the percentage stays between 0 and 100%).
- The per-label views exist only as plain copies of the main views with an empty label (the source has no label data), and the stream view is the objective view with an empty queue.

## Good to know

- The workbook is cumulative: if a past week is edited in the file, that week's tables change when it is re-processed.
- A contributor's job count shown as "distinct jobs" is the number of rows (including unflagged ones).
- A weekly `_exclusion.csv` removes the listed raters before the views are built.
- If no row in the workbook falls in the reporting week, nothing is produced for that week.
- Contributor and auditor being the same person is not filtered out.
