# Falcon Affiliates Video Product Relevance Labeling — Main

| | |
|---|---|
| Codename | Chive |
| Segment | Main |
| Status | Active |
| Methodology | Audits |
| Scoring basis | Auditor-approved jobs (Approved tag) |
| Headline metric | Accuracy |
| Mercury Project ID | `a01TR00000fzBLhYAM` |
| Pipeline Project ID | `a01TR00000fzBLhYAM-0` |

## In one paragraph

A contributor's score is the share of their audited jobs that the auditor approved. Each audited job counts once: it is fully correct (100%) if the auditor's tag is exactly "Approved" and fully incorrect (0%) with any other tag. The rubric below (items the auditor can flag, each with a penalty) is kept for the item-by-item view, but it does not change the job result: a job with a small flag can still be approved. Contributor, objective and project scores are the number of approved jobs divided by the number of audited jobs.

## Where the data comes from

Every week the auditors export the reviewed work from the Halo admin tool as a CSV file. Files are picked up when their names contain both "Chive" and "Halo". Each row is one job that a contributor (the "rater") worked on, with the reviewer (the "auditor") who checked it, the date, the auditor's tag, the rubric items the auditor flagged and a free-text comment.

A **job** is one piece of work done by one contributor. A **label** is one rubric item (plus two technical lines present for every job: a "default" line always counted as correct, and a free-text comment line with no weight).

No workflow column is named in the project setup, so the tool looks for "Rubric Name" first and then "Queue Name"; if neither exists it uses the label "default_workflow". It is a descriptive label only and never changes a score.

## Step by step

1. **Read the file.** Rows with a date that cannot be read are dropped. Quote marks stuck to contributor, auditor and job numbers are removed.
2. **Drop what cannot be scored.** Rows with an empty auditor are "not audited" and are dropped, and so are rows with an empty tag (also "not audited"). A number that looks like a spreadsheet accident (containing an "e", such as 1.2E+5) is rejected as invalid. A file in which every row is unaudited fails with a clear message.
3. **Remove excluded contributors.** If the weekly folder has an exclusion file, the trainees it lists are removed before scoring.
4. **Decide the job result.** Tag "Approved" = 1 (100%); any other tag = 0 (0%). If the export has a manual QA score column it is stored for reference only.
5. **Record the rubric items.** The items and penalties are deduced automatically from the exports (a penalty is worked out from audits where only that item was flagged). Each flagged item is stored with its penalty. In the item view a flagged item shows minus its penalty (flagged twice counts twice); an item not flagged has no value, and the "default" line shows 100%. These figures do not feed the headline score.
6. **Count each job once.** If the same job from the same contributor appears twice, it is counted once.
7. **Contributor score.** Add up the job results of the contributor for the week and divide by the number of scored jobs. For Rater A in the example below that gives 75%.
8. **Higher levels.** Objective, segment and project scores add up the job results of all contributors in scope and divide by the total number of jobs (never an average of averages).

### Rubric and penalties

The setup declares no rubric; items and penalties were deduced from the files. Found so far:

| Penalty if flagged | Items (examples) |
|---|---|
| 100 points | 2 items, e.g. Job incorrectly rejected; Missed reject condition |
| 20 points | 11 items, e.g. Q1 appearance incorrect; Q1 connection outcome incorrect; Q1 destination type incorrect |
| 15 points | 1 item, e.g. Q3 box missed or unsupported |
| 10 points | 12 items, e.g. Grade forcing question left blank; Identity evidence incorrect; Q10 presentation format incorrect |
| 5 points | 16 items, e.g. Bucket mismatch; Cannot assess missed; Content flag missed or added |

## Worked example

Illustrative data, not real contributors.

| Job | Contributor | Auditor tag | Items flagged | Job result |
|---|---|---|---|---|
| J1 | Rater A | Approved | none | 100% (correct) |
| J2 | Rater A | Approved | Q10 presentation format incorrect | 100% (correct) |
| J3 | Rater A | Not approved | Job incorrectly rejected | 0% (not correct) |
| J4 | Rater A | Approved | none | 100% (correct) |
| J5 | Rater B | Not approved | Q1 link fit incorrect; Q2 resolution incorrect | 0% (not correct) |
| J6 | Rater B | Not approved | Missed reject condition | 0% (not correct) |
| J7 | Rater B | Approved | none | 100% (correct) |

Calculation:

- Rater A: 3 correct jobs out of 4 = **75%**
- Rater B: 1 correct jobs out of 3 = **33.3%**
- Objective (both contributors together): 4 correct jobs out of 7 = **57.1%**

J2 has a flagged item but the auditor still approved the job, so it counts as 100%; the flag only shows in the item view.

## Headline metric and target

The score shown is **Accuracy**: the average of the job results described above, as a percentage.

Targets are set per project objective (market), not per project. A contributor is "above target" when their score is greater than or equal to the target of their objective (equal counts as above). If an objective has no target, "above target" stays empty instead of counting as a fail.

Illustration with a target of 92%: Rater A at 75% is below target and Rater B at 33.3% is below, so 0 of 2 contributors are above target in the objective.

## Views you will see

- **By item (label)**: one line per job, contributor and rubric item. Informational: it shows penalties, not the headline score.
- **By job**: one line per job and contributor with its result.
- **By contributor**: one line per contributor and week; this is where scores are compared with the target.
- **By objective / market**: one line per project objective and week, including how many contributors are above target.
- **By segment**: the segment as a whole, per week.
- **By project**: all segments of the project together.
- **By queue and objective**: a further cut by rating queue.

Totals are built by adding counts (jobs correct and jobs scored) and dividing, never by averaging percentages. Distinct counts (people, jobs) are recomputed at every level and are not the sum of the level below: a contributor working in two objectives is counted in each.

## Good to know

- Chive has the longest rubric of the family (more than 40 items), many used by only some of the review forms, so most items are blank for most jobs.
- Five different review forms appear in recent weeks; the form name is kept as the "workflow" label only and never changes a score.
- It also has by far the most volume of the family (about 9,700 jobs in a recent set of weeks), so its weekly figures are stable.
- A weekly exclusion file (named like `_exclusion.csv`) in the raw folder removes the listed contributors for that week; editing it re-runs that week.
- Rows with a blank tag or auditor are "not audited": they never lower anyone's score, they are simply not counted.
