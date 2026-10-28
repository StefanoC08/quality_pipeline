# Marketplace Contextual Ads — Contributor OldGL

| | |
|---|---|
| Codename | Murray |
| Segment | Contributor OldGL |
| Status | Active |
| Methodology | Audits |
| Scoring basis | Auditor's overall score per job (manual score) |
| Headline metric | Accuracy |
| Mercury Project ID | `a01Hs00001ocUZnIAM` |
| Pipeline Project ID | `a01Hs00001ocUZnIAM-1` |

## In one paragraph

A contributor's score is the average of the scores an auditor gave to their jobs. For each audited job the auditor enters an overall score between 0 and 100; the pipeline takes that number as the job's result (85 becomes 85%) and ignores the Approved / not-approved tag. The rubric below (items the auditor can flag, each with a penalty) is kept for the item-by-item view, but it does not change the job score. Contributor, objective and project scores are the sum of the job results divided by the number of scored jobs.

## Where the data comes from

Every week the auditors export the reviewed work from the Halo admin tool as a CSV file. Files are picked up when their names start with "Murray" and contain "OLD" (capital letters do not matter). Each row is one job that a contributor (the "rater") worked on, with the reviewer (the "auditor") who checked it, the date, the auditor's tag, the rubric items the auditor flagged and a free-text comment. The export also carries a manual QA score from 0 to 100.

A **job** is one piece of work done by one contributor. A **label** is one rubric item (plus two technical lines present for every job: a "default" line always counted as correct, and a free-text comment line with no weight).

The "workflow" shown with each job is taken from the **Queue Name** column of the file. It is a descriptive label only and never changes a score.

## Step by step

1. **Read the file.** Rows with a date that cannot be read are dropped. Quote marks stuck to contributor, auditor and job numbers are removed.
2. **Drop what cannot be scored.** Rows with an empty auditor are "not audited" and are dropped, and so are rows with an empty tag (also "not audited"). A number that looks like a spreadsheet accident (containing an "e", such as 1.2E+5) is rejected as invalid. A file in which every row is unaudited fails with a clear message.
3. **Remove excluded contributors.** If the weekly folder has an exclusion file, the trainees it lists are removed before scoring.
4. **Decide the job result.** The auditor's manual score divided by 100 is the job result, whatever the tag says. If the manual score is empty or not a number, the job is left out of every score and table.
5. **Record the rubric items.** Each flagged item is stored with its penalty. In the item view a flagged item shows minus its penalty (flagged twice counts twice); an item not flagged has no value, and the "default" line shows 100%. These figures do not feed the headline score.
6. **Count each job once.** If the same job from the same contributor appears twice, it is counted once.
7. **Contributor score.** Add up the job results of the contributor for the week and divide by the number of scored jobs. For Rater A in the example below that gives 61.7%.
8. **Higher levels.** Objective, segment and project scores add up the job results of all contributors in scope and divide by the total number of jobs (never an average of averages).

### Rubric and penalties

Declared in the project setup (a penalty is a share of the full job; 100 means the whole job):

| Rubric item | Penalty if flagged |
|---|---|
| Incorrect Relevance Label (A) | 100 points |
| Incorrect Relevance Label (B) | 15 points |
| Incorrect Relevance Label (C) | 10 points |
| Incorrect CND Reason | 10 points |

Also found in the files and picked up automatically: Incorrectly labeled rejected (100 points); Sensitive content (100 points).

## Worked example

Illustrative data, not real contributors.

| Job | Contributor | Auditor tag | Manual score | Items flagged | Job result |
|---|---|---|---|---|---|
| J1 | Rater A | Approved | 100 | none | 100% |
| J2 | Rater A | Not approved | 85 | Incorrect Relevance Label (B) | 85% |
| J3 | Rater A | Not approved | 0 | Incorrect Relevance Label (A) | 0% |
| J4 | Rater B | Approved | 100 | none | 100% |
| J5 | Rater B | Approved | 100 | none | 100% |

Calculation:

- Rater A: (1 + 0.85 + 0) / 3 = 1.85 / 3 = **61.7%**
- Rater B: (1 + 1) / 2 = 2 / 2 = **100%**
- Objective (both contributors together): (1.85 + 2) / 5 = 3.85 / 5 = **77%**

The tag column is shown only to make the point that it is not used: any job with a manual score is scored from that number.

## Headline metric and target

The score shown is **Accuracy**: the average of the job results described above, as a percentage.

Targets are set per project objective (market), not per project. A contributor is "above target" when their score is greater than or equal to the target of their objective (equal counts as above). If an objective has no target, "above target" stays empty instead of counting as a fail.

Illustration with a target of 90%: Rater A at 61.7% is below target and Rater B at 100% is above, so 1 of 2 contributors are above target in the objective.

## Views you will see

- **By item (label)**: one line per job, contributor and rubric item. Informational: it shows penalties, not the headline score.
- **By job**: one line per job and contributor with its result.
- **By contributor**: one line per contributor and week; this is where scores are compared with the target.
- **By objective / market**: one line per project objective and week, including how many contributors are above target.
- **By segment**: the segment as a whole, per week.
- **By project**: all segments of the project together (here the OldGL and NewGL segments combined).
- **By queue and objective**: a further cut by rating queue.

Totals are built by adding counts (jobs correct and jobs scored) and dividing, never by averaging percentages. Distinct counts (people, jobs) are recomputed at every level and are not the sum of the level below: a contributor working in two objectives is counted in each.

## Good to know

- Murray is split in two segments by the file name: files containing "OLD" feed this segment, files containing "NEW" feed Contributor NewGL. They follow exactly the same rules; the whole-project view adds them together.
- As in Allamanda, the auditor's manual score replaces the tag. In the real files most jobs are 100 or 0, with a few in-between values such as 85. In the example, J2 is not approved but still scores 85%.
- Relevance label A carries a 100-point penalty (the whole job), B 15 and C 10; the "Incorrectly labeled <> rejected" and "Sensitive content" items are discovered automatically from the files.
- A weekly exclusion file (named like `_exclusion.csv`) in the raw folder removes the listed contributors for that week; editing it re-runs that week.
- Rows with a blank tag or auditor are "not audited": they never lower anyone's score, they are simply not counted.
