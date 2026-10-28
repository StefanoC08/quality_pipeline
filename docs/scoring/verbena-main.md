# MGenAI Video Expansion — Main

| | |
|---|---|
| Codename | Verbena |
| Segment | Main |
| Status | Active |
| Methodology | Audits |
| Scoring basis | Auditor-approved jobs (Approved tag) |
| Headline metric | Accuracy |
| Mercury Project ID | `a01TR00000MGcpSYAT` |
| Pipeline Project ID | `a01TR00000MGcpSYAT-0` |

## In one paragraph

A contributor's score is the share of their audited jobs that the auditor approved. Each audited job counts once: it is fully correct (100%) if the auditor's tag is exactly "Approved" and fully incorrect (0%) with any other tag. The rubric below (items the auditor can flag, each with a penalty) is kept for the item-by-item view, but it does not change the job result: a job with a small flag can still be approved. Contributor, objective and project scores are the number of approved jobs divided by the number of audited jobs.

## Where the data comes from

Every week the auditors export the reviewed work from the Halo admin tool as a CSV file. Files are picked up when their names start with "Verbena" and contain "AuditTags". Each row is one job that a contributor (the "rater") worked on, with the reviewer (the "auditor") who checked it, the date, the auditor's tag, the rubric items the auditor flagged and a free-text comment.

A **job** is one piece of work done by one contributor. A **label** is one rubric item (plus two technical lines present for every job: a "default" line always counted as correct, and a free-text comment line with no weight).

The "workflow" shown with each job is taken from the **Rubric Name** column of the file. It is a descriptive label only and never changes a score.

## Step by step

1. **Read the file.** Rows with a date that cannot be read are dropped. Quote marks stuck to contributor, auditor and job numbers are removed.
2. **Drop what cannot be scored.** Rows with an empty auditor are "not audited" and are dropped, and so are rows with an empty tag (also "not audited"). A number that looks like a spreadsheet accident (containing an "e", such as 1.2E+5) is rejected as invalid. A file in which every row is unaudited fails with a clear message.
3. **Remove excluded contributors.** If the weekly folder has an exclusion file, the trainees it lists are removed before scoring.
4. **Decide the job result.** Tag "Approved" = 1 (100%); any other tag = 0 (0%). If the export has a manual QA score column it is stored for reference only.
5. **Record the rubric items.** Each flagged item is stored with its penalty. In the item view a flagged item shows minus its penalty (flagged twice counts twice); an item not flagged has no value, and the "default" line shows 100%. These figures do not feed the headline score.
6. **Count each job once.** If the same job from the same contributor appears twice, it is counted once.
7. **Contributor score.** Add up the job results of the contributor for the week and divide by the number of scored jobs. For Rater A in the example below that gives 75%.
8. **Higher levels.** Objective, segment and project scores add up the job results of all contributors in scope and divide by the total number of jobs (never an average of averages).

### Rubric and penalties

Declared in the project setup (a penalty is a share of the full job; 100 means the whole job):

| Rubric item | Penalty if flagged |
|---|---|
| Q1: Incorrectly labeled job as having major flaws when it has minor f… | 80 points |
| Q1: Incorrectly labeled job as having no flaws when it contains minor… | 10 points |
| Q2: Incorrect flaw category (1) | 10 points |
| Q2: Incorrect flaw category (2) | 10 points |
| Q2: Incorrect flaw category (3) | 10 points |
| Rejected job that should be labeled and vice-versa | 100 points |
| Incorrect Rejection Reason | 20 points |

Also found in the files and picked up automatically: Q1 incorrectly labeled job as having major flaws when it has minor flaws no flaws and vice versa (42 points); Rejected job that should be labeled and vice versa (21 points); Q1 incorrectly labeled job as having no flaws when it contains minor flaws and vice versa (10 points).

## Worked example

Illustrative data, not real contributors.

| Job | Contributor | Auditor tag | Items flagged | Job result |
|---|---|---|---|---|
| J1 | Rater A | Approved | none | 100% (correct) |
| J2 | Rater A | Not approved | Q1: Incorrectly labeled job as having major flaws… | 0% (not correct) |
| J3 | Rater A | Approved | Q2: Incorrect flaw category (1) | 100% (correct) |
| J4 | Rater A | Approved | none | 100% (correct) |
| J5 | Rater B | Not approved | Rejected job that should be labeled and vice-versa | 0% (not correct) |
| J6 | Rater B | Approved | none | 100% (correct) |

Calculation:

- Rater A: 3 correct jobs out of 4 = **75%**
- Rater B: 1 correct jobs out of 2 = **50%**
- Objective (both contributors together): 4 correct jobs out of 6 = **66.7%**

J3 has a flagged item but the auditor still approved the job, so it counts as 100%; the flag only shows in the item view.

## Headline metric and target

The score shown is **Accuracy**: the average of the job results described above, as a percentage.

Targets are set per project objective (market), not per project. A contributor is "above target" when their score is greater than or equal to the target of their objective (equal counts as above). If an objective has no target, "above target" stays empty instead of counting as a fail.

Illustration with a target of 92%: Rater A at 75% is below target and Rater B at 50% is below, so 0 of 2 contributors are above target in the objective.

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

- The wording of the Q1 questions differs slightly between files (a longer and a shorter spelling both exist in the data), so the same question can appear under two item names in the item view.
- Q2 has three flaw-category slots, each with its own 10-point item; they are separate items, not one item flagged three times.
- A weekly exclusion file (named like `_exclusion.csv`) in the raw folder removes the listed contributors for that week; editing it re-runs that week.
- Rows with a blank tag or auditor are "not audited": they never lower anyone's score, they are simply not counted.
