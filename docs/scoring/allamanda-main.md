# FB Ads comment content understanding — Main

| | |
|---|---|
| Codename | Allamanda |
| Segment | Main |
| Status | Active |
| Methodology | Audits |
| Scoring basis | Auditor's overall score per job (manual score) |
| Headline metric | Accuracy |
| Mercury Project ID | `a01TR00000MBnn8YAD` |
| Pipeline Project ID | `a01TR00000MBnn8YAD-0` |

## In one paragraph

A contributor's score is the average of the scores an auditor gave to their jobs. For each audited job the auditor enters an overall score between 0 and 100; the pipeline takes that number as the job's result (85 becomes 85%) and ignores the Approved / not-approved tag. The rubric below (items the auditor can flag, each with a penalty) is kept for the item-by-item view, but it does not change the job score. Contributor, objective and project scores are the sum of the job results divided by the number of scored jobs.

## Where the data comes from

Every week the auditors export the reviewed work from the Halo admin tool as a CSV file. Files are picked up when their names start with "Allamanda" and contain "Halo". Each row is one job that a contributor (the "rater") worked on, with the reviewer (the "auditor") who checked it, the date, the auditor's tag, the rubric items the auditor flagged and a free-text comment. The export also carries a manual QA score from 0 to 100.

A **job** is one piece of work done by one contributor. A **label** is one rubric item (plus two technical lines present for every job: a "default" line always counted as correct, and a free-text comment line with no weight).

The "workflow" shown with each job is taken from the **Rubric Name** column of the file. It is a descriptive label only and never changes a score.

## Step by step

1. **Read the file.** Rows with a date that cannot be read are dropped. Quote marks stuck to contributor, auditor and job numbers are removed.
2. **Drop what cannot be scored.** Rows with an empty auditor are "not audited" and are dropped, and so are rows with an empty tag (also "not audited"). A number that looks like a spreadsheet accident (containing an "e", such as 1.2E+5) is rejected as invalid. A file in which every row is unaudited fails with a clear message.
3. **Remove excluded contributors.** If the weekly folder has an exclusion file, the trainees it lists are removed before scoring.
4. **Decide the job result.** The auditor's manual score divided by 100 is the job result, whatever the tag says. If the manual score is empty or not a number, the job is left out of every score and table.
5. **Record the rubric items.** Each flagged item is stored with its penalty. In the item view a flagged item shows minus its penalty (flagged twice counts twice); an item not flagged has no value, and the "default" line shows 100%. These figures do not feed the headline score.
6. **Count each job once.** If the same job from the same contributor appears twice, it is counted once.
7. **Contributor score.** Add up the job results of the contributor for the week and divide by the number of scored jobs. For Rater A in the example below that gives 81.7%.
8. **Higher levels.** Objective, segment and project scores add up the job results of all contributors in scope and divide by the total number of jobs (never an average of averages).

### Rubric and penalties

Declared in the project setup (a penalty is a share of the full job; 100 means the whole job):

| Rubric item | Penalty if flagged |
|---|---|
| Relevance | 35 points |
| Informative | 10 points |
| Objective Detail | 10 points |
| Experience After Purchase | 10 points |
| Sentiment/Endorsement (+ Ad) | 10 points |
| Sentiment/Endorsement (- Ad) | 10 points |
| Sentiment | 5 points |
| Civility & Respect | 5 points |
| Clear Expression | 5 points |
| Incorrectly Labeled <> Rejected | 100 points |

## Worked example

Illustrative data, not real contributors.

| Job | Contributor | Auditor tag | Manual score | Items flagged | Job result |
|---|---|---|---|---|---|
| J1 | Rater A | Approved | 100 | none | 100% |
| J2 | Rater A | Not approved | 65 | Relevance | 65% |
| J3 | Rater A | Approved | 80 | Informative; Objective Detail | 80% |
| J4 | Rater B | Not approved | 0 | Incorrectly Labeled <> Rejected | 0% |
| J5 | Rater B | Approved | 90 | Experience After Purchase | 90% |
| J6 | Rater B | Approved | 100 | none | 100% |

Calculation:

- Rater A: (1 + 0.65 + 0.8) / 3 = 2.45 / 3 = **81.7%**
- Rater B: (0 + 0.9 + 1) / 3 = 1.9 / 3 = **63.3%**
- Objective (both contributors together): (2.45 + 1.9) / 6 = 4.35 / 6 = **72.5%**

The tag column is shown only to make the point that it is not used: any job with a manual score is scored from that number.

## Headline metric and target

The score shown is **Accuracy**: the average of the job results described above, as a percentage.

Targets are set per project objective (market), not per project. A contributor is "above target" when their score is greater than or equal to the target of their objective (equal counts as above). If an objective has no target, "above target" stays empty instead of counting as a fail.

Illustration with a target of 90%: Rater A at 81.7% is below target and Rater B at 63.3% is below, so 0 of 2 contributors are above target in the objective.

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

- Allamanda is one of two projects (with Murray) where the auditor's own score replaces the Approved / not-approved tag. A job whose manual score is missing or not a number is left out of the score completely, even if its tag is Approved.
- In the real data the manual score takes many values (100, 95, 90, 85, 80, 75, 65, 0 and others), so contributor scores are finer-grained than in the tag-only projects. In the example, J3 is tagged Approved yet scores 80%.
- The pipeline never recomputes the manual score from the rubric: in the example the score equals 100 minus the flagged penalties only for illustration.
- A weekly exclusion file (named like `_exclusion.csv`) in the raw folder removes the listed contributors for that week; editing it re-runs that week.
- Rows with a blank tag or auditor are "not audited": they never lower anyone's score, they are simply not counted.
