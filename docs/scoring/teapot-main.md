# WG Search Measurement - Page Quality Eval — Main

| | |
|---|---|
| Codename | Teapot |
| Segment | Main |
| Status | Active |
| Methodology | Audits (done by Appen auditors) |
| Scoring basis | Pass/fail of each audited task, taken from the audit status |
| Headline metric | Accuracy |
| Mercury Project ID | `a01TR00000hKP4qYAG` |
| Pipeline Project ID | `a01TR00000hKP4qYAG-0` |

## In one paragraph

Appen auditors review tasks done by annotators and mark each audited task as approved or rejected. A contributor's score is the share of their audited tasks that were approved. Unlike the Client Data segment of this project, this one is processed task by task from the raw export, so every bigger view (market, segment, project) is built by adding the counts of tasks passed and tasks audited and dividing once, never by averaging percentages.

## Where the data comes from

- Weekly CSV exports whose name starts with "Teapot" (GALA platform format).
- One row = one audit of one task by one auditor: annotator, auditor, auditor organisation, task id, submission time, audit status, an optional quality score, and the list of rubric questions with Yes/No answers.
- The "rater" is the annotator; the "auditor" is the reviewer. A "job" is one task. A "label" is one rubric question.

## Step by step

1. Keep only rows whose auditor organisation contains "Appen" (others are dropped and counted).
2. Drop rows where the auditor and the annotator are the same person.
3. Drop rows with an invalid submission date.
4. Drop rows with a blank auditor (task not audited) or a malformed id (for example one mangled by Excel into scientific notation).
5. Drop rows with a blank audit status (not audited yet).
6. **Right or wrong:** status "approved" counts as 1, anything else as 0. The numeric quality score is only used to learn rubric penalties, not as the job result (the "use manual score as override" option is not enabled for this project).
7. **Job score:** one task per annotator is one job, worth 1 if approved and 0 if not. If the same task appears twice for the same annotator and question, only one row is kept.
8. **Contributor score** = approved jobs / audited jobs.
9. Special rules: the rubric questions are not configured in the project list, so the pipeline learns each question's penalty from the quality scores. They only feed the per-label views; they do not change the headline score.

## Worked example

Illustrative data, not real.

| Annotator | Task | Auditor org | Audit status | Used? |
|---|---|---|---|---|
| 7001 | a | Appen | approved | yes, 1 |
| 7001 | b | Appen | rejected | yes, 0 |
| 7001 | c | Appen | approved | yes, 1 |
| 7001 | d | Appen | approved | yes, 1 |
| 7001 | e | Appen | (blank) | no, not audited |
| 7001 | j | Other | approved | no, not an Appen auditor |
| 7002 | f | Appen | approved | yes, 1 |
| 7002 | g | Appen | rejected | yes, 0 |
| 7002 | h | Appen | rejected | yes, 0 |
| 7002 | i | Appen | approved, auditor = annotator | no, same person |

- 7001: 3 approved of 4 audited = **75.0%**.
- 7002: 1 approved of 3 audited = **33.3%**.
- Objective (market) with both: 4 / 7 = **57.1%**. Averaging 75% and 33.3% gives 54.2%, which is wrong because 7001 had more jobs.
- With an illustrative target of 70%: 7001 above, 7002 below; 1 of 2 contributors (50%).

## Headline metric and target

The score is **Accuracy**: approved audited tasks divided by audited tasks. Targets are set per project objective (market) and looked up there, with the project-list target as a fallback. A contributor is "above target" when score is greater than or equal to the target; with no target the answer is empty.

## Views you will see

All views are computed from the task-level data:

- **Label** and **job**: per task and per rubric question (label); per task and annotator (job).
- **Contributor**, **objective (= market)**, **segment (Main)**: counts of approved and audited tasks added up at each level, ratio recomputed. Distinct counts (tasks, auditors) are always recounted from the underlying rows, not added.
- **Project**: all segments of the Teapot project together, computed from the Main segment's data (Client Data is on a different basis and is not mixed in).
- **Per-label views** by contributor, market, segment and project: scores per rubric question, with no job counts.
- **Stream**: the objective view split by queue; this export has no rating queue, so it equals the objective view.

## Good to know

- Annotators are linked to a market by their assignment; with no match the row is UNMAPPED.
- A weekly `_exclusion.csv` removes the listed annotators from that week.
- Every row dropped above is counted in the weekly ingestion report.
- If a week's rows are all unaudited, the item fails with "no audited rows" rather than producing empty tables.
