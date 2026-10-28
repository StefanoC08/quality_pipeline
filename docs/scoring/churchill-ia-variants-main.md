# Crawling-Interactive Annotation-Variants — Main

| | |
|---|---|
| Codename | Churchill IA Variants |
| Segment | Main |
| Status | Active |
| Methodology | Audits |
| Scoring basis | Auditor's "job successful" verdict per job |
| Headline metric | Accuracy |
| Mercury Project ID | `a01Hs00001q1a21IAA` |
| Pipeline Project ID | `a01Hs00001q1a21IAA-0` |

## In one paragraph

An annotator annotates the variants of a web page and an auditor checks the work. The auditor also says
whether the whole job was successful. A contributor's score is the share of their audited jobs that the
auditor marked as successful. The two question-level checks (URL classification and "everything annotated
correctly") are recorded and visible but do not change the headline score. Jobs the auditor skipped are not
counted.

## Where the data comes from

Every week the client delivers a folder of files (`WE <date>`). We read **one kind of file**:

| What we call it | File name starts with | How many per week | What one line says |
|---|---|---|---|
| **Jobs export** | `annotation_variants_all_jobs_` followed by a date | Normally one | One annotation job: who annotated it, when, who audited it (if anyone), the auditor's answers and the "Is Job Successful?" verdict |

The export lists **all** jobs, audited or not. Only the audited ones count, and they are a small part: for
example 2,209 of 24,441 lines in WE 2026.10.02 (about 9%). The others are dropped as "not audited" (step 2).

If the folder contains more than one jobs export, all of them are read and added together.

The other files in the folder are **not used**: names starting with `annotation_variants_rater_stats_1_day_`,
`annotation_variants_rater_stats_1_day_audit_` and `annotation_variants_rater_stats_last_7_days_` (client
summaries per annotator). We recalculate everything from the job lines instead.

- The **rater** is the annotator; the **auditor** is the reviewer. A **job** is identified by the auditor's
  job ID.
- Two **labels** (questions): URL classification (annotator vs auditor) and "everything annotated correctly"
  (a yes/no answer written by the auditor).

## Step by step

1. Rows where the auditor's URL classification is "skip" are removed first, whole row.
2. Rows with an unreadable annotation date, or a missing or malformed job, annotator or auditor ID, are
   dropped. A blank auditor means the job was not audited and is dropped as "not audited".
3. URL classification is correct when the annotator's value equals the auditor's (exact text; blank equals
   blank).
4. "Everything annotated correctly" is correct when the auditor's answer is a clear yes (yes, true, y, 1,
   correct, agree) and incorrect when it is a clear no (no, false, n, 0, incorrect, disagree). A blank or
   unrecognised answer removes that question for that job.
5. Job verdict: "Is Job Successful?" equal to TRUE (any capitals) means 1; anything else, including blank or
   FALSE, means 0.
6. Each job's score is its verdict. The verdict takes priority over the question-level results.
7. Contributor score = successful jobs divided by audited jobs. If there are none, no score.

## Worked example

Illustrative data only.

| Annotator | Job | URL class (annotator / auditor) | All annotated correctly | Job successful? |
|---|---|---|---|---|
| 8001 | J1 | PDP / PDP | Yes | TRUE |
| 8001 | J2 | Listing / PDP | No | FALSE |
| 8001 | J3 | PDP / PDP | Yes | FALSE |
| 8002 | J4 | PDP / PDP | Yes | TRUE |
| 8002 | J5 | Listing / Listing | Yes | FALSE |

- Annotator 8001: verdicts 1, 0, 0: **1 / 3 = 33.3%**. J3 shows the override: both questions are correct,
  but the auditor marked the job unsuccessful, so it counts as 0.
- Question level for 8001: J1 2 of 2, J2 0 of 2, J3 2 of 2: 4 of 6 answers, 66.7%. Shown in the detail views,
  not the headline score.
- Annotator 8002: verdicts 1, 0: **1 / 2 = 50.0%**.
- Market containing both: (1 + 1) / (3 + 2) = 2 / 5 = **40.0%**. Averaging 33.3% and 50.0% would give 41.7%.

## Headline metric and target

The score is **Accuracy**, which for this project is the job-level success rate. Targets belong to a project
objective (market). A contributor is "above target" when their score is greater than or equal to the target of
their objective; a score exactly on target counts. If the objective has no target, the result is blank, not
"no".

## Views you will see

- Per answer, per job, per contributor, per project objective (market), whole project, plus the same views
  split by question. The export has no queue information.
- Distinct counts (people, jobs) cannot be added across lines.

Every view is built from the same job lines: counts are added up and divided once, percentages are never
averaged.

> contributor score = successful jobs of the annotator ÷ audited jobs of the annotator
>
> PO score = successful jobs of all its annotators ÷ audited jobs of all its annotators
>
> project score = all successful jobs ÷ all audited jobs

## Good to know

- **The week is the folder, not the annotation date.** All audited jobs in the export of a week folder count
  for that week, whatever their annotation date. In practice the export is taken on the last day of the week
  and the audited jobs are from the same week, but audits arrive a few days after the annotation: the jobs
  annotated in the last two or three days of the week are usually not audited yet. Example (real): in
  `WE 2026.10.16` (10 – 16 October) the audited jobs were annotated between 10 and 14 October. The next
  export starts again from Saturday, so jobs annotated at the end of a week and audited later may never
  appear in any weekly export.
- **A week can have an export but no audits.** The export in `WE 2026.07.24` has no audited jobs at all: that
  week fails and shows no score.
- The job verdict, not the answers, decides the score. Expect the answer-level and job-level percentages to
  differ.
- A weekly exclusion file (`_exclusion.csv`/`.xlsx`) removes the listed raters for that week.
- This project has no special rule beyond the verdict override and the "skip" filter.
