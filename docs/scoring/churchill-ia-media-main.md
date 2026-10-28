# Crawling-Interactive Annotation-Media — Main

| | |
|---|---|
| Codename | Churchill IA Media |
| Segment | Main |
| Status | Active |
| Methodology | Audits |
| Scoring basis | Auditor's "job successful" verdict per job |
| Headline metric | Accuracy |
| Mercury Project ID | `a01Hs00001q1a18IAA` |
| Pipeline Project ID | `a01Hs00001q1a18IAA-0` |

## In one paragraph

An annotator annotates a web page (URL type, main image, additional images, all fields) and an auditor
checks it. The auditor also says whether the whole job was successful. A contributor's score is the share of
their audited jobs that the auditor marked as successful. The four question-level checks are still recorded
and visible, but they do not change the headline score. Jobs the auditor skipped are not counted.

## Where the data comes from

Every week the client delivers a folder of files (`WE <date>`). We read **one kind of file**:

| What we call it | File name starts with | How many per week | What one line says |
|---|---|---|---|
| **Jobs export** | `annotation_images_all_jobs_` followed by a date | Normally one | One annotation job: who annotated it, when, who audited it (if anyone), the auditor's answers and the "Is Job Successful?" verdict |

The export lists **all** jobs, audited or not. Only the audited ones count, and they are a small part: for
example 143 of 2,083 lines in WE 2026.10.02 (about 7%). The others are dropped as "not audited" (step 2).

If the folder contains more than one jobs export, all of them are read and added together.

The other files in the folder are **not used**: names starting with `annotation_images_rater_stats_1_day_`,
`annotation_images_rater_stats_1_day_audit_` and `annotation_images_rater_stats_last_7_days_` (client
summaries per annotator). We recalculate everything from the job lines instead.

- The **rater** is the annotator; the **auditor** is the reviewer. A **job** is identified by the auditor's
  job ID.
- Four **labels** (questions): URL classification (the annotator's classification vs the auditor's),
  main image annotated correctly, additional images annotated correctly, and everything annotated correctly
  (these last three are yes/no answers written by the auditor).

## Step by step

1. Rows where the auditor's URL classification is "skip" are removed first, whole row (all four questions).
2. Rows with an unreadable annotation date, or a missing or malformed job, annotator or auditor ID, are
   dropped. A blank auditor means the job was not audited and is dropped as "not audited".
3. URL classification is correct when the annotator's value equals the auditor's (exact text; blank equals
   blank).
4. The three yes/no questions are correct when the auditor's answer is a clear yes (yes, true, y, 1, correct,
   agree) and incorrect when it is a clear no (no, false, n, 0, incorrect, disagree). Any blank or
   unrecognised answer removes that question for that job.
5. Job verdict: "Is Job Successful?" equal to TRUE (any capitals) means 1; anything else, including blank or
   FALSE, means 0.
6. Each job's score is its verdict. The verdict takes priority over the question-level results.
7. Contributor score = successful jobs divided by audited jobs. If there are none, no score.
8. Every question is weighted 1, but the weights only affect the answer-level counts, not the headline score.

## Worked example

Illustrative data only.

| Annotator | Job | URL class (annotator / auditor) | Main image | Additional images | All fields | Job successful? |
|---|---|---|---|---|---|---|
| 7001 | J1 | PDP / PDP | Yes | Yes | Yes | TRUE |
| 7001 | J2 | Listing / PDP | No | (blank) | No | FALSE |
| 7001 | J3 | (auditor: skip) | | | | removed |
| 7001 | J4 | PDP / PDP | Yes | Yes | Yes | TRUE |
| 7002 | J5 | PDP / PDP | Yes | Yes | Yes | TRUE |
| 7002 | J6 | Listing / Listing | Yes | Yes | Yes | TRUE |

- Annotator 7001: jobs J1, J2, J4 are scored (J3 removed). Verdicts 1, 0, 1: **2 / 3 = 66.7%**.
- Question level for 7001: J1 4 of 4, J2 0 of 3 (the blank "additional images" is removed), J4 4 of 4: 8 of 11
  answers, 72.7%. This is shown in the detail views but it is not the headline score.
- Annotator 7002: 2 of 2 successful, **100%**.
- Market containing both: (2 + 2) / (3 + 2) = 4 / 5 = **80%**. Averaging 66.7% and 100% would give 83.3%.

## Headline metric and target

The score is **Accuracy**, which for this project is the job-level success rate. Targets belong to a project
objective (market). A contributor is "above target" when the score is greater than or equal to the target of
their objective; a score exactly on target counts. If the objective has no target, the result is blank, not
"no".

## Views you will see

- Per answer, per job, per contributor, per project objective (market), whole project, plus the same views
  split by question. The export has no queue information.
- Distinct counts (people, jobs) cannot be added across lines. The answer-level and job-level percentages can
  differ, as in the example.

Every view is built from the same job lines: counts are added up and divided once, percentages are never
averaged.

> contributor score = successful jobs of the annotator ÷ audited jobs of the annotator
>
> PO score = successful jobs of all its annotators ÷ audited jobs of all its annotators
>
> project score = all successful jobs ÷ all audited jobs

## Good to know

**The week is the folder, not the annotation date.** All audited jobs in the export of a week folder count
for that week, whatever their annotation date. The export is often taken in the middle of the week, and
audits arrive a few days after the annotation, so the audited jobs often belong to the previous week's
work. Examples (real, audited jobs only):

| Week folder | Export dated | Audited jobs annotated on |
|---|---|---|
| WE 2026.10.02 (26 Sep – 2 Oct) | 2 Oct | 26 Sep |
| WE 2026.09.11 (5 – 11 Sep) | 8 Sep | 2 – 4 Sep (none in the week itself) |
| WE 2026.10.16 (10 – 16 Oct) | 16 Oct | 10 – 12 Oct |

So the weekly score describes "the audits delivered that week", not "the work done that week".

**Other rules:**

- A week can have an export but no audits: the export in `WE 2026.07.24` has no audited jobs at all, so that
  week fails and shows no score.
- A job with correct answers can still count as failed if the auditor marks it unsuccessful, and the reverse.
- Yes/no questions with an empty or unusual answer silently disappear from the answer-level counts only.
- A weekly exclusion file (`_exclusion.csv`/`.xlsx`) removes the listed raters for that week.
