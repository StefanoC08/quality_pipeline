# Crawling Structured Description — Main

| | |
|---|---|
| Codename | Churchill Structured |
| Segment | Main |
| Status | Active |
| Methodology | Multi-Review (reported on the audit score) |
| Scoring basis | Audit results per annotator, pre-computed by the client platform |
| Headline metric | Agreement (in practice: share of audited jobs with every label correct) |
| Mercury Project ID | `a01Hs00001q1a2WIAQ` |
| Pipeline Project ID | `a01Hs00001q1a2WIAQ-0` |

## In one paragraph

Annotators fill in four fields for each item (a "job"); the client then audits part of these jobs. The client sends us a ready-made summary: for each annotator, how many audited jobs they had and how many answers were correct on each field. An annotator's headline score is the share of their audited jobs where **every** field was correct, exactly as the client reports it. The per-field scores (the main deliverable of this project) need one extra step, explained below, because the file does not say directly on how many audits each field was checked. Contributor, project objective (PO) and project scores all come from the **same single file**.

## Where the data comes from

Every week the client delivers a folder of files (`WE <date>`, covering Saturday to Friday). We read **one file only**:

| What we call it | File name starts with | Which one | What one line says |
|---|---|---|---|
| **7-day audit summary** | `annotation_structured_description_rater_stats_last_7_days_` followed by a date | The one with the **latest date** in the folder. Normally it is dated on the Friday that ends the week, so its 7 days are exactly the reporting week | For one annotator: audited jobs, and for each field a count of correct answers and a percentage. A last line called **"all"** holds the totals of the whole project |

The client delivers one 7-day summary per day, so the folder normally contains seven; only the latest is read, the earlier ones are ignored. A "train" version of this file (name containing `last_7_days_train`) is always ignored.

Everything else in the folder is **not used**: files whose names contain `all_jobs`, `all_last_day_audits`, `rater_stats_last_1_day`, and all files starting with `structured_description_appen_` (daily and weekly double-review statistics). Until October 2026 the double-review files were the source of this project; the client's reference method for it is the audit, so they were dropped.

The four fields (labels) are: URL classification, title, main description, additional description. An old "description (deprecated)" column is ignored.

## Step by step

**1. Which annotators count.** Annotators with at least one audited job in the week. The "all" line is kept apart for the project score.

**2. The real denominator of each field.** The file gives, per field, the number of correct answers and a percentage. The percentage is **not** "correct ÷ audited jobs": each field is only checked on some of the audits. We recover how many times it was checked:

> times checked = correct answers ÷ percentage (rounded to a whole number, never more than the audited jobs)

If the percentage is blank, the field was not checked for that annotator and is skipped. If the percentage is 0, the formula cannot be used, so we take the audited jobs instead (an upper limit).

**3. Wrong answers** are always "times checked − correct", never "audited jobs − correct". The second would count as wrong the fields that were never checked.

**4. The annotator's score** is their "all correct" percentage from the file, as delivered:

> annotator score = jobs with every field correct ÷ jobs where every field could be checked

(the denominator is recovered with the same formula as step 2).

**5. Per-field score of an annotator** = that field's percentage from the file, as delivered.

**6. PO (market) score.** The annotator's PO comes from their assignment. For each PO we add up the counts of its annotators and divide once:

> PO score = (sum of "all correct" jobs) ÷ (sum of jobs where every field could be checked)
>
> PO score for one field = (sum of correct answers on that field) ÷ (sum of times that field was checked)

**7. Project score** = the "all" line of the file, as delivered: its "all correct" percentage overall, and its percentage for each field.

## Worked example

Illustrative data, not real.

| Annotator | Audited | All correct (count / %) | URL class. | Title | Main desc. | Additional desc. |
|---|---|---|---|---|---|---|
| 1001 | 50 | 30 / 75% | 45 / 90% | 38 / 95% | 32 / 80% | 20 / 80% |
| 1002 | 80 | 48 / 80% | 76 / 95% | 66 / 88% | 54 / 90% | 30 / 75% |

**Step 2, annotator 1001.**
- All correct: 30 ÷ 75% = 40 jobs where every field could be checked.
- URL class.: 45 ÷ 90% = 50. Title: 38 ÷ 95% = 40. Main desc.: 32 ÷ 80% = 40. Additional desc.: 20 ÷ 80% = 25.

Why this matters: "title" with 38 correct out of 50 audited would read 76%, but title was checked only 40 times, so the real figure is 38 ÷ 40 = **95%**.

**Step 4.** Score 1001 = **75%**. For 1002 (all correct 48 ÷ 80% = 60): score **80%**.

**Step 6, PO with both annotators.**
- PO score = (30 + 48) ÷ (40 + 60) = 78 ÷ 100 = **78.0%**. The plain average of 75% and 80% would be 77.5%: a different number.
- PO score for "title": 1002 checked title 66 ÷ 88% = 75 times. (38 + 66) ÷ (40 + 75) = 104 ÷ 115 = **90.4%** (not the average of 95% and 88%).

**Target.** With an illustrative target of 80%, 1002 is above target (equal counts) and 1001 is not.

## Headline metric and target

The project list calls the metric Agreement. For this project the score shown is the share of audited jobs where all fields were correct (the client's "effectiveness" figure). Targets are set per project objective (market). An annotator is "above target" when the score is equal to or higher than the target; with no target the answer is empty, never "no".

## Views you will see

- **Contributor**: one line per annotator (headline score).
- **Contributor per field**: five lines per annotator: the four fields plus an extra "all" line (the whole-job result), added because project managers want to see it. The "all" line appears only in the per-field views.
- **Project objective (market)**, overall and per field: counts added up (step 6).
- **Project**, overall and per field: the "all" line of the file as delivered (step 7). The target figures on the project line (how many annotators are above target) are calculated from the annotators, like for the PO.
- The per-field views have no job counts and no target figures.

## Good to know

- **"Latest" means the latest date in the file names.** If the Friday file is missing, the Thursday file is used without warning, and its 7 days run from the Friday of the previous week to Thursday: one day shifted. If a week's numbers look off, check that the folder contains the summary dated on the last day of the week.
- The project score and the sum of the PO scores come from the same file, so they match up to rounding (a few thousandths at most).
- Annotators with no audited job in the week are skipped entirely.
- The file does not identify individual jobs, so distinct jobs per field are not available; for the headline view the audited jobs are shown as distinct jobs.
- A weekly exclusion file (`_exclusion.csv`) removes the listed annotators from the contributor and PO views, but not from the project score (the "all" line already includes them).
- If the "all" line is missing from the file, the week fails with an error rather than guessing.
- A newer file for the same week replaces the earlier one (only the latest is read).
