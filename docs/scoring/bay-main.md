# Falcon Community Notes — Main

| | |
|---|---|
| Codename | Bay |
| Segment | Main |
| Status | Active |
| Methodology | Audits |
| Scoring basis | Overall audit verdict per job (pass / fail) |
| Headline metric | Accuracy |
| Mercury Project ID | `a01TR00000TFCZeYAP` |
| Pipeline Project ID | `a01TR00000TFCZeYAP-0` |

## In one paragraph

Each row of the weekly file is one audited job. The audit file carries an overall verdict column: a job where
that verdict is "with" counts as correct, any other verdict counts as incorrect, and jobs marked "not
audited" or "cannot be determined" are ignored. A contributor's score is the share of their judged jobs that
were correct. The helpfulness answer is compared with the audited answer too, but that comparison is only a
secondary detail: the verdict decides the score.

## Where the data comes from

- Weekly CSV exports of Falcon community-notes work. One row = one job, with the contributor's helpfulness
  answer and the "Audited as" answer next to it.
- The file has a single actor column. It is used both as the **rater** and as the **auditor** (there is no
  separate auditor ID), so every row counts as audited.
- A **job** is one note rated; the only **label** (question) is "helpfulness".
- The queue name is kept as the audit queue, for reference.

## Step by step

1. Rows whose verdict is "not audited" or "cannot be determined" (any capital letters, spaces ignored) are
   dropped first, because they carry no signal.
2. A stray apostrophe at the end of the job ID and of the actor ID is removed.
3. Rows with an unreadable response date, or a missing or malformed job or actor ID, are dropped.
4. The helpfulness answer is compared with the "Audited as" answer: correct if identical (exact text,
   including capitals; two blanks match). This gives the answer-level result.
5. Job verdict: the overall verdict is "with" (any capitals, spaces ignored) means 1; anything else, including
   a blank cell, means 0.
6. Each job's score is its verdict (1 or 0). The verdict takes priority over the helpfulness comparison.
7. Contributor score = correct jobs divided by judged jobs. If there are no judged jobs, no score.

## Worked example

Illustrative data only.

| Actor | Job | Overall verdict | Helpfulness vs audited | Used? |
|---|---|---|---|---|
| 5001 | J1 | with | helpful / helpful | yes, 1 |
| 5001 | J2 | without | helpful / not helpful | yes, 0 |
| 5001 | J3 | not audited | helpful / helpful | dropped |
| 5001 | J4 | With | helpful / helpful | yes, 1 |
| 5002 | J5 | with | not helpful / helpful | yes, 1 |
| 5002 | J6 | without | helpful / helpful | yes, 0 |

- Actor 5001: 2 correct of 3 judged jobs. Score **66.7%** (J3 does not count at all).
- Actor 5002: 1 correct of 2. Score **50.0%**. J5 counts as correct even though the helpfulness answers
  differ, and J6 counts as incorrect even though they match, because the verdict wins.
- Market containing both: (2 + 1) / (3 + 2) = 3 / 5 = **60.0%**. Averaging 66.7% and 50.0% would give 58.3%,
  which is not used.

## Headline metric and target

The score is **Accuracy**: the share of judged jobs with a positive verdict. Targets belong to a project
objective (market). A contributor is "above target" when their score is greater than or equal to the target
of their objective; being exactly on target counts. If no target exists, the result is blank.
## Views you will see

- Per answer, per job, per contributor, per market / objective, per queue within a market, per segment, whole
  project; and the same ladder split by question.
- Totals add up counts of jobs and answers; percentages are never averaged; distinct counts (jobs, raters)
  cannot be added.

## Good to know

- Because the rater and the auditor are the same ID, the auditor count in the views is always 1 per row.
- A blank verdict counts as incorrect, not as "ignored". Only the two listed phrases are ignored.
- The answer-level (helpfulness) view can disagree with the job score; this is by design.
- A job ID containing the letter "e" (typical of numbers Excel turned into scientific notation) is rejected
  as malformed. Check the raw file if jobs go missing.
- A weekly exclusion file (`_exclusion.csv`/`.xlsx`) removes the listed raters for that week.
