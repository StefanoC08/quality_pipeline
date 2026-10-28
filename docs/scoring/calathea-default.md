# Objective Quality for Threads — Default

| | |
|---|---|
| Codename | Calathea |
| Segment | Default |
| Status | Active |
| Methodology | Audits |
| Scoring basis | Audited answers (each answer checked by an auditor), weighted |
| Headline metric | Accuracy |
| Mercury Project ID | `a01TR00000MBZKQYA5` |
| Pipeline Project ID | `a01TR00000MBZKQYA5-3` |

## In one paragraph

An auditor re-answers the same questions a contributor answered. Every question where both of them gave an
answer is marked correct (same answer) or incorrect (different answer), with one exception: "pick all that
apply" questions earn partial credit. A contributor's score is the credit earned divided by the credit
available across all their audited questions in the week. Several free-text rationale questions are left out
completely. There is no per-job pass/fail verdict in this project, so the score is purely answer-based.

## Where the data comes from

- Weekly export files with "Objective Quality" and "Threads" in the file name. One row = one job that a
  contributor (the **rater**) worked on and that an **auditor** reviewed.
- The row carries the rater's answers and the auditor's answers to the same set of questions. A **job** is
  one item reviewed; a **label** is one question of the form.
- Jobs nobody audited have no auditor and are not part of scoring.

## Step by step

1. Rows with an unreadable date, a missing job, rater or auditor, or a malformed ID are dropped. A row
   with a blank auditor is counted as "not audited" rather than as an error.
2. Rows where the rater's answers or the auditor's answers are empty are dropped.
3. If the same rater appears twice on the same job, only the last row is kept.
4. The eight rationale questions (the "why / what / where" rationale fields, original and unoriginal) are
   removed before scoring.
5. Each remaining question becomes one line: the rater's answer next to the auditor's answer. A question the
   auditor has but the rater does not is ignored; one the rater has but the auditor does not is treated as
   blank on the auditor side.
6. Correct or incorrect: the two answers must be identical, ignoring capital letters and spaces at the ends.
7. Not applicable: if either answer is blank, the question is considered not applicable and removed. It
   counts neither as right nor wrong.
8. Bait types (a multiple-choice question): both answers are split into their items. The credit available is
   the size of the larger list; the credit earned is the number of items both lists share. So "a, b, c" against
   "a, b" is worth 3 available and 2 earned.
9. Every other question is worth 1. No question has a custom weight.
10. The contributor score is the total credit earned divided by the total credit available over all their
    audited questions in the week. If nothing is available, there is no score.

This project has no per-job override and no precision/recall setup, so the "job score" is simply the same
credit ratio for that job.

## Worked example

Illustrative data only.

| Rater | Job | Question | Rater answer | Auditor answer | Available | Earned |
|---|---|---|---|---|---|---|
| 101 | J1 | Topic fit | Yes | yes | 1 | 1 |
| 101 | J1 | Bait types | a, b, c | a, b | 3 | 2 |
| 101 | J1 | Sub-reason | (blank) | (blank) | removed | removed |
| 101 | J2 | Topic fit | No | Yes | 1 | 0 |
| 101 | J2 | Tone | Neutral | neutral | 1 | 1 |
| 102 | J3 | Topic fit | Yes | Yes | 1 | 1 |
| 102 | J3 | Tone | Warm | Neutral | 1 | 0 |

- Rater 101: available 1 + 3 + 1 + 1 = 6; earned 1 + 2 + 0 + 1 = 4. Score 4 / 6 = **66.7%**.
- Rater 102: available 2; earned 1. Score 1 / 2 = **50.0%**.
- Market (project objective) containing both: earned 4 + 1 = 5; available 6 + 2 = 8. Score 5 / 8 = **62.5%**.
  Averaging the two contributor percentages would give 58.3%, which is wrong: totals are always added first.

## Headline metric and target

The score shown is **Accuracy**, the credit-based ratio above. Targets belong to a project objective (a
market), not to the project. A contributor is "above target" when their score is greater than or equal to
the target of their objective (a score exactly on target counts as above). If the objective has no target,
the answer is blank, not "no".

## Views you will see

- Per answer (question), per job, per contributor, per market / objective, per queue within a market,
  per segment, whole project (all segments).
- The same ladder is also available split by question (contributor, market, segment, project).
- Every view recomputes from the underlying answers: counts and credit are summed, percentages are
  never averaged, and "distinct" counts (distinct jobs, raters, auditors) cannot be added across rows.

## Good to know

- A weekly exclusion file (`_exclusion.csv`/`.xlsx`) in a week folder removes the listed raters (for example
  trainees) from that week.
- Blank-versus-blank is not a match; it is removed. A rater who left a question blank while the auditor
  answered it is also removed, not marked wrong.
- Free-text rationale fields are never scored, so raters are not penalised for how they word them.
- The partial credit for bait types means a contributor can earn a fraction of a question; the
  "correct answers" counter therefore may contain decimals.
