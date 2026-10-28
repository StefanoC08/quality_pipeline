# Search Ads NPNC Relevance — UQD

| | |
|---|---|
| Codename | Santiago |
| Segment | UQD |
| Status | Active |
| Methodology | Multi-Review |
| Scoring basis | Agreement with the majority answer of the other reviewers |
| Headline metric | Accuracy |
| Mercury Project ID | `a01Hs00001ocUgEIAU` |
| Pipeline Project ID | `a01Hs00001ocUgEIAU-1` |

## In one paragraph

Each job is rated independently by several contributors and nobody audits them. For every question, the
answer given by a strict majority of the raters becomes the reference answer. A contributor scores a point
when their answer matches that reference. If there is no strict majority (a tie, or too few raters), the
question has no reference and counts for nobody. A contributor's score is the share of their questions that
matched the reference, among the questions that have a reference.

## Where the data comes from

- Weekly export files starting with `NPNC_` and containing "UQD" in the name. One row = one rating instance:
  one contributor (the **rater**) on one **job**, with all their answers (the **labels**, one per question).
- There is no auditor and no "correct" answer in the data; the reference is built from the raters themselves.
- The queue the rater worked in is kept for reporting (as the rating queue).

## Step by step

1. Rows with an unreadable date, or a missing or malformed job or rater ID, are dropped.
2. Rows with no answers, or answers that cannot be read, are dropped.
3. If a rater appears more than once on the same job, only the last row is kept.
4. Each row is turned into one line per question. No questions are excluded and no question has a custom
   weight, so every question is worth 1.
5. Minimum instances: any job with fewer than **2 different raters** is removed completely, before scoring.
   Old jobs sometimes reappear in a later week with a single new rating; they could never form a majority.
   (This runs after the weekly exclusion file, so a job left with one rater because a trainee was excluded
   is removed as well.)
6. Reference answer, per job and per question, counting each rater's answer once (including the rater being
   scored):
   - 1 answer: no reference.
   - 2 answers: there is a reference only if both are identical; if they differ, it is a tie and there is
     none.
   - 3 or more answers: the reference is the answer given by **more than half** of the raters. If no answer
     passes half (for example 2 vs 2, or 1-1-1), there is none.
7. A rater's answer is correct when it is exactly the reference answer, and incorrect otherwise. Matching is
   on the exact text.
8. A question without a reference stays visible in the detailed view but counts as 0 answers, so it affects
   nobody's score.
9. Contributor score = correct answers divided by answers that have a reference. If there are none, no score.

## Worked example

Illustrative data only. One question ("Relevance") per job.

| Job | Answers | Reference |
|---|---|---|
| J1 | A: Relevant, B: Relevant, C: Not relevant | Relevant (2 of 3 is more than 1.5) |
| J2 | A: Relevant, B: Not relevant | None (2 answers that differ) |
| J3 | A: Relevant, B: Relevant | Relevant (both agree) |
| J4 | A: Not relevant, B: Relevant, C: Relevant, D: Not relevant | None (2 vs 2, no majority) |
| J5 | C: Relevant (only rater) | Job removed (fewer than 2 raters) |

- Rater A: J1 correct, J3 correct. J2 and J4 have no reference. Score 2 / 2 = **100%** (4 jobs worked).
- Rater B: J1 correct, J3 correct. Score 2 / 2 = **100%**.
- Rater C: J1 incorrect. J4 has no reference; J5 is removed. Score 0 / 1 = **0%**.
- Rater D: only J4, no reference. **No score** (shown as blank).
- Market containing all four: correct 2 + 2 + 0 = 4 of 5 answers with a reference: **80%**. The average of
  the three contributor percentages (66.7%) would be wrong.

## Headline metric and target

The score is **Accuracy**: for this project, agreement with the majority as described above. Targets are set
per project objective (market). A contributor is "above target" when their score is greater than or equal to
the target (a score exactly on target counts). With no target, the result is blank, not "no". A contributor
with no score (like D) is blank as well.

## Views you will see

- Per answer, per job, per contributor, per market / objective, per queue within a market, per segment, whole
  project; plus the same views split by question.
- Totals are added from counts (answers, correct answers); percentages are never averaged. Distinct counts
  (jobs, raters) cannot be added across rows. Answers with no reference add 0 to both sides.

## Good to know

- A single extra instance of an old job is the typical cause of "disappearing" jobs: it is removed by the
  minimum-instances rule on purpose. If a stray and a fresh instance land in the same weekly file, the job
  stays and a reference can form.
- A tie never favours anybody: nobody is marked wrong when the group is split.
- A question a rater did not answer is treated as a blank answer, and it takes part in the majority like any
  other answer.
- A weekly exclusion file (`_exclusion.csv`/`.xlsx`) removes the listed raters, such as trainees, for that
  week.
