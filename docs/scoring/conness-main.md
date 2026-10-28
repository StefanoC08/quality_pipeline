# IG Off-Topic Relevance Ads PAE (Conness) — Main

| | |
|---|---|
| Codename | Conness |
| Segment | Main |
| Status | Active |
| Methodology | Spot-check |
| Scoring basis | Audited answers (a reviewer re-checks the contributor's answer on each ad) |
| Headline metric | Accuracy |
| Mercury Project ID | `a01Hs00001ocUa8IAE` |
| Pipeline Project ID | `a01Hs00001ocUa8IAE-0` |

## In one paragraph

A contributor rates how relevant an ad is to the product page it was shown on. A reviewer then re-checks a sample of those ratings. The score is the share of reviewed ads where the contributor's relevance rating matched the reviewer's final rating. Only the relevance rating counts toward the score. The "reason why I could not decide" question is recorded but carries no weight. There is no manual job-level override: the score is simply correct relevance ratings divided by reviewed relevance ratings.

## Where the data comes from

- Weekly Excel export from the ADAP tool, one file per week (file name starts with "Conness" and contains "ADAP").
- One row is one ad ("job") rated by one contributor and then reviewed by one reviewer.
- The **rater** is the contributor who rated the ad. The **auditor** is the reviewer who checked it.
- Each job produces two "labels" (questions): the relevance rating, and the reason given when the contributor could not decide.

## Step by step

1. Rows with an invalid date are dropped.
2. Only rows where the reviewer confirmed the ad loaded and could be reviewed are kept. Everything else is ignored.
3. Rows with no reviewer ID (never reviewed) are dropped. If a whole file has no reviewed rows, the file fails with a "no audited rows" error instead of producing an empty week.
4. IDs that are damaged (for example turned into scientific notation by Excel) are dropped and counted separately.
5. The contributor's rating is translated into readable words: Not Related, Somewhat Related, Relevant, or Cannot Decide.
6. The reviewer's final rating is worked out like this: if the reviewer agreed with the contributor, the final rating is the contributor's rating; if not, it is the reviewer's own choice.
7. The relevance rating is **correct** when the contributor's rating equals the reviewer's final rating, word for word. There is no partial credit and no tolerance.
8. The reason question is always marked correct and has weight zero, so it never changes a score.
9. If the same job, contributor and question appear twice, only the first row is kept.
10. Score of a job = 1 if its relevance rating is correct, 0 if not. Score of a contributor = correct ratings divided by reviewed ratings in the week.

Special rules for this project: none beyond the zero weight on the reason question.

## Worked example

Illustrative data, not real.

| Job | Contributor | Contributor rating | Reviewer final rating | Relevance correct? |
|---|---|---|---|---|
| 1 | X | Relevant | Relevant | Yes |
| 2 | X | Somewhat Related | Relevant | No |
| 3 | X | Not Related | Not Related | Yes |
| 4 | X | Cannot Decide | Cannot Decide | Yes |
| 5 | Y | Relevant | Relevant | Yes |
| 6 | Y | Relevant | Not Related | No |

Contributor X: 3 correct out of 4 reviewed = 75%.
Contributor Y: 1 correct out of 2 = 50%.

Market (project objective) containing both: 4 correct out of 6 = **66.7%**. This is not the average of 75% and 50% (62.5%), because X has more reviewed ads and counts for more.

## Headline metric and target

The score shown is **Accuracy**: the share of reviewed relevance ratings that were correct. Each project objective (market) has its own target, taken from the objective lookup. A contributor is "above target" when their score is greater than or equal to the target of their objective. If no target exists for the objective, "above target" is left empty, not "no".

## Views you will see

- Per answer, per job, per contributor: the detailed views.
- Per project objective / market: sums the correct and reviewed counts of its contributors, then divides.
- Per segment and whole project: same, always summing counts. Never an average of percentages. Counts of distinct people or jobs at a higher level are not simple sums of the lower levels.

## Good to know

- The number of "answers" in the tables is about twice the number of scored ratings, because the zero-weight reason question is also listed. Its score is empty by design.
- A week's `_exclusion` file, if present, removes the listed contributors from that week (applies to all projects).
- Rows without a reviewer are not counted anywhere, so volumes reflect reviewed ads only.
- If the reviewer disagreed but left no alternative choice, the contributor's rating is compared against an empty value and counts as incorrect.
