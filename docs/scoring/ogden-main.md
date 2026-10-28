# Centralized OOPS Ads (Ogden) — Main

| | |
|---|---|
| Codename | Ogden |
| Segment | Main |
| Status | Active |
| Methodology | Audits |
| Scoring basis | Audited answers; only the final recommendation question counts |
| Headline metric | Accuracy |
| Mercury Project ID | `a01Hs00001ocUa3IAE` |
| Pipeline Project ID | `a01Hs00001ocUa3IAE-0` |

## In one paragraph

A contributor looks at an ad and answers five questions, ending with a final recommendation (objectionable or benign). An auditor answers the same questions on the same ad. The score is the share of audited ads where the contributor's final recommendation falls on the same side as the auditor's. The other four questions are recorded and compared, but they have zero weight, so they never change the score.

## Where the data comes from

- Weekly CSV "queue export" with one row per ad. Each row holds the contributor's answers and the auditor's answers side by side, plus the status of the job.
- The **rater** is the contributor. The **auditor** is the person who re-did the ad. The export does not say who the auditor was, so a fixed stand-in ID is used and the number of auditors shown in the tables is not meaningful.
- A **job** is one ad. The five **labels** (questions) are: is it reviewable, inappropriate, misleading or scam, offensive or upsetting, and the final recommendation.

## Step by step

1. Only jobs with status "submitted" (fully audited) are kept.
2. Rows with an invalid date or a damaged ID are dropped. The "#" in front of contributor and job numbers is removed first.
3. Each question is compared separately:
   - **Reviewable**: contributor 1 means yes, 2 or 3 means no. The auditor says yes, language issue or rendering issue (the last two mean no). Correct when both sides land on yes/no alike.
   - **Inappropriate, misleading, offensive**: contributor 1/2/3 means not at all / somewhat / very. Correct only on an exact match with the auditor's word.
   - **Final recommendation**: contributor and auditor both give a number from 1 to 5. 1 or 2 means objectionable, 4 or 5 means benign. Correct when both are on the same side. The middle value 3 is deliberately not evaluated.
4. A question where either side is blank or outside its allowed values is dropped (not wrong, just not evaluated).
5. Weights: the final recommendation has weight 1, every other question has weight 0.
6. Score of a job = weighted correct divided by weighted total, which in practice is 1 or 0 on the final recommendation. A job whose final recommendation was not evaluated has no score.
7. Score of a contributor = jobs correct divided by jobs with a final recommendation.

No other special rules (no manual override, no consensus).

## Worked example

Illustrative data. Contributor R, four submitted jobs. The final recommendation is shown as contributor / auditor number.

| Job | Final recommendation | Same side? | Another question: misleading (contributor / auditor) | Counts toward score? |
|---|---|---|---|---|
| 1 | 5 / 4 (benign / benign) | Yes | very / not at all (wrong, weight 0) | Yes, correct |
| 2 | 1 / 4 (objectionable / benign) | No | somewhat / somewhat (right, weight 0) | Yes, incorrect |
| 3 | 2 / 1 (objectionable / objectionable) | Yes | not at all / not at all (right, weight 0) | Yes, correct |
| 4 | 3 / 4 (neutral, not evaluated) | not evaluated | very / very (right, weight 0) | No |

Contributor R: 2 correct out of 3 evaluated = **66.7%**. Job 4 is left out; job 1's wrong "misleading" answer does not hurt.

Market (project objective) with a second contributor S who has 1 correct out of 2: total 3 out of 5 = **60%**. The simple average of 66.7% and 50% would be 58.3%, so totals are pooled, never averaged.

## Headline metric and target

The score shown is **Accuracy**, i.e. the final-recommendation accuracy above. Each project objective (market) has its own target from the objective lookup. A contributor is "above target" when their score is greater than or equal to that target. With no target resolved, the answer is empty.

## Views you will see

- Per answer, per job, per contributor, per project objective / market, per segment, whole project (this project's segments are combined at the top level).
- Totals add up counts and divide at the end. Counts of distinct people, jobs or queues are not additive between levels.
- The contributor's rating queue is available in this segment.

## Good to know

- The counts of answers in the tables include the zero-weight questions, so they are about five times the number of scored jobs. Only the score ignores them.
- A job without a usable final recommendation still counts as a job worked on, but not in the score.
- Precision and recall are also shown for the yes/no style questions, for information only.
- A weekly `_exclusion` file removes listed contributors from that week (all projects).
- The sibling segment "Experimental" scores differently (all questions weigh 1); see its page.
