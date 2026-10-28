# Centralized OOPS Ads (Ogden) — Experimental

| | |
|---|---|
| Codename | Ogden |
| Segment | Experimental |
| Status | Active |
| Methodology | Audits |
| Scoring basis | Audited answers; every question counts equally |
| Headline metric | Accuracy |
| Mercury Project ID | `a01Hs00001ocUa3IAE` |
| Pipeline Project ID | `a01Hs00001ocUa3IAE-1` |

## In one paragraph

Same kind of task as the Main segment (rate an ad, then an auditor rates it again), but the questions are different and **all of them count**. Each question is first reduced to two sides, "objectionable" or "benign", and the contributor is correct when they land on the same side as the auditor. The score is the number of correct questions divided by the number of evaluated questions. A job with more evaluated questions therefore weighs more than one with fewer.

## Where the data comes from

- Weekly CSV "queue export", one row per ad, with the contributor's and the auditor's answers side by side.
- The **rater** is the contributor. The **auditor** is not identified in the export (a fixed stand-in ID is used), so the number of auditors in the tables is not meaningful.
- Current exports include the contributor's rating-queue name (currently `[Centralised OOPS] [US Ads] [v2]`); older export versions may not. It is retained separately from `jobTitle`, which is the market-specific audit queue where the audit occurred. The source does not provide a rating-queue ID; the pipeline fills one only when its queue lookup can resolve the name. When an older file has no queue name, the field remains empty.
- A **job** is one ad. The **labels** (questions) are: reviewable, misleading, offensive, conflicts with personal beliefs, trustworthy, and the final recommendation.
- The auditor's form comes in two variants (an A/B test). Variant A asks about trustworthiness and conflict with beliefs; variant B does not. Both ask about offensiveness, in a differently named field.

## Step by step

1. Only "submitted" (fully audited) jobs are kept.
2. Rows with an invalid date or a damaged ID are dropped (the "#" before numbers is removed first).
3. Each question is compared:
   - **Reviewable**: yes/no on both sides (contributor 1 = yes, otherwise no; the auditor's language or rendering issue = no).
   - **Misleading, offensive, conflicts with beliefs, trustworthy**: the contributor gives 1 to 5, where 1 or 2 means objectionable and 4 or 5 means benign. The auditor gives words ("a great deal" / "a lot" = objectionable; "not much" / "not at all" = benign; for trust, "not at all" / "not that" trustworthy = objectionable; "very" / "extremely" trustworthy = benign). Correct when both sides are on the same side.
   - **Final recommendation**: numbers 1 to 5 on both sides, same grouping.
4. The middle answers are not evaluated: contributor 3, the auditor's "a moderate amount" and "moderately trustworthy". The question is simply dropped for that job.
5. A question the auditor was never asked (the other form variant) is also dropped for that job.
6. Every evaluated question has weight 1.
7. Score of a job = correct questions / evaluated questions. Score of a contributor = all correct questions / all evaluated questions of the week.

No manual override and no consensus.

## Worked example

Illustrative data. Contributor R, two jobs.

| Job | Question | Contributor | Auditor | Result |
|---|---|---|---|---|
| A (variant A) | Reviewable | yes | yes | correct |
| A | Misleading | 4 (benign) | not much (benign) | correct |
| A | Offensive | 2 (objectionable) | a lot (objectionable) | correct |
| A | Conflicts with beliefs | 5 (benign) | a lot (objectionable) | **wrong** |
| A | Trustworthy | 1 (objectionable) | not that trustworthy (objectionable) | correct |
| A | Final recommendation | 2 (objectionable) | 1 (objectionable) | correct |
| B (variant B) | Reviewable | yes | yes | correct |
| B | Misleading | 1 (objectionable) | not at all (benign) | **wrong** |
| B | Offensive | 3 (middle) | any | not evaluated |
| B | Conflicts with beliefs / Trustworthy | any | not asked | not evaluated |
| B | Final recommendation | 4 (benign) | 5 (benign) | correct |

Job A: 5 correct out of 6 = 83.3%. Job B: 2 correct out of 3 = 66.7%.
Contributor R: (5 + 2) / (6 + 3) = 7 / 9 = **77.8%**. The average of the two job scores would be 75%, which is not what is shown.

## Headline metric and target

The score shown is **Accuracy** as defined above. Each project objective (market) has its own target from the objective lookup. A contributor is "above target" when their score is greater than or equal to the target. When no target is resolved, the answer is empty.

## Views you will see

- Per answer, per job, per contributor, per project objective / market, per segment, whole project (Main and Experimental combined).
- Market and higher totals sum correct and evaluated questions, then divide. Never an average of percentages. Distinct counts are not additive.
- This segment carries the contributor's rating-queue name. The current queue is shared by its markets, so the name alone does not identify a market; market attribution still follows project-objective resolution.

## Good to know

- Jobs on the shorter form variant, or with many middle answers, have fewer evaluated questions and so carry less weight in the contributor's score.
- The scores of Main and Experimental are not comparable: Main scores only the final recommendation.
- A weekly `_exclusion` file removes listed contributors from that week (all projects).
