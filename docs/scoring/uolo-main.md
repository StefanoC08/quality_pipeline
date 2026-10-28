# Falcon UCI FB v2 (Uolo) — Main

| | |
|---|---|
| Codename | Uolo |
| Segment | Main |
| Status | Active |
| Methodology | Audits |
| Scoring basis | Audited decisions, scored with precision, recall and F1 |
| Headline metric | F1-Score |
| Mercury Project ID | `a01Hs00001ocUabIAE` |
| Pipeline Project ID | `a01Hs00001ocUabIAE-0` |

## In one paragraph

A contributor decides whether each item contains misinformation, and an auditor gives a final decision on the same item. Each pair of decisions is sorted into one of four boxes: caught misinformation (true positive), false alarm (false positive), missed misinformation (false negative) or correctly left alone (true negative). The score shown is **F1**, which balances how trustworthy the contributor's "misinformation" calls are (precision) against how much real misinformation they caught (recall). Plain accuracy is also available but is not the headline.

## Where the data comes from

- Weekly CSV export from the QF tool, one row per item decided by a contributor and audited.
- The **rater** is the contributor; the **auditor** is the person who made the final decision. A **job** is one item. There is one **label** (question): "misinformation".
- "Positive" always means the decision "misinfo".

## Step by step

1. Rows with an invalid date or a damaged contributor or job ID are dropped (stray quote marks in IDs are cleaned first).
2. Both decisions are tidied (spaces, capitals) and older wording from before mid-2026 is translated to the current words: misinfo, not misinfo, unclear.
3. Items where **either** side says "unclear" are dropped: there is no usable truth to compare with. Items with any other unknown wording are dropped and counted too.
4. Items with no auditor ID are left out when the score tables are built.
5. Each remaining item goes into one box:
   - Contributor misinfo, auditor misinfo: **true positive (TP)**.
   - Contributor misinfo, auditor not misinfo: **false positive (FP)**.
   - Contributor not misinfo, auditor misinfo: **false negative (FN)**.
   - Both not misinfo: **true negative (TN)**.
6. If the same job, contributor and question appear twice, the first row is kept.
7. The contributor's totals of TP, FP, FN, TN are summed for the week and then:
   - Precision = TP / (TP + FP). "When they said misinfo, how often were they right?"
   - Recall = TP / (TP + FN). "Of the real misinfo, how much did they catch?"
   - **F1 = 2 × TP / (2 × TP + FP + FN)**, the same as the harmonic mean of precision and recall.
   - Accuracy = (TP + TN) / all items, for reference.
   True negatives do not enter precision, recall or F1.

No manual override, no consensus, no weights.

## Worked example

Illustrative data. Decisions are contributor / auditor.

| Item | Contributor | Auditor | Box |
|---|---|---|---|
| 1 (R1) | misinfo | misinfo | TP |
| 2 (R1) | misinfo | misinfo | TP |
| 3 (R1) | misinfo | not misinfo | FP |
| 4 (R1) | not misinfo | not misinfo | TN |
| 5 (R1) | unclear | misinfo | dropped |
| 6 (R2) | not misinfo | misinfo | FN |
| 7 (R2) | not misinfo | misinfo | FN |
| 8 (R2) | misinfo | misinfo | TP |
| 9 (R2) | not misinfo | not misinfo | TN |

**R1**: TP 2, FP 1, FN 0, TN 1. Precision 2/3 = 66.7%. Recall 2/2 = 100%. F1 = 4 / (4 + 1 + 0) = **80%**. Accuracy would be 3/4 = 75%.
**R2**: TP 1, FP 0, FN 2, TN 1. Precision 1/1 = 100%. Recall 1/3 = 33.3%. F1 = 2 / (2 + 0 + 2) = **50%**. Accuracy would be 2/4 = 50%.
**Market (both)**: TP 3, FP 1, FN 2, TN 2. Precision 3/4 = 75%. Recall 3/5 = 60%. F1 = 6 / (6 + 1 + 2) = 6/9 = **66.7%**. The average of 80% and 50% (65%) is not used: the boxes are added up first.

## Headline metric and target

The score shown is **F1-Score**. Each project objective (market) has its own target from the objective lookup. A contributor is "above target" when their F1 is greater than or equal to the target. If no target exists, the answer is empty. If a contributor has no "misinfo" call and no "misinfo" audit at all (only true negatives), F1 cannot be computed and is empty, not 100%, so they are also neither above nor below target.

## Views you will see

- Per answer, per job, per contributor, per project objective / market, per segment, whole project.
- Every level gets its own precision, recall and F1 from the **added-up boxes**, never from averaging the lower levels' percentages. Distinct counts are not additive.
- At the per-job and per-answer views, F1 is computed on a single item, so it is only 0%, 100% or empty.

## Good to know

- A contributor who rarely says "misinfo" can have good precision but poor recall; F1 punishes both.
- "Unclear" decisions, from either side, disappear entirely from the numbers.
- Accuracy is available next to F1 in the contributor and market views.
- A weekly `_exclusion` file removes listed contributors from that week (all projects).
