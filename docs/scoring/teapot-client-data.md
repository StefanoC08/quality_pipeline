# WG Search Measurement - Page Quality Eval — Client Data

| | |
|---|---|
| Codename | Teapot |
| Segment | Client Data |
| Status | Active |
| Methodology | Audits (done by the client's own auditors) |
| Scoring basis | Pass/fail of each client audit ("Audit Approved" vs "Audit Rejected") |
| Headline metric | Accuracy |
| Mercury Project ID | `a01TR00000hKP4qYAG` |
| Pipeline Project ID | `a01TR00000hKP4qYAG-1` |

## In one paragraph

The client audits our annotators' work itself and sends back Excel workbooks, one per market. Each audited task is either approved or rejected. A contributor's score is the share of their audited tasks that were approved. The market score comes from the workbook's own summary tab (approved audits divided by all audits), and bigger views add those counts and divide once, never averaging percentages.

## Where the data comes from

- Three Excel workbooks per week, one per market, named like `Search_Component_Page_Quality_EN_IN - Audit Data <dates>.xlsx`. The market ("EN-IN") is read from the file name.
- Tab ending in `qa_report`: one row per audit, with annotator, auditor, auditor organisation, task id, a quality score and an audit status (approved / rejected).
- Tab "Overview": already summed per auditor organisation and batch (total audits, audits passed).
- The "rater" is the annotator; the "auditor" is the client's auditor. A "job" is one audited task. One audit = one pass/fail = one label.
- Only audits by the client's auditor organisation ("facebook") count; both tabs are filtered the same way.

## Step by step

1. For each workbook, read the market from the file name and find its objective from that market. If several objectives share a market, the most recently modified wins; if none is found the row is marked UNMAPPED but keeps its market.
2. **Contributor view:** in the `qa_report` tab keep client-organisation rows, group by annotator. Jobs = number of audit rows; correct = rows with status "Audit Approved". Score = correct / jobs. The numeric quality score in the tab is not used.
3. **Objective view:** in the Overview tab keep client-organisation rows and add total audits and audits passed. Score = passed / total. The number of raters evaluated and raters above target come from counting annotators in the `qa_report` tab of the same workbook.
4. **Segment view:** add up the objective rows (all markets) and divide.
5. Special rules: none other than the organisation filter. Precision, recall and F1 are not computable (empty).

## Worked example

Illustrative data, not real. Market EN-IN, `qa_report` rows by the client's auditors:

| Annotator | Audits | Approved | Rejected |
|---|---|---|---|
| 301 | 5 | 4 | 1 |
| 302 | 3 | 1 | 2 |

- Scores: 301 = 4 / 5 = 80.0%; 302 = 1 / 3 = 33.3%.
- The Overview tab for EN-IN shows 8 audits, 5 passed: 5 / 8 = **62.5%**, matching 4 + 1 over 5 + 3. (Averaging 80% and 33.3% would give 56.7%, which is wrong.)
- Market EN-US (another workbook): Overview 40 audits, 36 passed = 90.0%.
- Segment = (5 + 36) / (8 + 40) = 41 / 48 = **85.4%**. The average of 62.5% and 90.0% would be 76.3%.
- With an illustrative target of 70% for EN-IN: 301 is above, 302 is not, so raters above target = 1 of 2 (50%).

## Headline metric and target

Score is **Accuracy**: the share of audited tasks that were approved. Targets are per project objective (market); if the objective has no target, the project-list target is used as a fallback. A contributor is "above target" when their score is greater than or equal to the target. No target at all gives an empty answer.

## Views you will see

- **Contributor**: per workbook (market) and annotator, from the audit rows.
- **Objective (= market)**: from the Overview tab, not recomputed from the contributor rows (they agree when the data is consistent).
- **Segment**: sums of the objectives; raters above target are summed from the objectives.
- **Project**: not written for this segment (see below). **Per-label** views are copies with an empty label (no label data); **stream** is the objective view with an empty queue.
- Distinct counts (jobs, auditors, contributors) are empty at the objective and segment views, because the Overview tab does not carry them.

## Good to know

- Teapot has two segments (Main and Client Data) with different scoring bases. The project-wide view is computed by the standard path from the Main segment's data only; the Client Data segment is not added to it.
- A weekly `_exclusion.csv` removes listed raters from the contributor view only; the Overview tab is pre-summed and still counts them (a warning is logged).
- A workbook that cannot be read, or whose file name has no market, is skipped with a warning; the other markets are still processed.
- If the `qa_report` tab is missing, the market's score still comes from Overview but the rater counts are left empty (never zero).
