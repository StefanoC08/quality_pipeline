# Crawling Correctness-Media — Main

| | |
|---|---|
| Codename | Churchill Correctness - Media |
| Segment | Main |
| Status | Active |
| Methodology | Multi-Review (double review) |
| Scoring basis | Agreement between two reviewers, pre-computed by the client platform |
| Headline metric | Agreement |
| Mercury Project ID | `a01Hs00001q1a2VIAQ` |
| Pipeline Project ID | `a01Hs00001q1a2VIAQ-0` |

## In one paragraph

Each item (a "job") is checked by two reviewers. The client platform does not send us the answers: it sends ready-made percentages saying how often each reviewer agreed with the other reviewer, separately for nine questions (seven of which are used, see below). From these we build three scores: one per reviewer (contributor), one per project objective (PO, i.e. market), and one for the whole project. The contributor and PO scores come from the client's **daily reviewer files**; the project score comes from the client's **weekly overall file**. Because they come from different files, the PO and project numbers can differ a little, and this page explains why.

## Where the data comes from

Every week the client delivers a folder of files (`WE <date>`, covering Saturday to Friday). We read only two kinds of file:

| What we call it | File name starts with | What one line says | Used for |
|---|---|---|---|
| **Daily reviewer file** (one per day, so normally 7 per week) | `media_appen_rater_stats_prod_daily_` | For one reviewer on one day: how many jobs they reviewed, how many of those were also reviewed by a second person ("double-reviewed"), and the agreement percentage on each of the nine questions (seven used) | Contributor and PO scores |
| **Weekly overall file** (one per week, dated the Saturday after) | `media_appen_overall_stats_prod_weekly_` | For the whole project and the whole week: total double-reviewed jobs and the agreement percentage on each of the nine questions (seven used) | Project score |

All daily reviewer files found in the folder are used together. **Nobody checks that there are seven of them**: if some days are missing, the contributor and PO scores simply cover fewer days (see "Good to know").

The folder contains other files that we **do not use**. Their names contain `all_answers`, `raters_agreement`, `rater_disagreement`, `overall_stats_prod_daily` and `violating_content`. Two of them (`raters_agreement` and `rater_disagreement`) list every single answer on which the two reviewers agreed or disagreed. Counting those lines gives the exact agreement for each question, which can be slightly different from our numbers (see "Good to know").

The files contain nine questions: right product page, main image by content, main image by URL, media count, media by content, media by URL, images by content, videos when present, has main.

**Since 2026-11-18 the two "by URL" questions (main image by URL, media by URL) are excluded at the client's request.** They are ignored everywhere: they do not appear as labels and do not count in any score. Every score below is therefore calculated over the **seven** remaining questions.

## Step by step

**1. One weekly percentage per reviewer and per question.** The daily reviewer files give one percentage per day. We combine the days, giving more weight to the days on which the reviewer worked more:

> weekly % = (day 1 % × jobs on day 1 + day 2 % × jobs on day 2 + …) ÷ (jobs on day 1 + jobs on day 2 + …)

Days with no percentage (no double-reviewed job that day) are left out.

**2. The reviewer's job count.** We add up the double-reviewed jobs of all days.

**3. The reviewer's score.** The simple average of the seven weekly percentages:

> reviewer score = (sum of the seven weekly %) ÷ 7

**4. From percentages back to counts.** To combine reviewers fairly, we turn percentages back into numbers of jobs:

> jobs in agreement = reviewer score × double-reviewed jobs (rounded to a whole number)

The same is done per question:

> answers in agreement on a question = that question's weekly % × double-reviewed jobs (rounded)

**5. PO (market) score.** The reviewer's PO comes from their assignment. For each PO we add up the counts of its reviewers and divide once:

> PO score = (sum of jobs in agreement of its reviewers) ÷ (sum of double-reviewed jobs of its reviewers)

This is not the average of the reviewer percentages: someone who reviewed more jobs counts more.

**6. Project score.** Taken directly from the weekly overall file:

> project score = (sum of the seven % in the weekly file) ÷ 7

Per question, the project score is simply that question's % in the weekly file.

There are no special rules: no rubric, no manual override; the only excluded questions are the two "by URL" ones. Precision, recall and F1 cannot be calculated from these files and stay empty.

## Worked example

Illustrative data, not real.

**Step 1.** Reviewer A, question "right product page":

| Day | Jobs reviewed | Double-reviewed | "Right product page" % |
|---|---|---|---|
| Mon | 40 | 30 | 90% |
| Tue | 60 | 50 | 80% |

Weekly % = (90% × 40 + 80% × 60) ÷ (40 + 60) = 84 ÷ 100 = **84%**. Double-reviewed jobs = 30 + 50 = **80**.

**Step 3.** Suppose A's seven weekly percentages are 84, 90, 80, 95, 85, 90, 98 (sum 622).
Reviewer score A = 622 ÷ 7 = **88.9%**.

**Step 4.** Jobs in agreement for A = 88.9% × 80 = **71** of 80.

**Step 5.** Reviewer B, same market: 120 double-reviewed jobs, score 80.0%, so 96 jobs in agreement.
PO score = (71 + 96) ÷ (80 + 120) = 167 ÷ 200 = **83.5%**.
The plain average of 88.9% and 80.0% would be 84.4%: too high, because B reviewed more jobs.

Per question, "right product page": A 84% × 80 = 67; B 78% × 120 = 94. PO % = (67 + 94) ÷ 200 = **80.5%**.

**Target.** With an illustrative market target of 85%, A is above target and B is not: 1 reviewer out of 2, i.e. 50%.

## Headline metric and target

The score shown is **Agreement**: how often the two reviewers gave the same answer, averaged over the seven questions in use (the two "by URL" questions are excluded). Targets are set per project objective (market). A reviewer is "above target" when their score is equal to or higher than the target of their PO. If the PO has no target, the answer is empty, never "no".

## Views you will see

- **Contributor**, overall and per question: from the daily reviewer files (steps 1–4).
- **Project objective (market)**, overall and per question: adding up the counts of the reviewers in it (step 5).
- **Project**, overall and per question: from the weekly overall file (step 6). The target figures on the project line (how many reviewers are above target) are calculated from the reviewers, like for the PO.
- Distinct job counts are not available: these files do not identify individual jobs.

## Good to know

**The project score and the PO scores come from different files.** If you add up all reviewers you get a project-wide figure from the daily files; the project score instead comes from the weekly file. Normally they are within a fraction of a point. A larger gap usually means daily files are missing.

> Example (real, WE 2026.10.02). Only 2 of the 7 daily reviewer files were delivered (1 and 2 October).
> - Weekly overall file, whole week: 26,763 double-reviewed jobs, "media count" 97%.
> - Daily reviewer files, 2 days only: 13,234 double-reviewed jobs, "media count" 96.04%.
>
> The two numbers describe different periods. Before comparing them, check that the week folder has seven daily reviewer files.

A week with six files of **every** kind is a day on which the client did not produce data at all, not a missing delivery.

**Our per-question numbers are an estimate, not an exact count.** We only receive percentages, rounded to two decimals, so we rebuild the counts by assuming that every question was asked once on every double-reviewed job. For most questions that is close enough. It is not true for **"videos when present"**, which is asked only when the page has videos:

> Example (real, WE 2026.10.02), exact counts from the agreement/disagreement files:
> - "media count": 19,786 agreements out of 20,464 comparisons = 96.7%
> - "videos when present": 505 agreements out of **601** comparisons = **84.0%**
>
> Our estimate treats "videos when present" as if it had been asked on every double-reviewed job (13,234 on the two days available), and shows **96.7%**. The client's own weekly file says 84%, close to the exact count: the gap comes from the estimate, not from the missing days.

For the other questions the difference against the exact count is usually a fraction of a point, in either direction.

**The weekly file is rounded too.** It gives percentages with two decimals, so a value such as 96.69% arrives as 0.97 and is shown as 97.00%.

**Other rules:**

- A reviewer with no double-reviewed jobs in the week has no score.
- A weekly exclusion file (`_exclusion.csv`) removes the listed reviewers from the contributor and PO views. It does not change the project score, because the weekly file already includes them.
- A reviewer who cannot be linked to a PO is shown as UNMAPPED, with an empty market.
