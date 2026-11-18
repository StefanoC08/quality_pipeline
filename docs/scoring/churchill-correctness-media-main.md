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

Each item (a "job") is checked by two reviewers. The client platform does not send us the answers: it sends ready-made percentages saying how often each reviewer agreed with the other reviewer, separately for nine questions (seven of which are used, see below). From these we build three scores: one per reviewer (contributor), one per market, and one for the whole project. The contributor score comes from the client's **daily reviewer files**; the market and project scores both come from the client's **weekly overall file**. The project has **a single market (EN-PH)**, so the market score and the project score are the same number. Because the contributor and market scores come from different files, adding up the reviewers does not give exactly the market score, and this page explains why.

## Where the data comes from

Every week the client delivers a folder of files (`WE <date>`, covering Saturday to Friday). We read only two kinds of file:

| What we call it | File name starts with | What one line says | Used for |
|---|---|---|---|
| **Daily reviewer file** (one per day, so normally 7 per week) | `media_appen_rater_stats_prod_daily_` | For one reviewer on one day: how many jobs they reviewed, how many of those were also reviewed by a second person ("double-reviewed"), and the agreement percentage on each of the nine questions (seven used) | Contributor scores; on the market line, the number of active reviewers and the above-target figures |
| **Weekly overall file** (one per week, dated the Saturday after) | `media_appen_overall_stats_prod_weekly_` | For the whole project and the whole week: total double-reviewed jobs and the agreement percentage on each of the nine questions (seven used) | Market and project scores |

All daily reviewer files found in the folder are used together. **Nobody checks that there are seven of them**: if some days are missing, the contributor scores simply cover fewer days (see "Good to know").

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

**4. From percentages back to counts.** We also turn the reviewer's percentages back into numbers of jobs:

> jobs in agreement = reviewer score × double-reviewed jobs (rounded to a whole number)

The same is done per question:

> answers in agreement on a question = that question's weekly % × double-reviewed jobs (rounded)

**5. The reviewer's market.** Each reviewer is linked to a market through the Falcon roster. This project expects **one market only, EN-PH** (the project's queues and all its reviewers are EN-PH).

**6. Market and project score.** Taken directly from the weekly overall file, **not** added up from the reviewers:

> market score = project score = (sum of the seven % in the weekly file) ÷ 7

Per question, the market and project scores are simply that question's % in the weekly file. The double-reviewed job count is the weekly file's too.

Only two things on the market line are calculated from the reviewers, because the weekly file has no per-reviewer breakdown: the **number of active reviewers** and the **above-target figures** (how many reviewers are at or above the market target, out of how many).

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

**Step 6.** Suppose the weekly overall file has 27,000 double-reviewed jobs and these seven percentages: 93, 97, 96, 93, 94, 84, 99 (sum 656).
Market score = project score = 656 ÷ 7 = **93.7%**, on 27,000 jobs. Per question, "right product page" is **93%** at both levels.
The reviewers' own scores (88.9% for A, and so on) do not enter this figure.

**Target.** Reviewer B, same market, scores 80.0%. With an illustrative market target of 85%, A is above target and B is not: on the market line, 1 reviewer out of 2, i.e. 50%. The market score itself (93.7%) is compared with the same target.

## Headline metric and target

The score shown is **Agreement**: how often the two reviewers gave the same answer, averaged over the seven questions in use (the two "by URL" questions are excluded). Targets are set per market. A reviewer is "above target" when their score is equal to or higher than the target of their market. If the market has no target, the answer is empty, never "no".

## Views you will see

- **Contributor**, overall and per question: from the daily reviewer files (steps 1–4).
- **Market** (and the segment and queue views, which for this project are the same population), overall and per question: from the weekly overall file (step 6). Active reviewers and above-target figures come from the reviewers.
- **Project**, overall and per question: from the weekly overall file (step 6), the same numbers as the market. The above-target figures are again calculated from the reviewers.
- Distinct job counts are not available: these files do not identify individual jobs.

## Good to know

**The contributor scores and the market/project score come from different files.** If you add up all reviewers you get a figure from the daily files; the market and project scores instead come from the weekly file. Normally they are within a fraction of a point. A larger gap usually means daily files are missing.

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

**Only one market is expected.** If in some week a reviewer resolves to a different market, or to no market at all (UNMAPPED), the weekly total can no longer be given to one market. For that week the market line falls back to adding up the reviewers (as in step 4), the pipeline log shows a warning, and the market score no longer equals the project score. This is an anomaly to investigate (usually the Falcon roster), not a normal state. It last happened up to WE 2026-08-28, when 2–5 reviewers per week were UNMAPPED. Those weeks were not reprocessed.

**Other rules:**

- A reviewer with no double-reviewed jobs in the week has no score.
- A weekly exclusion file (`_exclusion.csv`) removes the listed reviewers from the contributor view and from the market line's reviewer counts. It does not change the market or project score, because the weekly file already includes them.
- A reviewer who cannot be linked to a market is shown as UNMAPPED, with an empty market (see "Only one market is expected").
