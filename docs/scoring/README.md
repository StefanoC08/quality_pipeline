# How quality scores are calculated

One page per project. Each page explains, in plain language, where the data comes from, how a
contributor's score is built step by step, a worked example with numbers, and which metric and
target apply. The pages describe what the pipeline actually does today.

## Ideas shared by every project

- **Job, label, contributor.** A *job* is one piece of work done by one contributor; a *label* is one
  question or rubric item inside it; the *contributor* (rater) is the person being scored.
- **Totals are built from counts, never from averages of percentages.** Every level (contributor,
  market, segment, project) adds up "correct" and "scored" counts and divides once. Distinct counts
  (people, jobs) are recomputed at each level and are not the sum of the level below.
- **Headline score.** The `score` shown is the project's primary metric (accuracy, agreement, F1, ...).
  When a project's metric is blank or unrecognised, the accuracy rule applies.
- **Target and "above target".** Targets are set per project objective (market), not per project.
  A contributor is above target when score >= the target of their objective (equal counts). With no
  target the answer is empty, never "no".
- **Weekly exclusion file.** A file named like `_exclusion.csv` in a weekly raw folder removes the listed
  trainees from that week.
- **Consensus projects (multi-review).** A reference answer exists only when enough reviewers agree
  (the exact rule is stated on each page); questions without a reference are left out of everyone's score.

Example numbers on the pages are illustrative, not real contributors or targets.

## Projects

| Project | Status | Scoring basis | Headline metric |
|---|---|---|---|
| [FB Ads comment content understanding — Main](allamanda-main.md) | Active | Auditor's overall score per job (manual score) | Accuracy |
| [Promotional Ads Coupon Accuracy — Main](baikal-main.md) | Active | Auditor-approved jobs (Approved tag) | Accuracy |
| [Background Generation Safety and Ads Escalation — Main](baneberry-main.md) | Active | Auditor-approved jobs (Approved tag) | Accuracy |
| [Falcon Community Notes — Main](bay-main.md) | Active | Overall audit verdict per job (pass / fail) | Accuracy |
| [Objective Quality for Threads — Default](calathea-default.md) | Active | Audited answers (each answer checked by an auditor), weighted | Accuracy |
| [Falcon Affiliates Video Product Relevance Labeling — Main](chive-main.md) | Active | Auditor-approved jobs (Approved tag) | Accuracy |
| [Crawling Correctness-Media — Main](churchill-correctness-media-main.md) | Active | Agreement between two reviewers, pre-computed by the client platform | Agreement |
| [Crawling-Interactive Annotation-Media — Main](churchill-ia-media-main.md) | Active | Auditor's "job successful" verdict per job | Accuracy |
| [Crawling-Interactive Annotation-Variants — Main](churchill-ia-variants-main.md) | Active | Auditor's "job successful" verdict per job | Accuracy |
| [Crawling Correctness-Price and Availability — Main](churchill-price-and-availability-main.md) | Active | Agreement between two reviewers, pre-computed by the client platform | Agreement |
| [Crawling Structured Description — Main](churchill-structured-main.md) | Active | Audit results per annotator, pre-computed by the client platform | Agreement (in practice: share of audited jobs with every label correct) |
| [IG Off-Topic Relevance Ads PAE (Conness) — Main](conness-main.md) | Active | Audited answers (a reviewer re-checks the contributor's answer on each ad) | Accuracy |
| [PDP Extraction from Collections — Main](evergreen-main.md) | Active | Auditor-approved jobs (Approved tag) | Accuracy |
| [LLM for Ad Classification — Main](lantana-main.md) | Active | Auditor-approved jobs (Approved tag) | Accuracy |
| [Falcon MRS Media Foundations — Halo](mahogany-halo.md) | Active | Auditor-approved jobs (Approved tag) | Accuracy |
| [Falcon MF Audio (Melody) — Main](melody-main.md) | Active | Agreement with the group's consensus, counted per job | Agreement |
| [Marketplace Search Ads — UQD](montecito-uqd.md) | Active | Agreement with the majority answer of the other reviewers | Accuracy |
| [Marketplace Contextual Ads — Contributor NewGL](murray-contributor-newgl.md) | Active | Auditor's overall score per job (manual score) | Accuracy |
| [Marketplace Contextual Ads — Contributor OldGL](murray-contributor-oldgl.md) | Active | Auditor's overall score per job (manual score) | Accuracy |
| [Centralized OOPS Ads (Ogden) — Experimental](ogden-experimental.md) | Active | Audited answers; every question counts equally | Accuracy |
| [Centralized OOPS Ads (Ogden) — Main](ogden-main.md) | Active | Audited answers; only the final recommendation question counts | Accuracy |
| [GenAds Uncropping — Main](periwinkle-main.md) | Active | Auditor-approved jobs (Approved tag) | Agreement (calculated like Accuracy, see below) |
| [IG Branded Content — Main](rincon-main.md) | Active | Auditor-approved jobs (Approved tag) | Accuracy |
| [Search Ads NPNC Relevance — UQD](santiago-uqd.md) | Active | Agreement with the majority answer of the other reviewers | Accuracy |
| [Shop Ads -Shipping and Returns - Website Labeling — Main](sedum-main.md) | Active | Auditor-approved jobs (Approved tag) | Accuracy |
| [Falcon MGenAI - Text Overlay Replacement Training Standalone — Main](snapdragon-main.md) | Active | Auditor-approved jobs (Approved tag) | Accuracy |
| [Restricted Topics Classification V4 3PD — Main](stonecoal-v4-3pd-main.md) | Active | Right/wrong classification against the auditor-corrected answer (pre-computed in the source workbook) | Accuracy |
| [WG Search Measurement - Page Quality Eval — Client Data](teapot-client-data.md) | Active | Pass/fail of each client audit ("Audit Approved" vs "Audit Rejected") | Accuracy |
| [WG Search Measurement - Page Quality Eval — Main](teapot-main.md) | Active | Pass/fail of each audited task, taken from the audit status | Accuracy |
| [Falcon UCI FB v2 (Uolo) — Main](uolo-main.md) | Active | Audited decisions, scored with precision, recall and F1 | F1-Score |
| [MGenAI Video Expansion — Main](verbena-main.md) | Active | Auditor-approved jobs (Approved tag) | Accuracy |
| [Falcon Whatsapp External Ratings (Waxmallow) — Main](waxmallow-main.md) | Active | Each rating is compared with a reference ("gold") score | Accuracy (pass rate) |
| [Falcon Whatsapp External Ratings (Waxmallow) — QF](waxmallow-qf.md) | Blocked - Issue | Each rating is compared with a reference ("gold") score | Accuracy (pass rate) |
