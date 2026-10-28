# Falcon MF Audio (Melody) — Main

| | |
|---|---|
| Codename | Melody |
| Segment | Main |
| Status | Active |
| Methodology | Multi-Review Ordinal (several raters judge the same job, no auditor) |
| Scoring basis | Agreement with the group's consensus, counted per job |
| Headline metric | Agreement |
| Mercury Project ID | `a01iM0000038A0TQAU` |
| Pipeline Project ID | `a01iM0000038A0TQAU-0` |

## In one paragraph

Several contributors listen to the same audio clip and answer the same questions. There is no reviewer: the "right answer" for each question is the consensus of the contributors themselves. For each question the most common answer wins (a tie is broken by picking the tied answer closest to the middle of all answers). A contributor "agrees" on a job only if **every** question of that job agrees with the consensus; one miss fails the whole job. The score is the share of jobs where the contributor agreed.

## Where the data comes from

- Weekly Excel export of the rating tool. If the workbook has several tabs, the tab whose name contains "prod" is used (exactly one is allowed, otherwise the file fails).
- One row is one contributor's response to one clip. The answers are stored inside one cell of the row.
- The **rater** is the contributor. There is **no auditor**.
- A **job** is one audio clip. It has two **labels** (questions):
  - Audio quality: Poor, Fair, Good, Excellent (treated as steps 1, 2, 3, 4).
  - One human speaker: Yes or No.
- A third field, "audio reviewable", is not a question. It only says whether the contributor could review the clip.

## Step by step

1. The export repeats each response once per day-partition, so duplicate responses are removed first.
2. Rows with an invalid date, a damaged ID, or an unreadable answer cell are dropped.
3. If the contributor said the audio was **not reviewable**, that contributor's row is dropped. Other contributors on the same clip keep their rows.
4. Blank answers and answers outside the allowed words are dropped and counted.
5. **Consensus per question** (rule "plurality, ties broken by the median"):
   - You need at least 2 responses for the question, otherwise there is no consensus.
   - The answer given by the most contributors wins.
   - If two or more answers tie for first, take the middle value of all the numeric answers and pick the tied answer closest to it. If still equal, the lower step wins.
   - Yes/No has no middle value, so a tie there means **no consensus**.
6. **Agreement per question**: audio quality agrees if the contributor is the same step as the consensus or one step away (Good vs Excellent agrees; Fair vs Excellent does not). Yes/No must match exactly.
7. **Agreement per job** (the project's "job" unit): the contributor gets 1 for the job if every question agrees, 0 if any one does not. If any of the contributor's questions in that job has no consensus, the job is **not scorable**: it counts for neither correct nor total.
8. Contributor score = jobs agreed divided by scorable jobs.

No minimum number of raters per job is configured beyond the 2 needed for a consensus.

## Worked example

Illustrative data. Four contributors (A, B, C, D) answered two clips. Audio quality is shown as the step number.

| Clip | Question | A | B | C | D | Consensus |
|---|---|---|---|---|---|---|
| 101 | Audio quality | 3 | 3 | 2 | 4 | 3 (two votes, unique top) |
| 101 | One human speaker | Yes | Yes | Yes | No | Yes |
| 102 | Audio quality | 3 | 4 | 1 | 2 | 2 (see below) |
| 102 | One human speaker | Yes | No | Yes | No | none (2 vs 2) |

Clip 102, audio quality: all four answers have one vote, so they tie. The middle of 1, 2, 3, 4 is 2.5. Answers 2 and 3 are both 0.5 away, so the lower one, 2, wins.

Clip 101: A, B and C agree on everything (C's 2 is one step from 3). D's audio answer 4 is fine, but D said No to the speaker question, so D fails the job.
Clip 102: the speaker question has no consensus, so the clip is not scorable for anyone. The audio question is still judged: A and C and D are within one step of 2, B (4) is not.

| Contributor | Scorable jobs | Jobs agreed | Score |
|---|---|---|---|
| A | 1 | 1 | 100% |
| B | 1 | 1 | 100% |
| C | 1 | 1 | 100% |
| D | 1 | 0 | 0% |

Market (all four): 3 agreed out of 4 scorable = **75%**. The question-by-question view of the same data would give 10 agreements out of 12 judged questions (83.3%). The headline uses the job view, so 75% is what is shown.

## Headline metric and target

The score shown is **Agreement**, measured per job as above. Each project objective (market) has its own target from the objective lookup. A contributor is "above target" when their score is greater than or equal to the target. With no target, the answer is empty. The tables also carry exact agreement (same answer as the consensus) and relative agreement (exactly one step off), which are for information only.

## Views you will see

- Per question and per job, per contributor, per project objective / market, per segment, whole project.
- Each contributor's work on a clip is one "job" here, so a clip answered by four contributors adds four jobs to the market total.
- Totals always sum counts (agreed jobs and scorable jobs), never average percentages.
- A second family of views is per question and always works question by question, ignoring the job rule.

## Good to know

- Not-scorable jobs: when a clip has a question with no consensus, the whole clip is left out of the job score.
- The contributor's own answer is part of the vote that makes the consensus.
- A weekly `_exclusion` file removes listed contributors from that week (all projects).
- Audio-quality agreement allows one step of tolerance; this is built in and not configurable per project.
