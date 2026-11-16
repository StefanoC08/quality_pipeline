# Falcon MF Audio (Melody) — Main

| | |
|---|---|
| Codename | Melody |
| Segment | Main |
| Status | Active |
| Methodology | Multi-Review Ordinal (several raters judge the same clip, no auditor) |
| Scoring basis | Agreement with the group's consensus, counted per rating (dimension by dimension) |
| Headline metric | Agreement |
| Mercury Project ID | `a01iM0000038A0TQAU` |
| Pipeline Project ID | `a01iM0000038A0TQAU-0` |

> **Reference**: since 2026-11-16 the scoring mirrors the PM team's own *MF Audio Production
> Workbook* ("How to Use" tab, v8+ Multi-Queue). Validated on WE 10/09–11/06: weekly volumes
> match the workbook exactly and the weekly agreement is within ±0.4 pt (WE 11/06: 94.8% both).
> Before that date the pipeline scored a job only when *both* audio quality and the speaker
> question agreed, ignored the "Bad" rating and the Noisy workflows, and dated the old exports
> by their snapshot date — which put the same cumulative data in WE 10/23, 10/30 and 11/06.

## In one paragraph

Several contributors listen to the same audio clip and rate it. There is no reviewer: the
"right answer" for each rated dimension is the consensus of the contributors themselves. For
each dimension the most common rating wins (a tie is broken by picking the tied rating closest
to the median of all ratings). A rating "agrees" when it is the consensus or one step away from
it. Clean audio has one dimension (audio quality); Noisy audio has three (NMOS, SMOS, OMOS) and
its agreement is the average of the three. Every rating counts once in the totals, whatever
the workflow.

## Where the data comes from

- HALO/SRT exports dropped in the weekly raw folder (`Melody_*.xlsx`). Every tab is read
  except training tabs (name containing "train"); a workbook may carry one tab per queue, or
  the same queue twice (e.g. "Clean" and "Clean 115"): duplicates are removed by response id.
- One row is one contributor's response to one clip; the answers are stored in the `payload`
  cell.
- Workflows (column `queue_name`): Clean = `clean_prod`, `spk_clean_prod`; Noisy =
  `noisy_prod`, `video_vion_noisy_prod`. The workflow of a row is recognised from the
  dimensions in its payload.
- The **rater** is the contributor's SRT id (`srt_annotator_id` in the old exports,
  `srt_user_id` in the new ones). Tabs that only carry the HALO `annotator_id` are mapped to the
  SRT id through the HALO/SRT pairs found in any of the project's raw files; a rater never seen
  with an SRT id is dropped (counter `skipped_unmapped_halo_rater`). Blank `srt_job_id` values
  are recovered the same way from `halo_job_id`.
- **Rating date**: `submitted_pt` (the day the rating was submitted, PT) when present. The old
  exports (until ~10/26) only have `ds`, which is a *cumulative snapshot* date (each day repeats
  every response seen so far): the rating date is then the **first** `ds` at which the response
  appears in any of the project's raw files. The earliest snapshot available is 10/04, so the
  workbook's WE 10/02 ratings land in WE 10/09 here.
- **Week**: each file keeps only the ratings of its own folder's week (Saturday–Friday). The
  same cumulative file can therefore be dropped in several week folders (the PM team does so),
  and overlapping files in one folder collapse in the consensus step's (job, rater, dimension)
  de-duplication.

## Step by step

1. Duplicate responses (same response id, from repeated snapshots or duplicated tabs) are removed.
2. Ratings outside the folder's week are left out (counter `skipped_outside_reporting_week`).
3. Rows with a damaged id or an unreadable answer cell are dropped.
4. If the contributor did not answer "Yes" to *audio reviewable* (content unavailable, foreign
   language, …), that contributor's row is dropped; the others on the same clip keep theirs.
5. Each dimension is read on the 5-step scale **Bad, Poor, Fair, Good, Excellent** (steps 1–5).
   Blank answers and words outside the scale are dropped and counted.
6. **Consensus per clip and dimension** (rule "plurality, ties broken by the median"):
   - at least 2 ratings are needed, otherwise there is no consensus;
   - the rating given by the most contributors wins;
   - on a tie for first, the tied rating closest to the median of all the clip's ratings wins
     (lower step on equal distance).
7. **Agreement per dimension**: the rating agrees if it is the consensus step or one step away
   (Good vs Excellent agrees; Fair vs Excellent does not).
8. **Score**: weighted share of agreeing dimensions. A Clean rating carries weight 1 on its one
   dimension; a Noisy rating carries 1/3 on each of NMOS/SMOS/OMOS. So within Noisy the score is
   the average of the three dimensions, and the Clean+Noisy total is weighted by number of
   ratings — exactly the workbook's "Combined" figure.

The *one human speaker* question is not part of the agreement score (the workbook reports it
separately as "speaker accuracy").

## Worked example

Illustrative data, steps shown as numbers (1 = Bad … 5 = Excellent).

| Clip | Workflow | Dimension | A | B | C | D | Consensus |
|---|---|---|---|---|---|---|---|
| 101 | Clean | Audio quality | 4 | 4 | 3 | 5 | 4 (unique top) |
| 202 | Noisy | NMOS | 3 | 3 | 1 | 3 | 3 |
| 202 | Noisy | SMOS | 4 | 5 | 4 | 2 | 4 |
| 202 | Noisy | OMOS | 3 | 4 | 3 | 3 | 3 |

- Clip 101: A, B, C (one step off) and D (one step off) all agree → 4 agreeing ratings out of 4.
- Clip 202, contributor C: NMOS 1 vs 3 disagrees, SMOS and OMOS agree → 2/3 agreement for that
  rating. Contributor D: SMOS 2 vs 4 disagrees → 2/3. A and B agree on all three → 1 each.

Weighted total: Clean 4 × 1 + Noisy (1 + 1 + 2/3 + 2/3) = 7.33 agreeing out of 8 ratings =
**91.7%**.

## Headline metric and target

The score shown is **Agreement** as above. Each project objective (market) has its own target
from the objective lookup; a contributor is "above target" when the score is greater than or
equal to the target (empty when no target). Exact agreement (same step) and relative agreement
(exactly one step off) are carried for information.

## Views you will see

- Per dimension and per clip, per contributor, per project objective / market, per segment, whole
  project; the rating queue/workflow is kept as `audit_queue_name`.
- Totals always sum counts (weighted agreeing ratings and weighted ratings), never average
  percentages.
- The per-dimension (label) views show NMOS, SMOS, OMOS and audio quality separately.

## Good to know

- Consensus is computed within the reporting week: a clip rated across two weeks forms its
  consensus from each week's ratings separately (the workbook uses all of them), which explains
  the residual few-tenths differences on some weeks.
- The contributor's own rating is part of the vote that makes the consensus.
- A weekly `_exclusion` file removes listed contributors from that week (all projects).
- The ±1-step tolerance is built in and not configurable per project.
