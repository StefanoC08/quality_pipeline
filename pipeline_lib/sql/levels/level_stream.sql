-- QL level 'stream' (parallel to level_objective.sql, NOT part of the numbered 1-6
-- ladder and NOT in cfg.QL_LEVELS - see cfg.QL_SQL_ONLY_LEVELS): one row per (project,
-- week, rating_queue_name, market). MARKET is the key here since 2026-11 (Mercury is
-- deprecated: contributors resolve SRT id -> market); project_objective_id/_name are
-- INFORMATIONAL only (the group's single distinct non-UNMAPPED PO, else NULL). The "PO"
-- wording in the historical notes below now reads "market" for the key.
--
-- WHY THIS EXISTS: project_objective (PO) and rating_queue have no fixed hierarchy - a
-- queue can serve several POs and a PO can be fed by several queues (verified on the
-- real Chive project: 5 "training" queues each shared by all 9 language POs, every PO
-- also fed by its own production queue(s)). That rules out adding rating_queue_id/name
-- as a scalar column on level_objective.sql (no single correct value to pick) and rules
-- out exploding level_objective.sql's rows in place (breaks its documented one-row-per-
-- objective contract and any consumer summing objective-grain measures). Instead this is
-- a second, independent rollup off the same fact - like level_contributor.sql is to
-- level_objective.sql, just cut by (queue, PO) instead of by rater - answering "for this
-- specific queue, break down by PO", a genuine gap level_objective.sql cannot fill (it
-- has no queue at all).
--
-- Expect materially more rows than ql-objective for the same project/week: a queue
-- shared by several POs (or a PO fed by several queues) fragments apart here on
-- purpose - e.g. Chive's assignment catalog has 90 distinct (queue, PO) pairs for one
-- project alone, even though most don't carry real rated activity in any given week.
--
-- market is the grouping key; market_overridden is carried as an informational column
-- (BOOL_OR).
--
-- rating_queue_name is the grouping KEY (not rating_queue_id: not reliably populated by
-- every transformer). rating_queue_id is still surfaced as a best-effort informational
-- column (MAX).
--
-- Target panel (targets are per (project, market): target_map from
-- pipeline_lib/lookups/market_resolution.target_map_df, {fallback_target} last): market
-- IS a key here, so - unlike level_workflow.sql, which has to MAX/SUM
-- across several POs in scope - there is exactly one target per row, computed directly
-- (no rollup step needed), same shape as level_objective.sql's own target panel, just
-- additionally scoped to this one queue.
--
-- NULL-safe joins: rating_queue_name has no 'UNMAPPED' sentinel the way
-- market does (fact_*.sql resolves market to 'UNMAPPED' but passes rating_queue_name
-- through as-is), so it can be a genuine NULL (e.g. a source with no queue column at all).
-- A plain USING()/= join drops those rows silently (NULL <> NULL in ANSI join semantics)
-- even though a matching NULL-keyed group exists on both sides - every join on
-- rating_queue_name below uses `IS NOT DISTINCT FROM` instead to keep them matched.
--
-- Reads temp tables `fact` and `fact_job`. Placeholders: {base}, {fallback_target}
--
-- Cross-reference (PREAGGREGATED path): a module MAY declare "stream" directly via
-- source_grains if its raw source carries that grain (written as-is); otherwise
-- preaggregated_engine.build_ladder() writes the degenerate queue-less cut of its
-- "objective" table via derive_stream_from_objective() (rating_queue_id/name NULL, one
-- row per PO, measures copied verbatim) - which is exactly what THIS template returns
-- when the fact carries no rating_queue_name at all (the NULL queue collapses into one
-- group per PO, see the NULL-safe join note above). The generic _rollup() never
-- derives a real per-queue split for any engine (PO<->queue is many-to-many).
-- LEVEL_COLUMN_ORDER["stream"] in preaggregated_engine.py mirrors the final SELECT
-- below column-for-column - keep them in sync.
WITH label_side AS (
    SELECT
        ANY_VALUE(mercury_project_id) AS mercury_project_id,
        ANY_VALUE(segment) AS segment,
        pipeline_project_id,
        reporting_week,
        rating_queue_name,
        market,
        MAX(rating_queue_id) AS rating_queue_id,
        -- project_objective_id/_name: INFORMATIONAL only (market is the key): the group's
        -- single distinct non-'UNMAPPED' PO, else NULL; the name comes from the same rows.
        CASE WHEN COUNT(DISTINCT NULLIF(project_objective_id, 'UNMAPPED')) = 1
             THEN MAX(NULLIF(project_objective_id, 'UNMAPPED')) END AS project_objective_id,
        CASE WHEN COUNT(DISTINCT NULLIF(project_objective_id, 'UNMAPPED')) = 1
             THEN MAX(CASE WHEN NULLIF(project_objective_id, 'UNMAPPED') IS NOT NULL
                           THEN NULLIF(project_objective_name, 'UNMAPPED') END)
        END AS project_objective_name,
        BOOL_OR(market_overridden) AS market_overridden,

        COUNT(DISTINCT rater_id) AS contributors_active,
        COUNT(DISTINCT job_id) AS jobs_distinct,
        COUNT(DISTINCT auditor_id) AS auditors_distinct,
        COUNT(DISTINCT audit_queue_name) AS audit_queues_distinct,

        SUM(labels_total) AS labels_total,
        SUM(labels_correct) AS labels_correct,
        SUM(tp) AS tp,
        SUM(fp) AS fp,
        SUM(tn) AS tn,
        SUM(fn) AS fn,
        SUM(labels_exact) AS labels_exact,
        SUM(labels_relative) AS labels_relative,
        SUM(weight_total) AS weight_total,
        SUM(weight_correct) AS weight_correct,

        ANY_VALUE(pipeline_base) AS pipeline_base,
        ANY_VALUE(pipeline_metric) AS pipeline_metric
    FROM fact
    GROUP BY pipeline_project_id, reporting_week, rating_queue_name, market
),
job_side AS (
    SELECT
        pipeline_project_id,
        reporting_week,
        rating_queue_name,
        market,
        SUM(jobs_total) AS jobs_total,
        SUM(jobs_correct) AS jobs_correct
    FROM fact_job
    GROUP BY pipeline_project_id, reporting_week, rating_queue_name, market
),
-- rater-grain scores, recomputed here from the fact (a level is never derived from
-- another level, so these are NOT read back from ql-objective).
rater_label_side AS (
    SELECT
        pipeline_project_id, reporting_week, market, rating_queue_name, rater_id,
        SUM(weight_total) AS weight_total,
        SUM(weight_correct) AS weight_correct,
        SUM(tp) AS tp,
        SUM(fp) AS fp,
        SUM(tn) AS tn,
        SUM(fn) AS fn,
        SUM(labels_total) AS labels_total,
        SUM(labels_exact) AS labels_exact,
        SUM(labels_relative) AS labels_relative,
        ANY_VALUE(pipeline_metric) AS pipeline_metric
    FROM fact
    GROUP BY pipeline_project_id, reporting_week, market, rating_queue_name, rater_id
),
rater_job_side AS (
    SELECT
        pipeline_project_id, reporting_week, market, rating_queue_name, rater_id,
        SUM(jobs_total) AS jobs_total,
        SUM(jobs_correct) AS jobs_correct
    FROM fact_job
    GROUP BY pipeline_project_id, reporting_week, market, rating_queue_name, rater_id
),
-- rater_score follows the same primary-metric selection as `score` below (pipeline_metric
-- per rater, case-insensitive) - who counts as "above target" must be judged on the same
-- metric the dashboard displays as `score`.
rater_scores AS (
    SELECT
        l.pipeline_project_id,
        l.reporting_week,
        l.market,
        l.rating_queue_name,
        l.rater_id,
        CASE LOWER(TRIM(l.pipeline_metric))
            WHEN 'f1' THEN CASE WHEN 2 * l.tp + l.fp + l.fn = 0 THEN NULL ELSE 2 * l.tp / (2 * l.tp + l.fp + l.fn) END
            WHEN 'f1-score' THEN CASE WHEN 2 * l.tp + l.fp + l.fn = 0 THEN NULL ELSE 2 * l.tp / (2 * l.tp + l.fp + l.fn) END
            WHEN 'f1 score' THEN CASE WHEN 2 * l.tp + l.fp + l.fn = 0 THEN NULL ELSE 2 * l.tp / (2 * l.tp + l.fp + l.fn) END
            WHEN 'precision' THEN CASE WHEN l.tp + l.fp = 0 THEN NULL ELSE l.tp / (l.tp + l.fp) END
            WHEN 'recall' THEN CASE WHEN l.tp + l.fn = 0 THEN NULL ELSE l.tp / (l.tp + l.fn) END
            WHEN 'exact' THEN CASE WHEN l.labels_total = 0 THEN NULL ELSE l.labels_exact / l.labels_total END
            WHEN 'exact agreement' THEN CASE WHEN l.labels_total = 0 THEN NULL ELSE l.labels_exact / l.labels_total END
            WHEN 'relative' THEN CASE WHEN l.labels_total = 0 THEN NULL ELSE l.labels_relative / l.labels_total END
            WHEN 'relative agreement' THEN CASE WHEN l.labels_total = 0 THEN NULL ELSE l.labels_relative / l.labels_total END
            ELSE CASE
                WHEN {job_score_base}
                THEN COALESCE(
                    CASE WHEN j.jobs_total = 0 THEN NULL ELSE j.jobs_correct / j.jobs_total END,
                    CASE WHEN l.weight_total = 0 THEN NULL ELSE l.weight_correct / l.weight_total END
                )
                ELSE CASE WHEN l.weight_total = 0 THEN NULL ELSE l.weight_correct / l.weight_total END
            END
        END AS rater_score
    FROM rater_label_side l
    LEFT JOIN rater_job_side j
      ON l.pipeline_project_id = j.pipeline_project_id
     AND l.reporting_week = j.reporting_week
     AND l.market = j.market
     AND l.rating_queue_name IS NOT DISTINCT FROM j.rating_queue_name
     AND l.rater_id = j.rater_id
),
-- Target panel computed directly at this level's own grain - no MAX/SUM-across-POs
-- rollup needed (unlike level_workflow.sql), because PO is already a
-- key here: exactly one target applies to every row.
rater_counts AS (
    SELECT
        rs.pipeline_project_id,
        rs.reporting_week,
        rs.market,
        rs.rating_queue_name,
        ANY_VALUE(COALESCE(tm.target, {fallback_target})) AS project_objective_target,
        COUNT(DISTINCT rs.rater_id) AS raters_evaluated,
        SUM(
            CASE
                WHEN COALESCE(tm.target, {fallback_target}) IS NULL THEN NULL
                WHEN rs.rater_score >= COALESCE(tm.target, {fallback_target}) THEN 1
                ELSE 0
            END
        ) AS raters_above_target
    FROM rater_scores rs
    LEFT JOIN target_map tm
      ON rs.market = tm.market
    GROUP BY rs.pipeline_project_id, rs.reporting_week, rs.market, rs.rating_queue_name
)
SELECT
    l.mercury_project_id,
    l.segment,
    l.pipeline_project_id,
    l.reporting_week,
    l.rating_queue_id,
    l.rating_queue_name,
    l.project_objective_id,
    l.project_objective_name,
    l.market,
    l.market_overridden,

    l.contributors_active,
    l.jobs_distinct,
    l.auditors_distinct,
    l.audit_queues_distinct,

    l.labels_total,
    l.labels_correct,
    l.tp, l.fp, l.tn, l.fn,
    l.labels_exact,
    l.labels_relative,
    l.weight_total,
    l.weight_correct,
    j.jobs_total,
    j.jobs_correct,

    -- score: primary metric selected by pipeline_metric (case-insensitive); accuracy,
    -- agreement, blank and unrecognised values all fall back to the base-dependent
    -- job/label rule (== accuracy below), same selection as every other level.
    CASE LOWER(TRIM(l.pipeline_metric))
        WHEN 'f1' THEN CASE WHEN 2 * l.tp + l.fp + l.fn = 0 THEN NULL ELSE 2 * l.tp / (2 * l.tp + l.fp + l.fn) END
        WHEN 'f1-score' THEN CASE WHEN 2 * l.tp + l.fp + l.fn = 0 THEN NULL ELSE 2 * l.tp / (2 * l.tp + l.fp + l.fn) END
        WHEN 'f1 score' THEN CASE WHEN 2 * l.tp + l.fp + l.fn = 0 THEN NULL ELSE 2 * l.tp / (2 * l.tp + l.fp + l.fn) END
        WHEN 'precision' THEN CASE WHEN l.tp + l.fp = 0 THEN NULL ELSE l.tp / (l.tp + l.fp) END
        WHEN 'recall' THEN CASE WHEN l.tp + l.fn = 0 THEN NULL ELSE l.tp / (l.tp + l.fn) END
        WHEN 'exact' THEN CASE WHEN l.labels_total = 0 THEN NULL ELSE l.labels_exact / l.labels_total END
        WHEN 'exact agreement' THEN CASE WHEN l.labels_total = 0 THEN NULL ELSE l.labels_exact / l.labels_total END
        WHEN 'relative' THEN CASE WHEN l.labels_total = 0 THEN NULL ELSE l.labels_relative / l.labels_total END
        WHEN 'relative agreement' THEN CASE WHEN l.labels_total = 0 THEN NULL ELSE l.labels_relative / l.labels_total END
        ELSE CASE
            WHEN {job_score_base}
            THEN COALESCE(
                CASE WHEN j.jobs_total = 0 THEN NULL ELSE j.jobs_correct / j.jobs_total END,
                CASE WHEN l.weight_total = 0 THEN NULL ELSE l.weight_correct / l.weight_total END
            )
            ELSE CASE WHEN l.weight_total = 0 THEN NULL ELSE l.weight_correct / l.weight_total END
        END
    END AS score,
    -- accuracy: the named panel's base-dependent counterpart to `score` - exactly the
    -- old ELSE branch above (score_job/score_label, not output as their own columns
    -- at this level either).
    CASE
        WHEN {job_score_base}
        THEN COALESCE(
            CASE WHEN j.jobs_total = 0 THEN NULL ELSE j.jobs_correct / j.jobs_total END,
            CASE WHEN l.weight_total = 0 THEN NULL ELSE l.weight_correct / l.weight_total END
        )
        ELSE CASE WHEN l.weight_total = 0 THEN NULL ELSE l.weight_correct / l.weight_total END
    END AS accuracy,
    CASE WHEN l.tp + l.fp = 0 THEN NULL ELSE l.tp / (l.tp + l.fp) END AS precision,
    CASE WHEN l.tp + l.fn = 0 THEN NULL ELSE l.tp / (l.tp + l.fn) END AS recall,
    CASE WHEN 2 * l.tp + l.fp + l.fn = 0 THEN NULL ELSE 2 * l.tp / (2 * l.tp + l.fp + l.fn) END AS f1,
    CASE WHEN l.labels_total = 0 THEN NULL ELSE l.labels_exact / l.labels_total END AS exact_agreement,
    CASE WHEN l.labels_total = 0 THEN NULL ELSE l.labels_relative / l.labels_total END AS relative_agreement,

    rc.project_objective_target,
    rc.raters_above_target,
    rc.raters_evaluated,
    CASE
        WHEN rc.raters_above_target IS NULL OR rc.raters_evaluated = 0 THEN NULL
        ELSE rc.raters_above_target::DOUBLE / rc.raters_evaluated
    END AS pct_raters_above_target,

    l.pipeline_base,
    l.pipeline_metric
FROM label_side l
LEFT JOIN job_side j
  ON l.pipeline_project_id = j.pipeline_project_id
 AND l.reporting_week = j.reporting_week
 AND l.rating_queue_name IS NOT DISTINCT FROM j.rating_queue_name
 AND l.market = j.market
LEFT JOIN rater_counts rc
  ON l.pipeline_project_id = rc.pipeline_project_id
 AND l.reporting_week = rc.reporting_week
 AND l.rating_queue_name IS NOT DISTINCT FROM rc.rating_queue_name
 AND l.market = rc.market
ORDER BY l.pipeline_project_id, l.reporting_week, l.rating_queue_name, l.market
