-- Shared job-grain intermediate: one row per (job, rater), derived from the fact table.
-- jobs_correct follows the legacy convention: the job override score where the base
-- provides one (halo always; audit sometimes), otherwise the weighted fraction of
-- correct labels in the job (weight_correct/weight_total) for multi/ordm (which have
-- no override concept at all) - a rational number that preserves partial correctness
-- instead of an all-or-nothing gate. Audit rows with NO override are a third case -
-- see the jobs_total/jobs_correct CASEs below for why they get their own branch.
--
-- Market (2026-11, Mercury deprecated): `market` is the objective-grain KEY downstream
-- (SRT id -> market via the Falcon roster, frozen at transform time) and is never NULL
-- here: blank/NULL (old parquet with no frozen market and no market_map hit) becomes
-- 'UNMAPPED'. project_objective_id/_name are INFORMATIONAL only (the Mercury PO of the
-- rater's roster row), never a key.
--
-- Reads the temp table `fact` created by runner.py. Placeholder: {agreement_unit} ('label' | 'job';
-- 'job' only ever reaches this template for base ordm, see fact_ordm.sql): in job mode a job
-- without an override score (a label with no consensus) is NOT scorable: jobs_total = 0.
SELECT
    ANY_VALUE(mercury_project_id) AS mercury_project_id,
    ANY_VALUE(segment) AS segment,
    pipeline_project_id,
    reporting_week,
    ANY_VALUE(audit_queue_name) AS audit_queue_name,
    ANY_VALUE(rating_queue_name) AS rating_queue_name,
    job_id,
    rater_id,
    MAX(project_objective_id) AS project_objective_id,
    MAX(project_objective_name) AS project_objective_name,
    COALESCE(NULLIF(MAX(market), ''), 'UNMAPPED') AS market,
    BOOL_OR(market_overridden) AS market_overridden,
    COUNT(DISTINCT auditor_id) AS auditors_distinct,

    -- jobs_total counts SCORABLE jobs: an override score exists (halo/audit) or at least
    -- one determined label does (multi/ordm). A job whose labels all lack consensus has
    -- jobs_total = 0 - it stays visible here and in jobs_distinct, but contributes
    -- nothing to any job-based score. Audit with no override is the one exception: it
    -- gets weight_total (not 1.0) instead - see jobs_correct below for why.
    CASE
        WHEN AVG(job_override_score) IS NOT NULL THEN 1.0
        WHEN ANY_VALUE(pipeline_base) = 'audit' THEN SUM(weight_total)
        WHEN '{agreement_unit}' = 'job' THEN 0.0
        WHEN SUM(labels_total) > 0 THEN 1.0
        ELSE 0.0
    END AS jobs_total,
    COALESCE(
        AVG(job_override_score),
        CASE
            WHEN SUM(labels_total) = 0 THEN 0.0
            WHEN '{agreement_unit}' = 'job' THEN 0.0
            -- audit with no override has no genuine per-job signal at all: rather than
            -- a per-job ratio normalised to a 1.0 "job count" (like the ELSE branch
            -- below), this job's jobs_correct/jobs_total are set to its own
            -- weight_correct/weight_total verbatim - a rename, not a new number. That
            -- makes SUM(jobs_correct)/SUM(jobs_total) at every coarser level
            -- ALGEBRAICALLY IDENTICAL to SUM(weight_correct)/SUM(weight_total)
            -- (score_label), by construction, instead of averaging one ratio per job
            -- regardless of how many labels that job carries - which previously
            -- diverged from the exact figure by up to 0.30 (30 points) for some raters
            -- whenever job label-counts varied. Trade-off: jobs_total/jobs_correct stop
            -- meaning "job count" for these rows (they take label-weight-sized values,
            -- not 0/1) - and if a scope ever mixed audit jobs with a real override
            -- alongside audit jobs without one (not observed in practice: coverage is
            -- all-or-nothing per raw file/week), the two units would be summed
            -- together incoherently. Verified against real data: 0 divergence.
            WHEN ANY_VALUE(pipeline_base) = 'audit' THEN SUM(weight_correct)
            WHEN SUM(weight_total) = 0 THEN 1.0
            ELSE SUM(weight_correct) / SUM(weight_total)
        END
    ) AS jobs_correct,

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
    ANY_VALUE(pipeline_metric) AS pipeline_metric,
    ANY_VALUE(pipeline_project_target) AS pipeline_project_target
FROM fact
GROUP BY pipeline_project_id, reporting_week, job_id, rater_id
