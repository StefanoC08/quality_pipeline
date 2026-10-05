-- Cache A2: CTA assignments -> project_objective
-- One row per (cta, project_objective) assignment, read from contributor_project_sl
-- (one row per contributor-project, CP). A contributor can be assigned to multiple
-- objectives, in the same project or across projects - the resolver handles ambiguity.
--
-- All cp_status values are kept: an assignment removed today still explains data from
-- past weeks (the cache is rebuilt every iteration, so current rows dominate anyway).
-- The objective's po_status is carried (not filtered on): when a contributor is
-- assigned to more than one objective of the project, the resolver prefers the
-- Open/Paused one as a last tie-break (objective_cache.PO_STATUS_RANK).
--
-- CP WITHOUT A CTA (2026-10): the CP -> CTA link is the only bridge from a rater (SRT id)
-- to an objective, but Mercury does not always populate client_tool_account_used on a
-- CP - typically the CP created when a contributor is moved to a new objective of the
-- same project (observed on Stonecoal: the live CP on the new PO had no CTA, the removed
-- CP on the closed PO was the only one the pipeline saw, so the rater resolved to the
-- closed PO). Such a CP inherits the CTA(s) of the SAME contributor's other CPs ON THE
-- SAME PROJECT:
--   * same project only - the cross-project variant multiplies the table by ~4 (every
--     live CTA-less CP x every CTA the contributor has anywhere) for no resolver benefit;
--   * only live CPs (cp_status Active/Production) inherit - a Removed/Invite/Matched CP
--     without a CTA is not evidence the rater produced data on it, and inheriting them
--     would only add stale candidates;
--   * ONLY a CTA that has no live CP of its own on the project inherits: the repair targets
--     a CTA left pointing at a dead assignment (Removed CP on a closed objective). A
--     contributor genuinely Active on several objectives of the project, with the CTA on
--     just one CP, must keep resolving through that CP: inheriting there adds a second
--     live candidate with the same po_status, which the resolver cannot tie-break, and the
--     rater goes UNMAPPED (observed on Centralized OOPS Ads, 2026-10: ~11k rows/week);
--   * a CTA that inherits a live assignment DROPS its own (dead) direct assignments on that
--     project: keeping both leaves {old objective, new objective} with the same po_status
--     (a Removed CP is often on a still-Hidden objective, not a Closed one), which the
--     resolver cannot tie-break, so the rater would go UNMAPPED instead of resolving to the
--     objective they are on now (Ogden, 2026-10: the old objective stayed Hidden);
--   * a contributor with no CP carrying a CTA on the project stays unresolvable this way
--     (nothing to inherit) and falls back to the queue signal, as before.
-- A CTA that ends up with several objectives goes through the resolver's normal ambiguity
-- handling (queue overlap, then po_status tie-break).
--
-- Must return (exact lowercase aliases):
--   cta_id, mercury_project_id, project_objective_id, project_objective_name, po_status
WITH cp AS (
    SELECT contributor_sf_id,
           project_sf_id,
           project_objective_sf_id,
           cp_status,
           client_tool_account_used
    FROM core_prd.mercury_salesforce_silver.contributor_project_sl
    WHERE project_objective_sf_id IS NOT NULL
),

-- every CTA a contributor is known by on a project, from the CPs that carry one
contributor_cta AS (
    SELECT DISTINCT contributor_sf_id, project_sf_id, client_tool_account_used AS cta_id
    FROM cp
    WHERE client_tool_account_used IS NOT NULL
      AND contributor_sf_id IS NOT NULL
),

-- CTAs that already have a live CP of their own on the project: they never inherit
live_cta AS (
    SELECT DISTINCT client_tool_account_used AS cta_id, project_sf_id
    FROM cp
    WHERE client_tool_account_used IS NOT NULL
      AND cp_status IN ('Active', 'Production')
),

-- live CP without a CTA: inherit the contributor's CTA(s) on the same project
inherited AS (
    SELECT DISTINCT
           cc.cta_id,
           cp.project_sf_id,
           cp.project_objective_sf_id
    FROM cp
    JOIN contributor_cta cc
      ON cc.contributor_sf_id = cp.contributor_sf_id
     AND cc.project_sf_id     = cp.project_sf_id
    LEFT JOIN live_cta lc
      ON lc.cta_id         = cc.cta_id
     AND lc.project_sf_id  = cc.project_sf_id
    WHERE cp.client_tool_account_used IS NULL
      AND cp.cp_status IN ('Active', 'Production')
      AND lc.cta_id IS NULL
),

assignment AS (
    -- the CP carries its own CTA - unless that CTA inherited a live assignment on the
    -- project (its own CPs there are then all dead, by construction of live_cta)
    SELECT cp.client_tool_account_used AS cta_id,
           cp.project_sf_id,
           cp.project_objective_sf_id
    FROM cp
    WHERE cp.client_tool_account_used IS NOT NULL
      AND NOT EXISTS (
            SELECT 1 FROM inherited i
            WHERE i.cta_id = cp.client_tool_account_used
              AND i.project_sf_id = cp.project_sf_id)

    UNION

    SELECT cta_id, project_sf_id, project_objective_sf_id
    FROM inherited
)

SELECT DISTINCT
    a.cta_id                           AS cta_id,
    a.project_sf_id                    AS mercury_project_id,
    a.project_objective_sf_id          AS project_objective_id,
    po.po_long_name                    AS project_objective_name,
    po.po_status                       AS po_status

FROM assignment a
LEFT JOIN core_prd.mercury_salesforce_gold.dim_project_objective po
  ON po.sf_id = a.project_objective_sf_id
