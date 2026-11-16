# Falcon queries — STAGING market resolution (post-Mercury)

**Not used by the production pipeline.** Mercury is being deprecated (no more
`mercury_project_id`, project objectives or CTA assignments); these queries stage the
replacement contributor → market resolution on the Falcon tables, so it can be compared
with the current one before going to production. Consumers:
`pipeline_lib/lookups/falcon_staging.py` (resolver) and `utils/falcon_staging_compare.py`
(comparison against the market frozen in the eval parquet). Nothing in `main.py` or the
transform/QL stages imports them.

| Slot | File | Purpose |
|---|---|---|
| 0 | `falcon_roster.sql` | `combined_rosters`: SRT id → market, per staffing group / roster project name (+ roster status, no PII) |
| 1 | `falcon_queue_market.sql` | `maxbill_hours` → `queue_details_db` (queues of each max_bill_id) and `max_bill_id` → billing_language/location → `markets_db` → market |
| 2 | `falcon_program.sql` | `falcon_program_wb`: program registry (display name, codename alias, staffing group) — reference for the project map |

Same alias contract as `../mode/`: each query returns exactly the lowercase columns in
its header. Runs through `MODE_FALCON_REPORT_TOKEN` if set, else `MODE_REPORT_TOKEN`
(slots 0–2, re-patched by the next production `--cache-sync`; don't run both at once).
The pull lands in `.cache/falcon_staging/` (local, never on the SharePoint tree).

## Project identity: `falcon_project_map.csv`

Falcon has no mercury id. A pipeline segment is identified by **staffing group**
(preferred) or, where Falcon leaves it blank, by **project name** — and the name differs
per table, hence two columns: `roster_project_names` (`combined_rosters.project_project_name`)
and `maxbill_project_names` (`maxbill_hours.project`). Lists are `|`-separated; matching is
case-insensitive. A row matches roster/max-bill rows on staffing group OR name.
Kept out of the masterfile until the procedure is validated; on promotion it becomes
masterfile columns.

Notable cases (2026-11): Waxmallow VSR MOS has its own staffing group
(`PDO_WHATSAPP_VSR_MOS_STUDIES`) — no `objective_scope` needed; Bay and Teapot have no
staffing group and no max-bill rows (roster only, no queue disambiguation); Uolo has no
staffing group (name fallback on both tables); Murray OldGL/NewGL and Ogden
Main/Experimental share a staffing group (the segment split is not visible in Falcon).

## Resolution waterfall (`FalconMarketResolver`)

Input `(project, rater_id, rating_queue_id, rating_queue_name)`, output `(market, rule)`:

1. **contributor** — the rater's roster rows in the project carry one market
   (**contributor_queue_mismatch** when the queue is known and maps elsewhere: still the
   roster market, flagged for review);
2. **contributor_queue** — several roster markets, the queue's markets leave one;
3. **contributor_queue_active** / **contributor_active** — still ambiguous: drop Termed
   roster rows (status is a tie-break, never a filter);
4. **queue** — rater not on the roster, the queue (id first, name fallback) maps to one market;
5. **single_market** — the project has exactly one market overall;
6. **UNMAPPED** — `unmapped_no_falcon_project`, `unmapped_ambiguous`,
   `unmapped_ambiguous_queue`, `unmapped_unknown_rater`.

## Known semantic differences vs production (Mercury)

* **The roster is a current snapshot, not history.** Old weeks resolve with today's
  roster market: a rater who changed market disagrees with what Mercury froze then.
* **Falcon market = the rater's staffing market (billing language + location)**;
  Mercury market = the project objective's language/country. They can differ (Uolo:
  raters rostered EN-PH, assigned to the Tagalog-Philippines objective).
* **No project objective.** Falcon resolves a market only: `project_objective_id`,
  per-objective targets and the PO-keyed QL levels need a replacement before promotion.
* `markets_db` lacks some max-bill language/locations (2026-11: French-Canada,
  Spanish-Chile — Melody) → those queues carry no market.
