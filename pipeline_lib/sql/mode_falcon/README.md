# Falcon queries — contributor → market resolution (PRODUCTION since 2026-11-16)

Mercury is deprecated (no more project objectives or CTA assignments to resolve against).
These queries feed the production market resolution, `pipeline_lib/lookups/market_resolution.py`
(two-tier cache: durable `falcon_<table>.csv` + `falcon_cache_manifest.json` under
`Pipeline_State/cache`, refreshed by `--cache-sync`; local verified copy in `.cache/falcon`).
The staging tools (`falcon_staging.py`, which reuses the production resolver on its own
`.cache/falcon_staging` tables, and `utils/falcon_staging_compare.py`) are kept for comparisons.

| Slot | File | Purpose |
|---|---|---|
| 0 | `falcon_roster.sql` | `combined_rosters`: SRT id → market, per staffing group / roster project name (+ roster status, no PII) |
| 1 | `falcon_queue_market.sql` | `maxbill_hours` → `queue_details_db` (queues of each max_bill_id) and `max_bill_id` → billing_language/location → `markets_db` → market |
| 2 | `falcon_program.sql` | `falcon_program_wb`: program registry (display name, codename alias, staffing group) — reference for the project map |
| 3 | `falcon_targets.sql` | `raw_prd.srt_ops.publish__target_export` (since 2026-11-25; formerly `appenlens_prd.falcon.falcon_targets`): quality targets per max_bill_id and week, each row carrying its own `market` (a max_bill_id is one market of one project). CDC mirror: latest version per `id`, deletes dropped. Scoped to a project via max_bill_id → staffing group / max-bill name (`falcon_queue_market`), keyed on the row's market (max-bill market as fallback) |

Same alias contract as `../mode/`: each query returns exactly the lowercase columns in
its header. Production runs through `MODE_REPORT_TOKEN`, slots 0–3. The staging pull
(`falcon_staging.refresh`) uses `MODE_FALCON_REPORT_TOKEN` if set, else `MODE_REPORT_TOKEN`,
and lands in `.cache/falcon_staging/` (local, never on the SharePoint tree).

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

Input `(project, rater_id, rating_queue_id, rating_queue_name[, market_signal])`, output
`(market, rule)`. **Decision (2026-11): the Falcon roster is the source of truth, the queue only
disambiguates.**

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

**Market signal** (DSL `market_signal`, see docs/dsl-reference.md): a per-row market from a raw
column. In mode `disambiguate` it is tried before the queue, only when the roster leaves several
markets (`contributor_signal`) or the rater is not on it (`signal`); a contradicting single-market
roster wins and is flagged (`contributor_signal_mismatch`). In mode `source` the signal wins
whenever valid (`contributor` / `contributor_signal` / `signal_override` / `signal`), with the
waterfall above as fallback. Uolo runs `source` on `source.market` until its roster is fixed.

**Traceability**: every transformed raw file gets a `*_market-resolution_<ts>.jsonl` next to it
(one entry per rater/queue/signal: market, rule, `reason`, `needs_review`, roster rows, queue markets
and max-bills, informational PO) and a MARKET RESOLUTION summary in its ingestion report.

## Known semantic differences vs production (Mercury)

* **The roster is a current snapshot, not history.** Old weeks resolve with today's
  roster market: a rater who changed market disagrees with what Mercury froze then.
* **Falcon market = the rater's staffing market (billing language + location)**;
  Mercury market = the project objective's language/country. They can differ (Uolo:
  raters rostered EN-PH, assigned to the Tagalog-Philippines objective).
* **No project objective - by decision (2026-11-16): the resolution is SRT id -> MARKET.**
  The Mercury PO of the rater's roster row (`roster_po_id`/`roster_po_name`, from
  `project_objective_*_for_reports`) is carried as **informational only** - never a key,
  never used to resolve - and left blank when the market has several POs on the rater's
  roster rows (Chive: V3 and V4 objectives of the same market, ~40% of its rows). Promotion
  therefore re-keys the PO-keyed parts on market: `ql-objective`/`ql-stream` keys and the
  per-objective targets (market-keyed already in the DSL `objective_targets`).
* `markets_db` lacks some max-bill language/locations (2026-11: French-Canada,
  Spanish-Chile — Melody) → those queues carry no market.
* **One roster row per contributor, not per CP** (verified 2026-11-16): of 499 project-contributor
  pairs holding active Mercury CPs in more than one market, none has all of them on the roster (252
  have fewer markets, 247 are absent); only 3 of 76k pairs carry more than one roster market. The
  roster also carries `project_objective_id_for_reports` / `contributor_project_id_for_reports`
  (Mercury PO/CP ids of the chosen row), usable to keep `project_objective_id` after promotion.
* `combined_rosters.project_objective_project_objective_name` can be stale (Uolo: the PO now named
  "English-Philippines" still shows its old "Tagalog-Philippines" name); trust the PO id, not the name.

## Mercury backup

`utils/mercury_backup.py` snapshots, before Mercury goes away, the production objective cache as
the resolver uses it (`derived/`) and the account-scoped Mercury source tables with all columns
(`raw/`: project_sl, dim_project_objective, project_objective_sl, every
dtl_project_objective_target row, project_workstream_sl) into
`Pipeline_State/backup/mercury_<ts>/` with a sha256/rowcount manifest. Contributor tables are kept
only in their derived, id-only form. Mode slots 3–6 (slot 0 is left to the `--auto` status sync).
