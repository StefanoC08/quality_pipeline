# Mode Analytics queries — objective cache

One `.sql` file per cache table. `objective_cache.py` reads these files at refresh time
and runs each through THE Mode report of the pipeline (`MODE_REPORT_TOKEN` in `.env` —
one token and one set of `MODE_USERNAME`/`MODE_PASSWORD` credentials for everything),
one query slot per file (`query_index` in the specs — the slot order below; the report
must have at least 7 query slots).

**Contract**: each query must alias its output columns to EXACTLY the names listed at
the top of its file (lowercase). Extra columns are ignored; a missing column fails the
refresh loudly. As long as a file still contains the `<<FILL IN>>` marker, the refresh
skips with a warning and every resolution degrades to UNMAPPED — drop the real SQL in
and the next `--objective-sync` picks it up, no code change needed.

| Slot | File | Cache table | Purpose |
|---|---|---|---|
| 0 | `project_objective.sql` | `project_objective` | objective registry: which objectives belong to each project (+ `po_status`) |
| 1 | `srt_cta.sql` | `srt_cta` | SRT_ID (rater_id in quality data) → CTA_ID (unique contributor) |
| 2 | `cta_objective.sql` | `cta_objective` | CTA assignments → project_objective (a contributor can have many; + `po_status`) |
| 3 | `queue_objective.sql` | `queue_objective` | rating_queue_name → project_objective (scoped to the project; + `po_status`) |
| 4 | `market_objective.sql` | `market_objective` | project_objective → market (one row per objective; two objectives of the same project can legitimately share a market; + `po_status`) |
| 5 | `objective_target.sql` | `objective_target` | project_objective → weekly target goal (0-1 scale; values > 1 treated as percentages). No status filter: a frozen Closed objective still needs its target |
| 6 | `project_registry.sql` | `project_registry` | project → display name / codename (authoritative `project_name` for the QL ladder; masterfile is only a fallback) |

**`po_status` is carried, never filtered on** (2026-10). The four objective-listing queries
(slots 0, 2, 3, 4) expose Mercury's `dim_project_objective.po_status` so the resolver can
*prefer* live objectives as a last tie-break (`objective_cache.PO_STATUS_RANK`: Open > Paused >
Hidden > Draft > Closed; unknown/NULL last). A hard `WHERE po_status IN ('Open','Paused')` was
tried and rejected: on the Appen account "Open" is nearly empty (16 objectives in 4 projects),
"Paused" is the de-facto active status and "Hidden" is how many Falcon projects run — 10 of the
28 live masterfile projects have ONLY Hidden/Closed objectives and would have gone 100% UNMAPPED.
A cache CSV written before this column existed reloads with `po_status` NULL (every objective
ranks equal, behaviour identical to before); the local sqlite mirror is probed for the column
before any status-aware query runs, so a stale mirror stays status-blind instead of erroring.

## The resolution black box

`objective_cache.ObjectiveResolver` — input `(project_id, rater_id, rating_queue_name)`,
output `(project_objective_id, project_objective_name, rule)`. Contributor-first waterfall
(the contributor's own assignment is ground truth; queue only disambiguates or substitutes;
`po_status` is only ever the last tie-break and never excludes anything):

0. **contributor_market_queue** — checked first: the rater has assignments but NONE is among
   the queue's objectives (stale CTA, e.g. moved to a new PO of the same market); the queue's
   objectives are narrowed to the market(s) of the assignments. One survivor resolves (after
   the `po_status` tie-break: **contributor_market_queue_status**); none → fall through;
1. **contributor** — SRT→CTA→assignments, project-scoped, leaves exactly one objective;
2. **contributor_queue** — more than one assignment; the intersection with the queue's
   objectives leaves exactly one. Still ambiguous → narrow what is left (the overlap, else
   the raw assignments) to the best `po_status` tier: one survivor resolves as
   **contributor_queue_status** / **contributor_status**;
3. **queue** — unknown/unassigned rater; the queue name maps to exactly one objective
   (project-scoped). Several → best `po_status` tier → **queue_status**;
4. **single_objective** — the project has exactly one objective in the registry;
   **single_live_objective** — it has several but exactly one Open/Paused/Hidden one
   (`PO_LIVE_STATUSES`, the whole live class — not the best tier alone);
5. otherwise **UNMAPPED**, with a rule naming the reason (`unmapped_ambiguous`,
   `unmapped_ambiguous_queue`, `unmapped_unknown_rater`, `unmapped_no_data`, `no_cache`).

The market → objective reverse lookup (`lookup_objective_for_market`, aggregated sources
such as Teapot) applies the same preference: best `po_status` rank first (rule
`status_rank`), most recently modified within a tier (`most_recently_modified`).

Per-project lookup tables are loaded once from the SQLite cache and kept in memory
(fast); the rule of every resolution is counted into the ingestion-report stats
(transparent).
