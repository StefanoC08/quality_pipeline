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
| 0 | `project_objective.sql` | `project_objective` | objective registry: which objectives belong to each project |
| 1 | `srt_cta.sql` | `srt_cta` | SRT_ID (rater_id in quality data) → CTA_ID (unique contributor) |
| 2 | `cta_objective.sql` | `cta_objective` | CTA assignments → project_objective (a contributor can have many) |
| 3 | `queue_objective.sql` | `queue_objective` | rating_queue_name → project_objective (scoped to the project) |
| 4 | `market_objective.sql` | `market_objective` | project_objective → market (one row per objective; two objectives of the same project can legitimately share a market) |
| 5 | `objective_target.sql` | `objective_target` | project_objective → weekly target goal (0-1 scale; values > 1 treated as percentages) |
| 6 | `project_registry.sql` | `project_registry` | project → display name / codename (authoritative `project_name` for the QL ladder; masterfile is only a fallback) |

## The resolution black box

`objective_cache.ObjectiveResolver` — input `(project_id, rater_id, rating_queue_name)`,
output `(project_objective_id, project_objective_name, rule)`. Waterfall, most specific
signal first:

1. **queue** — the row's queue name maps in `queue_objective` (project-scoped);
2. **single_objective** — the project has exactly one objective in the registry;
3. **contributor** — SRT→CTA→assignments ∩ project's objectives leaves exactly one;
4. otherwise **UNMAPPED**, with a rule naming the reason (`unmapped_ambiguous`,
   `unmapped_unknown_rater`, `unmapped_no_data`, `no_cache`).

Per-project lookup tables are loaded once from the SQLite cache and kept in memory
(fast); the rule of every resolution is counted into the ingestion-report stats
(transparent).
