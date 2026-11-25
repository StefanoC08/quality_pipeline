# Objective resolution: SRT id → project objective

How the pipeline decides which project objective (PO) every evaluation row belongs to: which Mercury
data it reads, how that data is cached, and which rule decides for each `(rater_id, rating_queue_name)`
pair. Implementation: `ObjectiveResolver` in `pipeline_lib/lookups/objective_cache.py`; Mode queries in
`pipeline_lib/sql/mode/`. State as of commit `867ead4` (2026-10-05).

## 1. The data being read

Three independent chains feed the resolver. Each arrow is a cache table, built from the Mercury table
named in parentheses.

```mermaid
flowchart LR
    R["rater_id (SRT id)"] -- "srt_cta<br/>(client_tool_account_sl)" --> C[CTA]
    C -- "cta_objective<br/>(contributor_project_sl)" --> PA[assigned POs]
    Q[rating_queue_name] -- "queue_objective<br/>(project_workstream_sl, SRT)" --> PQ[queue's POs]
    P[project's POs] -- "project_objective + market_objective<br/>(dim_project_objective)" --> PS["po_status, market"]
    PA --> OR{{ObjectiveResolver<br/>per-project dicts<br/>memo per rater+queue}}
    PQ --> OR
    PS --> OR
```

- **Contributor signal:** who the rater is and which POs they are assigned to.
- **Queue signal:** the queue the row was rated in.
- **PO attributes:** used for tie-breaks and as the market bridge.

| Cache table | Mercury source (via Mode) | Key → value | Notes |
|---|---|---|---|
| `srt_cta` | `client_tool_account_sl` | `client_tool_user_id` → `sf_id` (CTA) | Not project-scoped: one SRT id has one CTA. |
| `cta_objective` | `contributor_project_sl` + `dim_project_objective` | CTA → PO (+ name, `po_status`) | Only CPs with `client_tool_account_used` set. Every `cp_status` is kept, because a Removed CP still explains past data. |
| `queue_objective` | `project_workstream_sl` + `project_objective_sl` | queue name (`client_workstream_identifier`) → PO | SRT workstreams of the account only. One queue can serve several POs. |
| `project_objective` | `dim_project_objective` | project → list of POs + `po_status` | The registry, used by the "single PO" shortcuts. |
| `market_objective` | `dim_project_objective` | PO → market (`language-country`, e.g. `ES-CO`) | Keyed by PO, not by market: two POs can share a market. |

**Keys and refresh**
- Every table is keyed by **Mercury Project ID** (no segment). The warehouse does not know the pipeline's segments,
  so the Pipeline Project IDs `a01Hs00001ocUa3IAE-0` and `a01Hs00001ocUa3IAE-1` see the same POs.
- The refresh path is Mode → CSV on SharePoint → local SQLite mirror. Only `--cache-sync` (or
  `--auto --refresh-cache`) refreshes it.
- The resolver only ever reads the local SQLite mirror.

## 2. Inputs and normalisation

| Input | Normaliser | What it does |
|---|---|---|
| `rater_id` | `_norm_id` | Strips whitespace and quotes; collapses Excel-style numbers (`"615…6.0"` → `"615…6"`). IDs in scientific notation are already dropped upstream by `id_format_check`. |
| `rating_queue_name` | `_norm_queue` | Lower-case, collapsed whitespace. The `queue_objective` keys get the same treatment. NULL when the transformer emits no queue. Ogden Experimental now emits its contributor queue name, although that shared queue does not identify a market by itself. |
| project | `_mercury_of` | Derives the Mercury Project ID from the Pipeline Project ID (`<mercury>-<segment>`). The cache tables are queried with the Mercury Project ID. |

## 3. The decision cascade

Each distinct `(rater, queue)` pair walks down the left column until a question answers "yes".

```mermaid
flowchart TD
    IN(["(rater_id, queue) normalised<br/>once per distinct pair, then memoised"]) --> D1{local SQLite<br/>mirror missing?}
    D1 -- yes --> NC[/"no_cache"/]
    D1 -- no --> D2{"contributor/queue conflict?<br/>assignments ≠ ∅, queue known,<br/>no PO in common"}
    D2 -- yes --> B["queue's POs whose market<br/>∈ market(assignments)<br/>then po_status if > 1"]
    B -- "exactly 1" --> CMQ[/"contributor_market_queue[_status]"/]
    B -. "0 or tie: carry on" .-> D3
    D2 -- no --> D3{exactly 1 PO assigned?}
    D3 -- yes --> CO[/"contributor"/]
    D3 -- no --> D4{more than 1 PO assigned?}
    D4 -- yes --> M["a. ∩ queue's POs (if queue known)<br/>b. 1 left → decided<br/>c. pool = overlap if > 1, else assignments<br/>d. narrow by po_status"]
    M -- "∩ = 1" --> CQ[/"contributor_queue"/]
    M -- "∩ > 1, status → 1" --> CQS[/"contributor_queue_status"/]
    M -- "no useful queue, status → 1" --> CS[/"contributor_status"/]
    M -- "still tied" --> UA[/"unmapped_ambiguous"/]
    D4 -- "no: 0 assignments in project,<br/>or rater unknown / NULL" --> D5{queue known in<br/>queue_objective?}
    D5 -- yes --> QC["candidates = queue's POs"]
    QC -- "1" --> QU[/"queue"/]
    QC -- "> 1, status → 1" --> QS[/"queue_status"/]
    QC -- "still tied" --> UAQ[/"unmapped_ambiguous_queue"/]
    D5 -- "no (or NULL queue)" --> D6{registry has<br/>exactly 1 PO?}
    D6 -- yes --> SO[/"single_objective"/]
    D6 -- no --> D7{exactly 1 live PO?<br/>Open / Paused / Hidden}
    D7 -- yes --> SLO[/"single_live_objective"/]
    D7 -- no --> D8{row has a rater_id?}
    D8 -- yes --> UUR[/"unmapped_unknown_rater"/]
    D8 -- no --> UND[/"unmapped_no_data"/]

    classDef ok fill:#e3f3ea,stroke:#1f7a4d,color:#1f7a4d;
    classDef bad fill:#f8e4e2,stroke:#b3362d,color:#b3362d;
    classDef new fill:#e6ecfb,stroke:#2f5bd3,color:#1b2230;
    class CMQ,CO,CQ,CQS,CS,QU,QS,SO,SLO ok;
    class NC,UA,UAQ,UUR,UND bad;
    class D2,B new;
```

- **Green** outcomes resolve a PO; **red** outcomes end in `UNMAPPED`.
- The **blue** branch is the contributor/queue conflict rule (2026-10). It only fires when the
  contributor's POs and the queue's POs have nothing in common. If the market bridge doesn't decide,
  the flow continues unchanged (dotted edge).

| Rule | When it decides | Data read |
|---|---|---|
| `no_cache` | The local SQLite file is missing: every row goes to UNMAPPED. | Existence of `.cache/objective_cache.sqlite`. |
| `contributor_market_queue[_status]` | The rater has assignments and the queue is known, but no assigned PO is among the queue's POs: the CTA assignment is stale for this work. Keeps the queue's POs that share a market with the assignments, then breaks ties by status (`_status`). If none is left, or a tie remains, the flow carries on. | `srt_cta`, `cta_objective`, `queue_objective`, `market_objective`, `po_status` |
| `contributor` | The rater's CTA has exactly one PO in the project. It wins without consulting anything else (the conflict case has already been ruled out above). | `srt_cta` → `cta_objective` |
| `contributor_queue` | Several assigned POs; the overlap with the queue's POs leaves exactly one. | + `queue_objective` |
| `contributor_queue_status` | The overlap leaves more than one; the best `po_status` wins if it is unique. | + `po_status` |
| `contributor_status` | Several assigned POs and no useful queue; ties are broken by status on the assignments. | `cta_objective` + `po_status` |
| `unmapped_ambiguous` | Several assigned POs share the same best status. | |
| `queue` / `queue_status` | Rater unknown, or with no assignment in the project: the queue decides if it maps to exactly one PO (after the status tie-break, if needed). | `queue_objective` + `po_status` |
| `unmapped_ambiguous_queue` | The queue maps to several POs with the same best status. The cascade **stops here**: the shortcuts below are not tried. | |
| `single_objective` | No usable signal, but the project has only one PO in the registry. | `project_objective` |
| `single_live_objective` | Several POs in the registry, but exactly one is Open/Paused/Hidden. | `project_objective` + `po_status` |
| `unmapped_unknown_rater` / `unmapped_no_data` | No signal left: there is a rater (unknown, or not assigned to the project), or not even that. | |
| `unmapped_out_of_scope` | Only with a segment `objective_scope`: the rater's assignments were all outside the scope, and nothing else resolved. | |

**Segment scope (`objective_scope`, 2026-11).** A segment's DSL can restrict every candidate set above
(registry, assignments, queue map) to the objectives whose name matches a filter. See
[dsl-reference.md — `objective_scope`](dsl-reference.md#objective_scope). Unlike the status tie-break,
it **does** exclude objectives. It exists for workflows that share a Mercury project and its CTAs
but are reported as their own segment, such as Waxmallow VSR MOS: there the rater is on both
"English-United States" and "English-United States(VSR MOS)", and only the segment can choose.
The resolver cache is keyed by scope as well, so two segments of one project never share a scoped
resolver.

## 4. The `po_status` tie-break

Status never excludes a PO. It is only the last step when a candidate set is still ambiguous, and it
keeps the best-ranked tier. A single survivor resolves under the rule name with the `_status` suffix.

| Status | Open | Paused | Hidden | Draft | Closed | unknown |
|---|---|---|---|---|---|---|
| Rank | 0 | 1 | 2 | 3 | 4 | last |

## 5. After resolution

- **Freezing into eval.** At transform time `project_objective_id`, `project_objective_name` and
  `market` are written into every row. The market is derived from the PO via `market_objective`.
  Changing the cache does not touch parquet that is already written: updating it requires a
  re-transform.
- **Market override.** In `workflow_map` projects, the roster market shipped with the raw data
  overrides the PO-derived market (`market_overridden = true`). The PO itself does not change.
- **Traceability.** Every `(rater, queue)` pair got one line in the `*_po-resolution_<ts>.jsonl` file
  written next to the raw file (CTA, candidate POs and statuses, rule). Retired 2026-11-25 with the
  Mercury resolver: those files were removed (zip in `C:\quality_backup\`) and replaced by the Falcon
  `*_market-resolution_<ts>.jsonl` (see CLAUDE.md, "Market resolution").
- **PREAGGREGATED.** Modules with rater and queue identity (Stonecoal V4, Churchill) call the same
  resolver. Sources that only carry a market (Teapot) use `lookup_objective_for_market`:
  1. the only PO with that market;
  2. otherwise the best status;
  3. then the most recently modified PO.
- **At QL time.** The frozen eval value always wins. The cache is only a fallback for parquet written
  before freezing existed. A frozen `UNMAPPED` stays UNMAPPED.

## 6. Two real cases

**Stonecoal V4, rater 61578516344747**
1. Contributor signal: CTA `a1XTR00000NrALn2AN` → Spanish-Colombia `a0ATR000003117Q2AQ`,
   **Closed**. Their newer CP has no CTA.
2. Queue `scd_1pd_fbstoriesreels_en_eval_appen` → 6 live POs, including Spanish-Colombia
   `a0ATR0000027Pzp2AE` (Hidden).
3. No PO in common, so this is a conflict. The market of the assignments is `ES-CO`.
4. Only one of the queue's POs is `ES-CO` → `contributor_market_queue` → `a0ATR0000027Pzp2AE`.

**Ogden Main, rater 61556782826806**
1. Contributor signal: CTA `a1XTR000004djAm2AI` → Portuguese-Brazil (Removed CP). The Active CP on
   English-Brazil has no CTA, so it is not seen.
2. Queue "[Centralised OOPS] Brazil Ads" → includes Portuguese-Brazil.
3. There is a PO in common, so no conflict. There is one assignment → `contributor` → PT-BR, which is
   correct for the Main segment.

## What is deliberately NOT used

Neither the CP that Mercury marks as "live" nor the CP dates are used. Inheriting the CTA from the
live CP was tried on 2026-10-05 and reverted (`be56593`). Mercury had rater 61556782826806 on
English-Brazil since May 30, yet in July–August they worked the Main "Brazil Ads" queue. The result
was that Ogden's Main and Experimental segments leaked markets into each other in WE 2026-10-02.

**The queue the work was done in is the evidence, not the current assignment.**
