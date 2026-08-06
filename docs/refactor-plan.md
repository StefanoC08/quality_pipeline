# Refactor Plan — Quality Pipeline (v2)

> Piano di refactoring verso un'architettura containerizzata (Docker su EC2) con stato su Postgres.
> Versione 2 (2026-07-09): integra le modifiche strutturali concordate (ledger per-file, stato report
> per-partizione, pipeline di step esplicita, schema aggregato UQA), la **deprecazione del CQR** e la
> suddivisione in sezioni autonome, ognuna eseguibile da un agente LLM economico (Opus o Sonnet).
>
> I prompt sono in inglese (rendono meglio) e pronti da incollare in una nuova sessione Claude Code.

---

## 1. Regole comuni per tutti gli agenti

Ogni sezione va eseguita in una **sessione agente separata**, su un **branch dedicato**, e rispetta
queste regole (sono ripetute nei prompt, ma valgono sempre):

1. Leggere `CLAUDE.md` e i documenti indicati **prima** di toccare il codice.
2. La pipeline è in produzione (alimenta un dashboard Power BI attivo). Nessun file sotto
   `PIPELINE_ROOT_PATH` va toccato. Niente big-bang: ogni sezione lascia la pipeline funzionante.
3. Dalla sezione S3 in poi, la **suite golden-master è il gate di accettazione**: `pytest` verde
   prima di iniziare e alla fine, output byte-identici salvo dove la sezione dichiara il contrario.
   Se un golden diverge inaspettatamente: fermarsi e riconciliare, mai "aggiornare" i golden per
   far passare il test.
4. Commit piccoli e atomici (uno per file/modulo migrato); sintassi verificata con
   `python -c "import ast; ast.parse(open('<path>').read())"` quando non si può eseguire.
5. Nel riepilogo finale: cosa è cambiato, come è stato verificato, cosa è rimasto fuori.

---

## 2. Diagnosi sintetica (perché questo piano)

### Debiti di implementazione
- **Side-effect a import-time**: 4 moduli leggono il masterfile Excel e creano i queue manager
  all'import; nessun modulo è importabile senza l'albero cartelle. Testabilità zero.
- **`pipeline_utils.py` god-module** (852 righe): registry, date, I/O, hashing, UQv2, code — tutto insieme.
- **Stato su CSV fragile**: coda riscritta per intero a ogni item senza atomicità; `FileLock` con
  race TOCTOU, non crash-safe; `pop()` non marca l'in-flight; liste serializzate con `repr()` e
  rilette con `ast.literal_eval`.
- **Nessuna validazione DSL**: config malformata → `{}` silenzioso; contratti = dict non tipizzati;
  errori transformer via `stats["transform_error"]` per convenzione.
- **Duplicazione ~40–50%** nei transformer; boilerplate CTE copiato in ~30 template SQL;
  client Mode API duplicato integralmente tra `queue_lookup.py` e `project_lookup.py`.
- **Config Windows-coupled**: default `C:\`, dotenv risolto sulla CWD, Excel COM per
  `--project-sync`, CSV `utf-8-sig`.

### Debiti di design (modifiche strutturali concordate)
- **Snapshot/diff → ledger per-file**: il diff "ultime due snapshot" è una CDC fatta in casa,
  con stato implicito e crescita illimitata del CSV. Sostituito da una tabella per-file
  (`hash_corrente` vs `hash_processato`): idempotente per costruzione.
- **Tracking OLAP fuori dalla coda**: i report sono funzione dei Parquet; lo stato giusto è
  "partizione (progetto, settimana, report) sporca", non una colonna sulla riga di coda.
- **Pipeline di trasformazione esplicita**: oggi il flusso load→preprocess→transform→enrich→uqv2→write
  è spalmato su 3 file e comunica mutando dict condivisi (roster iniettati dentro `module_config`).
- **Percorso AGGREGATE**: replica a mano gli schemi dei report SQL → unificazione tramite lo
  schema canonico aggregato **UQA** (vedi §4).
- **CQR: deprecato** — funzionalità non più necessaria, viene rimossa (S2).
- **SPOTCHECK: deprecato** — il censimento del masterfile live (2026-07-09) mostra che nessun
  progetto (attivo o deprecato) usa il modulo; rimosso in S2, recuperabile dalla history.
- **Status masterfile non documentati**: il masterfile live contiene anche `Blocked - Issue`,
  `In Progress`, `Unknown`; il codice esclude solo Hidden/Deprecated, quindi questi vengono
  processati come attivi (alcuni con config vuota → falliranno in silenzio a transform).
  Gestione esplicita in S7.

### Bug puntuali (fixati in S1)
- `rawdata_fetch.py:192` — `raise` nudo senza eccezione attiva.
- `smr_workflow_multi.sql:211-212` — colonna `workflow_f1score` duplicata.
- `queues.py:125` — `get_snapshot_item` rotto (variabile inesistente) e inutilizzato.
- `mod_uqd.py:432` — `result` costruito due volte, il primo scartato.
- `query_map_info.py:52-59` — ramo `base_code == 'R'` irraggiungibile.
- Riscritture non atomiche della coda in `queues.py` (pop/complete_transform/mark_olap_synced/reset).

### Cosa si preserva
- Il modello a stadi indipendenti e rilanciabili singolarmente.
- Lo schema canonico UQv2 (`UQ_V2_DTYPES`) e le scritture Parquet atomiche.
- DuckDB come motore report embedded sui Parquet.
- La DSL config-driven nel masterfile Excel (con validazione aggiunta).

---

## 3. Architettura target

| Decisione | Scelta |
|---|---|
| Ruolo Postgres | Stato e orchestrazione: registry progetti, **file ledger**, claim di lavorazione, **report_state**, log dei run. Non è un data warehouse: i dati restano Parquet. |
| Motore report | DuckDB sui Parquet (UQv2 + UQA). Nessuna riscrittura in dialetto Postgres. |
| Masterfile Excel | Resta l'interfaccia di authoring; stage `registry-sync` lo valida (pydantic, fail-fast per progetto) e lo materializza in Postgres. `--project-sync` (Excel COM) resta utility Windows-only fuori dal container. |
| Percorsi dati | Due schemi canonici: **UQv2** (granulare, invariato) e **UQA** (aggregato, nuovo — §4). Tutti i report nascono da UQA, tranne i dump intrinsecamente granulari che restano su UQv2. |
| Scambio SharePoint su EC2 | Sidecar `rclone`: sync-in raw → run → sync-out output. Contratto col team Data (SharePoint→Databricks) invariato. |
| Scheduling | cron/systemd timer che lancia `qpipeline run --auto`; log dei run in Postgres. |
| Secrets | Env var da AWS SSM/Secrets Manager; rotazione delle credenziali Mode e del webhook PBI alla migrazione. |
| CQR | Rimosso. |

### Layout target del repository

```
quality_pipeline/
├── pyproject.toml
├── Dockerfile
├── docker-compose.yml              # pipeline + postgres per sviluppo locale
├── migrations/                     # SQL numerate + runner minimale
├── src/qpipeline/
│   ├── cli.py                      # typer: snapshot|transform|olap|pbi|registry-sync|migrate|run --auto
│   ├── settings.py                 # pydantic-settings, fail-fast, niente default C:\
│   ├── models/                     # ProjectMetadata, DSL (union su "module"), TransformResult, schemi report
│   ├── registry/                   # loader Excel → validazione → tabella project
│   ├── state/                      # repos Postgres: ledger, report_state, runs (psycopg3)
│   ├── stages/                     # scan.py, transform.py (pipeline a step), olap.py, publish.py
│   ├── transformers/
│   │   ├── core.py                 # step condivisi (info columns, clean id/date, output assembly)
│   │   ├── strategies/             # outcome.py, multi_unpivoted.py, pivoted.py, rubric.py
│   │   ├── sources/                # uqd.py, cvs.py, halo.py, gala.py (thin adapter)
│   │   ├── adhoc/                  # mod_<project_id>.py (config + hook)
│   │   └── aggregate/              # engine + mapper per-progetto verso UQA
│   ├── reporting/                  # derivazione UQv2→UQA (per base) + template report condivisi
│   └── io/                         # storage/fs helpers, mode_client.py
├── tests/                          # golden harness + fixtures
└── tools/                          # ex utils/ + project_sync_windows.py + script di migrazione
```

### Flusso in produzione (EC2)

```
SharePoint (raw exports)
   │  rclone sync-in
   ▼
/data/rawdata ──► container qpipeline ──► /data/pipeline (UQv2/UQA Parquet, OLAP CSV)
                        │    ▲                   │  rclone sync-out
                        ▼    │                   ▼
                   Postgres (stato)         SharePoint ──► team Data ──► Databricks
                                                 │
                                                 └──► Power BI (webhook refresh invariato)
```

---

## 4. UQA — unificazione dei percorsi granulare e aggregato

**Problema**: alcuni progetti forniscono dati granulari (→ UQv2 Parquet → report via SQL); altri
forniscono solo dati già aggregati (→ percorso AGGREGATE che oggi **reimplementa a mano gli schemi
colonna dei report finali**, con 3 moduli duplicati al 95% e rischio di divergenza silenziosa a ogni
modifica dei template).

**Soluzione**: un secondo schema canonico alla grana aggregata, il minimo comune denominatore dei
due mondi. Grana: `(progetto, settimana, workflow, rater, label)` con contatori additivi.

```
granulari:  raw ─► transform ─► UQv2.parquet ─► derivazione SQL (1 per base) ─► UQA.parquet ─┐
                                                                                             ├─► template report CONDIVISI ─► CSV OLAP
aggregati:  raw ─► mapper per-progetto (validato) ─────────────────────────► UQA.parquet ───┘
```

Schema UQA (bozza, da finalizzare in S14):

| Colonna | Note |
|---|---|
| `mercury_project_id`, `segment`, `pipeline_project_id` | come UQv2 |
| `reporting_week`, `workflow` | dimensioni sempre presenti |
| `rater_id`, `label` | **nullable**: un progetto aggregato può fornire solo grana workflow o rater |
| `source_grain` | `rater_label` \| `rater` \| `workflow` — grana più fine disponibile |
| `jobs_total`, `jobs_correct` | contatori job (float: pesi ammessi) |
| `labels_total`, `labels_correct`, `tp`, `fp`, `tn`, `fn` | contatori label/confusion |
| `labels_exact`, `labels_relative` | solo base ordm |
| `weight_total`, `weight_correct` | somme pesate |
| `pipeline_base`, `pipeline_metric`, `pipeline_project_target` | metadati per i template |

Conseguenze:
- La logica pesante degli attuali template (dedup per job, consensus multi-review, scoring) si
  sposta **una sola volta per base** nella derivazione UQv2→UQA (4 file SQL).
- I report (`smr-workflow`, `smr-rater-label`, `smr-error-contribution`, `uqv2-quality-rater`,
  `uqv2-quality-rater-job`, `smr-rubric-analysis`) diventano proiezioni semplici su UQA,
  **condivise tra tutte le basi e tra progetti granulari e aggregati**. Dai ~30 template attuali
  si scende a ~4 derivazioni + ~6 report.
- `dmp-job-incorrect` e `smr-job-label` sono intrinsecamente granulari: restano su UQv2, solo per
  i progetti granulari (gli aggregati non li hanno nemmeno oggi).
- I report richiedono una grana minima: se un progetto aggregato fornisce solo grana `workflow`,
  i report a grana rater/label per quel progetto vengono saltati con un log chiaro (comportamento
  equivalente a oggi, dove i livelli sono hard-coded per modulo).
- I 3 moduli aggregate duplicati collassano in mapper leggeri verso uno schema validato.

**Fallback dichiarato**: se in S15 l'equivalenza byte-identica sui golden si rivelasse
irraggiungibile per qualche report (logica genuinamente non fattorizzabile via UQA), quel report
resta sul template attuale per base e lo si annota — l'unificazione non è tutto-o-niente.

---

## 5. Mappa delle sezioni

```
Wave A (subito, indipendenti):      S1 igiene+bugfix   S2 rimozione CQR+SPOTCHECK
Wave B (prerequisito di tutto):     S3 golden harness  ← fixture estratte dai dati reali (anonimizzate)
Wave C (fondamenta):                S4 src layout → S5 settings/lazy-init → S6 logging
Wave D (modelli):                   S7 registry tipizzato → S8 contratto transform
Wave E (stato):                     S9 Postgres (ledger + claim + report_state + runs)
Wave F (transformer):               S10 core condiviso → S11 strategie generic → S12 famiglia rubric
                                    → S13 pipeline a step esplicita
Wave G (reporting/UQA):             S14 schema+derivazione UQA → S15 report su UQA → S16 aggregate su UQA
Wave H (deploy):                    S17 Docker → S18 rclone/EC2 runbook
```

| Sez. | Contenuto | Modello | Rischio | Dipende da |
|---|---|---|---|---|
| S1 | Dead code + bugfix | Sonnet | Basso | — |
| S2 | Deprecazione CQR e SPOTCHECK | Sonnet | Basso | — |
| S3 | Golden-master harness (fixture da dati reali, anonimizzate) | Opus | Medio | S1, S2 |
| S4 | pyproject + src layout | Sonnet | Basso | S3 |
| S5 | Settings pydantic + niente side-effect import | Opus | Medio | S4 |
| S6 | Logging unificato | Sonnet | Basso | S5 |
| S7 | Registry tipizzato + validazione DSL + Mode client unico | Opus | Medio | S5 |
| S8 | Contratto transformer tipizzato | Sonnet | Basso | S7 |
| S9 | Stato su Postgres (ledger, claim, report_state, runs) | Opus | Medio | S7 |
| S10 | Step condivisi transformer | Opus | **Alto** | S3, S8 |
| S11 | mod_generic → strategie | Opus | **Alto** | S10 |
| S12 | Famiglia rubric (HALO/GALA) + adhoc | Opus | **Alto** | S10 |
| S13 | Pipeline di trasformazione a step espliciti | Opus | Medio | S10–S12 |
| S14 | Schema UQA + derivazione per base (additivo) | Opus | Medio | S3 |
| S15 | Report unificati su UQA (gate golden) | Opus | **Alto** | S14, S9 |
| S16 | Progetti aggregate → mapper UQA | Opus | Medio | S15 |
| S17 | Dockerfile + compose + compat Linux | Opus | Medio | S5, S9 |
| S18 | rclone/EC2 runbook + secrets | Opus | Basso | S17 |

---

## 6. Sezioni

### S1 — Igiene: dead code + bugfix · Sonnet

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch chore/hygiene.
Read CLAUDE.md first. Production ETL pipeline, no test suite yet: make ONLY the changes below,
verify each edited file with python -c "import ast; ast.parse(open('<path>').read())".
One commit per numbered item. If grep finds a caller for anything marked unused, leave it and
note it in the summary instead of deleting.

DELETIONS (verified unused by prior analysis):
1. pipeline_lib/project_transformers/"tmp_mod_quiz copy.py" — entire file (old fork of
   mod_halo.py; filename contains a space so it cannot be imported; no importers).
2. pipeline_lib/pipeline_utils.py ~lines 910-1055 — large commented-out blocks
   (hash_directory_metadata, hash_dir, generate_rawdata_report, extract_zip_file).
3. pipeline_lib/queues.py — SnapshotManager.get_snapshot_item (~line 125, references an
   undefined variable, broken+unused) and TransformationQueueManager.append_df (~line 268)
   after confirming no callers.
4. pipeline_lib/pipeline_utils.py — unused `hasher` locals in hash_header (~796) and
   hash_file (~817).
5. pipeline_lib/sql/query_map_info.py — unreachable branch base_code == 'R' (~52-59; the
   loop at line 12 only iterates ['A','M','H']).

BUGFIXES (minimal, no behaviour change beyond the fix):
6. pipeline_lib/rawdata_fetch.py ~192: bare `raise` with no active exception. Replace with
   raise ValueError(...) carrying a message describing the real condition (read the
   surrounding function first).
7. pipeline_lib/sql/smr_workflow_multi.sql ~211-212: workflow_f1score selected twice in the
   final SELECT — remove the duplicate (compare with smr_workflow_ordm.sql to confirm intent).
8. pipeline_lib/project_transformers/mod_uqd.py ~432: `result` built twice, the first
   construction is discarded at ~462 — remove the dead first construction.
9. pipeline_lib/queues.py — pop, complete_transform, mark_olap_synced, reset_olap_sync
   rewrite the whole CSV with df.to_csv directly on the live file (crash = truncated queue).
   Make each write atomic with the tmp-file + os.replace pattern already used in
   SnapshotManager.prune (~172-174). Keep locking and semantics identical.
```

### S2 — Deprecazione CQR e SPOTCHECK · Sonnet

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch chore/remove-cqr-spotcheck.
Read CLAUDE.md first. Two features are being retired: the CQR (Contributor Quality Report,
no longer consumed by anyone) and the SPOTCHECK transformer module (a census of the live
project_masterfile.xlsx confirmed NO project — active or deprecated — uses it). Remove both
completely and safely.

PART 1 — CQR:
1. Grep the whole repo case-insensitively for "cqr" and build the removal list. Expected:
   pipeline_lib/cqr.py (the stage module), CQR_ROOT_PATH in pipeline_lib/config.py and in
   folderpath.env.local handling, any --cqr CLI wiring in main.py (it may not exist — cqr.py
   is currently orphaned), references in CLAUDE.md, docs/pipeline.md, README.md, and any
   tools/utils scripts that exist solely for CQR. Do not rewrite docs/refactor-plan.md beyond
   removing CQR rows/steps if any remain.
2. Delete pipeline_lib/cqr.py. Remove CQR_ROOT_PATH from config (do NOT edit the user's
   folderpath.env.local file itself — just stop reading the variable; note in the summary
   that the line in the env file can be dropped).
3. Update CLAUDE.md and docs/pipeline.md: remove the CQR stage from stage lists, command
   tables, directory-tree diagrams and the "CQR targets previous Friday" gotcha.
4. IMPORTANT before deleting shared helpers: cqr.py uses helpers from pipeline_utils
   (e.g. get_friday_of_week) that OTHER modules also use — only remove code exclusively
   used by cqr.py (verify by grep, list each in the summary).
5. Do not touch CQR_ROOT_PATH contents on disk (out of repo scope). Note in the summary that
   the SharePoint folder and any scheduled consumers should be decommissioned manually.

PART 2 — SPOTCHECK:
6. Delete pipeline_lib/project_transformers/mod_spotcheck.py; remove the SPOTCHECK entry from
   STANDARD_DISPATCHER in dispatcher.py and the "SPOTCHECK" key from DATASET_HEADER in
   config.py. Grep -i spotcheck for remaining references (CLAUDE.md, docs/pipeline.md,
   docs/dsl-reference.md, docs/dsl-authoring-guide.md) and update them.
   CAUTION: some raw data files are NAMED "...SpotCheck Workbook..." (Marketplace Contextual
   Ads) — that is unrelated data, not the module; and helpers in transformer_utils used by
   mod_spotcheck may be shared with other modules: only remove what is exclusively used by
   mod_spotcheck (verify by grep).
One commit per part, plus one for docs. Verify with ast.parse on every edited .py file.
```

### S3 — Golden-master harness (prerequisito di tutto) · Opus

> Le fixture vengono estratte dai dati reali (censimento del 2026-07-09, file verificati su
> disco), **campionate e anonimizzate** durante la preparazione. Nessun input umano richiesto,
> ma il masterfile live e `c:\rawdata` devono essere raggiungibili durante l'esecuzione.

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch test/golden-harness.
Read CLAUDE.md, docs/pipeline.md and docs/dsl-reference.md first.

Goal: a pytest golden-master harness that captures CURRENT transform + OLAP behaviour, so the
refactor can prove behavioural equivalence. Do NOT modify pipeline code except where strictly
needed to inject paths (prefer monkeypatching pipeline_lib.config constants).

STEP 1 — Fixture extraction (tools/make_fixtures.py, re-runnable):
Source files verified on disk (RAWDATA_ROOT = c:\rawdata; folder names = raw_folder_name in
the live masterfile at c:\dashboard\OLAP_Export\project_masterfile.xlsx — READ-ONLY, never
write to c:\dashboard or c:\rawdata):
- HALO: a01TR00000yKfXaYAK (Background Generation Safety), WE 2026.07.03, "Halo Admind 06.27 - 07.03.csv"
- GALA: a01TR00000hKP4qYAG, WE 2026.07.03, "Teapot_qa_0703_qa_report.csv"
- UQD audit + SEGMENTS: a01TR00000MBZKQYA5n1 and n2 (Objective Quality Threads), WE 2026.07.03
  (covers the n<digit> segment-suffix handling)
- UQD audit + roster enrichment (workflow_map): a01Hs00001ocUaWIAU (IG Branded Content),
  WE 2026.04.10 — take BOTH the UQD_QUEUES csv AND roster.xlsx
- UQD multi: a01TR00000ZeU3KYAV (Falcon Creator Content), WE 2026.06.19, "WE 06.19 Clover Audit UQD.csv"
- UQD-LIKE: a01TR00000Eb8K1YAJ (MAdLlama, deprecated but cheap), WE 2025.09.19
- CVS: a01Hs00001ocUa0IAE (Clickbait V2, deprecated, recent data), WE 2026.02.06 — take the
  full file set (multiple csv families + xlsx: exercises files_filter)
- GENERIC audit: a01TR00000TFCZeYAP (Falcon Community Notes), WE 2026.06.19
- GENERIC multi pivoted / base ordm: a01TR00000hrnRgYAI (Falcon MRS Media Foundations,
  MAHOGANY), WE 2026.06.12 xlsx — check its module_config for email_srt_map and include the
  map file if referenced
- GENERIC outcome: a01Hs00001q1a18IAA (Crawling-Interactive Annotation-Media), WE 2026.07.03
- ADHOC (ADAP): a01Hs00001ocUa8IAE, WE 2026.07.03 xlsx
- ADHOC (QF): a01Hs00001ocUa3IAE (Centralized OOPS Ads), WE 2026.06.19 (both csv files)
- AGGREGATE: a01Hs00001q1a2WIAQ (Crawling Structured Description), WE 2026.07.03 — keep only
  2-3 days per file_pattern declared in its module_config.aggregation_levels, sampled
Processing rules:
a) SAMPLE large files to a few thousand rows (deterministic: first N after sorting), keeping
   every distinct label/queue/vendor_tag value present so transformer branches are exercised.
b) ANONYMISE deterministically (stable mapping, seeded hash): rater/auditor/actor IDs → fake
   digit-only IDs >10 digits (id_format_check requires >10 digits, no 'e'/'E'!), emails →
   fake emails, free-text content columns → short placeholder text. Keep dates, labels,
   scores, statuses, structural columns INTACT — they drive the logic. Preserve each file's
   original header row exactly (dataset-type detection matches on headers).
c) SYNTHETIC fixtures (no real project exists) for: GENERIC multi UNPIVOTED, and GENERIC
   pivoted with auditor_column_type "agreement" and "disagreement". Invent two tiny projects
   with valid DSL configs per docs/dsl-reference.md and hand-crafted CSVs (~50 rows).
d) Build tests/fixtures/project_masterfile_test.xlsx ("Project List" sheet, _-prefixed
   columns) with one row per fixture project: copy each real project's _project_config VERBATIM
   from the live masterfile; add the synthetic projects; add ONE extra row with status
   "Blocked - Issue" and empty config (documents current behaviour for undocumented statuses).
e) .gitignore currently ignores *.csv globally — add exceptions (!tests/**/*.csv) so fixtures
   and goldens are committed.

STEP 2 — Harness:
1. conftest.py: builds a temp RAWDATA/PIPELINE tree matching docs/pipeline.md
   (WE YYYY.MM.DD folders), copies fixtures in, monkeypatches config path constants BEFORE
   importing stage modules (they read config and the masterfile at import time — import them
   lazily inside tests).
2. test_transform_golden.py: run the transform path end-to-end per fixture project (drive it
   through the queue like the real pipeline does) and compare resulting UQv2 parquet against
   tests/golden/<project>/*.csv as canonicalised CSV (rows sorted, columns sorted, floats
   rounded to 9 decimals, NA normalised). Provide an update-golden mechanism (env var or
   pytest flag) to (re)record.
3. test_olap_golden.py: same for the OLAP report CSVs (queryrun/olap_sync) for every report
   type and base variant present in the fixtures (halo, multi, audit AND ordm via the
   MAHOGANY project) — INCLUDING the AGGREGATE project's directly written report CSVs
   (these goldens will later gate the UQA migration).
4. tests/README.md: how to add a fixture project, how to re-record goldens, anonymisation
   guarantees.
Constraints: never write outside the repo and tmp_path; must run on Windows today and Linux
later (no pywin32 paths; skip project_lookup entirely). Record goldens on this branch; suite
green before finishing. Add requirements-dev.txt with pytest. Summarise coverage and
explicitly list what is NOT covered (snapshot/enqueue logic, Mode API lookups).
```

### S4 — pyproject + src layout · Sonnet

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch refactor/src-layout.
Read CLAUDE.md. Run pytest (golden suite) at start and at end — must be green both times.

Mechanical package conversion, zero logic changes:
1. pyproject.toml (setuptools or hatchling): name qpipeline, Python >=3.11. Runtime deps from
   requirements.txt into [project.dependencies]; move streamlit/altair/pydeck/vulture/GitPython
   to optional extras ([client]/[dev]); pywin32 to a [windows] extra with a
   sys_platform=='win32' marker.
2. Move pipeline_lib/ → src/qpipeline/ preserving structure; rewrite every import
   (pipeline_lib.X → qpipeline.X) repo-wide including main.py, sql_client.py, tests/, utils/.
3. main.py stays at repo root as a thin shim; move its argparse logic verbatim into
   src/qpipeline/cli.py with [project.scripts] qpipeline = "qpipeline.cli:main".
4. Rename utils/ → tools/ (note: files matching tmp_* are gitignored — move them on disk too).
5. pip install -e .[dev] succeeds; pytest green.
Two commits: (a) pyproject, (b) move + import rewrite.
```

### S5 — Settings pydantic + eliminazione side-effect a import-time · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch refactor/settings-lazy-init.
Read CLAUDE.md and docs/pipeline.md. Golden tests green before and after. No behaviour change.

A) src/qpipeline/settings.py — pydantic-settings Settings class: rawdata_root_path,
   pipeline_root_path (Path, REQUIRED, no C:\ defaults), pbi_refresh_webhook_url (optional),
   mode_username/mode_password/mode_report_token (optional SecretStr), plus placeholders used
   later: state_backend ('csv'|'postgres', default 'csv'), postgres_dsn (optional).
   The env file must be resolved RELATIVE TO THE REPO ROOT, not the CWD (today config.py does
   load_dotenv(Path("folderpath.env.local")) against CWD — silently loads nothing in Docker).
   Keep supporting the legacy folderpath.env.local name plus standard env vars.
   config.py keeps exporting the same constant NAMES (derived paths, DATASET_HEADER,
   UQ_V2_DTYPES, BASE_CODE_MAP, START_DATE_DEFAULT, OUTPUT_*) computed from Settings, so
   downstream modules don't change in this task.
   queue_lookup.py / project_lookup.py currently load a NONEXISTENT ".env" and read MODE_*
   relying on config being imported first — point them at Settings.

B) Remove import-time side effects:
   - rawdata_fetch.py, transform_rawdata.py, olap_sync.py each instantiate queue managers and
     call load_project_info (an Excel read!) at module import. Move inside entry-point
     functions or functools.lru_cache accessors (masterfile read at most once per process).
   - powerbi.py bakes PBI_URL at import — read inside powerbi_refresh().
   - cli.py: setup_logging() inside main(), not at import.
   - Add a test asserting `import qpipeline.transform_rawdata` succeeds in an empty tmp cwd
     with no masterfile present.
Verify: golden suite green + a real `python main.py --snapshot` smoke run against live paths.
Summarise the new config surface (every env var, required/optional, default).
```

### S6 — Logging unificato · Sonnet

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch refactor/logging.
Read CLAUDE.md. Golden tests green before and after.

Nearly every function both print()s and logger.info()s the same line; stage banners are
print-only. Needed for Docker (stdout = log stream):
1. logging_config.setup_logging(): keep the rotating file handler, ADD a stdout StreamHandler
   (format: %(asctime)s %(levelname)s %(name)s: %(message)s).
2. Remove ALL print() from src/qpipeline/ (cli included): keep the logger call where both
   exist; otherwise convert print → logger at a sensible level (info=progress,
   warning=skips/fallbacks, error=failures).
3. DO NOT touch the strings composed for the per-file ingestion report .txt
   (generate_report in transform_rawdata.py) — those are file content, not logging.
4. sql_client.py and tools/ out of scope.
Commit per file; pytest at the end.
```

### S7 — Registry tipizzato + validazione DSL + Mode client unico · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch refactor/typed-registry.
Read CLAUDE.md, docs/dsl-reference.md (FULL formal spec of _project_config) and
docs/dsl-authoring-guide.md. Golden tests green before and after.

Goal: typed, validated project registry — malformed configs must fail LOUDLY per-project
(today malformed JSON silently becomes {} and dies later at transform time).

1. src/qpipeline/models/project.py:
   - ProjectConfig: pydantic discriminated union on "module" (HALO, GENERIC, UQD, CVS, GALA,
     ADHOC, AGGREGATE — SPOTCHECK was removed in an earlier section) with per-module
     module_config sub-models mirroring
     docs/dsl-reference.md exactly (keys, defaults). ConfigDict(extra='allow') + a warning
     listing unknown keys, so undocumented-but-used keys don't break loading.
   - ProjectMetadata: fields currently produced by pipeline_utils.get_project_metadata
     (~line 48): ids, names, status, is_active, raw_folder_name, start/end dates, target
     normalised to 0-1 float, methodology, metric, data_type, base, config. Add a cached
     compiled files_filter regex property (today rawdata_fetch.py ~215 compiles it and
     MUTATES the shared config dict — remove that mutation).
2. src/qpipeline/registry/loader.py: load_projects(masterfile_path) -> list[ProjectMetadata].
   Absorbs load_project_info + get_project_metadata + the three near-identical helpers
   get_project_target/methodology/base (become attribute access). On validation error for one
   project: log a clear error (project_id + offending field), EXCLUDE it, continue; report
   all invalid projects at the end of loading. Never abort the whole run for one bad row.
   STATUS VOCABULARY: the live masterfile also contains "Blocked - Issue", "In Progress" and
   "Unknown" (only Hidden/Deprecated are excluded today, so these are silently processed as
   active). Model status as an enum with an explicit policy: keep processing them (current
   behaviour) but log a warning per project with a non-canonical status; make the accepted
   set a single constant so tightening it later is a one-line change.
3. Migrate callers (rawdata_fetch, transform_rawdata, olap_sync, dispatcher, transformers) to
   the typed objects; give ProjectMetadata a .module_config property; keep a .to_dict()
   escape hatch so ADHOC modules keep working unchanged.
4. Unify the duplicated Mode API client: queue_lookup.py (~60-125) and project_lookup.py
   (~64-121) contain copy-pasted _list_query_tokens/_patch_query/_trigger_run/
   _fetch_query_runs/_download_csv/poll-loop. Extract src/qpipeline/io/mode_client.py with a
   single ModeClient; both modules become thin users.
5. tools/validate_masterfile.py: loads the LIVE masterfile through the new loader, prints a
   per-project OK/error table. Run it against the real masterfile; where real projects have
   quirky-but-working configs, loosen the models minimally and document each loosening.
Golden suite green + validate_masterfile output in the summary.
```

### S8 — Contratto transformer tipizzato · Sonnet

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch refactor/transform-contract.
Read CLAUDE.md and docs/pipeline.md §Transformer Modules. Merge refactor/typed-registry first.
Golden tests: byte-identical before/after.

Modules currently signal failure by setting stats["transform_error"] and returning an
empty/None DataFrame. Replace with a typed contract, ZERO logic changes:
1. src/qpipeline/models/transform.py: class TransformError(Exception) with .reason and
   .stats; @dataclass TransformResult(df: pd.DataFrame, stats: dict).
2. In each mod_*.py, replace every `stats["transform_error"] = ...; return empty/None, stats`
   early-exit with `raise TransformError(reason, stats)`. Grep transform_error to be
   exhaustive — mod_generic.py alone has ~15 such paths.
3. dispatcher.process_dataframe catches TransformError and converts it to the exact shape it
   returns today (df=None + stats containing transform_error) so transform_rawdata.py's
   failed-item handling and ingestion reports are untouched.
4. Modules return TransformResult; dispatcher adapts.
Golden suite byte-identical. Add one fixture with a deliberately broken config asserting the
failed-item path still marks the queue item failed with the same transform_info keys.
```

### S9 — Stato su Postgres: ledger per-file, claim, report_state, runs · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch feat/postgres-state.
Read CLAUDE.md, docs/pipeline.md (§Queue Management), qpipeline/queues.py and
rawdata_fetch.py IN FULL first. Golden tests green throughout (backend csv stays default).

Goal: replace the snapshot-pair/CSV design with a per-file LEDGER in Postgres, behind a
repository interface; CSV backend remains available until cutover.

Design rationale (agreed): today change detection = diff of the LAST TWO full snapshots
(unbounded append-only CSV, fragile pairing, no explicit "processed" state). Target: one row
per physical file with current vs processed hash — "needs work" is a WHERE clause,
idempotent by construction. OLAP tracking moves out of the queue into a dirty-partition
report_state table.

1. docker-compose.yml: postgres:16 service, named volume, env-driven credentials (local dev).
2. migrations/ with numbered SQL files + minimal runner (qpipeline/state/migrate.py applying
   files not yet in schema_migrations; no Alembic). 001_initial.sql:
   - project: materialisation of ProjectMetadata + config jsonb + loaded_at (refreshed by a
     new `qpipeline registry-sync` CLI command).
   - file_ledger: id bigserial PK, project_id text, data_week date, filename text,
     current_hash text, current_seen_at timestamptz, processed_hash text,
     processed_at timestamptz, state text CHECK (state IN
     ('pending','processing','transformed','failed')) DEFAULT 'pending',
     transform_info jsonb, output_files jsonb, content_weeks jsonb, updated_at,
     UNIQUE (project_id, data_week, filename).
   - report_state: project_id, reporting_week date, report_name text, base text,
     input_fingerprint text, generated_at timestamptz, ok bool,
     PK (project_id, reporting_week, report_name).
   - pipeline_run: id, stage, started_at, finished_at, ok bool, summary jsonb.
3. src/qpipeline/state/: LedgerRepo + ReportStateRepo + RunRepo (psycopg3, plain SQL, short
   transactions). Claim must be REAL: UPDATE ... SET state='processing' WHERE id = (SELECT id
   FROM file_ledger WHERE state='pending' AND current_hash IS DISTINCT FROM processed_hash
   ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING * — fixes the documented
   double-processing hazard.
4. Stage adaptation behind a backend switch (Settings.state_backend):
   - scan stage: keep the fast folder-hash short-circuit from rawdata_fetch, then upsert
     per-file rows into the ledger (current_hash/current_seen_at). Enqueue disappears as a
     separate stage: "pending work" is derived. Keep the CSV code path working when
     backend='csv' (the old snapshot+queue flow) — do not delete it in this task.
     WINDOW TOLERANCE (agreed with the sliding-window sync design, see S18): on EC2 only the
     most recent ~13 weeks of raw data are on local disk. A ledger row whose file is no longer
     present on disk must NOT be treated as changed, deleted or reprocessable — it simply
     stops receiving current_seen_at updates and its history stays intact. Scanning must
     iterate what exists on disk, never assume every ledger row has a backing file.
   - transform stage: claim → process → mark transformed/failed (processed_hash=current_hash,
     transform_info/output_files/content_weeks as today). On success, mark the touched
     (project, reporting_week) partitions DIRTY by deleting their report_state rows.
   - olap stage: driven by dirty partitions (transformed ledger rows whose (project, week)
     lacks report_state) instead of queue rows; write report_state on success. Full report
     regeneration = DELETE FROM report_state (expose as `qpipeline olap --reset[-project X]`,
     replacing reset_olap_sync).
5. tools/migrate_state_to_postgres.py: one-shot, idempotent: latest snapshot batch in
   snapshot_rawdata_folders.csv → ledger current_* fields (file_list cells are Python-repr →
   ast.literal_eval); transformation_queue.csv rows → processed_*/state/output fields
   (these cells are JSON). Cross-check counts and print a reconciliation table.
6. Tests: golden suite green with backend=csv; Postgres repo tests that SKIP cleanly when no
   PG is reachable, covering upsert, claim semantics and the concurrent-claim case (two
   connections claim different rows).
FLAG in the summary (user must verify before cutover): does Power BI or the Data team consume
snapshot_rawdata_folders.csv / transformation_queue.csv directly from the share? If yes we
need a CSV export step post-cutover.
```

### S10 — Step condivisi dei transformer · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch refactor/transformer-core.
Read CLAUDE.md, docs/dsl-reference.md, then ALL transformer modules IN FULL
(dispatcher, transformer_utils, mod_generic, mod_halo, mod_gala, mod_uqd, mod_cvs,
the three mod_a01Hs* adhoc modules — mod_spotcheck no longer exists, removed in S2).
Golden tests byte-identical: run after
EVERY module migration; if a diff appears STOP and reconcile, never adjust goldens.

Prior analysis: ~40-50% mechanical duplication. Extract into
src/qpipeline/transformers/core.py (new module; may call transformer_utils):
1. resolve_info_columns(df, rules, overrides, stats): the INFO_COLUMN_RULES fallback loop
   duplicated verbatim in mod_halo (~154-181) and mod_gala (~106-132).
   Parametrised by the rules dict (each module keeps its own rules constant).
2. clean_ids_and_dates(df, id_cols, date_col, stats): the convert_tricky_date → null-count →
   filter → id_format_check → mask → stats["skipped_invalid_id"] → filter sequence duplicated
   in ~9 modules. DIFF all 9 occurrences first; support their variations (optional
   auditor_id, hashed job_id) via parameters, not copies.
3. assemble_long_output(...): the to_long → add_binary_flags → add_responses_match → weight
   tail shared by mod_cvs (~205-217) and mod_uqd (~468-486).
4. transform_entrypoint decorator: the stats-init/row-count wrapper duplicated in every module.
5. extract_labels: identical in mod_cvs (~181-190) and mod_uqd (~437-445).
6. The _sanitize / sanitize_text near-duplicates (mod_halo ~30-46, mod_a01Hs00001ocUa8IAE ~21-33).
Migrate one module per commit. Do NOT restructure mod_generic's methodology branches here
(next section) — only swap its duplicated blocks for core calls.
```

### S11 — mod_generic → strategie · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch refactor/generic-strategies.
Merge refactor/transformer-core first. Read docs/dsl-reference.md fully, then mod_generic.py
in full. Golden tests byte-identical is the acceptance gate — the fixtures MUST cover all
four paths (audit-pivoted, multi-pivoted, multi-unpivoted, outcome) plus the
agreement/disagreement auditor_column_type subcases; if a path lacks a fixture, add it FIRST
and record its golden under the CURRENT code.

mod_generic.generic_transform is one ~500-line function fusing 4 methodologies. Restructure
into src/qpipeline/transformers/strategies/:
- common.py: the shared linear prefix (info_columns resolution, exclude_if pre-filter,
  excluded_labels, hash_job_id, reporting_week fallback).
- outcome.py, multi_unpivoted.py, pivoted.py (audit + multi pivoted stay together — they
  share the pivoted-labels machinery — splitting only at the genuine auditor/no-auditor
  divergence ~467/546).
- mod_generic.transform remains the dispatcher-facing entry point delegating by methodology.
Preserve EXACT semantics, including as_boolish_series coercion rules and every stats counter
name (ingestion reports depend on them). One commit per extracted strategy, goldens after each.
```

### S12 — Famiglia rubric (HALO/GALA) + snellimento ADHOC · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch refactor/rubric-family.
Merge refactor/transformer-core first. Golden tests byte-identical before/after.

Part A — rubric: mod_halo.py (~191-343) and mod_gala.py (~136-372) contain near-identical
rubric machinery (generate_rubric heuristic → melt → norm_penalty → rubric_score); gala only
prepends JSON→dict answer parsing (~141-234). Diff the two files carefully FIRST and list
every genuine behavioural difference in a comment block. Then extract
src/qpipeline/transformers/strategies/rubric.py parametrised by: input-preparation hook
(gala's JSON parsing), info-column rules, and the vendor-tag/audit-status correctness rule.
mod_halo and mod_gala become thin adapters.

Part B — adhoc: mod_a01Hs00001ocUa8IAE and mod_a01Hs00001ocUabIAE reuse the standard
column-map → clean → to_long → confusion/weight pattern; their only bespoke logic is value
remapping (ocUa8: replace_map ~96-116, derived auditor columns ~69-87; ocUab:
_RATER_DECISION_MAP + _derive_auditor_response ~29-73). Rewrite them on top of core.py +
strategies so each file is reduced to its custom mapping + a thin transform(). Leave
mod_a01Hs00001ocUa3IAE (gated per-question outcome model) as-is apart from core.py reuse
already done in S10.
One commit per part, goldens after each.
```

### S13 — Pipeline di trasformazione a step espliciti · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch refactor/transform-steps.
Merge S10-S12 branches first. Read transform_rawdata.py and dispatcher.py IN FULL.
Golden tests byte-identical before/after.

Today one file's flow (load → DSL preprocess → module transform → enrich → UQv2 → write) is
smeared across transform_rawdata.py and dispatcher.py and communicates by MUTATING shared
dicts — worst case: transform_rawdata loads roster/email files from disk and INJECTS the
dataframes into module_config (~154-172), and dispatcher injects reporting_week and the
raw_data_pretransform_json column. Config must be immutable; enrichment data is an INPUT.

Restructure into src/qpipeline/stages/transform.py as an explicit, ordered step pipeline:
  load_raw → preprocess(dsl) → snapshot_raw_json → module_transform → enrich(roster, email)
  → compute_content_week → to_uqv2 → write_parquet
1. Each step is a named function: (ItemContext) -> ItemContext, where ItemContext is a small
   dataclass holding df, ProjectMetadata, enrichment inputs (roster_df, email_map_df loaded
   by a dedicated step, NOT stuffed into module_config), the ItemReport, and output info.
2. ItemReport replaces the mutated stats dict: it collects the same counters/keys (the
   ingestion .txt report and ledger transform_info must come out IDENTICAL — golden-compare
   a generated ingestion report in the tests if not already covered).
3. dispatcher.py shrinks to pure module resolution (STANDARD_DISPATCHER + ADHOC import);
   its pre/post-processing moves into the named steps.
4. The AGGREGATE branch stays a separate early exit (it will be reworked in S16) — just make
   the branching explicit and documented at the top of the stage.
5. INGESTION REPORT LOCATION: generate_report currently writes the .txt reports NEXT TO the
   raw files (inside RAWDATA_ROOT, deleting older reports by glob) — incompatible with the
   one-way EC2 inbound sync (S18). Move them to a reports/<project>/<week>/ area under
   PIPELINE_ROOT. Content stays IDENTICAL; only the destination changes. Update docs.
6. Public behaviour unchanged apart from point 5: same parquet outputs, same reports, same
   ledger/queue writes.
Commit per step extracted. Goldens after each commit.
```

### S14 — Schema UQA + derivazione per base (additivo, nessun consumer) · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch feat/uqa-schema.
Read CLAUDE.md, docs/pipeline.md, config.py (UQ_V2_DTYPES), and ALL smr_*/uqv2_*.sql
templates first — the derivation must absorb their shared heavy lifting. Golden tests green
(this section is ADDITIVE: no existing output changes).

Context (agreed design): UQA (Universal Quality Aggregated) is a second canonical parquet
schema at grain (project, reporting_week, workflow, rater_id, label) with additive counters.
Granular projects derive it from UQv2 via one SQL per base; aggregate projects will map into
it directly (S16). All non-granular reports will later read UQA only (S15).

1. Define UQA_DTYPES in config.py next to UQ_V2_DTYPES: mercury_project_id, segment,
   pipeline_project_id, reporting_week, workflow, rater_id (nullable), label (nullable),
   source_grain ('rater_label'|'rater'|'workflow'), jobs_total, jobs_correct, labels_total,
   labels_correct, tp, fp, tn, fn, labels_exact, labels_relative (ordm only, else 0),
   weight_total, weight_correct, pipeline_base, pipeline_metric, pipeline_project_target —
   all counters float64, dims string. Adjust only if the template analysis below demands it;
   document every deviation.
2. src/qpipeline/reporting/derive_uqa_{halo,multi,audit,ordm}.sql: DuckDB queries reading the
   week's UQv2 parquet and producing UQA rows. Move INTO these the logic currently duplicated
   across report templates: the (project_id, job_id, rater_id, parent_label) ROW_NUMBER dedup,
   the multi/ordm consensus chain (label_occurrences → majority → consensus → final_decision),
   the audit/halo job_override_score→job_correct handling, ordm's TRY_CAST ±1 exact/relative
   flags. Study smr_workflow_{multi,ordm,audit,halo}.sql side by side before writing.
3. Wire UQA production into the olap stage: after (or alongside) current report generation,
   write <project>/<week>/*_UQA.parquet atomically (tmp + os.replace, like UQv2). Existing
   reports keep running UNCHANGED off UQv2 — UQA has no consumer yet.
4. Verification (since no golden gate applies yet): a pytest test per base computing 3-4
   headline metrics from the new UQA parquet (e.g. workflow-level pass rate, a rater's
   correct/total, TP+FP+TN+FN sums) and asserting they equal the same numbers read from the
   CURRENT golden report CSVs for the fixture projects. This is the equivalence
   ground-preparation for S15.
Summarise: final UQA schema, what each base's derivation absorbs, any metric that could NOT
be reproduced at UQA grain (candidate to stay granular-only in S15).
```

### S15 — Report unificati su UQA (gate golden) · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch feat/reports-on-uqa.
Merge feat/uqa-schema and feat/postgres-state first. Read docs/refactor-plan.md §4, all
report SQL templates, queryrun.py, olap_sync.py. THE GATE: golden OLAP CSVs byte-identical.

1. Rewrite the aggregatable reports as SINGLE templates over UQA (no per-base variants):
   smr-workflow, smr-rater-label, smr-error-contribution, uqv2-quality-rater,
   uqv2-quality-rater-job, smr-rubric-analysis (halo-only: keep the halo restriction in the
   report registry, not in SQL duplication). Where base-specific columns exist in current
   outputs (e.g. ordm exact/relative roll-ups) use conditional column logic driven by a
   {base} parameter — the golden CSVs define exactly what each base's output must contain.
2. dmp-job-incorrect and smr-job-label are inherently granular: keep them per-base over UQv2
   (they may share Jinja macros if trivial, but do not force it).
3. queryrun.py: replace str.format_map(SafeDict) with Jinja2 StrictUndefined rendering —
   unknown placeholders must RAISE (today typos silently become bad SQL). Delete SafeDict.
4. Introduce a declarative report registry (src/qpipeline/reporting/registry.py): for each
   report — name, source ('uqa'|'uqv2'), template, required_grain
   ('workflow'|'rater'|'rater_label'), bases (None = all), output filename pattern. olap
   stage iterates the registry (replacing the hardcoded loop in olap_sync.generate_olap_reports)
   and SKIPS with a clear log any report whose required_grain exceeds the project's available
   source_grain. Report/partition completion is recorded in report_state (S9).
5. Migrate ONE report end-to-end first (smr-workflow), run the golden OLAP tests for all four
   bases, and only then proceed report by report, one commit each, goldens after each.
6. When all reports pass: delete the superseded per-base .sql templates and reconcile the
   final file count in the summary (expected: ~30 → ~4 derivations + ~6 reports + 2 granular
   families).
FALLBACK (agreed): if a report's golden equivalence genuinely cannot be met via UQA grain,
keep that report on its current per-base templates, document why, and move on — unification
is not all-or-nothing.
```

### S16 — Progetti AGGREGATE → mapper UQA · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch feat/aggregate-on-uqa.
Merge feat/reports-on-uqa first. Read docs/dsl-reference.md §module-aggregate,
aggregate_engine.py, and ALL THREE aggregate_transformers modules in full (they are ~95%
identical: two differ only in docstring, FILE_PREFIX and QUESTION_AGREEMENT_COLUMNS; the
third by ~53 lines). THE GATE: the aggregate fixture project's golden report CSVs must stay
byte-identical.

Today aggregate modules HAND-BUILD the final report CSV schemas (e.g. _rater_label_rows
mirrors smr_rater_label_multi.sql's zero-fill convention — see comment ~168-171), so any
template change silently diverges. Target: aggregate projects emit UQA and the S15 shared
report templates produce their CSVs like every other project.

1. New contract in src/qpipeline/transformers/aggregate/: per-project module exposes
   map_to_uqa(level_dfs: dict[str, pd.DataFrame], week, project: ProjectMetadata)
   -> pd.DataFrame conforming to UQA_DTYPES (validated on return — hard error listing
   offending columns). Shared helpers (weighted means, count reconstruction) live in
   aggregate/base.py.
2. Inspect the three existing modules' outputs to confirm counts (tp/fn/jobs) are available
   or reconstructible (rate × n). Where only workflow-grain data exists, emit
   source_grain='workflow' rows with rater_id/label NULL — the report registry (S15) will
   skip finer-grain reports for that project, matching today's hard-coded level lists.
3. Rework aggregate_engine.process_aggregate_item: glob level files as today, call
   map_to_uqa, write <project>/<week>/*_UQA.parquet atomically, mark the partition dirty in
   report_state; DELETE the direct report-CSV writing. The olap stage then produces the CSVs
   through the shared templates.
4. Collapse the three near-identical modules: shared logic to aggregate/base.py; each
   mod_<project_id>.py reduced to a config dict (FILE_PREFIX, QUESTION_AGREEMENT_COLUMNS,
   supported levels/grain) + map_to_uqa built from base helpers.
5. Golden compare: the aggregate fixture's report CSVs byte-identical to the S3 goldens.
   If a column ordering/formatting difference appears from the shared templates, fix it in
   the MAPPER (or report template parameter), never by editing goldens.
Summarise: per-project module size before/after, any level that could not be mapped to UQA.
```

### S17 — Dockerfile + compose + compatibilità Linux · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch feat/docker.
Read CLAUDE.md, settings.py, docs/refactor-plan.md §3. Prerequisites merged: S5, S9.

1. Dockerfile: python:3.12-slim, multi-stage (wheels → runtime), non-root user, installs
   .[postgres] — NO windows extra. Verify project_lookup.py imports pywin32 lazily INSIDE the
   function so the module imports on Linux; the CLI must hide or clearly error --project-sync
   on non-Windows.
2. docker-compose.yml: qpipeline + postgres:16 + named volumes; bind mounts /data/rawdata and
   /data/pipeline; env_file for Settings. Entrypoint runs `qpipeline migrate` then the CLI;
   default command = help. Scheduling: a supercronic-based service (or documented host cron)
   running `qpipeline run --auto`.
3. Linux compatibility sweep: grep for hardcoded backslashes, C:\ paths, Path.resolve on
   Windows-shaped paths, utf-8-sig writes (keep utf-8-sig ONLY where the output is consumed
   by Excel/Power BI — OLAP CSVs — and document each occurrence), filename characters invalid
   on either OS.
4. Smoke test: docker compose run with the golden fixture tree mounted and backend=postgres —
   full `run --auto` must complete and the golden comparison must pass on the produced outputs.
5. docs/deployment.md: image build, full env var reference (from Settings), volume layout,
   per-stage commands, migrations at startup.
```

### S18 — Sync SharePoint (rclone) + runbook EC2 + secrets · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch feat/ec2-runbook.
Read docs/pipeline.md (filesystem contract) and docs/deployment.md. Mostly design + scripts,
no pipeline code changes.

Context: on EC2, raw exports arrive in SharePoint and outputs must return to SharePoint (the
Data team syncs SharePoint→Databricks; Power BI reads the synced dashboard share). The
pipeline stays filesystem-based.

1. docs/ec2-runbook.md — rclone-based sync layer:
   - rclone remote for SharePoint/OneDrive (document the app-registration/auth flow — flag
     that M365/IT involvement is needed and should be requested EARLY),
   - SLIDING WINDOW (agreed policy): EC2 mirrors only the most recent SYNC_WINDOW_WEEKS
     (default 13, configurable) of data in BOTH directions; full history stays on SharePoint
     and keeps flowing to Databricks via the DataOps sync, untouched.
   - inbound: raw document library → /data/rawdata, one-way, BEFORE each run, filtered to the
     window: the wrapper computes the window's week-ending Fridays and generates an rclone
     filter file of /<project>/WE YYYY.MM.DD/** include rules. A local prune step deletes WE
     folders older than the window from /data/rawdata (ledger rows for aged-out files remain
     as history — see S9 note). Note that the change-detection hash is name+size so recommend
     --track-renames and flag that same-size in-place edits are invisible (known limitation),
   - outbound: /data/pipeline/{Data_Transformed,UniversalQualityV2,OLAP_Export} → dashboard
     library, one-way, AFTER the run, filtered to the partitions of the window (or, better,
     only the (project, week) partitions the run actually touched, read from pipeline_run
     summary); NEVER --delete (live Power BI dashboard and historical outputs behind it),
   - DECLARED LIMITATION to write in the runbook: raw files re-delivered for weeks OLDER than
     the window are not picked up by EC2. Escape hatch: temporarily raise SYNC_WINDOW_WEEKS or
     one-shot-sync a specific week folder, then run the pipeline.
   - INGESTION REPORTS: transform currently writes the per-file ingestion .txt reports NEXT TO
     the raw files (inside /data/rawdata) — incompatible with a one-way inbound sync. Relocate
     them to a reports/ area under /data/pipeline (small behaviour change; coordinate with S13
     if not already done there) or exclude *_report_*.txt from inbound sync and accept they
     stay EC2-local.
   - tools/run_cycle.sh: sync-in → qpipeline run --auto → sync-out → prune, per-step exit
     codes, flock against overlapping fires.
2. systemd service + timer units (or cron) with journald logging.
3. Secrets: source env vars from AWS SSM Parameter Store at boot (fetch script in
   ExecStartPre): postgres DSN, PBI webhook, Mode credentials, rclone config. State in the
   runbook that the current plaintext folderpath.env.local values (Mode password, PBI webhook
   signature) MUST be rotated at migration time.
4. EC2 provisioning checklist: sizing (pandas/DuckDB memory-bound — start t3.large/8GB), EBS
   for /data, security group (egress only: SharePoint/Graph, Mode API, PBI webhook; ingress
   none/SSM), Postgres choice (recommend RDS db.t4g.micro — state-only workload) vs container.
5. Document what does NOT move to EC2: --project-sync (Excel COM, manual Windows-side until
   the registry lives fully in Postgres) and sql_client.py (Streamlit, optional; can run in
   the container with a published port).
```

---

## 7. Decisioni aperte (verificare prima della sezione indicata)

1. **(prima di S9)** Power BI o il team Data leggono direttamente `snapshot_rawdata_folders.csv`
   o `transformation_queue.csv` dallo share? Se sì, mantenere un export CSV dopo il cutover.
2. **(prima di S9)** L'output legacy Parquet (`OUTPUT_LEGACY=1`) è ancora consumato da qualcuno,
   o si può spegnere e restare solo su UQv2 (+ UQA)?
3. **(prima di S14)** Il team Data/Databricks vuole consumare anche i Parquet UQA oltre a UQv2 e
   ai CSV OLAP? (Uscirebbero gratis dal sync — potrebbero semplificare i loro job.)
4. **(prima di S17)** RDS vs Postgres in container su EC2 (raccomandato RDS db.t4g.micro).
5. **(prima di S18)** App registration Microsoft Graph per rclone: coinvolgere IT/M365 per tempo.
6. **(dopo S2)** Decommissionare manualmente la cartella `CQR_ROOT_PATH` su SharePoint ed eventuali
   consumer schedulati del file `cqr_*.xlsx`.
7. **(deciso 2026-07-09)** Sync EC2↔SharePoint a finestra scorrevole di ~13 settimane (3 mesi):
   lo storico resta su SharePoint e continua a fluire verso Databricks via DataOps. Correzioni
   a settimane fuori finestra richiedono un allargamento temporaneo della finestra.
8. **(annotato 2026-08-06, da valutare per il codice nuovo v2)** Polars al posto di pandas per i
   moduli scritti da zero in v2. NON un retrofit dell'esistente: il contratto dei transformer è
   `pd.DataFrame` ovunque (dispatcher, `EVAL_DTYPES`, semantiche `pd.NA` di `mod_generic`), non
   c'è test suite a coprire le differenze di semantica null/casting, e il lavoro CPU-bound
   (consensus/scoring/livelli QL) vive già in DuckDB multi-thread — il guadagno su un retrofit
   sarebbe marginale a fronte di rischio alto. Dove invece paga in v2: parsing CSV multi-thread,
   lazy/streaming per contenere la memoria in container, interop Arrow zero-copy con DuckDB
   (`con.register` accetta frame Polars). Nota: Polars non è una leva per la containerizzazione
   in sé — i veri blocchi sono Excel COM/pywin32 (masterfile) e lo stato su file SharePoint,
   già indirizzati altrove in questo piano.
