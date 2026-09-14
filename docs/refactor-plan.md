# Refactor Plan — Quality Pipeline (v3)

> Piano di refactoring verso un'architettura containerizzata (Docker su EC2) con stato su Postgres.
> Versione 3 (2026-09-14): rimuove le sezioni superate dal refactor pragmatico della QL table ladder
> avvenuto nel codice reale (2026-08, vedi `CLAUDE.md`), indipendentemente da questo piano.
> **In particolare sono state rimosse per intero**: la vecchia S2 (deprecazione CQR/SPOTCHECK — già
> avvenuta nel repo), l'intera sezione §4 "UQA" e le sezioni S14-S16 che la implementavano (lo
> schema aggregato unificato che proponevano non è mai stato costruito così; al suo posto esiste
> oggi, nel codice, la **QL table ladder** — 6 livelli + `ql-stream` — con un design diverso: vedi
> `CLAUDE.md` per lo schema autorevole e aggiornato). Le sezioni superstiti sono state corrette dove
> citavano file/moduli/nomi non più esistenti (layer OLAP legacy: `olap_sync.py`, `queryrun.py`,
> i template `smr_*.sql`, `query_map_info.py`, il vecchio schema `UQv2`/`UQ_V2_DTYPES`, il modulo
> `AGGREGATE`/`aggregate_engine.py`), ma **non sono state riverificate riga per riga**: prima di
> eseguire una sezione, un agente deve comunque leggere il codice reale e trattare questo piano come
> intento/target, non come verità corrente. Vedi le note "⚠️ da rivalidare" sparse nel documento.
>
> I prompt sono in inglese (rendono meglio) e pronti da incollare in una nuova sessione Claude Code.

---

## 1. Regole comuni per tutti gli agenti

Ogni sezione va eseguita in una **sessione agente separata**, su un **branch dedicato**, e rispetta
queste regole (sono ripetute nei prompt, ma valgono sempre):

1. Leggere `CLAUDE.md` e i documenti indicati **prima** di toccare il codice — `CLAUDE.md` è la
   fonte di verità sullo stato attuale del codice, questo piano è il target/intento.
2. La pipeline è in produzione (alimenta un dashboard Power BI attivo sulle tabelle QL). Nessun file
   sotto `PIPELINE_ROOT_PATH` va toccato. Niente big-bang: ogni sezione lascia la pipeline funzionante.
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
- **Side-effect a import-time**: CONFERMATO ancora reale (verificato 2026-09-14). A livello di
  modulo (fuori da funzioni), `rawdata_fetch.py:22`, `transform_rawdata.py:33` e `ql_sync.py:44`
  chiamano tutti `pipeline_utils.load_project_info(...)` (lettura Excel del masterfile) al semplice
  `import`; `powerbi.py:9` bakea l'URL del webhook PBI a import invece di rileggerlo dentro
  `powerbi_refresh()`. `main.py` importa questi tre moduli in modo lazy dentro `main()` proprio per
  aggirare il problema — ma la sua stessa `setup_logging()` (riga 56) gira a import time, non dentro
  `main()`. Nessun modulo è importabile senza l'albero cartelle. Testabilità zero.
- **`pipeline_utils.py` god-module**: registry, date, I/O, hashing, eval table, code — tutto insieme
  (CONFERMATO 1233 righe al 2026-09-14, in crescita rispetto alle 852 di luglio 2026).
- **Stato su CSV fragile**: coda riscritta per intero a ogni item senza atomicità in più punti;
  `FileLock` con race TOCTOU, non crash-safe (confermato ancora presente: vedi il gotcha "`FileLock`
  doesn't clean up on crash" in `CLAUDE.md`); `pop()` non marca l'in-flight (confermato: gotcha
  "`TransformationQueueManager.pop()` has no processing marker" in `CLAUDE.md` — **questo debito è
  ancora reale oggi**, non è stato risolto dal refactor QL).
- **Nessuna validazione DSL**: config malformata → `{}` silenzioso (confermato ancora vero in
  `CLAUDE.md`: "There is no schema validation on this JSON: a malformed config silently becomes
  `{}`"); contratti = dict non tipizzati; errori transformer via `stats["transform_error"]` per
  convenzione.
- **Duplicazione nei transformer**: ~40-50% mechanical duplication stimata nel 2026-07 tra i moduli
  `mod_*.py` (⚠️ da rivalidare quantitativamente, ma la struttura a moduli paralleli non è cambiata).
- **Config Windows-coupled**: default `C:\` nei path (ancora veri, per design — Postgres/S9 li
  rimuoverà). **RISOLTO per la parte dotenv**: confermato che `.env` è oggi risolto rispetto alla
  root del repo (`config.py:7-9`, `Path(__file__).resolve().parent.parent / ".env"`), non alla CWD —
  questa parte del debito non esiste più, S5 non deve rifarla, solo preservarla in `Settings`. Excel
  COM per `--project-sync` resta Windows-only per design. CSV `utf-8-sig`.

~~**Client Mode API duplicato tra `queue_lookup.py` e `project_lookup.py`**~~ — **RISOLTO nel
codice reale**, non più un debito: esiste oggi `pipeline_lib/lookups/mode_client.py` come unica
implementazione REST/Mode, con `queue_lookup.py`/`project_lookup.py`/`objective_cache.py` come thin
users (vedi `CLAUDE.md` §"Mode Analytics client"). La voce equivalente in S7 va quindi saltata o
ridotta a una verifica di conformità, non riscritta da zero.

~~**Boilerplate CTE copiato in ~30 template SQL**~~ — **RISOLTO/SUPERATO**: l'intero layer OLAP
legacy (`olap_sync.py`, `queryrun.py`/SafeDict, i ~30 template `smr_*.sql`) è stato **rimosso dal
repository nel 2026-08**, non refactorizzato. Al suo posto esiste oggi un set molto più piccolo e
già de-duplicato di template DuckDB (`pipeline_lib/sql/levels/*.sql`, 4 fact + 6 level, resi con un
renderer strict in `runner.py`) — vedi §"SQL templates" in `CLAUDE.md`. Le sezioni che proponevano
di deduplicare l'OLAP legacy (S15, e parti di S9/S13) sono superate da questo fatto, non solo dal
design UQA proposto qui.

### Debiti di design (modifiche strutturali ancora da fare)
- **Snapshot/diff → ledger per-file**: il diff "ultime due snapshot" è ancora oggi una CDC fatta in
  casa (`rawdata_fetch.generate_rawdata_snapshot`/`compare_rawdata_snapshots`), con stato implicito
  e crescita illimitata del CSV. Debito reale, non risolto dal refactor QL. Sostituibile da una
  tabella per-file (`hash_corrente` vs `hash_processato`): idempotente per costruzione.
- **Tracking della materializzazione fuori dalla coda**: nel codice reale oggi il tracking della QL
  sync vive come colonna `ql_sync` su `transformation_queue.csv` (valori `""`/`true`/`failed`/
  `no_parquet`/`aggregate`/`skipped_backfill`, vedi `CLAUDE.md` §"Queue tracking") — non nel design
  "report_state per-partizione" che questo piano proponeva per l'OLAP legacy (ormai rimosso). Il
  problema di fondo (stato di derivazione bolted-on sulla riga di coda invece che su una vera tabella
  per-partizione) resta valido come debito, ma S9 va riletto sostituendo "OLAP dirty-partition" con
  "QL sync per (progetto, settimana, livello)".
- **Pipeline di trasformazione esplicita**: oggi il flusso load→preprocess→transform→enrich→eval→write
  è ancora spalmato su più file (`transform_rawdata.py`, `dispatcher.py`) e comunica mutando dict
  condivisi. Debito reale, non risolto.
- **Status masterfile non documentati**: il masterfile live può contenere anche `Blocked - Issue`,
  `In Progress`, `Unknown`; il codice esclude solo Hidden/Deprecated, quindi questi vengono
  processati come attivi (alcuni con config vuota → falliranno in silenzio a transform). ⚠️ da
  rivalidare con un censimento aggiornato del masterfile live. Gestione esplicita proposta in S7.

### Bug puntuali (CONFERMATI 2026-09-14, pronti per S1)
> Il layer OLAP legacy citato in due delle voci originali (`smr_workflow_multi.sql`,
> `query_map_info.py`) è stato rimosso interamente dal repository nel 2026-08 — quelle voci sono
> state tolte da questa lista perché i file non esistono più. Tutte le voci sotto sono state
> riverificate riga per riga nel codice reale.
- `rawdata_fetch.py:192` — `raise` nudo senza eccezione attiva (dentro `scan_rawdata_project_folder`,
  quando `project_config` è vuoto e il progetto è attivo). Solleva `RuntimeError: No active
  exception to re-raise` se non c'è un'eccezione in corso.
- `queues.py:139` (spostato da 125) — `SnapshotManager.get_snapshot_item` rotto: usa la variabile
  `snapshot_id` (mai definita nello scope, il parametro si chiama `item`) alla riga 148 → `NameError`
  certo se chiamato. Nessun chiamante in tutto il repo.
- `mod_uqd.py:505-506` / `535-536` — `result` costruito due volte; la prima costruzione (505-506) è
  morta, tra le due si usano solo `rater_labels_pivoted`/`auditor_labels_pivoted`.
- **Riscritture non atomiche della coda**: CONFERMATO su tutti i metodi di scrittura di
  `TransformationQueueManager` — nessuno usa il pattern atomico. Tutti scrivono con
  `df.to_csv(self.filepath, index=False)` diretto sul file live: `pop` (riga 358),
  `complete_transform` (402), `mark_ql_sync` (426), `reset_ql_sync` (445),
  `mark_ql_backfill_skipped` (468). Per confronto, `SnapshotManager.prune` (186-188) nello stesso
  file usa correttamente tmp-file + `os.replace()` — è il pattern da replicare sugli altri cinque.

### Cosa si preserva
- Il modello a stadi indipendenti e rilanciabili singolarmente.
- Lo schema canonico **eval table** (`EVAL_DTYPES` in `pipeline_lib/config.py` — rinominato da
  `UQ_V2_DTYPES`/"UQv2" nel refactor 2026-08) e le scritture Parquet atomiche.
- DuckDB come motore di derivazione/report embedded sui Parquet (oggi: la QL table ladder via
  `pipeline_lib/sql/levels/`).
- La DSL config-driven nel masterfile Excel (con validazione aggiunta).

---

## 3. Architettura target

| Decisione | Scelta |
|---|---|
| Ruolo Postgres | Stato e orchestrazione: registry progetti, **file ledger**, claim di lavorazione, stato di sincronizzazione QL (equivalente del vecchio "report_state" ma per livello QL, non per report OLAP), log dei run. Non è un data warehouse: i dati restano Parquet. |
| Motore report | DuckDB sui Parquet (eval table + QL ladder). Nessuna riscrittura in dialetto Postgres. Non si introduce un nuovo schema aggregato "UQA": quello che l'UQA doveva risolvere (unificare progetti granulari e PREAGGREGATED) è già risolto nel codice reale dalla QL ladder — vedi `CLAUDE.md`. |
| Masterfile Excel | Resta l'interfaccia di authoring; stage `registry-sync` lo valida (pydantic, fail-fast per progetto) e lo materializza in Postgres. `--project-sync` (Excel COM) resta utility Windows-only fuori dal container. |
| Percorsi dati | Un solo schema canonico multi-livello: l'**eval table** (livello 0, granulare) + la **QL table ladder** (livelli 1-6 più `ql-stream`), già derivata via DuckDB nel codice attuale. Il container esegue esattamente questa pipeline, non ne introduce una parallela. |
| Scambio SharePoint su EC2 | Sidecar `rclone`: sync-in raw → run → sync-out output. Contratto col team Data (SharePoint→Databricks) invariato. |
| Scheduling | cron/systemd timer (o equivalente in container) che lancia `python main.py --auto`; log dei run in Postgres. |
| Secrets | Env var da AWS SSM/Secrets Manager; rotazione delle credenziali Mode e del webhook PBI alla migrazione. |

### Layout target del repository

```
quality_pipeline/
├── pyproject.toml
├── Dockerfile
├── docker-compose.yml              # pipeline + postgres per sviluppo locale
├── migrations/                     # SQL numerate + runner minimale
├── src/qpipeline/
│   ├── cli.py                      # typer: snapshot|transform|ql|pbi|registry-sync|migrate|run --auto
│   ├── settings.py                 # pydantic-settings, fail-fast, niente default C:\
│   ├── models/                     # ProjectMetadata, DSL (union su "module"), TransformResult
│   ├── registry/                   # loader Excel → validazione → tabella project
│   ├── state/                      # repos Postgres: ledger, ql_sync_state, runs (psycopg3)
│   ├── stages/                     # scan.py, transform.py (pipeline a step), ql.py, publish.py
│   ├── transformers/
│   │   ├── core.py                 # step condivisi (info columns, clean id/date, output assembly)
│   │   ├── strategies/             # outcome.py, multi_unpivoted.py, pivoted.py, rubric.py
│   │   ├── sources/                # uqd.py, cvs.py, halo.py, gala.py (thin adapter)
│   │   ├── adhoc/                  # mod_<project_id>.py (config + hook)
│   │   └── preaggregated/          # engine + reshape module per-progetto (ex "aggregate/")
│   ├── ql/                         # i template pipeline_lib/sql/levels/ attuali, portati nel nuovo layout
│   └── io/                         # storage/fs helpers, mode_client.py
├── tests/                          # golden harness + fixtures
└── tools/                          # ex utils/ + project_sync_windows.py + script di migrazione
```

### Flusso in produzione (EC2)

```
SharePoint (raw exports)
   │  rclone sync-in
   ▼
/data/rawdata ──► container qpipeline ──► /data/pipeline (Data_Tables: eval + QL parquet/csv)
                        │    ▲                   │  rclone sync-out
                        ▼    │                   ▼
                   Postgres (stato)         SharePoint ──► team Data ──► Databricks
                                                 │
                                                 └──► Power BI (webhook refresh invariato, legge Data_Tables/csv)
```

---

## 4. Mappa delle sezioni

```
Wave A (subito, indipendente):      S1 igiene+bugfix (voci confermate riga per riga il 2026-09-14, pronta per l'esecuzione)
Wave B (prerequisito di tutto):     S3 golden harness  ← ⚠️ da riscrivere: confronto contro l'eval table + QL ladder attuali, non più contro OLAP/queryrun (rimossi)
Wave C (fondamenta):                S4 src layout → S5 settings/lazy-init → S6 logging
Wave D (modelli):                   S7 registry tipizzato → S8 contratto transform
Wave E (stato):                     S9 Postgres (ledger + claim + stato QL sync + runs)
Wave F (transformer):               S10 core condiviso → S11 strategie generic → S12 famiglia rubric
                                    → S13 pipeline a step esplicita
Wave H (deploy):                    S17 Docker → S18 rclone/EC2 runbook
```

> **Rimosse in questa revisione**: la vecchia S2 (CQR/SPOTCHECK — già rimossi dal repo, non serve più
> una sezione dedicata) e l'intera Wave G (S14 schema UQA, S15 report su UQA, S16 progetti
> PREAGGREGATED → UQA): l'unificazione dei percorsi granulare/PREAGGREGATED che proponevano è già
> avvenuta nel codice reale, con un design diverso (la QL table ladder), indipendentemente da questo
> piano. Non c'è più un'unificazione da fare in quella direzione.

| Sez. | Contenuto | Modello | Rischio | Dipende da |
|---|---|---|---|---|
| S1 | Dead code + bugfix (verificata riga per riga il 2026-09-14, pronta per l'esecuzione) | Sonnet | Basso | — |
| S3 | Golden-master harness (⚠️ da riscrivere contro eval+QL, non OLAP) | Opus | Medio | S1 |
| S4 | pyproject + src layout | Sonnet | Basso | S3 |
| S5 | Settings pydantic + niente side-effect import | Opus | Medio | S4 |
| S6 | Logging unificato | Sonnet | Basso | S5 |
| S7 | Registry tipizzato + validazione DSL (il client Mode unico esiste già, vedi §2) | Opus | Medio | S5 |
| S8 | Contratto transformer tipizzato | Sonnet | Basso | S7 |
| S9 | Stato su Postgres (ledger, claim, stato QL sync, runs) | Opus | Medio | S7 |
| S10 | Step condivisi transformer | Opus | **Alto** | S3, S8 |
| S11 | mod_generic → strategie | Opus | **Alto** | S10 |
| S12 | Famiglia rubric (HALO/GALA) + adhoc | Opus | **Alto** | S10 |
| S13 | Pipeline di trasformazione a step espliciti | Opus | Medio | S10–S12 |
| S17 | Dockerfile + compose + compat Linux | Opus | Medio | S5, S9 |
| S18 | rclone/EC2 runbook + secrets | Opus | Basso | S17 |

---

## 5. Sezioni

### S1 — Igiene: dead code + bugfix · Sonnet

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch chore/hygiene.
Read CLAUDE.md first. Production ETL pipeline, no test suite yet: make ONLY the changes below
(all confirmed against the code as of 2026-09-14; line numbers may have drifted slightly since,
re-check before editing). Verify each edited file with
python -c "import ast; ast.parse(open('<path>').read())".
One commit per numbered item. If grep finds a caller for anything marked unused, leave it and
note it in the summary instead of deleting.

DELETIONS (verified unused):
1. pipeline_lib/project_transformers/"tmp_mod_quiz copy.py" — entire file (old fork of
   mod_halo.py; filename contains a space so it cannot be imported; no importers).
2. pipeline_lib/pipeline_utils.py — large commented-out blocks (hash_directory_metadata,
   hash_dir, generate_rawdata_report, extract_zip_file); locate by grep, line numbers drift.
3. pipeline_lib/queues.py — SnapshotManager.get_snapshot_item (line 139, references an
   undefined `snapshot_id` at line 148 instead of its own `item` parameter — guaranteed
   NameError if ever called; confirmed zero callers repo-wide) and
   TransformationQueueManager.append_df after confirming no callers.
4. pipeline_lib/pipeline_utils.py — unused `hasher` locals in hash_header and hash_file.

BUGFIXES (minimal, no behaviour change beyond the fix):
5. pipeline_lib/rawdata_fetch.py:192: bare `raise` with no active exception, inside
   scan_rawdata_project_folder when project_config is empty and the project is active (today
   raises "RuntimeError: No active exception to re-raise" instead of a meaningful error).
   Replace with raise ValueError(...) carrying a message describing the real condition.
6. pipeline_lib/project_transformers/mod_uqd.py:505-506: `result` built once here and discarded,
   rebuilt at 535-536 (the one actually used) — remove the dead first construction; only
   rater_labels_pivoted/auditor_labels_pivoted are used in between.
7. pipeline_lib/queues.py — ALL of TransformationQueueManager's whole-file rewrites are
   non-atomic (confirmed): pop (line 358), complete_transform (402), mark_ql_sync (426),
   reset_ql_sync (445), mark_ql_backfill_skipped (468) — each does
   df.to_csv(self.filepath, index=False) directly on the live file (crash = truncated queue).
   Make each atomic with the tmp-file + os.replace pattern SnapshotManager.prune already uses
   (lines 186-188 of the same file). Keep locking and semantics identical.
```

### S3 — Golden-master harness (prerequisito di tutto) · Opus

> ⚠️ **Questa sezione va riscritta prima di essere eseguita**, non solo aggiornata: la sua STEP 2
> originale confrontava l'output contro il layer di report OLAP (`queryrun.py`/`olap_sync.py`,
> template `smr_*.sql`), che non esiste più nel repository (rimosso 2026-08). Il confronto va fatto
> oggi contro l'**eval table** (parquet livello 0, invariato nel principio) e contro le **tabelle QL**
> prodotte da `ql_sync.py`/`pipeline_lib/sql/levels/` (6 livelli + `ql-stream`, vedi `CLAUDE.md` per lo
> schema). Le liste di fixture per progetto (STEP 1) restano presumibilmente valide come canovaccio
> — verificare che i progetti citati esistano ancora e non siano stati deprecati/rinominati nel
> masterfile — ma vanno anche aggiunti fixture che esercitino i livelli QL e il percorso
> PREAGGREGATED (rinominato da "AGGREGATE" nel 2026-08; la vecchia sezione qui sotto usa ancora il
> nome legacy "AGGREGATE" e va corretta).
>
> **Censimento fixture rifatto il 2026-09-14** sul masterfile live: 3 dei progetti del vecchio
> censimento 2026-07-09 sono spariti DEL TUTTO dal masterfile (righe rimosse, non solo
> deprecate) — `a01TR00000ZeU3KYAV` (Falcon Creator Content, copriva UQD multi),
> `a01TR00000Eb8K1YAJ` (MAdLlama), `a01Hs00001ocUa0IAE` (Clickbait V2, copriva CVS). Vanno
> sostituiti con altri progetti attivi che coprano UQD-multi e CVS prima di poter costruire le
> fixture. Il progetto Calathea usa i segmenti `1`/`2` (non `n1`/`n2`, quella era solo una
> notazione informale nel censimento originale). Il masterfile ha oggi una sola riga
> Hidden/Deprecated in tutto (Chive segmento 1) — la prassi reale sembra essere rimuovere la riga
> piuttosto che marcarla Deprecated, utile da sapere per STEP 1d. Bonus: esiste già un caso reale
> di status non canonico da poter usare al posto del progetto sintetico "Blocked - Issue" previsto
> al punto (d) sotto — `a01TR000011RENbYAO-1` (Waxmallow, segmento ADHOC) è oggi in status
> **"In Progress"**.

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch test/golden-harness.
Read CLAUDE.md, docs/pipeline.md, docs/project-objective-plan.md and docs/dsl-reference.md first.

Goal: a pytest golden-master harness that captures CURRENT transform + QL-sync behaviour, so the
refactor can prove behavioural equivalence. Do NOT modify pipeline code except where strictly
needed to inject paths (prefer monkeypatching pipeline_lib.config constants).

STEP 1 — Fixture extraction (tools/make_fixtures.py, re-runnable):
Re-run a fresh census of the LIVE masterfile (project_master_list.xlsx under PIPELINE_ROOT_PATH,
READ-ONLY, never write to it or to RAWDATA_ROOT_PATH) to pick one representative active project
per transformer module (HALO, GALA, UQD audit, UQD multi, CVS, GENERIC audit/multi/outcome, ADHOC,
PREAGGREGATED) and per base (halo/multi/audit/ordm) — the specific project IDs and weeks from the
2026-07-09 census in an earlier version of this plan are likely stale (projects get deprecated);
verify each is still active and has recent data before using it.
Processing rules:
a) SAMPLE large files to a few thousand rows (deterministic: first N after sorting), keeping
   every distinct label/queue/vendor_tag value present so transformer branches are exercised.
b) ANONYMISE deterministically (stable mapping, seeded hash): rater/auditor/actor IDs → fake
   digit-only IDs >10 digits (id_format_check requires >10 digits, no 'e'/'E'!), emails →
   fake emails, free-text content columns → short placeholder text. Keep dates, labels,
   scores, statuses, structural columns INTACT — they drive the logic. Preserve each file's
   original header row exactly (dataset-type detection matches on headers).
c) SYNTHETIC fixtures (no real project exists) for any DSL branch not covered by a real project:
   invent tiny projects with valid DSL configs per docs/dsl-reference.md and hand-crafted CSVs.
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
   through the queue like the real pipeline does) and compare the resulting eval parquet against
   tests/golden/<project>/*.csv as canonicalised CSV (rows sorted, columns sorted, floats
   rounded to 9 decimals, NA normalised). Provide an update-golden mechanism (env var or
   pytest flag) to (re)record.
3. test_ql_golden.py: run `ql_sync.ql_sync` (or the equivalent PREAGGREGATED path) for every
   fixture project and compare each produced QL table (ql-label through ql-project, plus
   ql-stream where applicable) against tests/golden/<project>/ql-<level>.csv, canonicalised the
   same way. Cover at least one project per base (halo/multi/audit/ordm) and the PREAGGREGATED
   engine's declared-vs-rolled-up levels.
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
   Check first whether `.env` is already resolved relative to the repo root (CLAUDE.md claims
   this was already fixed) rather than the CWD — if so, this task only needs to preserve that
   behaviour in Settings, not fix it.
   config.py keeps exporting the same constant NAMES (derived paths, DATASET_HEADER,
   EVAL_DTYPES, BASE_CODE_MAP, START_DATE_DEFAULT, OUTPUT_*) computed from Settings, so
   downstream modules don't change in this task.
   queue_lookup.py / project_lookup.py / objective_cache.py currently read MODE_* env vars —
   point them at Settings instead (verify current behaviour first; CLAUDE.md documents a single
   shared mode_client.py, this is a smaller change than the original plan assumed).

B) Remove import-time side effects:
   - rawdata_fetch.py, transform_rawdata.py, ql_sync.py each instantiate queue managers and/or
     call load_project_info (an Excel read!) at module import — verify which ones still do this.
     Move inside entry-point functions or functools.lru_cache accessors (masterfile read at most
     once per process).
   - powerbi.py bakes the webhook URL at import — read inside powerbi_refresh().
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

### S7 — Registry tipizzato + validazione DSL · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch refactor/typed-registry.
Read CLAUDE.md, docs/dsl-reference.md (FULL formal spec of _project_config) and
docs/dsl-authoring-guide.md. Golden tests green before and after.

Note: the Mode API client duplication this section originally targeted has ALREADY been fixed in
the current code (a single pipeline_lib/lookups/mode_client.py is the sole implementation; other
lookup modules are thin users) — do not redo that work, just verify it and move on.

Goal: typed, validated project registry — malformed configs must fail LOUDLY per-project
(today malformed JSON silently becomes {} and dies later at transform time).

1. src/qpipeline/models/project.py:
   - ProjectConfig: pydantic discriminated union on "module" (HALO, GENERIC, UQD, CVS, GALA,
     ADHOC, PREAGGREGATED — the legacy DSL value "AGGREGATE" is canonicalised to "PREAGGREGATED"
     before dispatch in the current code; SPOTCHECK was removed entirely, it no longer exists)
     with per-module module_config sub-models mirroring docs/dsl-reference.md exactly (keys,
     defaults). ConfigDict(extra='allow') + a warning listing unknown keys, so undocumented-but-used
     keys don't break loading.
   - ProjectMetadata: fields currently produced by pipeline_utils.get_project_metadata: ids,
     names, status, is_active, raw_folder_name, start/end dates, target normalised to 0-1 float,
     methodology, metric, data_type, base, config. CONFIRMED target resolution today: the
     masterfile column `_project_target` (old name) is gone, but pipeline_utils.get_project_target
     (lines ~272-298) still reads a `project_target` column from the masterfile and is used as a
     FALLBACK by ql_sync.py:174 when the objective/target cache doesn't resolve — model both paths
     (cache first, masterfile fallback), don't assume cache-only. Add a cached compiled
     files_filter regex property: CONFIRMED rawdata_fetch.py:208 compiles the regex and
     rawdata_fetch.py:215-216 mutates the shared project_config dict in place
     (project_config['files_filter_regex']/['files_filter_pattern']) — remove that mutation.
2. src/qpipeline/registry/loader.py: load_projects(masterfile_path) -> list[ProjectMetadata].
   Absorbs load_project_info + get_project_metadata + related helpers. On validation error for
   one project: log a clear error (project_id + offending field), EXCLUDE it, continue; report
   all invalid projects at the end of loading. Never abort the whole run for one bad row.
   STATUS VOCABULARY: re-census the live masterfile for non-canonical statuses ("Blocked - Issue",
   "In Progress", "Unknown", etc. — only Hidden/Deprecated are excluded today, so these are
   silently processed as active). Model status as an enum with an explicit policy: keep processing
   them (current behaviour) but log a warning per project with a non-canonical status; make the
   accepted set a single constant so tightening it later is a one-line change.
3. Migrate callers (rawdata_fetch, transform_rawdata, ql_sync, preaggregated_engine, dispatcher,
   transformers) to the typed objects; give ProjectMetadata a .module_config property; keep a
   .to_dict() escape hatch so ADHOC modules keep working unchanged.
4. tools/validate_masterfile.py: loads the LIVE masterfile through the new loader, prints a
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
   exhaustive — mod_generic.py alone has many such paths.
3. dispatcher.process_dataframe catches TransformError and converts it to the exact shape it
   returns today (df=None + stats containing transform_error) so transform_rawdata.py's
   failed-item handling and ingestion reports are untouched.
4. Modules return TransformResult; dispatcher adapts.
Golden suite byte-identical. Add one fixture with a deliberately broken config asserting the
failed-item path still marks the queue item failed with the same transform_info keys.
```

### S9 — Stato su Postgres: ledger per-file, claim, stato QL sync, runs · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch feat/postgres-state.
Read CLAUDE.md, docs/pipeline.md (§Queue Management), pipeline_lib/queues.py and
pipeline_lib/rawdata_fetch.py IN FULL first. Golden tests green throughout (backend csv stays
default).

Goal: replace the snapshot-pair/CSV design with a per-file LEDGER in Postgres, behind a
repository interface; CSV backend remains available until cutover.

Design rationale (agreed): today change detection = diff of the LAST TWO full snapshots
(unbounded append-only CSV, fragile pairing, no explicit "processed" state). Target: one row
per physical file with current vs processed hash — "needs work" is a WHERE clause,
idempotent by construction. QL-sync tracking moves out of the queue's ql_sync column into a
dedicated dirty-partition table (this replaces the old "OLAP tracking" framing of this section —
there is no OLAP layer left, but the same structural problem exists for the ql_sync column today).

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
   - ql_sync_state: project_id, reporting_week date, ql_level text, input_fingerprint text,
     generated_at timestamptz, ok bool, PK (project_id, reporting_week, ql_level).
   - pipeline_run: id, stage, started_at, finished_at, ok bool, summary jsonb.
3. src/qpipeline/state/: LedgerRepo + QlSyncStateRepo + RunRepo (psycopg3, plain SQL, short
   transactions). Claim must be REAL: UPDATE ... SET state='processing' WHERE id = (SELECT id
   FROM file_ledger WHERE state='pending' AND current_hash IS DISTINCT FROM processed_hash
   ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING * — fixes the documented
   double-processing hazard (`TransformationQueueManager.pop()` has no "processing" marker today).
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
     (project, reporting_week) partitions DIRTY by deleting their ql_sync_state rows.
   - ql stage: driven by dirty partitions (transformed ledger rows whose (project, week, level)
     lacks a ql_sync_state row) instead of the queue's ql_sync column; write ql_sync_state on
     success. Full QL regeneration = DELETE FROM ql_sync_state (expose as
     `qpipeline ql --reset[-project X]`, replacing reset_ql_sync).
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
(dispatcher, transformer_utils, mod_generic, mod_halo, mod_gala, mod_uqd, mod_cvs, the ADHOC
modules present today — mod_spotcheck no longer exists, removed in 2026-08).
Golden tests byte-identical: run after EVERY module migration; if a diff appears STOP and
reconcile, never adjust goldens.

Prior analysis (2026-07, re-verify): ~40-50% mechanical duplication. Extract into
src/qpipeline/transformers/core.py (new module; may call transformer_utils):
1. resolve_info_columns(df, rules, overrides, stats): the INFO_COLUMN_RULES fallback loop
   duplicated in mod_halo and mod_gala. Parametrised by the rules dict (each module keeps its
   own rules constant).
2. clean_ids_and_dates(df, id_cols, date_col, stats): the convert_tricky_date → null-count →
   filter → id_format_check → mask → stats["skipped_invalid_id"] → filter sequence duplicated
   across multiple modules. DIFF all occurrences first; support their variations (optional
   auditor_id, hashed job_id) via parameters, not copies.
3. assemble_long_output(...): the to_long → add_binary_flags → add_responses_match → weight
   tail shared by mod_cvs and mod_uqd.
4. transform_entrypoint decorator: the stats-init/row-count wrapper duplicated in every module.
5. extract_labels: identical in mod_cvs and mod_uqd.
6. Any other verified near-duplicate helper pairs found by diffing the modules.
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

mod_generic.generic_transform fuses multiple methodologies in one large function. Restructure
into src/qpipeline/transformers/strategies/:
- common.py: the shared linear prefix (info_columns resolution, exclude_if pre-filter,
  excluded_labels, hash_job_id, reporting_week fallback).
- outcome.py, multi_unpivoted.py, pivoted.py (audit + multi pivoted stay together — they
  share the pivoted-labels machinery — splitting only at the genuine auditor/no-auditor
  divergence).
- mod_generic.transform remains the dispatcher-facing entry point delegating by methodology.
Preserve EXACT semantics, including as_boolish_series coercion rules and every stats counter
name (ingestion reports depend on them). One commit per extracted strategy, goldens after each.
```

### S12 — Famiglia rubric (HALO/GALA) + snellimento ADHOC · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch refactor/rubric-family.
Merge refactor/transformer-core first. Golden tests byte-identical before/after.

Part A — rubric: mod_halo.py and mod_gala.py contain near-identical rubric machinery
(generate_rubric heuristic → melt → norm_penalty → rubric_score); gala only prepends JSON→dict
answer parsing. Diff the two files carefully FIRST and list every genuine behavioural
difference in a comment block. Then extract src/qpipeline/transformers/strategies/rubric.py
parametrised by: input-preparation hook (gala's JSON parsing), info-column rules, and the
vendor-tag/audit-status correctness rule. mod_halo and mod_gala become thin adapters.

Part B — adhoc: CONFIRMED census as of 2026-09-14 — 5 ADHOC modules use the transform() contract
(the other 5 ADHOC-named modules are PREAGGREGATED reshape modules using generate_report(), out
of scope here — see S13 note): mod_a01Hs00001ocUa3IAE-0_Ogden.py,
mod_a01Hs00001ocUa3IAE-1_Ogden.py, mod_a01Hs00001ocUa8IAE-0_Conness.py,
mod_a01Hs00001ocUabIAE-0_Uolo.py, mod_a01TR000011RENbYAO-1_Waxmallow.py. For each that reuses the
standard column-map → clean → to_long → confusion/weight pattern, rewrite it on top of core.py +
strategies so each file is reduced to its custom mapping + a thin transform(). Leave modules with
a genuinely bespoke model as-is apart from core.py reuse already done in S10. Re-run
resolve_project_module()'s naming convention check before starting — this list drifts as projects
launch/retire.
One commit per part, goldens after each.
```

### S13 — Pipeline di trasformazione a step espliciti · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch refactor/transform-steps.
Merge S10-S12 branches first. Read transform_rawdata.py and dispatcher.py IN FULL.
Golden tests byte-identical before/after.

Today one file's flow (load → DSL preprocess → module transform → enrich → eval-table assembly
→ write) is smeared across transform_rawdata.py and dispatcher.py and communicates by MUTATING
shared dicts — verify current specifics (e.g. whether transform_rawdata still loads
roster/email files from disk and injects the dataframes into module_config, and whether
dispatcher still injects reporting_week and a raw_data_pretransform_json column). Config must
be immutable; enrichment data is an INPUT.

Restructure into src/qpipeline/stages/transform.py as an explicit, ordered step pipeline:
  load_raw → preprocess(dsl) → snapshot_raw_json → module_transform → enrich(roster, email)
  → compute_content_week → to_eval_row → write_parquet
1. Each step is a named function: (ItemContext) -> ItemContext, where ItemContext is a small
   dataclass holding df, ProjectMetadata, enrichment inputs (roster_df, email_map_df loaded
   by a dedicated step, NOT stuffed into module_config), the ItemReport, and output info.
2. ItemReport replaces the mutated stats dict: it collects the same counters/keys (the
   ingestion .txt report and ledger transform_info must come out IDENTICAL — golden-compare
   a generated ingestion report in the tests if not already covered).
3. dispatcher.py shrinks to pure module resolution (STANDARD_DISPATCHER + ADHOC import);
   its pre/post-processing moves into the named steps.
4. The PREAGGREGATED branch (canonicalised from the legacy DSL value "AGGREGATE" before
   dispatch) already writes directly into the QL ladder via preaggregated_engine.py in the
   current code — it does not need the rework this plan's old S16 proposed (that section has
   been removed, its premise — a separate UQA schema — no longer applies). Just make the
   branching explicit and documented at the top of this stage; do not change its behaviour here.
   (5 PREAGGREGATED reshape modules confirmed 2026-09-14: the three Churchill variants —
   ChurchillPriceandAvailability, ChurchillCorrectnessMedia, ChurchillStructured —,
   Stonecoalv43PD, and Teapot.)
5. INGESTION REPORT LOCATION: verify whether generate_report still writes the .txt reports
   NEXT TO the raw files (inside RAWDATA_ROOT, deleting older reports by glob) — CLAUDE.md
   confirms this is still the case ("Reports are written NEXT TO the raw files under
   RAWDATA_ROOT_PATH"). This is incompatible with the one-way EC2 inbound sync (S18). Move them
   to a reports/<project>/<week>/ area under PIPELINE_ROOT. Content stays IDENTICAL; only the
   destination changes. Update docs.
6. Public behaviour unchanged apart from point 5: same parquet outputs, same QL tables, same
   ledger/queue writes.
Commit per step extracted. Goldens after each commit.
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
   by Excel/Power BI — the QL CSVs under Data_Tables/csv/ — and document each occurrence),
   filename characters invalid on either OS.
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
Data team syncs SharePoint→Databricks; Power BI reads Data_Tables/csv on the synced dashboard
share). The pipeline stays filesystem-based.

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
   - outbound: /data/pipeline/Data_Tables (the current output tree: parquet/ and csv/, per
     project/week — NOT the old c:\dashboard tree, which was retired in 2026-08 along with
     OLAP_Export/Data_Process/Data_Transformed/UniversalQualityV2) → dashboard library, one-way,
     AFTER the run, filtered to the partitions of the window (or, better, only the (project,
     week) partitions the run actually touched, read from pipeline_run summary); NEVER --delete
     (live Power BI dashboard and historical outputs behind it),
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
   runbook that the current plaintext .env values (Mode password, PBI webhook signature) MUST
   be rotated at migration time.
4. EC2 provisioning checklist: sizing (pandas/DuckDB memory-bound — start t3.large/8GB), EBS
   for /data, security group (egress only: SharePoint/Graph, Mode API, PBI webhook; ingress
   none/SSM), Postgres choice (recommend RDS db.t4g.micro — state-only workload) vs container.
5. Document what does NOT move to EC2: --project-sync (Excel COM, manual Windows-side until
   the registry lives fully in Postgres) and sql_client.py (Streamlit, optional; can run in
   the container with a published port).
```

---

## 6. Decisioni aperte (verificare prima della sezione indicata)

1. **(prima di S9)** Power BI o il team Data leggono direttamente `snapshot_rawdata_folders.csv`
   o `transformation_queue.csv` dallo share? Se sì, mantenere un export CSV dopo il cutover.
2. ~~Esiste ancora un output legacy Parquet parallelo (`OUTPUT_LEGACY`)?~~ **CHIUSA (2026-09-14)**:
   confermato rimosso dal codice; `docs/pipeline.md:316` dichiara esplicitamente che i toggle
   `OUTPUT_LEGACY`/`OUTPUT_UQV2` non esistono più. Nessuna azione richiesta per S9 su questo punto.
3. **(prima di S17)** RDS vs Postgres in container su EC2 (raccomandato RDS db.t4g.micro).
4. **(prima di S18)** App registration Microsoft Graph per rclone: coinvolgere IT/M365 per tempo.
5. **(prima di S18)** Il team Data/Databricks vuole consumare anche le tabelle QL (parquet sotto
   `Data_Tables/parquet/`) oltre ai CSV già sincronizzati, dato che il sync SharePoint→Databricks
   esistente le vedrebbe comunque passare?
6. **(indipendente dal codice, se non già fatto)** Decommissionare manualmente la cartella
   `CQR_ROOT_PATH` su SharePoint (se esiste ancora) ed eventuali consumer schedulati del file
   `cqr_*.xlsx` — il CQR è stato rimosso dal codice nel 2026-08, ma la parte SharePoint/ops va
   verificata a parte.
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
