# Refactor Plan — Quality Pipeline (v4)

> Piano di refactoring verso un'architettura containerizzata su **AWS Fargate**, con **RDS Postgres**
> come unico storage di stato (registry progetti, ledger file, cache lookup, log run) e **S3** come
> unica sorgente per i dati raw e destinazione per gli output (eval table + QL ladder). Eseguito come
> "cronjob" via **EventBridge Scheduler** (4 esecuzioni/giorno), non più su un'istanza EC2 sempre
> accesa.
>
> **Versione 4 (2026-09-14)**: decisione presa con l'utente — **niente più SharePoint, niente più
> masterfile Excel, niente ponte intermedio**: il primo deploy funzionante punta direttamente a
> Postgres+S3 (non a un backend CSV/EFS "temporaneo" da migrare dopo). Conseguenze non ovvie di
> questa scelta, esplicitate nel documento dove rilevante:
> - **Elimina interamente la dipendenza Windows-only** (Excel COM/`pywin32`): senza più un file
>   Excel da editare via COM, sia il masterfile sia `--project-sync` diventano operazioni Postgres
>   native, eseguibili in Linux/container come tutto il resto. Non serve più una macchina Windows
>   separata per questo.
> - **Elimina la sliding window e il mirroring locale dei raw file**: con S3 come sorgente diretta
>   (non un mirror EC2 di un file share), non serve più mantenere una finestra di N settimane su
>   disco locale — si legge direttamente la chiave S3 che serve, quando serve.
> - **Elimina `rclone` e tutto il layer di sync SharePoint↔EC2** descritto nella v3 di questo piano
>   (vecchia S18): non c'è più nulla da sincronizzare, S3 e Postgres SONO la sorgente di verità.
> - La **migrazione dei dati storici** (contenuto dell'attuale masterfile Excel, storico raw file da
>   SharePoint, contenuto delle cache CSV) verso Postgres/S3 è **gestita da un altro team/processo,
>   fuori scope per questo piano**: le sezioni sotto assumono che le tabelle Postgres e i bucket S3
>   siano già popolati, e si occupano solo del codice che li legge/scrive.
> - **Non deciso in questo documento**: come verrà autorato il masterfile una volta sparito l'Excel
>   (CRUD diretto su Postgres via che strumento? Serve un admin tool?). Segnalato come decisione
>   aperta in fondo al documento — non blocca il lavoro sul container, ma blocca l'operatività
>   quotidiana del team che oggi edita l'Excel.
> - **Non deciso in questo documento**: come Power BI si aggancerà a S3 (connector S3 diretto,
>   Athena su Data_Tables, altro) — competenza del team Power BI/Data, fuori scope codice Python,
>   ma è una dipendenza esterna bloccante per dichiarare "fatto" il taglio.
>
> Restano valide dalla v3: la rimozione delle sezioni superate dal refactor pragmatico della QL
> table ladder avvenuto nel codice reale (2026-08, vedi `CLAUDE.md`) — **rimosse per intero**: la
> vecchia S2 (CQR/SPOTCHECK, già rimossi dal repo), l'intera sezione "UQA" e le sezioni che la
> implementavano (sostituita nel codice reale dalla QL table ladder, design diverso). Le sezioni
> superstiti sono state corrette dove citavano file/moduli/nomi non più esistenti (layer OLAP
> legacy, `UQv2`/`UQ_V2_DTYPES`, `AGGREGATE`/`aggregate_engine.py`) e i punti relativi a bug/debiti
> tecnici sono stati **riverificati riga per riga nel codice il 2026-09-14** (vedi §2).
>
> I prompt sono in inglese (rendono meglio) e pronti da incollare in una nuova sessione Claude Code.

---

## 1. Regole comuni per tutti gli agenti

Ogni sezione va eseguita in una **sessione agente separata**, su un **branch dedicato**, e rispetta
queste regole (sono ripetute nei prompt, ma valgono sempre):

1. Leggere `CLAUDE.md` e i documenti indicati **prima** di toccare il codice — `CLAUDE.md` è la
   fonte di verità sullo stato attuale del codice, questo piano è il target/intento.
2. La pipeline è oggi in produzione su SharePoint/Excel/CSV (fino al cutover verso Postgres+S3
   pianificato in questo documento). Finché il cutover non è avvenuto, nessun file sotto
   `PIPELINE_ROOT_PATH` va toccato. Niente big-bang: ogni sezione lascia la pipeline funzionante
   (sul suo backend corrente) fino a quando il nuovo backend non è verificato end-to-end.
3. Dalla sezione S3 (golden harness) in poi, la **suite golden-master è il gate di accettazione**:
   `pytest` verde prima di iniziare e alla fine, output byte-identici salvo dove la sezione dichiara
   il contrario. Se un golden diverge inaspettatamente: fermarsi e riconciliare, mai "aggiornare" i
   golden per far passare il test.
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
  `main()`. Nessun modulo è importabile senza l'albero cartelle. Testabilità zero. (Con la migrazione
  a Postgres, "lettura Excel a import" diventa "query Postgres a import" — stesso problema, sorgente
  diversa: va comunque eliminato in S5/S7.)
- **`pipeline_utils.py` god-module**: registry, date, I/O, hashing, eval table, code — tutto insieme
  (CONFERMATO 1233 righe al 2026-09-14, in crescita rispetto alle 852 di luglio 2026).
- **Stato su CSV fragile**: coda riscritta per intero a ogni item senza atomicità in più punti;
  `FileLock` con race TOCTOU, non crash-safe (confermato ancora presente: vedi il gotcha "`FileLock`
  doesn't clean up on crash" in `CLAUDE.md`); `pop()` non marca l'in-flight (confermato: gotcha
  "`TransformationQueueManager.pop()` has no processing marker" in `CLAUDE.md`). **Con la decisione
  di andare direttamente a Postgres, questo intero blocco di debiti sparisce per costruzione**
  (transazioni + `FOR UPDATE SKIP LOCKED`) invece di essere "risolto" — non serve più patchare
  `queues.py`, va sostituito.
- **Nessuna validazione DSL**: config malformata → `{}` silenzioso (confermato ancora vero in
  `CLAUDE.md`). Resta un debito reale anche in Postgres: una colonna JSONB malformata fallisce allo
  stesso modo se non c'è validazione applicativa (S7).
- **Duplicazione nei transformer**: ~40-50% mechanical duplication stimata nel 2026-07 tra i moduli
  `mod_*.py` (⚠️ da rivalidare quantitativamente, ma la struttura a moduli paralleli non è cambiata).
  Non correlato allo storage backend — vedi S10-S12.
- **Config Windows-coupled**: **la parte più pesante di questo debito sparisce con la decisione
  Postgres-nativo**: Excel COM/`pywin32` (masterfile + `--project-sync`) non serve più a nessuno,
  perché non c'è più un file Excel da scrivere via COM — `--project-sync` diventa un semplice
  `UPDATE` su Postgres, eseguibile in container Linux come tutto il resto. Restano da sistemare solo
  i default `C:\` nei path (S5) e CSV `utf-8-sig` (dove serve ancora, S17). **RISOLTO per la parte
  dotenv**: confermato che `.env` è oggi risolto rispetto alla root del repo
  (`config.py:7-9`), non alla CWD.

~~**Client Mode API duplicato tra `queue_lookup.py` e `project_lookup.py`**~~ — **RISOLTO nel
codice reale**, non più un debito: esiste oggi `pipeline_lib/lookups/mode_client.py` come unica
implementazione REST/Mode, con `queue_lookup.py`/`project_lookup.py`/`objective_cache.py` come thin
users (vedi `CLAUDE.md` §"Mode Analytics client"). La voce equivalente in S7 va quindi saltata o
ridotta a una verifica di conformità, non riscritta da zero.

~~**Boilerplate CTE copiato in ~30 template SQL**~~ — **RISOLTO/SUPERATO**: l'intero layer OLAP
legacy (`olap_sync.py`, `queryrun.py`/SafeDict, i ~30 template `smr_*.sql`) è stato **rimosso dal
repository nel 2026-08**, non refactorizzato. Al suo posto esiste oggi un set molto più piccolo e
già de-duplicato di template DuckDB (`pipeline_lib/sql/levels/*.sql`, 4 fact + 6 level, resi con un
renderer strict in `runner.py`) — vedi §"SQL templates" in `CLAUDE.md`.

### Debiti di design (superati dalla decisione Postgres+S3, non più "da fare" ma "da sostituire")
- **Snapshot/diff → ledger per-file**: il diff "ultime due snapshot" era una CDC fatta in casa su
  CSV. Con S3 come sorgente, il fingerprint per-file (ETag/size) arriva gratis dalla `list_objects_v2`
  API — il ledger Postgres si popola da quello, non serve più hashare nulla localmente (vedi S19).
- **Tracking della materializzazione fuori dalla coda**: nel codice reale oggi vive come colonna
  `ql_sync` su `transformation_queue.csv`. Diventa una vera tabella `ql_sync_state` in Postgres
  (S9), niente più bolted-on su una riga CSV.
- **Pipeline di trasformazione esplicita**: oggi il flusso load→preprocess→transform→enrich→eval→write
  è ancora spalmato su più file (`transform_rawdata.py`, `dispatcher.py`) e comunica mutando dict
  condivisi. Debito reale, indipendente dallo storage backend — non risolto, vedi S13.
- **Status masterfile non documentati**: il masterfile (oggi Excel, domani riga Postgres) può
  contenere status come `Blocked - Issue`, `In Progress`, `Unknown`; il codice esclude solo
  Hidden/Deprecated, quindi questi vengono processati come attivi. Esempio reale confermato
  2026-09-14: il progetto Waxmallow (`a01TR000011RENbYAO-1`) è oggi in status **"In Progress"**.
  Gestione esplicita proposta in S7, indipendente da dove vive il registry.

### Bug puntuali (CONFERMATI 2026-09-14, pronti per S1 — indipendenti dallo storage backend)
- `rawdata_fetch.py:192` — `raise` nudo senza eccezione attiva (dentro `scan_rawdata_project_folder`,
  quando `project_config` è vuoto e il progetto è attivo). Solleva `RuntimeError: No active
  exception to re-raise` se non c'è un'eccezione in corso. (Questa funzione sparisce comunque con
  S19 — se S19 arriva prima, questo fix diventa moot; altrimenti va applicato lo stesso in S1.)
- `queues.py:139` — `SnapshotManager.get_snapshot_item` rotto: usa la variabile `snapshot_id` (mai
  definita nello scope, il parametro si chiama `item`) alla riga 148 → `NameError` certo se
  chiamato. Nessun chiamante in tutto il repo. (`queues.py` sparisce comunque con S9 — stesso discorso.)
- `mod_uqd.py:505-506` / `535-536` — `result` costruito due volte; la prima costruzione (505-506) è
  morta, tra le due si usano solo `rater_labels_pivoted`/`auditor_labels_pivoted`. **Non toccato
  dalla migrazione storage, va comunque fixato.**
- **Riscritture non atomiche della coda**: CONFERMATO su tutti i metodi di scrittura di
  `TransformationQueueManager` — nessuno usa il pattern atomico (`pop`:358, `complete_transform`:402,
  `mark_ql_sync`:426, `reset_ql_sync`:445, `mark_ql_backfill_skipped`:468). Con la decisione di
  andare subito a Postgres, questo intero file viene sostituito (S9) invece di patchato — se S1 gira
  PRIMA di S9, vale comunque la pena fixarlo per igiene, ma non è più un blocco per il container.

### Cosa si preserva
- Il modello a stadi indipendenti e rilanciabili singolarmente.
- Lo schema canonico **eval table** (`EVAL_DTYPES` in `pipeline_lib/config.py`) e le scritture
  Parquet atomiche — con target S3, "atomico" diventa un singolo `PUT` (S3 non ha rename parziali
  visibili, il pattern tmp+replace locale non serve più lì, ma resta utile per lo storage effimero
  del task Fargate durante l'elaborazione).
- DuckDB come motore di derivazione/report — supporta nativamente lettura/scrittura S3 (`httpfs`),
  nessuna riscrittura in dialetto Postgres.
- La DSL config-driven per-progetto — sopravvive al cambio di storage: da cella JSON in un file
  Excel diventa colonna JSONB in una riga Postgres, stessa semantica applicativa (S7).

---

## 3. Architettura target

| Decisione | Scelta |
|---|---|
| Ruolo Postgres (RDS) | **Tutto lo stato applicativo**: registry progetti (sostituisce interamente il masterfile Excel), file ledger, cache lookup (objective/target, queue→objective — sostituiscono le 7 CSV + mirror SQLite attuali), stato di sincronizzazione QL, log dei run, lock di concorrenza (advisory lock). Non è un data warehouse: eval table e QL ladder restano file Parquet/CSV, ma su S3 invece che su disco/SharePoint. |
| Ruolo S3 | Due bucket separati (richiesti in PEO-6199): **`falcontools-quality-intake`** (sostituisce `RAWDATA_ROOT_PATH`/SharePoint — organizzazione a chiavi tipo `<project>/WE YYYY.MM.DD/<file>`, stessa struttura logica di oggi; accesso **read/write** dal task, non read-only — altri producer scrivono qui) e **`falcontools-quality-pipeline-output`** (sostituisce `PIPELINE_ROOT_PATH/Data_Tables` — eval parquet livello 0 + le 6 tabelle QL + `ql-stream`, parquet e CSV; read/write dal task). Power BI si aggancia al bucket output (connector S3/Athena — competenza del team PBI, fuori scope codice). |
| Motore report | DuckDB legge/scrive direttamente `s3://...` via `httpfs` (o pandas/pyarrow + boto3 se serve più controllo). Nessuna riscrittura in dialetto Postgres. Non si introduce un nuovo schema aggregato "UQA": quello che l'UQA doveva risolvere è già coperto dalla QL ladder esistente nel codice. |
| Masterfile | **Niente più Excel.** Tabella Postgres nativa (`project`), popolata inizialmente da una migrazione fuori scope per questo piano. `--project-sync` (sync stato progetti da Mercury/Mode) diventa un `UPDATE` diretto su questa tabella — **non è più Windows-only**, gira nel container come ogni altro stage. Come verrà autorata la tabella a regime (nuovi progetti, modifiche alla DSL) è una decisione aperta, non coperta da questo piano (vedi §6). |
| Percorsi dati | Un solo schema canonico multi-livello: l'**eval table** (livello 0, granulare) + la **QL table ladder** (livelli 1-6 più `ql-stream`), su S3 invece che su filesystem locale. Nessuna finestra scorrevole da mantenere: si legge/scrive direttamente la chiave S3 che serve, quando serve — elimina il problema della "sliding window" che un mirror locale avrebbe richiesto. |
| Scambio dati | **Nessun sync esterno**: niente `rclone`, niente SharePoint, niente EC2 sempre acceso da tenere sincronizzato. Il container Fargate legge/scrive S3 e Postgres direttamente via SDK (boto3, psycopg3/asyncpg) usando ruoli IAM — non credenziali statiche dove evitabile. |
| Scheduling | **EventBridge Scheduler** (espressione cron, 4 esecuzioni/giorno) che invoca `ecs:RunTask` su un Task Definition Fargate. Nessuna istanza da tenere accesa tra un run e l'altro. |
| Compute | ECS Fargate, task on-demand (non un servizio long-running): 2 vCPU / 8 GB per iniziare (pandas/DuckDB memory-bound), da tarare su CloudWatch dopo i primi run reali. |
| Concorrenza | Un run che supera l'intervallo tra due schedulazioni non deve sovrapporsi al successivo: `pg_try_advisory_lock` in Postgres all'inizio di `main.py --auto`, rilasciato alla fine — niente più bisogno di `FileLock` su filesystem condiviso. |
| Secrets | AWS Secrets Manager/SSM Parameter Store: DSN RDS, credenziali Mode, webhook PBI — iniettati nel Task Definition ECS come env var, letti da `Settings` come oggi (nessuna modifica al codice applicativo per questo). |
| Rete | VPC Gateway Endpoint per S3 (traffico S3 non esce mai su internet, niente NAT Gateway per quello); NAT Gateway o subnet pubblica con security group ristretto solo per le chiamate esterne reali (Mode API, webhook PBI) — da valutare quale costa meno per 4 run/giorno (vedi S18). |

### Layout target del repository

```
quality_pipeline/
├── pyproject.toml
├── Dockerfile
├── docker-compose.yml              # pipeline + postgres (+ localstack per S3 locale) per sviluppo
├── migrations/                     # SQL numerate + runner minimale
├── src/qpipeline/
│   ├── cli.py                      # typer: transform|ql|pbi|migrate|run --auto
│   ├── settings.py                 # pydantic-settings: postgres_dsn, s3_intake_bucket, s3_output_bucket, aws_region
│   ├── models/                     # ProjectMetadata, DSL (union su "module"), TransformResult
│   ├── registry/                   # loader Postgres → validazione → ProjectMetadata (niente più Excel)
│   ├── state/                      # repos Postgres: project, ledger, ql_sync_state, caches, runs (psycopg3)
│   ├── io/
│   │   ├── s3_raw.py               # list/fingerprint dei raw file su S3 (sostituisce rawdata_fetch.py)
│   │   ├── s3_output.py            # scrittura eval+QL su S3 (parquet via DuckDB httpfs, csv via boto3)
│   │   └── mode_client.py
│   ├── stages/                     # transform.py (pipeline a step), ql.py, publish.py
│   ├── transformers/
│   │   ├── core.py                 # step condivisi (info columns, clean id/date, output assembly)
│   │   ├── strategies/             # outcome.py, multi_unpivoted.py, pivoted.py, rubric.py
│   │   ├── sources/                # uqd.py, cvs.py, halo.py, gala.py (thin adapter)
│   │   ├── adhoc/                  # mod_<project_id>.py (config + hook)
│   │   └── preaggregated/          # engine + reshape module per-progetto
│   └── ql/                         # i template pipeline_lib/sql/levels/ attuali, portati nel nuovo layout
├── tests/                          # golden harness + fixtures (locali, non dipendono da S3/Postgres reali)
└── tools/                          # ex utils/ + script di migrazione
```

### Flusso in produzione (AWS)

```
EventBridge Scheduler (cron, 4x/giorno)
   │  ecs:RunTask
   ▼
ECS Fargate task (immagine da ECR)
   │
   ├──► S3 bucket "falcontools-quality-intake" ──(legge/scrive)──┐
   ├──► RDS Postgres (stato: registry, ledger, cache, ql_sync_state, lock)
   └──► S3 bucket "output" ──(scrive)─┘  eval parquet + QL ladder (parquet/csv)
                                              │
                                              └──► Power BI (connector S3/Athena — fuori scope codice)
```

---

## 4. Mappa delle sezioni

```
Wave A (subito, indipendente):      S1 igiene+bugfix (verificata riga per riga il 2026-09-14)
Wave B (prerequisito di tutto):     S3 golden harness  ← locale/fixture-based, non dipende da S3/Postgres reali
Wave C (fondamenta):                S4 src layout → S5 settings (AWS-aware) → S6 logging
Wave D (modelli):                   S7 registry tipizzato su Postgres (niente più Excel) → S8 contratto transform
Wave E (stato + I/O AWS):           S9 Postgres nativo (registry + ledger + cache + runs + lock) → S19 S3 raw I/O
Wave F (transformer):               S10 core condiviso → S11 strategie generic → S12 famiglia rubric
                                    → S13 pipeline a step esplicita
Wave H (deploy):                    S17 Docker (Fargate-ready) → S18 Fargate + EventBridge Scheduler runbook
```

> **Rimosse rispetto alla v3**: la vecchia S18 "rclone/EC2 runbook" è stata **sostituita per intero**
> da una nuova S18 basata su Fargate/EventBridge (niente più SharePoint da sincronizzare). La vecchia
> S9 "backend switch csv/postgres" è stata riscritta: non c'è più un backend CSV di transizione,
> Postgres è l'unico backend fin dal primo deploy.

| Sez. | Contenuto | Modello | Rischio | Dipende da |
|---|---|---|---|---|
| S1 | Dead code + bugfix (verificata riga per riga il 2026-09-14) | Sonnet | Basso | — |
| S3 | Golden-master harness (locale, fixture-based) | Opus | Medio | S1 |
| S4 | pyproject + src layout | Sonnet | Basso | S3 |
| S5 | Settings pydantic (AWS-aware: DSN RDS, bucket S3, region) + niente side-effect import | Opus | Medio | S4 |
| S6 | Logging unificato | Sonnet | Basso | S5 |
| S7 | Registry tipizzato su Postgres + validazione DSL | Opus | Medio | S5, S9 |
| S8 | Contratto transformer tipizzato | Sonnet | Basso | S7 |
| S9 | Stato su Postgres nativo (registry, ledger, cache, ql_sync, runs, lock) | Opus | **Alto** | S5 |
| S19 | S3 raw ingestion + output writer | Opus | **Alto** | S9 |
| S10 | Step condivisi transformer | Opus | **Alto** | S3, S8 |
| S11 | mod_generic → strategie | Opus | **Alto** | S10 |
| S12 | Famiglia rubric (HALO/GALA) + adhoc | Opus | **Alto** | S10 |
| S13 | Pipeline di trasformazione a step espliciti | Opus | Medio | S10–S12 |
| S17 | Dockerfile + compose (Fargate-ready) + compat Linux | Opus | Medio | S5, S9, S19 |
| S18 | Fargate + EventBridge Scheduler runbook + secrets | Opus | Medio | S17 |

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
   NOTE: this whole file is superseded by Postgres in S9 — do this fix anyway for hygiene if S1
   runs before S9, but don't be surprised if it becomes dead code shortly after.
```

### S3 — Golden-master harness (prerequisito di tutto) · Opus

> Il confronto va fatto oggi contro l'**eval table** (parquet livello 0) e contro le **tabelle QL**
> prodotte da `ql_sync.py`/`pipeline_lib/sql/levels/` (6 livelli + `ql-stream`). Il layer OLAP legacy
> (`queryrun.py`/`olap_sync.py`) non esiste più (rimosso 2026-08) — non confrontare contro quello.
>
> **Questo harness resta locale e basato su fixture**, indipendentemente dalla migrazione a
> Postgres/S3: monkeypatcha `pipeline_lib.config`/i repository per puntare a fixture su disco, non
> a un vero bucket S3 o una vera RDS. Verificare la logica di trasformazione/derivazione QL non
> richiede l'infrastruttura AWS reale — è un vantaggio da preservare, non da buttare quando arriverà
> S9/S19: quei repository andranno mockati nell'harness, non sostituiti con chiamate reali ad AWS.
>
> **Censimento fixture rifatto il 2026-09-14** sul masterfile live: 3 dei progetti del vecchio
> censimento 2026-07-09 sono spariti DEL TUTTO dal masterfile (righe rimosse, non solo
> deprecate) — `a01TR00000ZeU3KYAV` (Falcon Creator Content, copriva UQD multi),
> `a01TR00000Eb8K1YAJ` (MAdLlama), `a01Hs00001ocUa0IAE` (Clickbait V2, copriva CVS). Vanno
> sostituiti con altri progetti attivi che coprano UQD-multi e CVS prima di poter costruire le
> fixture. Il progetto Calathea usa i segmenti `1`/`2` (non `n1`/`n2`, quella era solo una
> notazione informale nel censimento originale). Bonus: esiste già un caso reale di status non
> canonico da poter usare al posto del progetto sintetico "Blocked - Issue" previsto al punto (d)
> sotto — `a01TR000011RENbYAO-1` (Waxmallow, segmento ADHOC) è oggi in status **"In Progress"**.

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch test/golden-harness.
Read CLAUDE.md, docs/pipeline.md, docs/project-objective-plan.md and docs/dsl-reference.md first.

Goal: a pytest golden-master harness that captures CURRENT transform + QL-sync behaviour, so the
refactor can prove behavioural equivalence. Do NOT modify pipeline code except where strictly
needed to inject paths (prefer monkeypatching pipeline_lib.config constants). Keep this harness
storage-agnostic: it must keep working unchanged after S9/S19 introduce Postgres/S3, by mocking
the repository/S3-client interfaces those sections introduce rather than hitting real AWS.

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
   requirements.txt into [project.dependencies]; ADD boto3 and psycopg3 as core dependencies
   (needed from S9/S19 onward); move streamlit/altair/pydeck/vulture/GitPython to optional extras
   ([client]/[dev]). pywin32 is NOT needed anymore (masterfile/--project-sync move to Postgres in
   S9) — do not add a [windows] extra for it; if it's still imported anywhere by that point, flag
   it in the summary instead of guessing why.
2. Move pipeline_lib/ → src/qpipeline/ preserving structure; rewrite every import
   (pipeline_lib.X → qpipeline.X) repo-wide including main.py, sql_client.py, tests/, utils/.
3. main.py stays at repo root as a thin shim; move its argparse logic verbatim into
   src/qpipeline/cli.py with [project.scripts] qpipeline = "qpipeline.cli:main".
4. Rename utils/ → tools/ (note: files matching tmp_* are gitignored — move them on disk too).
5. pip install -e .[dev] succeeds; pytest green.
Two commits: (a) pyproject, (b) move + import rewrite.
```

### S5 — Settings pydantic (AWS-aware) + eliminazione side-effect a import-time · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch refactor/settings-lazy-init.
Read CLAUDE.md and docs/pipeline.md. Golden tests green before and after. No behaviour change to
the CURRENT (pre-S9) code path in this task — this only prepares the Settings surface.

A) src/qpipeline/settings.py — pydantic-settings Settings class. Fields needed for the AWS target
   architecture (S9/S19/S17/S18 will consume these; add them now even if unused until then):
   postgres_dsn (required, SecretStr), s3_intake_bucket (`falcontools-quality-intake`),
   s3_output_bucket (`falcontools-quality-pipeline-output`), aws_region, plus the
   existing pbi_refresh_webhook_url (optional), mode_username/mode_password/mode_report_token
   (optional SecretStr). Do NOT add rawdata_root_path/pipeline_root_path as required — they become
   legacy/optional once S9+S19 land, since the target has no local filesystem roots.
   Check first whether `.env` is already resolved relative to the repo root (CLAUDE.md claims
   this was already fixed) rather than the CWD — if so, this task only needs to preserve that
   behaviour in Settings, not fix it.
   config.py keeps exporting the same constant NAMES (DATASET_HEADER, EVAL_DTYPES, BASE_CODE_MAP,
   START_DATE_DEFAULT) computed from Settings, so downstream modules don't change in this task.

B) Remove import-time side effects:
   - rawdata_fetch.py, transform_rawdata.py, ql_sync.py each instantiate queue managers and/or
     call load_project_info (an Excel read!) at module import — verify which ones still do this.
     Move inside entry-point functions or functools.lru_cache accessors (masterfile read at most
     once per process). This code will be replaced in S9/S19 anyway, but keep the pipeline
     testable/importable in the meantime.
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
print-only. Needed for Fargate (stdout = CloudWatch log stream):
1. logging_config.setup_logging(): keep the rotating file handler (still useful for local dev),
   ADD a stdout StreamHandler (format: %(asctime)s %(levelname)s %(name)s: %(message)s).
2. Remove ALL print() from src/qpipeline/ (cli included): keep the logger call where both
   exist; otherwise convert print → logger at a sensible level (info=progress,
   warning=skips/fallbacks, error=failures).
3. DO NOT touch the strings composed for the per-file ingestion report .txt
   (generate_report in transform_rawdata.py) — those are file content, not logging (S19 will
   decide where these land in S3; not this task's concern).
4. sql_client.py and tools/ out of scope.
Commit per file; pytest at the end.
```

### S7 — Registry tipizzato su Postgres + validazione DSL · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch refactor/typed-registry.
Read CLAUDE.md, docs/dsl-reference.md (FULL formal spec of _project_config) and
docs/dsl-authoring-guide.md. Merge feat/postgres-state (S9) first — this section reads from the
`project` table S9 creates, not from Excel. Golden tests green before and after.

Note: the Mode API client duplication this section originally targeted has ALREADY been fixed in
the current code (a single pipeline_lib/lookups/mode_client.py is the sole implementation; other
lookup modules are thin users) — do not redo that work, just verify it and move on.

Goal: typed, validated project registry — malformed configs must fail LOUDLY per-project
(today malformed JSON silently becomes {} and dies later at transform time). NOTE: there is no
more Excel masterfile in the target architecture (decided 2026-09-14) — the source of truth is
the Postgres `project` table S9 creates (project_config as JSONB). Do not build an Excel loader.

1. src/qpipeline/models/project.py:
   - ProjectConfig: pydantic discriminated union on "module" (HALO, GENERIC, UQD, CVS, GALA,
     ADHOC, PREAGGREGATED — the legacy DSL value "AGGREGATE" is canonicalised to "PREAGGREGATED"
     before dispatch in the current code; SPOTCHECK was removed entirely, it no longer exists)
     with per-module module_config sub-models mirroring docs/dsl-reference.md exactly (keys,
     defaults). ConfigDict(extra='allow') + a warning listing unknown keys, so undocumented-but-used
     keys don't break loading.
   - ProjectMetadata: fields currently produced by pipeline_utils.get_project_metadata: ids,
     names, status, is_active, raw_folder_name (becomes an S3 key prefix, not a filesystem folder
     name — coordinate with S19), start/end dates, target normalised to 0-1 float, methodology,
     metric, data_type, base, config. CONFIRMED target resolution today: pipeline_utils
     .get_project_target (lines ~272-298) reads a `project_target` column from the masterfile as a
     FALLBACK when the objective/target cache doesn't resolve — in the Postgres target, both the
     registry table and the target cache live in Postgres, so this becomes two queries against the
     same database rather than an Excel-vs-cache split; preserve the same fallback ORDER (cache
     first, registry column fallback), just change where each read comes from.
2. src/qpipeline/registry/loader.py: load_projects(pg_conn) -> list[ProjectMetadata]. Queries the
   `project` table (from S9), validates each row into ProjectConfig/ProjectMetadata. On validation
   error for one project: log a clear error (project_id + offending field), EXCLUDE it, continue;
   report all invalid projects at the end of loading. Never abort the whole run for one bad row.
   STATUS VOCABULARY: query the live `project` table (or, if S9 hasn't run yet, the current
   masterfile) for non-canonical statuses ("Blocked - Issue", "In Progress" — confirmed present via
   Waxmallow segment -1 as of 2026-09-14 — "Unknown", etc. — only Hidden/Deprecated are excluded
   today, so these are silently processed as active). Model status as an enum with an explicit
   policy: keep processing them (current behaviour) but log a warning per project with a
   non-canonical status; make the accepted set a single constant so tightening it later is a
   one-line change.
3. Migrate callers (transform_rawdata, ql_sync, preaggregated_engine, dispatcher, transformers) to
   the typed objects; give ProjectMetadata a .module_config property; keep a .to_dict() escape
   hatch so ADHOC modules keep working unchanged.
4. tools/validate_registry.py: loads the LIVE `project` table through the new loader, prints a
   per-project OK/error table (replaces the old validate_masterfile.py idea, now against Postgres
   not Excel).
Golden suite green + validate_registry output in the summary.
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

### S9 — Stato su Postgres nativo: registry, ledger, cache, runs, lock · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch feat/postgres-state.
Read CLAUDE.md (especially §"Objective/target lookup cache" and §"Queue tracking"),
pipeline_lib/queues.py, pipeline_lib/pipeline_utils.py (load_project_info/get_project_metadata)
and pipeline_lib/lookups/objective_cache.py IN FULL first.

Goal (decided 2026-09-14, NOT incremental): Postgres becomes the ONLY state backend from day one —
no CSV/Excel fallback to preserve, no dual-backend switch. This is a bigger scope than a typical
"add a ledger" task: it replaces (a) the Excel masterfile entirely, (b) transformation_queue.csv +
snapshot_rawdata_folders.csv, and (c) the 7 objective-cache CSVs + queue_lookup_cache.csv + their
SQLite mirror. The historical DATA migration into these tables is being handled by another
team/process — OUT OF SCOPE here. This task only builds the schema and the code that reads/writes
it, and MUST work against tables that are either empty or already populated by that other process.

1. docker-compose.yml: postgres:16 service, named volume, env-driven credentials (local dev only —
   production is RDS, provisioned outside this repo).
2. migrations/ with numbered SQL files + minimal runner (qpipeline/state/migrate.py applying files
   not yet in schema_migrations; no Alembic). 001_initial.sql:
   - project: REPLACES the Excel masterfile entirely. One row per project-segment (mirrors today's
     "one row per project-segment" masterfile model): mercury_project_id, pipeline_segment,
     pipeline_segment_name, pipeline_full_segment_id (= project_id used everywhere else), status,
     is_active computed or derived, raw_folder_prefix (S3 key prefix, replaces raw_folder_name),
     start_date, end_date, methodology, metric, data_type, base, project_config jsonb (the DSL),
     project_target numeric (nullable, legacy fallback column — see S7), updated_at.
   - file_ledger: id bigserial PK, project_id text, data_week date, s3_key text, current_etag text,
     current_seen_at timestamptz, processed_etag text, processed_at timestamptz, state text CHECK
     (state IN ('pending','processing','transformed','failed')) DEFAULT 'pending', transform_info
     jsonb, output_keys jsonb, content_weeks jsonb, updated_at, UNIQUE (project_id, data_week,
     s3_key). Uses S3's ETag as the change-detection fingerprint (populated by S19, not this task) —
     no local hashing needed.
   - ql_sync_state: project_id, reporting_week date, ql_level text, input_fingerprint text,
     generated_at timestamptz, ok bool, PK (project_id, reporting_week, ql_level).
   - objective_cache tables: materialise the 7 Mode-sourced mappings CLAUDE.md documents (project
     objectives registry, srt→cta, cta→assignments, queue→objective, objective→market,
     objective→target, project_registry/display-name) as proper Postgres tables instead of CSV +
     SQLite mirror. Preserve the exact semantics documented in CLAUDE.md (e.g. objective→market
     keyed by project_objective_id, not deduped by market). Refresh logic (Mode → these tables)
     stays conceptually the same as today's refresh_cache(), just writing SQL instead of CSV+manifest
     — the whole "manifest/checksum against a half-synced SharePoint copy" problem this cache
     currently guards against DISAPPEARS with Postgres transactions; simplify accordingly, don't
     port the manifest/checksum dance.
   - queue_lookup_cache: same idea, one Postgres table instead of a single CSV file.
   - pipeline_run: id, stage, started_at, finished_at, ok bool, summary jsonb.
3. src/qpipeline/state/: ProjectRepo, LedgerRepo, QlSyncStateRepo, ObjectiveCacheRepo,
   QueueLookupCacheRepo, RunRepo (psycopg3, plain SQL, short transactions). Claim must be REAL:
   UPDATE ... SET state='processing' WHERE id = (SELECT id FROM file_ledger WHERE state='pending'
   AND current_etag IS DISTINCT FROM processed_etag ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED)
   RETURNING * — fixes the documented double-processing hazard
   (`TransformationQueueManager.pop()` has no "processing" marker today).
4. CONCURRENCY LOCK (new requirement, needed for the Fargate/EventBridge scheduling model in S18):
   wrap `main.py --auto` in `pg_try_advisory_lock(<fixed key>)` acquired at start, released at end
   (or on exception) — if the lock is already held, log clearly and exit 0 (not an error: it just
   means the previous run is still going). This replaces the FileLock-on-shared-filesystem approach
   that doesn't make sense once there's no shared filesystem.
5. project_lookup.sync_project_statuses (the Mercury→masterfile status sync, today via Excel COM):
   rewrite to UPDATE the `project` table directly. This REMOVES the Windows-only constraint this
   stage had — it can now run in the same Linux container as everything else, no more Excel COM,
   no more pywin32. Verify this explicitly in the summary — it's a notable simplification.
6. Tests: Postgres repo tests that SKIP cleanly when no PG is reachable, covering upsert, claim
   semantics, the concurrent-claim case (two connections claim different rows), and the advisory
   lock behaviour (second concurrent `--auto` call is a clean no-op, not an error).
Explicitly OUT OF SCOPE for this task: any one-shot migration script moving real Excel/CSV data
into these tables — that's handled elsewhere. Summarise what you'd need FROM that migration (exact
column mapping, expected row counts) so whoever owns it can validate against this schema.
```

### S19 — S3 raw ingestion + output writer · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch feat/s3-io.
Merge feat/postgres-state (S9) first — this section populates the file_ledger table S9 created.
Read CLAUDE.md (§"Filesystem layout", the Output layout section) and pipeline_lib/rawdata_fetch.py
IN FULL first.

Goal: replace ALL local-filesystem raw-data scanning and ALL local Parquet/CSV writes with S3,
using the same S3 bucket layout implied by the `project.raw_folder_prefix` column S9 introduced
(one S3 "folder" per project/week, mirroring today's `<pipeline_project_id>_<clean_name>_<segment>`
naming under a `WE YYYY.MM.DD` prefix — confirm the exact key convention against whatever the data
migration (out of scope here) actually produced in the raw bucket before assuming this).

1. src/qpipeline/io/s3_raw.py:
   - list_project_files(project: ProjectMetadata, s3_client) -> list[S3FileRef]: paginated
     list_objects_v2 under the project's raw prefix, returning (key, etag, size, last_modified).
     This REPLACES rawdata_fetch.generate_rawdata_snapshot's local os.walk + hashing entirely —
     ETag is the fingerprint, no local hashing needed (works for non-multipart uploads; flag
     multipart-upload ETags, which are NOT a content hash, as a known limitation if the raw bucket
     ever receives multipart uploads for large files).
   - upsert into file_ledger (S9's LedgerRepo) using ETag as current_etag. This REPLACES the
     snapshot-pair-diff logic in rawdata_fetch.compare_rawdata_snapshots — "pending work" is now a
     WHERE clause on the ledger, not a diff of two CSV snapshots.
   - fetch_file(s3_key, s3_client) -> bytes/local temp path for the transform stage to read (via
     get_object, streamed into the existing load_df_from_filepath-style parsers — verify whether
     those need a real filesystem path or can accept a file-like object/BytesIO; adapt minimally).
2. src/qpipeline/io/s3_output.py:
   - write_eval_parquet(df, project, week, s3_client): writes the eval table parquet directly to
     the output bucket. Prefer DuckDB's native S3 write (`COPY ... TO 's3://...'` via httpfs) over
     "write locally then upload" where it's a straight parquet write; fall back to
     upload_fileobj/put_object where the current code does something DuckDB can't do in one step
     (check ql_sync.write_ql_table's exact write sequence before assuming).
   - write_ql_table(df, ...): same idea for the 6 QL levels + ql-stream, both parquet and CSV
     variants, preserving the exact `<owner>_<week>_ql-<level>.parquet`/`.csv` naming CLAUDE.md
     documents (Power BI's S3/Athena connector — set up by another team — will likely depend on
     this naming/partitioning staying stable; do not change it without checking with them first).
   - INGESTION REPORTS: today's per-file .txt reports are written NEXT TO the raw files. There is
     no writable "next to" on a source bucket you should treat as read-mostly — write these to a
     `reports/<project>/<week>/` prefix in the OUTPUT bucket instead. Content stays IDENTICAL, only
     the destination changes.
3. Remove/replace call sites: rawdata_fetch.py's snapshot/enqueue logic and queues.py's
   SnapshotManager become dead code once this lands — do not leave both code paths half-wired;
   either delete the old ones in this task or clearly TODO-mark them for a follow-up deletion PR,
   your choice, but say which in the summary.
4. Tests: mock boto3 (moto library or a hand-rolled fake S3 client) so the golden harness (S3)
   keeps running without real AWS credentials — this MUST NOT require live S3/RDS access to pass
   in CI or locally.
Explicitly OUT OF SCOPE: populating the raw S3 bucket with historical data (handled elsewhere) and
deciding the exact IAM permissions the task role needs (that's S18).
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
   current code — it does not need rework here. Just make the branching explicit and documented
   at the top of this stage; do not change its behaviour here.
   (5 PREAGGREGATED reshape modules confirmed 2026-09-14: the three Churchill variants —
   ChurchillPriceandAvailability, ChurchillCorrectnessMedia, ChurchillStructured —,
   Stonecoalv43PD, and Teapot.)
5. If S19 has already landed, load_raw/write_parquet in this stage should already be calling
   into src/qpipeline/io/s3_raw.py / s3_output.py — don't reintroduce local filesystem I/O here.
6. Public behaviour unchanged apart from point 5: same outputs, same QL tables, same ledger
   writes.
Commit per step extracted. Goldens after each commit.
```

### S17 — Dockerfile + compose (Fargate-ready) + compatibilità Linux · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch feat/docker.
Read CLAUDE.md, settings.py, docs/refactor-plan.md §3. Prerequisites merged: S5, S9, S19.

1. Dockerfile: python:3.12-slim, multi-stage (wheels → runtime), non-root user. No pywin32, no
   Windows-only code path should remain reachable at all by this point (S9 removed the Excel COM
   dependency) — grep to confirm and flag anything unexpected in the summary.
2. docker-compose.yml (LOCAL DEV ONLY — production is Fargate, provisioned in S18, not via this
   file): qpipeline + postgres:16 (+ optionally localstack for S3 emulation, if S19's tests don't
   already cover this via mocking). env_file for Settings (postgres_dsn pointing at the compose
   postgres, s3_* pointing at localstack or a real dev bucket). Entrypoint runs `qpipeline migrate`
   then the CLI; default command = help.
3. Linux compatibility sweep: grep for hardcoded backslashes, C:\ paths, Path.resolve on
   Windows-shaped paths, utf-8-sig writes (keep utf-8-sig ONLY where the output is consumed
   by Excel/Power BI — the QL CSVs — and document each occurrence), filename characters invalid
   on either OS.
4. Smoke test: docker compose run (postgres:16 + mocked/local S3) — full `run --auto` must
   complete and the golden comparison must pass on the produced outputs.
5. docs/deployment.md: image build, full env var reference (from Settings), ECR push flow,
   per-stage commands, migrations at startup.
```

### S18 — AWS Fargate + EventBridge Scheduler runbook + secrets · Opus

```text
Work in C:\Users\steco\myprojects\quality_pipeline on a new branch feat/fargate-runbook.
Read docs/deployment.md (from S17) and docs/refactor-plan.md §3. Mostly design + IaC/scripts, not
pipeline Python code changes (light exceptions noted below).

Context (decided 2026-09-14): the pipeline runs on ECS Fargate as an on-demand task, invoked 4x/day
by EventBridge Scheduler — NOT a long-running service, NOT an EC2 instance kept alive between runs.
There is no SharePoint/rclone layer to build: raw input is a real S3 bucket (populated by another
process) and output is a real S3 bucket (consumed by Power BI via a connector set up by another
team) from day one.

1. docs/aws-runbook.md:
   - ECR: repository for the image built in S17; document the build+push flow (manual or via
     whatever CI the team already uses — this repo has none today, don't invent a CI system here
     unless asked, just document the docker build/push commands).
   - IAM: task EXECUTION role (ECR pull, CloudWatch Logs write, Secrets Manager read for the
     secrets injected into the task) and a separate task ROLE (S3 read/write on
     `falcontools-quality-intake`, S3 read/write on `falcontools-quality-pipeline-output`, RDS
     connect to `falcon-hub-prod-db` (own dedicated schema/database, created and managed by this
     project's own migrations in S9 — PEO only provisions the access, per PEO-6199) — prefer IAM
     database authentication
     over a static Postgres password if the team's RDS setup supports it; otherwise Secrets
     Manager for the DSN). Least-privilege: scope S3 permissions to the specific bucket
     ARNs/prefixes, not `s3:*`.
   - Networking: put the task in a private subnet with a VPC Gateway Endpoint for S3 (free, no
     NAT needed for S3 traffic) and RDS in the same VPC (no NAT needed for that either). How the
     task reaches the genuinely external calls (Mode API, PBI refresh webhook) is left to PEO to
     decide per their own network standards (NAT Gateway vs public subnet, etc.) — not requested
     or compared in the ticket, out of scope for this plan to prescribe.
   - ECS Task Definition: Fargate, 2 vCPU / 8 GB to start (pandas/DuckDB memory-bound — this is a
     starting point, not a hard requirement; note in the runbook to retune from CloudWatch
     Container Insights after the first real runs), ephemeral storage default (20 GB) unless S19's
     local staging needs more. Command = `qpipeline run --auto` (or equivalent CLI entrypoint from
     S4). Secrets from Secrets Manager/SSM wired into the task definition's `secrets` field —
     Settings (S5) already reads these as plain env vars, no code change needed here.
   - EventBridge Scheduler: cron expression for 4 runs/day (confirm exact times with the user —
     e.g. spaced ~6h apart, aligned to when the raw bucket actually receives new data if that's
     known), target = ECS RunTask on the cluster/task definition above, with a retry policy and a
     flexible time window as EventBridge Scheduler supports.
   - CONCURRENCY: rely on the Postgres advisory lock S9 added (`pg_try_advisory_lock`) as the
     actual overlap guard — document it here as the mechanism, don't build a second one (no
     DynamoDB lock table needed).
   - CloudWatch: Logs (stdout from S6's logging setup), a metric alarm for task failures, and an
     alarm for "zero successful runs in the last N hours" as a health signal.
   - Secrets: not requested from PEO in this ticket — document here how the pipeline itself will
     manage its own secrets (Mode password, PBI webhook signature, RDS credentials) once storage is
     decided; the current plaintext .env values MUST NOT be copied in as-is long-term regardless of
     where they end up living.
2. Document what is DIFFERENT from the old on-prem/EC2 assumption now removed from this plan:
   --project-sync no longer needs a separate Windows machine (S9 made it a plain Postgres UPDATE)
   — it can run as part of the same Fargate task/schedule if desired. sql_client.py (Streamlit,
   optional) is NOT part of the scheduled task — if still needed, document it as a separate,
   manually-run container/service, not part of the cron path.
3. Document the two external dependencies this plan does NOT resolve, flagged for the owning
   teams: (a) how Power BI connects to the output S3 bucket (S3 connector vs Athena vs something
   else), (b) how the `project` table (S9) gets authored going forward now that there's no Excel
   (who edits it, with what tool) — both block calling the migration "done" even once the
   container itself works end-to-end.
```

---

## 6. Decisioni aperte (verificare prima della sezione indicata)

1. **(prima di S18, NUOVO)** Come verrà autorato il masterfile una volta sparito l'Excel (tabella
   `project` in Postgres, S9)? Serve un admin tool/UI, o CRUD manuale via SQL/script per ora? Non
   blocca il container, blocca l'operatività di chi oggi edita l'Excel.
2. **(prima di S18, NUOVO)** Come si aggancia Power BI al bucket S3 di output (connector S3
   diretto, Athena su Data_Tables, altro)? Competenza del team Power BI/Data — dipendenza esterna
   bloccante per dichiarare "fatto" il cutover, non per far girare il container.
3. **(prima di S9)** Conferma formato/organizzazione esatta delle chiavi in `falcontools-quality-intake` (mirror
   1:1 della struttura `<project>_<clean_name>_<segment>/WE YYYY.MM.DD/<file>` di oggi, o
   qualcos'altro deciso da chi fa la migrazione dati)? S19 assume la prima ipotesi ma va confermato
   contro cosa produce davvero la migrazione (fuori scope per questo piano).
4. **(prima di S18)** Cadenza esatta delle 4 esecuzioni/giorno (orari specifici, allineati a quando
   arrivano davvero nuovi dati nel bucket raw, o semplicemente ogni 6h)?
5. **(prima di S18)** Regione AWS target, e se RDS/S3/ECS sono già provisionati o vanno richiesti
   (vedi il blocco IAM/SSO spesso citato come collo di bottiglia in migrazioni simili — verificare
   con chi gestisce l'account AWS).
6. ~~RDS vs Postgres in container su EC2~~ **CHIUSA (2026-09-14)**: deciso RDS Postgres, nessun
   Postgres containerizzato in produzione (solo per sviluppo locale via docker-compose).
7. ~~App registration Microsoft Graph per rclone~~ **CHIUSA/non più rilevante (2026-09-14)**:
   niente più SharePoint/rclone nell'architettura target.
8. ~~Sliding window EC2↔SharePoint a ~13 settimane~~ **CHIUSA/non più rilevante (2026-09-14)**: con
   S3 come sorgente diretta non serve più mirrorare una finestra di dati su disco locale.
9. ~~Il team Data/Databricks vuole le tabelle QL oltre ai CSV?~~ Ridiscussa: con l'output ora
   nativamente su S3 (non più un file share SharePoint sincronizzato verso Databricks), verificare
   con il team Data se il loro sync SharePoint→Databricks esistente va rifatto per puntare al nuovo
   bucket S3, o se è un flusso indipendente da ricostruire.
10. **(indipendente dal codice, se non già fatto)** Decommissionare manualmente la cartella
    `CQR_ROOT_PATH` su SharePoint (se esiste ancora) ed eventuali consumer schedulati del file
    `cqr_*.xlsx` — il CQR è stato rimosso dal codice nel 2026-08, ma la parte SharePoint/ops va
    verificata a parte (indipendente dalla migrazione AWS).
11. **(annotato 2026-08-06, da valutare per il codice nuovo v2)** Polars al posto di pandas per i
    moduli scritti da zero in v2. NON un retrofit dell'esistente: il contratto dei transformer è
    `pd.DataFrame` ovunque (dispatcher, `EVAL_DTYPES`, semantiche `pd.NA` di `mod_generic`), non
    c'è test suite a coprire le differenze di semantica null/casting, e il lavoro CPU-bound
    (consensus/scoring/livelli QL) vive già in DuckDB multi-thread — il guadagno su un retrofit
    sarebbe marginale a fronte di rischio alto. Dove invece paga in v2: parsing CSV multi-thread,
    lazy/streaming per contenere la memoria in container, interop Arrow zero-copy con DuckDB
    (`con.register` accetta frame Polars).
