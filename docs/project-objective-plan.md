# Project Objective — nuova gerarchia di report (design)

> Branch `refactor_project_objective`. Vedi anche `docs/refactor-plan.md` §4 (UQA), di cui questo
> lavoro è l'anticipo concreto.

---

## AGGIORNAMENTO 2026-08-05 — scala a 6 livelli, implementata (leggere prima del resto)

Il design sottostante è stato **implementato con emendamenti** decisi dall'utente. Dove questo
riquadro contraddice le sezioni successive, vale il riquadro.

1. **Sei livelli, non cinque** (§1 superata). La scala implementata (`pipeline_lib/sql/levels/`):
   label → job → contributor → **project_objective (= market, un unico livello: la mappa 1:1 della
   cache B rende `market` un attributo denormalizzato della riga objective)** → **workflow
   (= segment: il masterfile ha una riga per project-segment; chiave = `pipeline_project_id` col
   suffisso `n<digit>`)** → **project (chiave = id spogliato del suffisso via `r'n[0-9]$'`,
   equivalente a `mercury_project_id`; aggrega ATTRAVERSO le righe masterfile — il runner unisce i
   parquet dei segment sibling della stessa base)**.
2. **`workflow` cambia significato** (§10 #6 chiusa): nella scala QL "workflow" è il segment. La
   colonna UQv2 `workflow` (queue, o market per i progetti workflow_map) si chiama
   **`audit_queue_name`** nelle tabelle nuove: attributo ai livelli 1–2, mai in chiave, e
   `audit_queues_distinct` ai livelli 3–6.
3. **Niente doppio binario** (premessa "additivo/byte-identico" superata): il layer legacy (~30
   template, olap_sync, queryrun, parquet legacy, CQR, SPOTCHECK) è stato **rimosso dal repo**; il
   dashboard attuale è congelato sui CSV già scritti e il nuovo nasce sulle tabelle QL.
4. **Output** (§6 superata): area nuova `Data_Tables/{parquet,csv}/<owner>/<week>/
   <owner>_<week>_ql-<level>.{parquet,csv}` — doppio formato, niente base nel filename (le
   proiezioni sono condivise tra le basi). Stage `--ql`, colonna coda `ql_sync`
   (true/failed/no_parquet/aggregate/skipped_backfill), reset con `reset_ql_sync`.
5. **Nessun backfill** (§10 #8 decisa): le tabelle QL partono dalle settimane trasformate dopo il
   deploy (`utils/ql_mark_backfill_skipped.py` marca lo storico); recupero mirato via
   `reset_ql_sync(item_ids=...)`.
6. **Stato di avanzamento**: §9 passi 1–4 fatti (cache+stage, colonne congelate a transform time
   con check A-vs-B, fact post-consensus per le 4 basi, 6 proiezioni, stage `--ql` cablato in
   `--auto`). Mancano: testo delle 3 query Mode (finché `<<FILL IN>>`, tutto risolve UNMAPPED) e il
   percorso pre-aggregato (§5, AGGREGATE ancora sul flusso vecchio).
7. **Rinomina (2026-08-05)**: lo schema canonico "UQv2 / Universal Quality V2" si chiama ora
   **eval** — è il livello 0 della scala (tabella a massima granularità, una riga per valutazione),
   solo parquet (niente CSV, per spazio), file `*_ql-eval.parquet` nello stesso ramo
   `Data_Tables\parquet` delle altre tabelle. Nel codice: `EVAL_DTYPES`, `convert_to_eval`,
   `EVAL_PARQUET_DIR_PATH`. Dove questo documento dice "UQv2" leggi "eval".
8. **Risoluzione contributor→objective a cascata (2026-08-05)**: la cache A monolitica è
   sostituita da 4 tabelle (registry project→objectives, srt→cta, cta→assegnazioni,
   rating_queue→objective; query in `pipeline_lib/sql/mode/`, slot 0-3) e dalla black-box
   `ObjectiveResolver`: input `(project, rater, queue_name)`, cascata queue →
   progetto-mono-objective → assegnazione-unica-del-contributor → UNMAPPED (con regola
   esplicativa: ambiguous / unknown_rater / no_data / no_cache). Il §4.1 (check A-vs-B) e la
   semantica di congelamento restano invariati; il freezing ora usa la queue_name della riga.
9. **Registro nuovo (2026-08-05)**: `project_master_list.xlsx` modella i segment esplicitamente
   (`_mercury_project_id`, `_pipeline_segment`, `_pipeline_full_segment_id` = `<mercury>-<seg>`);
   `_project_target` non esiste più (la cache C è la sorgente dei target). Il livello project è
   keyato su `mercury_project_id`, niente più regex `n[0-9]$`.
10. **Percorso pre-aggregato implementato (2026-08-06)** — corregge il punto 6: non manca più. DSL
    `module: "PREAGGREGATED"` (valore legacy `"AGGREGATE"` canonicalizzato in retro-compat),
    `module_config.source_grains` (fallback `aggregation_levels`, stessa forma). Engine
    `pipeline_lib/preaggregated_engine.py` (ex `aggregate_engine.py`): il livello dichiarato dal
    modulo `generate_report()` vince sempre; i livelli più grossolani non dichiarati vengono
    derivati in cascata (`build_ladder()`/`_rollup()`, con opt-in `CASCADE_LEVELS_HANDLED` per farli
    calcolare al modulo stesso), quelli più fini di ogni livello dichiarato restano assenti
    (irrecuperabili da un rollup). Ogni livello prodotto — dichiarato o derivato — passa da
    `ql_sync.write_ql_table` nella scala QL vera e propria; il vecchio path CSV legacy `agg-<level>`
    e le chiavi storiche `smr-*`/`dmp-*`/`uqv2-*` sono stati rimossi (chiave non in `QL_LEVELS` ⇒
    `ValueError`). Nuova colonna `data_origin` (`eval`/`preaggregated`/`preaggregated_rollup`), in
    coda, sui livelli 1-6. Esempi migrati: `mod_a01Hs00001q1a2WIAQ-0_ChurchillStructured.py`
    (contributor+project), `mod_a01TR00000Eb8KdYAJ-0_Stonecoalv43PD.py` (solo contributor); Teapot
    (`mod_a01TR00000hKP4qYAG-1_Teapot.py`) resta sul nome DSL legacy `aggregation_levels`/
    `AGGREGATE`, funzionante via i due fallback di retro-compat.
11. **`ql-stream`, settimo livello parallelo (2026-08)**: PO e rating_queue non hanno gerarchia fissa
    (N:M verificato su dati reali: queue di training condivise da tutti i PO-lingua di un progetto,
    ogni PO alimentato da più queue) — niente colonna scalare su `ql-objective`, niente explode delle
    sue righe (romperebbe il contratto "una riga = un objective" e i rollup additivi già in uso).
    Soluzione: `ql-stream` (`pipeline_lib/sql/levels/level_stream.sql`), rollup per
    `(rating_queue_name, project_objective_id)` — PO **resta in chiave** qui (drill-down genuino per
    PO dentro una singola queue); `market`/`market_overridden` viaggiano come colonne informative
    (PO→market è una funzione n:1 pulita, quindi non ri-splittano mai un gruppo). Parallelo a
    `ql-contributor`/`ql-objective`, non un gradino 7 della scala 1-6 (non c'è cascata
    contributor→objective→stream: ogni livello resta calcolato indipendentemente dal fact). Vive in
    `cfg.QL_SQL_ONLY_LEVELS`, fuori da `cfg.QL_LEVELS` (l'ordine di cascata che
    `preaggregated_engine.build_ladder()` percorre) perché il rollup generico non può derivare "stream"
    per nessun motore — PO↔rating_queue è N:M, non una coarsening — non perché un progetto
    PREAGGREGATED non possa in linea di principio avere il dato per-queue: un modulo PREAGGREGATED può
    comunque **dichiarare** `"stream"` direttamente nel proprio `source_grains` se la sua fonte lo
    contiene già; `build_ladder()` accetta un livello `QL_SQL_ONLY_LEVELS` dichiarato così com'è, senza
    mai rollarlo in automatico. Se non è dichiarato (2026-09), `ql-stream` viene comunque scritto come
    taglio "senza coda" di `objective` (`rating_queue_name` NULL, una riga per PO, misure copiate
    tali e quali — `derive_stream_from_objective()`): è la stessa tabella che `level_stream.sql`
    produce per un progetto eval il cui transformer non emette alcuna coda, così ogni progetto ha
    `ql-stream`. `utils/ql_backfill_stream.py` crea i file storici mancanti dal `ql-objective` già scritto.

12. **Scala label parallela (2026-09)**: `ql-contributor-label`, `ql-objective-label`,
    `ql-workflow-label`, `ql-project-label` (`cfg.QL_LABEL_LEVELS`) — i gemelli dei livelli 3–6 con
    `label` in più nella chiave, nati per i progetti Churchill (ogni "domanda" della double review è
    una label) che devono esporre score per label per rater/market. `ql-label` (livello 1) è la base
    comune delle due scale. Regole fissate: `jobs_total`/`jobs_correct` sempre NULL (un job copre più
    label, sommarli per label conterebbe doppio), quindi `score` label-based per ogni base e
    `accuracy == score_label`; nessun target panel (il target è per objective, non per label); le due
    scale non si alimentano a vicenda. Path SQL: `level_<gemello>_label.sql`, `ql-project-label`
    dalla stessa union cross-segmento di `ql-project` (`cfg.QL_PROJECT_GRAIN_LEVELS`). Path
    PREAGGREGATED: `build_ladder()` percorre la catena label con le stesse regole della standard
    (label→objective→workflow→project è un vero coarsening, a differenza di stream); un modulo che
    non dichiara nessun grain label ottiene copie degeneri (`label` NULL) dei livelli standard
    (`derive_label_level_from_twin()`, `cfg.QL_LABEL_TWIN`), chi ne dichiara almeno uno ottiene la
    catena reale. Backfill storico: `utils/ql_backfill_label_ladder.py`.

    (Una tabella sorella, `ql-queue` — chiave `(rating_queue_name, market)`, PO deliberatamente escluso
    e consolidato per market — è esistita dal 2026-08 fino alla sua rimozione, una volta giudicato che
    `ql-stream` coprisse da sola il bisogno di drill-down sulla coda; vedi la history git di
    `level_queue.sql` se quel rollup consolidato per market servisse di nuovo.)

---

## 1. Obiettivo

Aggiungere 5 tabelle a granularità decrescente, ciascuna un roll-up logico della precedente:

| # | Livello | Chiave della riga |
|---|---|---|
| 1 | **label** | `pipeline_project_id, reporting_week, workflow, job_id, rater_id, label` |
| 2 | **job** | `pipeline_project_id, reporting_week, workflow, job_id, rater_id` |
| 3 | **contributor** | `pipeline_project_id, reporting_week, workflow, rater_id` |
| 4 | **project_objective** | `pipeline_project_id, reporting_week, project_objective_id` |
| 5 | **project** | `pipeline_project_id, reporting_week` |

Il passaggio 3 → 4 avviene tramite l'objective associato al contributor; per i progetti che
consegnano dati già aggregati il livello 4 (o 3) è il punto di **ingresso**, non un roll-up.

```
granulari:        raw ─► UQv2 (+ project_objective_id congelato) ─► label ─► job ─► contributor ─┐
                                                                                                 ├─► objective ─► project
pre-aggregati:    raw ─► mapper ─────────────────────────────────► [livello di ingresso] ────────┘
```

---

## 2. Decisioni prese

> **Libertà di schema (deciso)**: le tabelle nuove non hanno vincoli di compatibilità con le
> vecchie e **non è richiesta riconciliazione tra passato e futuro**. Quindi: nessuna
> storicizzazione ricostruita a posteriori, nessun backfill obbligatorio, e dove la scelta è tra
> "semplice ma con storico misto" e "corretto ma con SCD2 da mantenere" si preferisce il semplice.
> Le divergenze rispetto alle tabelle vecchie (§8) restano da documentare, non da eliminare.

| Tema | Decisione |
|---|---|
| Semantica temporale del mapping | **Congelato a transform time**: `project_objective_id` diventa una colonna UQv2, scritta una volta sola. Storico stabile e riproducibile; rivedere il passato richiede un backfill esplicito. |
| Score ai livelli ≥ contributor | **Pesato sul volume** (`somma(corretti)/somma(totali)`), calcolato dai contatori additivi. Nessuna media di medie. |
| Livello "label" | **Fact table**: una riga per label giudicata. Il job level ne è l'aggregato esatto. |
| Livello "project" | **Pipeline project**, suffissi segment `n<digit>` inclusi — come i report attuali. |
| Mapping market ↔ objective | **1:1** (dentro il progetto, vedi §4). Sostituirà `workflow_map`, che resta in vita fino alla deprecazione delle tabelle vecchie. |
| Livello di ingresso | Proprietà **dichiarata** nella DSL (`source_grain`), non inferita dai dati. |
| Sorgente e storage cache | Una **query Mode Analytics** per tabella, materializzata in un **SQLite locale** fuori dall'albero sincronizzato (§4.2). |
| `raters_above_target` | Calcolato solo dove esistono dati a grana contributor, altrimenti **NULL** (§7.2). |
| Riconciliazione fra livelli | Ogni livello si calcola dalla fact table: il project level **non** è la somma dei conteggi distinti degli objective (§3.3), e va bene così. |
| Grana del target | **Per `project_objective`**, dalla cache C. Un target uniforme di progetto resta esprimibile come stesso valore su tutti i suoi objective. |
| Dove vive il target | **Colonna congelata** nelle tabelle contributor e objective (§7.2). Niente dimensione separata, niente versioning: il target è un **input di calcolo** per `raters_above_target`, non una soglia di visualizzazione. |

---

## 3. Modello dati

### 3.1 Nuove colonne UQv2

Aggiunte a `UQ_V2_DTYPES` (`pipeline_lib/config.py`) con dtype esplicito — l'invariante del
file impone che ogni colonna nuova sia dichiarata, mai lasciata all'inferenza:

| Colonna | Dtype | Note |
|---|---|---|
| `project_objective_id` | `string` | congelata a transform time; `UNMAPPED` se la cache non risolve |
| `project_objective_name` | `string` | denormalizzata per la dashboard (opzionale, vedi §9) |
| `market` | `string` | il market risolto, oggi sovrascritto dentro `workflow` dal percorso `workflow_map` |

### 3.2 Grana della fact table e consensus

La riga UQv2 attuale è per `(job_id, rater_id, auditor_id, label)`: nelle basi multi-review lo
**stesso job×rater×label ha più righe, una per auditor**. Esporre la fact table così com'è farebbe
**doppio conteggio** al job level.

**Decisione di design**: il livello 1 è **post-consensus** — una riga per `(job, rater, label)`,
con `auditor_count` come contatore e la logica di consensus (`label_occurrences → majority →
consensus → final_decision`, oggi duplicata nei template multi/ordm) applicata **una volta sola**
nella derivazione, non in ogni report. È la stessa fattorizzazione prevista da `refactor-plan.md` §4.

### 3.3 Contatori e metriche

Tutti i livelli portano lo **stesso set di contatori additivi**; le metriche derivate sono
**ricalcolate a ogni livello dai contatori**, mai mediate:

- `labels_total`, `labels_correct`
- `tp`, `fp`, `tn`, `fn`
- `jobs_total`, `jobs_correct` (dal `job_override_score` per halo/audit)
- `weight_total`, `weight_correct`
- `labels_exact`, `labels_relative` (solo base `ordm`, altrimenti 0)

Derivate: `score = labels_correct / labels_total` (o `jobs_correct / jobs_total` secondo
`pipeline_metric`), `precision = tp/(tp+fp)`, `recall = tp/(tp+fn)`, `f1`.

**I conteggi distinti non sono additivi** (`contributors_active`, `jobs_distinct`,
`auditors_distinct`): sommare i contributor di due workflow sovrastima chi lavora su entrambi.
Quindi **tutti e 5 i livelli si calcolano dalla fact table**, non ognuno dal precedente: il
roll-up è logico, la materializzazione è indipendente per livello. Costo trascurabile (DuckDB su
un solo parquet-week), e ogni livello è riproducibile in isolamento.

---

## 4. Le cache

Tre tabelle distinte, refresh a ogni run della pipeline:

**Cache A — contributor → objective**

```
contributor_id (srt_id)   TEXT
pipeline_project_id       TEXT      -- ASSUNZIONE, vedi §9
project_objective_id      TEXT
project_objective_name    TEXT
updated_at                TIMESTAMP
```

**Cache B — market ↔ objective** (1:1 dentro il progetto)

```
pipeline_project_id       TEXT      -- ASSUNZIONE, vedi §9
market                    TEXT
project_objective_id      TEXT
project_objective_name    TEXT
updated_at                TIMESTAMP
```

**Cache C — target goal** (vedi §7)

```
pipeline_project_id       TEXT
project_objective_id      TEXT
target                    DOUBLE    -- normalizzato 0-1, come _project_target oggi
updated_at                TIMESTAMP
```

### 4.1 Consistenza incrociata

Poiché B è 1:1 e A punta agli stessi objective, le due sorgenti possono contraddirsi (un
contributor assegnato a un objective diverso da quello del market delle sue righe). Un check a
runtime confronta le due risoluzioni dove entrambe sono disponibili e **logga i conflitti con i
conteggi**, senza bloccare il run — è il tipo di errore che altrimenti si scopre come numeri
sbagliati in dashboard settimane dopo.

### 4.2 Storage, TTL, failure mode

**Sorgente: una query Mode Analytics per tabella**, con lo stesso trasporto REST già usato da
`queue_lookup.py` (patch della query nel report → trigger run → download CSV).

**Storage: un piccolo database SQLite** (una tabella per cache + una tabella `cache_meta` con
`last_refresh` per tabella, che è dove vive il TTL).

> **Posizione del file: fuori dall'albero sincronizzato.** `PIPELINE_ROOT_PATH` è una cartella
> sincronizzata (SharePoint) e SQLite sopra una sync di file è una ricetta per corruzione e lock
> fantasma: la sync non capisce il journal/WAL e può copiare il `.db` a metà transazione. Trattandosi
> di una cache rigenerabile a ogni run — nessun dato da conservare o condividere — va su disco
> locale, con percorso configurabile (`CACHE_DB_PATH`, default sotto `%LOCALAPPDATA%`). Se la
> cache si perde, il run successivo la ricostruisce.

**Contratto del result set** (definito qui, la query Mode si adatta a questi alias — così la query
può cambiare senza toccare il codice):

```
cache A:  contributor_id, pipeline_project_id, project_objective_id, project_objective_name
cache B:  pipeline_project_id, market, project_objective_id, project_objective_name
cache C:  pipeline_project_id, project_objective_id, target
```

- **TTL**: refresh incondizionato all'inizio del run (`--objective-sync`), più un TTL numerico di
  sicurezza per gli stage lanciati singolarmente (default proposto: 24h).
- **Refresh fallito**: si prosegue con la cache **stale** e un `WARNING` esplicito nel log e nel
  report di ingestione. Motivo: bloccare il run fermerebbe l'intera dashboard per un problema di
  un mapping accessorio. Se la cache è **assente** (primo run, refresh fallito), le righe
  ottengono `UNMAPPED` e i livelli 4-5 vengono scritti con quel bucket.
- `UNMAPPED` è un valore di prima classe, **non uno scarto**: il livello project resta la somma
  esatta degli objective e il gap di copertura è misurabile in dashboard.

### 4.3 Punto di applicazione

Poiché il mapping è congelato, la cache si consulta **a transform time**:

```
snapshot ─► enqueue ─► [objective-sync] ─► transform ─► olap ─► pbi
```

Nuovo stage in `main.py`, eseguito anche in `--auto` prima di `transform`, lanciabile da solo
con `--objective-sync`. Per i progetti `AGGREGATE`/pre-aggregati la risoluzione avviene nel loro
percorso di trasformazione (che non scrive parquet), con le stesse regole.

---

## 5. Percorso pre-aggregato

Nuova chiave DSL `source_grain ∈ {label, job, contributor, objective}` per dichiarare il livello
di ingresso. Regole:

- ingresso `objective`: nessuna cache A; l'objective si risolve dal market via cache B (o è già
  nei dati, vedi §9). I livelli 1-3 non esistono per quel progetto → report **skippati con log
  chiaro**, come già oggi per gli AGGREGATE;
- ingresso `contributor`: cache A come i granulari, livelli 1-2 skippati;
- progetti aggregati **senza alcun market nei dati** (i tre `mod_a01Hs00001q1a2*`, che dichiarano
  esplicitamente "the whole project is one bucket"): objective dichiarato staticamente — vedi §9.

I moduli in `aggregate_transformers/` oggi ricostruiscono a mano lo schema colonna dei report
finali. Con questo design emettono i contatori canonici e i 5 livelli nascono dai **template
condivisi**, eliminando la divergenza silenziosa a ogni modifica dei template (§4 del refactor-plan,
sezione S16).

---

## 6. Output

Layout identico a oggi — e con `project` = pipeline project **tutti i livelli ci stanno dentro**:

```
OLAP_Export/Export/<pipeline_project_id>/<week>/
    <project_id>_<week>_<base>_ql-label.csv
    <project_id>_<week>_<base>_ql-job.csv
    <project_id>_<week>_<base>_ql-contributor.csv
    <project_id>_<week>_<base>_ql-objective.csv
    <project_id>_<week>_<base>_ql-project.csv
```

Consumo Power BI/CQR invariato per le tabelle vecchie; le nuove si aggiungono al dataset.

Implementazione SQL: **una derivazione per base** (`halo`/`multi`/`audit`/`ordm`) che produce la
fact post-consensus, più **5 proiezioni condivise** tra tutte le basi — 9 file invece dei 20 che
servirebbero replicando il pattern attuale (5 report × 4 basi). `queryrun.py` restava com'è per i
template vecchi (poi rimosso insieme al layer legacy); per i nuovi va usato un rendering che
**solleva** sui placeholder sconosciuti (`SafeDict` lasciava passare come testo quelli sconosciuti
e il fallimento diventava SQL malformato silenzioso — comportamento anch'esso rimosso col layer
legacy; il renderer attuale è `pipeline_lib/sql/levels/runner.py`, strict).

---

## 7. Target e masterfile

### 7.1 Il target oggi è già incoerente

Vive in due posti con due semantiche diverse:

1. `_project_target` dal masterfile → normalizzato 0-1 da `pipeline_utils.get_project_target` →
   **congelato** nella colonna UQv2 `pipeline_project_target` a transform time;
2. lo **stesso** valore riletto **a report time** (`olap_sync.py:69`, rimosso col layer report
   legacy) e iniettato nei template come placeholder scalare `{target}` (`queryrun.py:65`, idem).

Una modifica del target aggiorna quindi i report rigenerati ma non i parquet già scritti: le due
fonti divergono in silenzio. Da risolvere ora, non dopo.

### 7.2 Il target è un input di calcolo, e va congelato nella riga

**Deciso**: il target è la soglia con cui si producono i **raters above target** a livello
objective. Non è un attributo di visualizzazione ma un **input di calcolo che collassa la
granularità**: il conteggio è producibile solo dove esistono ancora le righe contributor, e una
volta prodotto il target usato deve stare nella riga — altrimenti il numero e la soglia mostrata
possono divergere. Quindi: **colonna congelata, nessun versioning, nessuna `dim_target`.**

Colonne aggiunte:

| Livello | Colonna | Note |
|---|---|---|
| contributor | `project_objective_target` | il target applicato a quella riga |
| contributor | `is_above_target` | `boolean`; rende il conteggio del livello superiore **auditabile** riga per riga |
| objective | `project_objective_target` | il target usato per il conteggio |
| objective | `raters_above_target` | conteggio distinto dei contributor sopra soglia |
| objective | `raters_evaluated` | denominatore: **tutti** i contributor con dati nell'objective/settimana, nessuna soglia di volume minimo (deciso: keep it simple) |
| objective | `pct_raters_above_target` | derivata, `raters_above_target / raters_evaluated` |

**Regola di disponibilità (decisa)**: `raters_above_target` (e le colonne collegate) si calcolano
**solo se esistono dati a grana contributor**. Per i progetti che entrano già a grana objective
(§5) le tre colonne sono **NULL** — non zero, che sarebbe indistinguibile da "nessun rater sopra
soglia". `project_objective_target` resta comunque valorizzato dalla cache C.

Punto di congelamento: il target viene risolto dalla cache C **quando la riga objective viene
scritta** (report time) e non viene più riscritto. Se una partizione `(progetto, settimana)` viene
rigenerata dopo una revisione del target, quella settimana adotta il nuovo valore — accettato:
non c'è requisito di riconciliazione storica (§2), e il target resta sempre leggibile nella riga
accanto al numero che ha prodotto.

Attenzione a una proprietà di `raters_above_target`: **non è additivo**. Il roll-up al livello
project non può sommare i conteggi degli objective se un contributor appare su più objective —
motivo in più per calcolare ogni livello dalla fact table (§3.3) e non dal livello precedente.

### 7.3 Modifiche al masterfile

| Colonna | Modifica |
|---|---|
| `Target Goal` / `_project_target` | Da sorgente a **override opzionale**: la cache C vince quando risolve, il masterfile resta fallback (progetti non ancora censiti a sorgente) . **Non rimossa**: `get_project_target`, `pipeline_project_target` e `{target}` alimentano i template vecchi, che devono restare invariati. |
| `_source_grain` (nuova) | Livello di ingresso dichiarato: `label` \| `job` \| `contributor` \| `objective` (§5). Default `label` = comportamento attuale. |
| `_project_objective_id` (nuova) | Objective statico per i progetti pre-aggregati che non portano alcun market (§10 #5). Vuota per tutti gli altri. |
| `_project_config` → `workflow_map` | Resta attivo finché le tabelle vecchie non vengono deprecate (§8 #2). |

Il masterfile **live** (`PIPELINE_ROOT_PATH/OLAP_Export/project_masterfile.xlsx`) non viene toccato
senza ok esplicito: le colonne nuove vengono gestite lato codice con default retrocompatibili
(colonna assente = comportamento attuale), così il file si può aggiornare quando vuoi senza
sincronizzare le due cose.

---

## 8. Divergenze attese dalle tabelle attuali

Da mettere per iscritto ora, perché salteranno all'occhio in dashboard:

1. **Volumi più alti** per i progetti con `workflow_map`: oggi `dispatcher.py:96-117` **scarta** le
   righe `UNMAPPED`; le tabelle nuove le tengono nel bucket `UNMAPPED`.
2. **`workflow` cambia significato**: oggi per quei progetti contiene il market; nelle tabelle
   nuove il market vive in `market`/`project_objective_id` e `workflow` torna al suo significato
   proprio. Le tabelle vecchie continuano a vedere il comportamento attuale fino alla deprecazione.
3. **Storico vuoto all'inizio**: i parquet già scritti non hanno `project_objective_id` (letti come
   NULL grazie a `union_by_name=true`). Serve una decisione sul backfill (§9).

---

## 9. Ordine di implementazione proposto

1. ~~**Infrastruttura cache**: SQLite + provider Mode + stage `--objective-sync`.~~ **FATTO**:
   `pipeline_lib/mode_client.py` (client Mode riusabile), `pipeline_lib/objective_cache.py`
   (SQLite, refresh all-or-nothing, lookup), `CACHE_DB_PATH` in `config.py`, `--objective-sync`
   in `main.py` (anche in `--auto`, prima del transform). Nessun consumer, nessuna modifica di
   schema, zero impatto sull'output. **Manca solo il testo delle tre query Mode**: finché
   contengono il marker `<<FILL IN>>` lo stage si salta con un warning, senza chiamare Mode.
2. **Colonne nuove** in `UQ_V2_DTYPES` + risoluzione objective a transform time per i progetti
   granulari (`workflow_map` resta attivo in parallelo, tabelle vecchie invariate).
   Verifica obbligatoria: rigenerare i report di un `(progetto, settimana)` prima e dopo e
   **diffare gli header** dei CSV — alcuni template chiudono con `SELECT *` da una CTE, e se una
   di quelle CTE propagasse le colonne raw le colonne nuove finirebbero nei CSV esistenti.
   Controllo statico fatto su `smr_error_contribution_halo` e `smr_rater_label_halo`: le CTE finali
   sono proiettate esplicitamente, quindi il rischio sembra teorico — ma va verificato su tutti.
3. Derivazione fact post-consensus per una base (`audit`) + livelli 1-3, confronto dei numeri
   headline con i CSV attuali della stessa settimana.
4. Livelli 4-5 e le altre tre basi.
5. Percorso pre-aggregato (`source_grain`) e progetti `AGGREGATE`.
6. Cache C + `raters_above_target` ai livelli contributor/objective (§7).
7. Backfill dello storico, se deciso.

Ogni passo lascia la pipeline funzionante e le tabelle attuali invariate.

---

## 10. Aperte (assunzioni in uso, da confermare)

| # | Questione | Assunzione corrente |
|---|---|---|
| ~~1~~ | ~~Sorgente dei tre mapping~~ | **Deciso**: una query Mode Analytics per tabella, storage su SQLite locale (§4.2). Resta da fornire il **testo delle tre query**: il contratto degli alias è in §4.2, quindi il codice si scrive prima e la query si incastra dopo |
| 2 | **Chiave della cache A**: `contributor_id` da solo o `(contributor_id, pipeline_project_id)` | Chiave composta: l'objective è project-scoped e un contributor può lavorare su più progetti |
| 3 | **Chiave della cache B**: `market` è unico globalmente o dentro il progetto | Chiave composta `(pipeline_project_id, market)` — un market come `en-US` esiste in molti progetti |
| 4 | Progetti già a objective level: portano un **id objective** nei dati o solo il market | Solo il market → cache B unico punto di ingresso per i pre-aggregati |
| 5 | Progetti aggregati **senza market** (`mod_a01Hs00001q1a2*`) | Objective dichiarato staticamente nel `_project_config` (o in una colonna del masterfile) |
| 6 | `workflow` resta dimensione nei livelli nuovi? | Sì, col suo significato proprio (queue/workflow), accanto a `project_objective_id` |
| 7 | Elenco definitivo delle **metriche per livello** | Il set di §3.3; da estendere se manca qualcosa di richiesto dalla dashboard |
| 8 | **Backfill** dello storico | Nessuno per default (le tabelle nuove partono dalla settimana corrente). Alternativa: script one-shot su N settimane col mapping attuale, dichiarato come approssimazione (non è point-in-time) |
| 9 | `project_objective_name` denormalizzato nei parquet | Sì, ma congelato come l'id: una rinomina dell'objective non si propaga allo storico |
| ~~10~~ | ~~Grana del target~~ | **Deciso**: per `project_objective` (§2) |
| 11 | Esiste **un target per metrica** (score, F1, …) o uno solo per objective | Uno solo, come oggi (`_project_target` singolo normalizzato 0-1) |
| ~~12~~ | ~~Eleggibilità al confronto / volume minimo~~ | **Deciso**: nessuna soglia, tutti i contributor nel denominatore. Conseguenza accettata: su objective a basso volume un contributor con pochi job può spingere `pct_raters_above_target` verso l'alto |
| 14 | `is_above_target`: confronto **inclusivo** (`score >= target`) o stretto (`>`) | Inclusivo |
| 15 | Quale score si confronta col target | Lo score del livello contributor secondo `pipeline_metric` (label-based per multi/ordm, job-based per halo/audit) |
| ~~13~~ | ~~`dim_target` separata o target denormalizzato nelle fact~~ | **Deciso**: dimensione separata (§7.2) |
