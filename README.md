
# quality_pipeline

A modular data pipeline for processing, transforming, and preparing raw data into a standardized quality format for PowerBI export.

---

## Overview

This repository provides a robust, script-driven pipeline for automating the transformation and export of raw data files for analytical processing. The pipeline is designed for incremental updates and extensibility across multiple project types. Historical backfill is not supported.

---

## Features

- **Automated raw data scanning and snapshotting**
- **Transformation and enrichment of raw data using project-specific logic**
- **Queue-based management of data processing stages**
- **QL level tables (6 granularities, parquet + CSV) and Power BI refresh integration**
- **Configurable via environment and config files**
- **Extensible transformer modules for new project types**

---

## Directory Structure

- `main.py`  
  Entry point for the pipeline. Handles argument parsing and orchestrates the workflow.

- `requirements.txt`  
  Lists all Python dependencies required for the pipeline.

- `.env`  
  Environment variable file for local configuration (paths, secrets, etc). The legacy
  name `folderpath.env.local` is still read as a fallback.

- `pipeline_lib/`  
  Core library for the pipeline, containing:
  - `config.py` – Loads environment variables and defines all key paths and directory structures.
  - `logging_config.py` – Sets up rotating file logging for the pipeline.
  - `rawdata_fetch.py` – Scans raw data folders, generates snapshots, and manages the snapshot queue.
  - `transform_rawdata.py` – Transforms enqueued raw data using project-specific logic.
  - `ql_sync.py` – Derives the QL level tables (label → job → contributor → objective → workflow → project) into `Data_Tables/`.
  - `lookups/objective_cache.py` – Local SQLite cache of the Mode-sourced objective/market/target mappings.
  - `sql/levels/` – DuckDB fact derivations (per base) and shared level projections + `runner.py`.
  - `powerbi.py` – Triggers Power BI dataset refresh via webhook.
  - `queues.py` – Implements CSV-based queue managers for tracking pipeline state.
  - `pipeline_utils.py` – Utility functions for loading project metadata, filtering, and more.
  - `preaggregated_engine.py` – Dispatch for `PREAGGREGATED` projects (legacy DSL value `AGGREGATE`) whose source is already aggregated externally and carries no granular per-job/per-rater rows; re-globs the weekly raw folder per declared `source_grains` level and cascades the rest of the QL ladder from it (see `CLAUDE.md`).
  - `project_transformers/` – Contains modular transformers for each project type:
    - `dispatcher.py` – Dispatches transformation to the correct module.
    - `mod_cvs.py`, `mod_halo.py`, `mod_uqd.py`, `mod_generic.py`, etc. – Project-specific transformation logic.
    - `mod_<pipeline_project_id>_<Codename>.py` – Per-project modules for both `ADHOC` (`transform(...)`) and `PREAGGREGATED` (`generate_report(...)`) — same folder and naming convention for both; there is no separate `aggregate_transformers/` package.
    - `transformer_utils.py` – Shared transformation utilities.

- `sql_client.py`  
  Streamlit-based SQL client for querying Parquet data with DuckDB.

- `pipeline_lib/sql/levels/`  
  DuckDB templates for the QL level tables (per-base fact derivations + shared projections) and their runner.

---

## Installation & Setup

1. **Install Python dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

2. **Configure environment variables:**
   - Copy or edit `.env` to set paths such as `RAWDATA_ROOT_PATH` and `PIPELINE_ROOT_PATH`.

3. **Set up required directory structure:**
   - The pipeline expects the following structure (see `pipeline_lib/config.py` for details):

     ```
     RAWDATA_ROOT_PATH/
       <pipeline_project_id>_<clean_name>_<segment_name>/     # masterfile's _raw_folder_name column
         WE <yyyy.mm.dd>/
           ...
     PIPELINE_ROOT_PATH/
       project_master_list.xlsx           # project registry (control file)
       Data_Tables/                       # QL level tables incl. eval (parquet/ + csv/)
       Pipeline_State/                    # queues, cache, logs (USE_PIPELINE_STATE=1, current default)

       # Legacy layout (USE_PIPELINE_STATE=0), frozen trees only, not written anymore:
       Data_Process/                      # old queue + log location
       UniversalQualityV2/                # old eval-equivalent parquet
         <projectid>/<yyyy-mm-dd>/
       OLAP_Export/
         project_masterfile.xlsx
         snapshot_rawdata_folders.csv
         Export/                          # frozen legacy reports + AGGREGATE CSVs
     ```

---

## Usage

### Run the main pipeline (incremental processing):

```bash
python main.py --auto
```

#### Main pipeline options (from `main.py`):

- `--auto`            Run all steps of the pipeline (status-sync → snapshot → enqueue → transform → ql → pbi); add `--refresh-cache` to also refresh the Mode-backed lookup caches first
- `--snapshot`        Only generate the raw data snapshot
- `--enqueue`         Only compare last snapshots and enqueue new items
- `--cache-sync`      Only rebuild the objective/target and queue lookup caches from Mode
- `--transform`       Only transform enqueued items
- `--ql`              Only materialise the QL level tables into Data_Tables
- `--pbi`             Only refresh Power BI dataset
- `--project-sync`    Flag closed Mercury projects as Deprecated in the masterfile

### Example: Generate only the raw data snapshot

```bash
python main.py --snapshot
```

---

## Configuration

All configuration options (paths, columns, etc.) are managed in `pipeline_lib/config.py` and loaded from `.env` (the legacy `folderpath.env.local` name is still read as a fallback).

---

## Dependencies

All required packages are listed in `requirements.txt`. Key dependencies include:

- `pandas`
- `numpy`
- `duckdb`
- `openpyxl`
- `python-dotenv`
- `streamlit`
- `requests`
- `altair`
- (see `requirements.txt` for full list)

---

## Extending the Pipeline

- Add new transformation logic in `pipeline_lib/transform_rawdata.py` and `pipeline_lib/project_transformers/`.
- Add new query for PowerBI exports in `pipeline_lib/sql/`.

---

## Troubleshooting

- All logging is written to the rotating log file defined in `pipeline_lib/logging_config.py` (default: `pipeline.log` in the logs directory).
- Ensure all required environment variables are set in `.env` (or the legacy `folderpath.env.local`).

---
