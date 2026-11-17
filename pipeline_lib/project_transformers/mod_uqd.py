
# Output to BASE MULTI or AUDIT
# (base-audit) [workflow, job_date, rater_id, auditor_id, job_id] [r_label1, a_label1] [r_label2, a_label2] ...
# (base-multi) [workflow, job_date, rater_id, job_id] [r_label1, r_label2, r_label3] ...

import pandas as pd
import json
import re
from pipeline_lib.project_transformers import transformer_utils as tu
from typing import Any

# --- Logger
import logging
logger = logging.getLogger(__name__)


# UQD Default Columns
UQD_RATER_ID_COL_NAME = "actor_id"
UQD_AUDITOR_ID_COL_NAME = "quality_actor_id"
UQD_JOB_ID_COL_NAME = "job_id"
UQD_SUBMISSION_DATE_COL_NAME = "review_ds"
# In UQD data queue_id/queue_name ARE the RATING queue (the queue the rater worked in);
# UQD has no separate audit queue, so audit_queue_name is emitted as NA.
UQD_QUEUE_ID_COL_NAME = "queue_id"
UQD_QUEUE_NAME_COL_NAME = "queue_name"
UQD_RATER_DECISION_DATA_COL_NAME = "decision_data"
UQD_RATER_EXTRACTED_DECISION_DATA_COL_NAME = "extracted_label"
UQD_AUDITOR_DECISION_DATA_COL_NAME = "quality_decision_data"
UQD_AUDITOR_EXTRACTED_DECISION_DATA_COL_NAME = "quality_extracted_label"
UQD_JOB_SCORE_OVERRIDE_COL_NAME = "is_correct"



_CONTROL_CHARS_RE = re.compile(r"[\x00-\x08\x0B\x0C\x0E-\x1F\x7F]")
_WHITESPACE_RE = re.compile(r"[ \t\u00A0]+")

def uqd_clean_string(value: Any) -> str:
    """Clean any value and return a safe string for key::value pairs."""

    # Handle None / NaN explicitly
    if value is None:
        return ""

    if isinstance(value, float):
        # catches NaN and real numbers
        if pd.isna(value):
            return ""
        value = str(value)

    if not isinstance(value, str):
        value = str(value)

    s = value

    # Normalize line breaks / separators
    s = s.replace("\r\n", " ").replace("\r", " ").replace("\n", " ")
    s = s.replace("\u2028", " ").replace("\u2029", " ")
    s = s.replace("\u200e", "").replace("\u200f", "")

    # Drop control chars
    s = _CONTROL_CHARS_RE.sub("", s)

    # Normalize whitespace
    s = _WHITESPACE_RE.sub(" ", s).strip()

    # Remove surrounding quotes only if they wrap the whole string
    if len(s) >= 2 and ((s[0] == s[-1] == '"') or (s[0] == s[-1] == "'")):
        s = s[1:-1].strip()

    return s

def uqd_format_value(value):
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return ""

    if isinstance(value, list):
        return ",".join(uqd_clean_string(v) for v in value)

    if isinstance(value, dict):
        cleaned = {
            k: uqd_clean_string(v) if isinstance(v, str) else v
            for k, v in value.items()
        }
        return json.dumps(cleaned, ensure_ascii=False, separators=(",", ":"))

    return uqd_clean_string(value)


# Extract labels to a list from JSON string
def uqd_extract_labels(json_str, use_extracted, diag=None):
    """Parse one cell's decision-data JSON into a flat ['key::value', ...] list.

    `diag`, when passed, is a plain dict shared across an entire column pass (see
    `_log_uqd_extraction_summary`) used to accumulate row-level outcomes instead of
    logging once per row - a real export can have hundreds of thousands of blank cells,
    and logging one ERROR per cell flooded the SharePoint-synced log tree (5 rotations
    in a single run). An empty/whitespace-only cell is legitimate "no labels" data, not
    an error, and is never logged; a genuinely malformed (non-blank) JSON payload is
    counted and gets at most 1-2 example values surfaced in a single end-of-column
    summary log line, never one line per occurrence.
    """
    if diag is None:
        diag = {}
    diag["total"] = diag.get("total", 0) + 1
    try:

        if not isinstance(json_str, str) or pd.isna(json_str):
            diag["blank"] = diag.get("blank", 0) + 1
            return []

        if not json_str.strip():
            # Explicit "no label" case: blank/whitespace-only cell, not malformed JSON.
            diag["blank"] = diag.get("blank", 0) + 1
            return []

        json_str = json_str.replace("'", '"')

        # Parse first-level JSON
        first_level_json = json.loads(json_str)
        
        if use_extracted:
            logger.debug("Using Extracted Data {json_str}")
            if isinstance(first_level_json, list):
                if not first_level_json or not isinstance(first_level_json[0], dict):
                    return []
                first_level_json = first_level_json[0]
            if not isinstance(first_level_json, dict):
                return []

            extracted_list = []
            try:
                extracted = [f"{key}::{uqd_format_value(value)}" for key, value in first_level_json.items()]
            except Exception as e1:
                logger.error(f"Error with '::': {e1}")
                return []
            extracted_list.extend(extracted)
            return extracted_list


        if not isinstance(first_level_json, dict):
            logger.error("Top-level JSON is not an object")
            return []
        first_level_key = next(iter(first_level_json), None)

        # Handle different JSON types
        if first_level_key == 'is_rejected':
            # Check if 'response' key exists and contains a valid JSON
            response_str = first_level_json.get("response", None)

            if response_str in (None, "", "null"):
                return []
            
            if not isinstance(response_str, str):
                logger.error("Response key is present but not a string")
                return []

            # Fix JSON formatting in nested response
            nested_str = response_str.replace("'", '"')
            try:
                response_data = json.loads(nested_str)
            except json.JSONDecodeError:
                _record_malformed_json(diag, nested_str)
                return []
            
            if response_data is None:
                return []
            
            if not isinstance(response_data, dict):
                logger.error("Nested response is not an object")
                return []
            
            # Extract entity key
            entity_key = next(iter(response_data), None)
            if not entity_key:
                logger.error("Entity key not found")
                return []
            
            # Retrieve the payload
            entity_data = response_data.get(entity_key, {})
            if not isinstance(entity_data, dict):
                return []
            
            payload = entity_data.get("payload", [])
            if not isinstance(payload, list):
                # Alcuni casi potrebbero fornire un oggetto singolo
                payload = [payload] if payload else []
            
            # Unnest the payload
            extracted_list = []
            for item in payload:
                if not isinstance(item, dict):
                    continue

                values = item.get("values", {})
                #print(f"VALUES {type(values)} {repr(values)}")
                if not isinstance(values, dict):
                    # se values è None o non-dict, salta
                    continue

                try:
                    extracted = [f"{key}::{uqd_format_value(value)}" for key, value in values.items()]
                except Exception as e1:
                    logger.error(f"Error with '::': {e1}")
                    try:
                        fallback_extracted = [f"{key}:{uqd_format_value(value)}" for key, value in values.items()]
                        extracted = [entry.replace(":", "::", 1) for entry in fallback_extracted]
                    except Exception as e2:
                        logger.error(f"Parsing unsuccessful with '::' or ':'.\nError1: {e1}\nError2: {e2}")
                        return []
                extracted_list.extend(extracted)

            #print(f"EXTRACTED LIST ({len(extracted_list)}): {type(extracted_list)} {extracted_list}\n")
            return extracted_list

        elif first_level_key ==  'decision_string':
            labels = first_level_json.get("labels")
            return labels if isinstance(labels, list) else []

        else:
            logger.error("Unknown JSON format")
            return []

    except json.JSONDecodeError:
        # Real malformed (non-blank) JSON - the blank/whitespace case is already
        # returned above, before this point is ever reached. Accumulate, don't log
        # per row; a single summary is logged after the whole column is processed
        # (see _log_uqd_extraction_summary).
        _record_malformed_json(diag, json_str)
        return []
    except Exception as e:
        logger.error(f"Unexpected Error: {e} - {json_str}")
        return []


def _record_malformed_json(diag, raw_value, max_examples=2):
    """Accumulate one malformed-JSON occurrence into a shared column-pass `diag` dict,
    keeping at most `max_examples` sample values for the eventual summary log line."""
    diag["malformed"] = diag.get("malformed", 0) + 1
    examples = diag.setdefault("examples", [])
    if len(examples) < max_examples:
        examples.append(str(raw_value)[:200])


def _log_uqd_extraction_summary(diag, field_label, stats):
    """Log ONE summary line for a whole column pass instead of one ERROR per row.

    `diag["blank"]` counts cells that were empty/NA/whitespace before any JSON parsing
    was even attempted - legitimate "no labels" data, not an error. `diag["malformed"]`
    counts cells whose non-blank content failed to parse as JSON. Both outcomes return
    an empty label list and the row is NOT dropped by this step (`expand_label_columns`
    reindexes to the full row set, filling with NA) - actual row drops for missing
    labels are a separate, later check with its own `skipped_invalid_json` counter - so
    these two are informational counters, not `skipped_*`/`rows_skipped_*` drop counters.
    """
    total = diag.get("total", 0)
    blank = diag.get("blank", 0)
    malformed = diag.get("malformed", 0)
    if blank:
        stats[f"rows_blank_{field_label}_json"] = blank
    if malformed:
        stats[f"rows_malformed_{field_label}_json"] = malformed
        examples = diag.get("examples", [])
        example_note = f" - examples: {examples}" if examples else ""
        logger.warning(
            f"uqd_extract_labels[{field_label}]: {malformed} of {total} rows had "
            f"non-blank content that failed to parse as JSON (returned as no labels; "
            f"summarised here, not logged per row){example_note}"
        )


# UQD main transformer function

def uqd_transform(df, stats, mod_config):
    """
    mod_config = {
        "quality_methodology": "multi",
        "use_extracted": True,
        "excluded_labels": [],
        "excluded_queues": [],
        "exclude_if": [
            {
                "column": "quality_methodology",
                "values": ["Quality Rubric"]
            }
        ],
        "ignore_missing_auditor_id": False,
        "use_provided_job_score": False,
        "binary_labels": [
            {
                "label_name": "is_rateable",
                "binary_positive_value": "yes"
            }
        ],
        "label_weights": {
                "label1": 0.0,
                "label2": 0.5,
                "label3": 1,
                "label4": 2
        },
        "na_on_blank_response": False,  # blank vs blank (non-applicable sub-question) -> excluded, not counted correct
        "multiselect_overlap_labels": []  # e.g. ["bait_types"]: multi-value checkbox labels
        # (comma-joined) scored as partial-credit overlap - weight = MAX(|rater set|,
        # |auditor set|), rubric_credit = |intersection|/weight - instead of the generic
        # exact-string is_correct match (which is both order-sensitive and all-or-nothing).
        # Requires needs_auditor (quality_methodology in "audit"/"golden"); see
        # transformer_utils.apply_multiselect_overlap.
    }
    """

    stats["rows_initial"] = len(df)

    # Optional raw-row pre-filter, matching GENERIC's DSL contract. Apply it before
    # column mapping, validation and deduplication so mixed UQD exports can discard a
    # methodology (for example "Quality Rubric") without being edited by hand.
    # Comparisons are exact after trimming whitespace and case-folding.
    exclude_if = mod_config.get("exclude_if", [])
    rows_before_exclude_if = len(df)
    for rule in exclude_if:
        excl_col = rule.get("column")
        excl_values = rule.get("values", [])
        if excl_col in df.columns:
            excl_values_normalized = {str(value).strip().casefold() for value in excl_values}
            normalized = df[excl_col].astype("string").str.strip().str.casefold()
            df = df.loc[~normalized.isin(excl_values_normalized)].copy()
    stats["discarded_exclude_if"] = rows_before_exclude_if - len(df)

    if UQD_QUEUE_ID_COL_NAME not in df.columns:
        df[UQD_QUEUE_ID_COL_NAME] = pd.NA
    if UQD_QUEUE_NAME_COL_NAME not in df.columns:
        df[UQD_QUEUE_NAME_COL_NAME] = pd.NA

    quality_methodology = mod_config.get("quality_methodology", None)
    use_extracted = mod_config.get("use_extracted", False)
    ignore_missing_auditor_id = mod_config.get("ignore_missing_auditor_id", False)
    excluded_list = mod_config.get("excluded_labels", [])
    excluded_queues = mod_config.get("excluded_queues", [])
    binary_labels = mod_config.get("binary_labels", [])
    label_weights = mod_config.get("label_weights", {})
    use_provided_job_score = mod_config.get("use_provided_job_score", False)
    na_on_blank_response = mod_config.get("na_on_blank_response", False)
    multiselect_overlap_labels = mod_config.get("multiselect_overlap_labels", [])

    stats["quality_methodology"] = quality_methodology
    stats["use_extracted"] = use_extracted
    stats["excluded_list"] = excluded_list
    stats["excluded_queues"] = excluded_queues
    stats["binary_labels"] = binary_labels
    stats["label_weights"] = label_weights
    stats["use_provided_job_score"] = use_provided_job_score
    stats["na_on_blank_response"] = na_on_blank_response
    stats["multiselect_overlap_labels"] = multiselect_overlap_labels

    
    needs_auditor = quality_methodology in ("audit", "golden")

    if use_extracted:
        uqd_rater_decision_column = UQD_RATER_EXTRACTED_DECISION_DATA_COL_NAME
        uqd_auditor_decision_column = UQD_AUDITOR_EXTRACTED_DECISION_DATA_COL_NAME
    else:
        uqd_rater_decision_column = UQD_RATER_DECISION_DATA_COL_NAME
        uqd_auditor_decision_column = UQD_AUDITOR_DECISION_DATA_COL_NAME
            
    
    # Map columns
    column_map = {
        UQD_RATER_ID_COL_NAME               : "rater_id",
        UQD_AUDITOR_ID_COL_NAME             : "auditor_id",
        UQD_JOB_ID_COL_NAME                 : "job_id",
        UQD_SUBMISSION_DATE_COL_NAME        : "job_date",
        UQD_QUEUE_NAME_COL_NAME             : "rating_queue_name",
        UQD_QUEUE_ID_COL_NAME               : "rating_queue_id",
        uqd_rater_decision_column           : "rater_parse_data",
        uqd_auditor_decision_column         : "auditor_parse_data",
    }

    if use_provided_job_score and UQD_JOB_SCORE_OVERRIDE_COL_NAME in df.columns:
        column_map[UQD_JOB_SCORE_OVERRIDE_COL_NAME] = "job_override_score"
    else:
        df["job_override_score"] = pd.NA
   
    df.rename(columns=column_map, inplace=True)

    if use_provided_job_score and "job_override_score" in df.columns:
        df["job_override_score"] = pd.to_numeric(df["job_override_score"], errors="coerce")

    # Fix date format and remove rows with incorrect dates
    df["job_date"] = df["job_date"].apply(tu.convert_tricky_date)
    stats["skipped_invalid_datetime"] = int(df["job_date"].isnull().sum())
    df = df[df["job_date"].notnull()].copy()

    

    # ID checks: blank auditor = unaudited job (skipped_not_audited), malformed ID =
    # source defect (skipped_invalid_id) - see tu.apply_id_checks. With
    # ignore_missing_auditor_id the missing auditor takes a placeholder instead.
    mask_cols = ["job_id", "rater_id"] + (["auditor_id"] if needs_auditor else [])
    df = tu.apply_id_checks(
        df, stats, mask_cols,
        auditor_col="auditor_id" if needs_auditor else None,
        auditor_placeholder="999999999999" if (needs_auditor and ignore_missing_auditor_id) else None,
    )
    if df.empty and stats.get("skipped_not_audited") and not stats["skipped_invalid_id"]:
        stats["transform_error"] = "no_audited_rows"
        return pd.DataFrame()

    
    # Remove empty rows
    df = df[df["rater_parse_data"].notna() & (df["rater_parse_data"] != '')]
    if needs_auditor:
        df = df[df["auditor_parse_data"].notna() & (df["auditor_parse_data"] != '')]
    
    # Remove not-scored rows if job_override_score column is used and values are empty or null
    if use_provided_job_score:
        df = df[df["job_override_score"].notna()]
    
    # Remove excluded queues
    if excluded_queues:
        initial_count = len(df)
        df = df[~df["rating_queue_name"].isin(excluded_queues)].copy()
        excluded_count = initial_count - len(df)
        stats["rows_skipped_excluded_queues"] = int(excluded_count)

    
    # Replace semicolon with comma
    df["rater_parse_data"] = df["rater_parse_data"].fillna("").apply(lambda x: x.replace(";", ","))
    if needs_auditor:
        df["auditor_parse_data"] = df["auditor_parse_data"].fillna("").apply(lambda x: x.replace(";", ","))
    
    
    
    # Parse JSON
    logger.debug("Extracting labels")
    rater_diag = {}
    df['rater_labels'] = [uqd_extract_labels(x, use_extracted, rater_diag) for x in df["rater_parse_data"]]
    _log_uqd_extraction_summary(rater_diag, "rater", stats)
    if needs_auditor:
        auditor_diag = {}
        df['auditor_labels'] = [uqd_extract_labels(x, use_extracted, auditor_diag) for x in df["auditor_parse_data"]]
        _log_uqd_extraction_summary(auditor_diag, "auditor", stats)

    #
    # Returns ['key::value', 'key::value', 'key::value']
    #


    # USE_EXTRACTED FAILED > FALLBACK
    # If use_extracted is True, checks if rater keys have been successfully extracted.
    # If not, removes the rater_parse_data and auditor_parse_data, renames UQD_RATER_DECISION_DATA_COL_NAME to rater_parse_data and UQD_AUDITOR_DECISION_DATA_COL_NAME to auditor_parse_data,
    # and re-applies the extraction function on the original decision_data columns.
    if use_extracted:
        mask_no_rater_labels = df["rater_labels"].apply(lambda x: len(x) == 0)
        if mask_no_rater_labels.any():
            logger.warning(f"{mask_no_rater_labels.sum()} rows have no rater labels extracted with use_extracted=True. Attempting fallback extraction.")
            # Rimuovi le colonne estratte
            df.drop(columns=["rater_labels","rater_parse_data"], inplace=True)
            if needs_auditor:
                df.drop(columns=["auditor_labels","auditor_parse_data"], inplace=True)
            # Rinomina le colonne originali (non estratte) a rater_parse_data
            df.rename(columns={
                UQD_RATER_DECISION_DATA_COL_NAME: "rater_parse_data",
                UQD_AUDITOR_DECISION_DATA_COL_NAME: "auditor_parse_data"
            }, inplace=True)
            # Re-applica l'estrazione sui dati originali
            rater_fallback_diag = {}
            df['rater_labels'] = [uqd_extract_labels(x, False, rater_fallback_diag) for x in df["rater_parse_data"]]
            _log_uqd_extraction_summary(rater_fallback_diag, "rater_fallback", stats)
            if needs_auditor:
                auditor_fallback_diag = {}
                df['auditor_labels'] = [uqd_extract_labels(x, False, auditor_fallback_diag) for x in df["auditor_parse_data"]]
                _log_uqd_extraction_summary(auditor_fallback_diag, "auditor_fallback", stats)
            



    # Count excluded json rows
    mask_rater = df["rater_labels"].isna() | df["rater_labels"].astype(str).str.lower().isin(["", "na", "null", "nan"])
    if needs_auditor:
        mask_auditor = df["auditor_labels"].isna() | df["auditor_labels"].astype(str).str.lower().isin(["", "na", "null", "nan"])
        combined_mask = mask_rater | mask_auditor
    else:
        combined_mask = mask_rater
    stats["skipped_invalid_json"] = int(combined_mask.sum())
    # Remove invalid json rows
    df = df[~combined_mask].copy()

    
    # Several submissions of the same rater on the same job (resubmits seconds apart):
    # keep the MOST RECENT one. The export's "review_ts (<timezone>)" column orders them;
    # file order alone does not (2026-11-17: 6 of 12 such pairs in a Marketplace Search Ads
    # week had an older submission last in the file). Stable sort, so exact-time ties and
    # exports without a review_ts column keep the file order; unparseable timestamps sort
    # first (a timed submission wins over an untimed one).
    ts_col = next((c for c in df.columns if str(c).strip().lower().startswith("review_ts")), None)
    if ts_col is not None:
        review_ts = pd.to_datetime(df[ts_col], errors="coerce", format="mixed")
        df = df.assign(_review_ts=review_ts).sort_values(
            "_review_ts", kind="stable", na_position="first").drop(columns="_review_ts")
    stats["dedup_order"] = f"latest {ts_col}" if ts_col is not None else "file order (no review_ts column)"

    # Keep only relevant columns (UQD queues are RATING queues; no audit queue here)
    cols = ["job_date", "rating_queue_name", "rating_queue_id", "job_id", "job_override_score", "rater_id", "rater_labels"]
    if needs_auditor:
        cols += ["auditor_id", "auditor_labels"]
    df = df[cols]

    # Drop duplicates (the last row per (rater, job) = the most recent submission)
    rows_before_dedup = len(df)
    df = df.drop_duplicates(subset=["rater_id", "job_id"], keep="last")
    stats["skipped_duplicate_submission"] = rows_before_dedup - len(df)


    # At this point, check if the dataframe is empty (after removing invalid rows)
    if df.empty:
        logger.warning("DataFrame is empty after filtering. No valid data to process.")
        stats["transform_error"] = "df_empty_after_filtering"
        return pd.DataFrame()

    
    # Expand key values
    rater_labels_pivoted = tu.expand_label_columns(df, "rater_labels", "r", excluded_list)
    # costruisci la parte auditor solo se serve e c'è la colonna
    if needs_auditor and "auditor_labels" in df.columns:
        auditor_labels_pivoted = tu.expand_label_columns(df, "auditor_labels", "a", excluded_list)
    else:
        auditor_labels_pivoted = pd.DataFrame(index=df.index)  # placeholder vuoto

    

    # Label match check
    if needs_auditor:
        # If a key is present in rater_ only, create the corresponding auditor_ column (empty)
        for r_col in rater_labels_pivoted.columns:
            a_col = r_col.replace("r_", "a_", 1)
            if a_col not in auditor_labels_pivoted.columns:
                auditor_labels_pivoted[a_col] = ""
    
        # If a key is present in auditor_ only, remove it
        for a_col in auditor_labels_pivoted.columns:
            r_col = a_col.replace("a_", "r_", 1)
            if r_col not in rater_labels_pivoted.columns:
                auditor_labels_pivoted.drop(columns=[a_col], inplace=True)


    # Concatenate
    result = pd.concat([df, rater_labels_pivoted, auditor_labels_pivoted], axis=1)
    result = result.drop(columns=["rater_labels", "auditor_labels"], errors="ignore")
   

    # Extract labels found and create a list (all_labels)
    def extract_labels(expanded_df, prefix):
        keys = []
        for col in expanded_df.columns:
            if col.startswith(f"{prefix}_"):
                keys.append(col[len(prefix)+1 :])  # rimuove "r_" o "a_"
        return set(keys)

    rater_keys = extract_labels(rater_labels_pivoted, "r")
    auditor_keys = extract_labels(auditor_labels_pivoted, "a") if needs_auditor else set()
    all_labels = sorted(rater_keys.union(auditor_keys))
    stats["label_list"] = all_labels
    
    
    # Rebuild df
    base_cols = ["rating_queue_name", "rating_queue_id", "job_date", "rater_id", "job_id", "job_override_score"]  # base columns always present
    if needs_auditor:
        base_cols.insert(2, "auditor_id")  # order: date, rater_id, auditor_id, job_id

    base_df = df[base_cols].copy()

    # concateno: base + pivotate
    to_concat = [base_df, rater_labels_pivoted]
    if needs_auditor:
        to_concat.append(auditor_labels_pivoted)

    result = pd.concat(to_concat, axis=1)
    result = result.drop(columns=["rater_labels", "auditor_labels"], errors="ignore")

    # [workflow, job_date, rater_id, auditor_id, job_id] [job_override_score] [r_label1, r_label2, a_label1, a_label2]


    df_long = tu.to_long(result, base_cols, all_labels)

    #AUDIT [workflow, job_date, rater_id, auditor_id, job_id] [job_override_score] [parent_label] [rater_response, auditor_response]
    #MULTI [workflow, job_date, rater_id, auditor_id, job_id] [job_override_score] [parent_label] [rater_response]

    df = df_long

    # Add binary flags
    if needs_auditor:
        df = tu.add_binary_flags(df, binary_labels)
        #[workflow, job_date, rater_id, auditor_id, job_id] [job_override_score] [parent_label] [rater_response, auditor_response] [is_label_binary, confusion_type]

        df = tu.add_responses_match(df, col_name="is_correct", case_sensitive=False, strip=True, na_if_blank=na_on_blank_response)
        #[workflow, job_date, rater_id, auditor_id, job_id] [job_override_score] [parent_label] [rater_response, auditor_response] [is_label_binary, confusion_type] [is_correct]

        # Non-applicable sub-question (blank on both sides): not evaluable, exclude from denominator
        mask_outcome_undefined = df["is_correct"].isna()
        stats["skipped_outcome_undefined"] = int(mask_outcome_undefined.sum())
        df = df[~mask_outcome_undefined].copy()

    #AUDIT [workflow, job_date, rater_id, auditor_id, job_id] [job_override_score] [parent_label] [rater_response, auditor_response] [is_label_binary, confusion_type] [is_correct]
    #MULTI [workflow, job_date, rater_id, auditor_id, job_id] [job_override_score] [parent_label] [rater_response]

    df["weight"] = df["parent_label"].map(label_weights).fillna(1).astype(float)

    #AUDIT [workflow, job_date, rater_id, auditor_id, job_id] [job_override_score] [parent_label] [rater_response, auditor_response] [is_label_binary, confusion_type] [is_correct] [weight]
    #MULTI [workflow, job_date, rater_id, auditor_id, job_id] [job_override_score] [parent_label] [rater_response] [weight]

    if needs_auditor and multiselect_overlap_labels:
        df = tu.apply_multiselect_overlap(df, multiselect_overlap_labels)

    # Compile stats
    stats["rows_final"] = len(df)

    
    return df


def transform(df, project_metadata):
    stats = {}
    stats["etl_module"] = "UQD"
    
    # Module config
    project_config = project_metadata.get("project_config", {})
    module_config = project_config.get("module_config", {})

    stats["rows_before_transformation"] = len(df)
    df = uqd_transform(df, stats, module_config)
    stats["rows_after_transformation"] = len(df) if df is not None else 0

    return df, stats
