import importlib
import pipeline_lib.pipeline_utils as pu
from pipeline_lib import market_signal
from pipeline_lib.project_transformers import mod_cvs, mod_gala, mod_uqd, mod_halo, mod_generic
from pipeline_lib.project_transformers.transformer_utils import compute_content_week, column_replacer, string_replacer, regex_replacer

# --- Logger
import logging
logger = logging.getLogger(__name__)


STANDARD_DISPATCHER = {
    "UQD": mod_uqd.transform,
    "CVS": mod_cvs.transform,
    "HALO": mod_halo.transform,
    "GALA": mod_gala.transform,
    "GENERIC": mod_generic.transform
}


def _get_adhoc_module(project_id):
    """Import and return the dedicated module for an ADHOC project."""
    if not project_id:
        raise ValueError("Missing 'project_id' in metadata for ADHOC module.")

    module_name = pu.resolve_project_module("pipeline_lib.project_transformers", project_id)
    return importlib.import_module(module_name)

def get_transformer_from_metadata(project_id, module_key):
    if not module_key:
        raise ValueError("Missing 'module' key in metadata.")

    if module_key in STANDARD_DISPATCHER:
        return STANDARD_DISPATCHER[module_key]

    elif module_key == "ADHOC":
        try:
            # mod_<project_id>.py or mod_<project_id>_<Codename>.py (codename alphanumeric)
            adhoc_module = _get_adhoc_module(project_id)
            return getattr(adhoc_module, "transform")
        except (ImportError, AttributeError) as e:
            raise ImportError(f"Failed to load ad-hoc module for project '{project_id}': {e}")

    else:
        raise ValueError(f"Unsupported module type: '{module_key}'")


def load_source_dataframe(file_path, project_metadata):
    """Load a source file, allowing an ADHOC module to select its own Excel sheet."""
    project_id = project_metadata.get("project_id")
    module_key = project_metadata.get("project_config", {}).get("module")

    if module_key == "ADHOC":
        try:
            loader = getattr(_get_adhoc_module(project_id), "load_source", None)
        except ImportError as e:
            raise ImportError(f"Failed to load ad-hoc module for project '{project_id}': {e}")
        if loader is not None:
            return loader(file_path)

    return pu.load_df_from_filepath(file_path)



#####################
# UNIVERSAL TRANSFORMER
#####################

def process_dataframe(df, project_metadata):
    project_id = project_metadata.get("project_id")
    module = project_metadata.get("project_config", {}).get("module")
    transform_function = get_transformer_from_metadata(project_id, module)


    # Collecting info about the rawdata df
    processed_dict = {
        "module_used": module,
        "row_count": len(df)
    }

    # Pre-processing
    module_config = project_metadata.get("project_config", {}).get("module_config", {})
    [column_replacer(df, item) for item in module_config.get("rename_columns", [])]
    [string_replacer(df, item) for item in module_config.get("replace_strings", [])]
    [regex_replacer(df, item) for item in module_config.get("replace_regex", [])]


    # -- get srtid from email_srt_map file
    # The dict is loaded by transform_rawdata from the `email_srt_map` file into
    # `email_srt_map_list` ({lowercased email: srt id string}); `email_srt_map` itself is
    # only the filename. The source column defaults to "Email" (`email_srt_map_column`
    # overrides it) and is normalised the same way as the map keys.
    email_srt_map_list = module_config.get("email_srt_map_list", {})
    if module_config.get("email_srt_map") and not email_srt_map_list:
        logger.warning(f"email_srt_map '{module_config.get('email_srt_map')}' declared but no mapping loaded "
                       f"(file missing from the week folder or unreadable) for project {project_id}")
    if email_srt_map_list:
        email_column = module_config.get("email_srt_map_column", "Email")
        if email_column not in df.columns:
            raise ValueError(f"email_srt_map: email column '{email_column}' not found in raw data")

        emails = df[email_column].astype("string").str.strip().str.lower()
        df['srtid'] = emails.map(email_srt_map_list).astype("string")
        unmapped = df['srtid'].isna()

        remapping_info = {
            "operation": "remap_srtid_from_email_file",
            "email_column": email_column,
            "dataframe_row_count": int(len(df)),
            "total_raters_in_map_list": int(len(email_srt_map_list)),
            "no_match_row_count": int(unmapped.sum()),
            "no_match_distinct_emails": int(emails[unmapped].nunique()),
        }
        processed_dict["pre_process"] = remapping_info

        # drop unmapped rows
        df = df[~unmapped].copy()

    

    # DSL market_signal: copy the declared raw column into the stable `market_signal`
    # column before the module runs (no-op without the key; see pipeline_lib/market_signal).
    market_signal.attach(df, project_metadata.get("project_config", {}), processed_dict)

    # Transform
    df_transformed, etl_stats = transform_function(df, project_metadata)

    if df_transformed is None:
        processed_dict["etl"] = etl_stats
        return None, processed_dict

    # Post-processing
    
    
    # -- overwrite workflows with markets from roster list
    workflow_map_list = module_config.get("workflow_map_list", {})
    if workflow_map_list:
        df_transformed['rater_id_norm'] = df_transformed['rater_id'].astype(str)
        df_transformed['market'] = df_transformed['rater_id_norm'].map(workflow_map_list)
        df_transformed['market'] = df_transformed['market'].fillna('UNMAPPED')
        df_transformed.drop(columns=['rater_id_norm'], inplace=True)

        remapping_info = {
            "operation": "remap_workflow_from_roster_file",
            "dataframe_row_count": int(len(df_transformed)),
            "total_raters_workflow_map_list": int(len(workflow_map_list)),
            "no_match_row_count": int((df_transformed['market'] == 'UNMAPPED').sum()),
            "grouped_markets" : df_transformed.groupby('market').size().to_dict()
        }
        processed_dict["post_process"] = remapping_info

        # drop unmapped rows
        df_transformed = df_transformed[df_transformed['market'] != 'UNMAPPED'].copy()
        # replace workflow values with market values
        df_transformed.drop(columns=['audit_queue_name'], inplace=True)
        df_transformed.rename(columns={'market': 'audit_queue_name'}, inplace=True)




    # Add content week column
    if not df_transformed.empty and "job_date" in df_transformed.columns:
        content_week_serie = compute_content_week(df_transformed["job_date"])
        df_transformed.insert(0, "content_week", content_week_serie)

    processed_dict["etl"] = etl_stats

    return df_transformed, processed_dict
