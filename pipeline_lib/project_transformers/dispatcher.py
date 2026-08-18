import importlib
import pipeline_lib.pipeline_utils as pu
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

def get_transformer_from_metadata(project_id, module_key):
    if not module_key:
        raise ValueError("Missing 'module' key in metadata.")

    if module_key in STANDARD_DISPATCHER:
        return STANDARD_DISPATCHER[module_key]

    elif module_key == "ADHOC":
        if not project_id:
            raise ValueError("Missing 'project_id' in metadata for ADHOC module.")

        try:
            # mod_<project_id>.py or mod_<project_id>_<Codename>.py (codename alphanumeric)
            module_name = pu.resolve_project_module("pipeline_lib.project_transformers", project_id)
            adhoc_module = importlib.import_module(module_name)
            return getattr(adhoc_module, "transform")
        except (ImportError, AttributeError) as e:
            raise ImportError(f"Failed to load ad-hoc module for project '{project_id}': {e}")

    else:
        raise ValueError(f"Unsupported module type: '{module_key}'")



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
    email_srt_map_list = module_config.get("email_srt_map", {})
    if email_srt_map_list:
        df['srtid'] = df['Email'].map(email_srt_map_list)
        df['srtid'] = df['srtid'].astype(str)
        df['srtid'] = df['srtid'].fillna('UNMAPPED')

        remapping_info = {
            "operation": "remap_srtid_from_email_file",
            "dataframe_row_count": int(len(df)),
            "total_raters_in_map_list": int(len(email_srt_map_list)),
            "no_match_row_count": int((df['srtid'] == 'UNMAPPED').sum())
        }
        processed_dict["pre_process"] = remapping_info

        # drop unmapped rows
        df = df[df['srtid'] != 'UNMAPPED'].copy()

    

    # Transform
    # Create a column that holds a json of all columns values
    df["raw_data_pretransform_json"] = df.apply(lambda row: row.to_json(), axis=1)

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