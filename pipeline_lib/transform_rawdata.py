import os
import traceback
import json
import pandas as pd
import os
import glob

import pipeline_lib.pipeline_utils as pu
import pipeline_lib.config as cfg
from pipeline_lib.project_transformers.dispatcher import process_dataframe
from pipeline_lib.queues import TransformationQueueManager
from pipeline_lib.queue_lookup import refresh_queue_lookup_cache
from pipeline_lib.aggregate_engine import process_aggregate_item

RAWDATA_BASE_DIR = cfg.RAWDATA_ROOT_PATH
PARQUET_BASE_DIR = os.path.join(cfg.DATA_TRANSFORMED_DIR_PATH)
UQV2_BASE_DIR = os.path.join(cfg.UQV2_DIR_PATH)

OUTPUT_LEGACY = cfg.OUTPUT_LEGACY
OUTPUT_UQV2 = cfg.OUTPUT_UQV2


def write_parquet_atomic(df, output_path):
    """Write to a temp file then rename onto output_path, so concurrent readers
    (e.g. OLAP queries) never observe a partially-written/truncated Parquet file."""
    tmp_path = output_path + ".tmp"
    df.to_parquet(tmp_path, index=False)
    os.replace(tmp_path, output_path)

# --- Setup queues
TRANSFORMATION_QUEUE_FILE = cfg.QUEUE_TRANSFORMATION_FILE_PATH
transformation_queue = TransformationQueueManager(TRANSFORMATION_QUEUE_FILE)

# --- Setup Project List
PROJECT_MASTERFILE = cfg.PROJECT_INFO_FILE_PATH
project_list_df = pu.load_project_info(PROJECT_MASTERFILE, active_only=False)

# --- Logger
import logging
logger = logging.getLogger(__name__)


# --- Generate report/log info
def generate_report(folder, rawfile, ingestion_result, project_id, data_week, project_metadata, log):
    logger.info(f"Generating report for file: {rawfile} | Project: {project_id} | WE: {data_week}")
    #print(f"Generating ingest report for file: {rawfile} | Project: {project_id} | WE: {data_week}")
    
    text = f"Report for file: {rawfile}\n"

    if ingestion_result:
        text += f"Ingestion successful\n\n"
    else:
        text += f"Ingestion FAILED\n\n"
    text += f"------------------------------\n"

    timestamp_report = pd.to_datetime("now", utc=True).strftime("%Y-%m-%d %H:%M:%S %Z")

    text += f"Timestamp: {timestamp_report}\n"
    text += f"Project ID: {project_id}\n"
    text += f"------------------------------\n"
    
    text += f"Transform Error: {log.get('transform_error', 'None')}\n"
    text += f"Row count: {log.get('row_count', 'None')}\n"
    
    etl_log = log.get("etl", {})
    skipped_invalid_datetime = etl_log.get('skipped_invalid_datetime', 0)
    skipped_invalid_id = etl_log.get('skipped_invalid_id', 0)
    skipped_invalid_json = etl_log.get('skipped_invalid_json', 0)
    rows_after_transformation = etl_log.get('rows_after_transformation', 0)

    text += f"Skipped rows due to invalid datetime: {skipped_invalid_datetime}\n"
    text += f"Skipped rows due to invalid ID: {skipped_invalid_id}\n"
    text += f"Skipped rows due to invalid JSON: {skipped_invalid_json}\n"
    text += f"Rows after transformation: {rows_after_transformation}\n"

    if not ingestion_result:
        if skipped_invalid_json + skipped_invalid_datetime + skipped_invalid_id > 0:
            text += f"\n------------------------------\n"
        if skipped_invalid_datetime > 0:
            text += f"(!) Note: Some rows have invalid datetime entries and were excluded\n"
        if skipped_invalid_id > 0:
            text += f"(!) Note: Some rows have invalid IDs and were excluded (check your data source and make sure Excel is not altering them e.g. rounded numbers, exponential notation, etc.)\n"
        if skipped_invalid_json > 0:
            text += f"(!) Note: Some rows have invalid JSON entries and were excluded\n"

    timestamp_file = pd.to_datetime("now", utc=True).strftime("%Y%m%d%H%M%S")
    rawfilename = rawfile.rsplit(".", 1)[0]

    # remove older reports for the same rawfilename
    pattern = os.path.join(folder, f"{rawfilename}_report_*.txt")
    for old_report in glob.glob(pattern):
        try:
            os.remove(old_report)
            logger.info(f"Removed old report: {old_report}")
        except Exception as e:
            logger.warning(f"Could not remove old report {old_report}: {e}")

    report_file_path = os.path.join(folder, f"{rawfilename}_report_{timestamp_file}.txt")

    #print(f"Writing report to: {report_file_path}")
    
    with open(report_file_path, "w") as report_file:
        report_file.write(str(text))

    pass


# --- Process file by selecting the proper transformer and saves it to an output path as transformed
def process_file(raw_file_path, project_metadata, data_week):
    logger.debug(f"Processing file path: {raw_file_path}")

    project_id = project_metadata.get("project_id", None)

    # Get filename from path
    raw_filename = os.path.basename(raw_file_path)

    process_file_dict = {}
    
    try:
        df = pu.load_df_from_filepath(raw_file_path)

        if df.empty:
            logger.warning(f"Empty Rawfile: {raw_file_path}")
            process_file_dict["transform_info"] = {"transform_error": "empty_source_file"}
            return False, process_file_dict

        logger.debug(f"Processing file: {raw_file_path}")
        #print(f"Processing file: {raw_file_path} - Json: {metadata_str} - Output: {output_path}")

        # Determine module to use
        project_config = project_metadata.get("project_config", {})
        
        project_base = project_metadata.get("project_base", None)
        base_code = project_base.upper()[0] if isinstance(project_base, str) and project_base in list(cfg.BASE_CODE_MAP.values()) else None
        if not project_base or not base_code:
            logger.error(f"Project base not defined for project {project_id}")
            process_file_dict["transform_info"] = {"transform_error": "project_base_not_defined"}
            return False, process_file_dict
        
        dataset_type = project_config.get("dataset_type", None)
        module = project_config.get("module",None)
        if not dataset_type:
            logger.error(f"Dataset type missing in declaration")
            process_file_dict["transform_info"] = {"transform_error": "dataset_type_missing_in_declaration"}
            return False, process_file_dict
        if not module:
            logger.error(f"Module missing in declaration")
            process_file_dict["transform_info"] = {"transform_error": "module_missing_in_declaration"}
            return False, process_file_dict
        

        project_config['module_config']['reporting_week'] = pd.to_datetime(data_week, errors="coerce").strftime("%Y-%m-%d") # Add reporting week for dataset with no job date

        # Check for roster file
        if project_config['module_config'].get('workflow_map', False):
            roster_file_name = project_config['module_config']['workflow_map']
            dir_path = os.path.dirname(raw_file_path)
            roster_file_path = os.path.join(dir_path, roster_file_name)
            if os.path.exists(roster_file_path):
                roster_dict = pu.load_roster_list(roster_file_path)
                project_config['module_config']['workflow_map_list'] = roster_dict
                logger.debug(f"Workflow file map found and loaded: {roster_file_path}")
        
        # Check for email map file
        if project_config['module_config'].get('email_srt_map', False):
            email_srt_file_name = project_config['module_config']['email_srt_map']
            dir_path = os.path.dirname(raw_file_path)
            email_srt_file_path = os.path.join(dir_path, email_srt_file_name)
            if os.path.exists(email_srt_file_path):
                email_srt_dict = pu.load_email_list(email_srt_file_path)
                project_config['module_config']['email_srt_map_list'] = email_srt_dict
                logger.debug(f"Email SRT file map found and loaded: {email_srt_file_path}")


        ### PROCESS DATAFRAME ###
        df_transformed, transformed_dict = process_dataframe(df, project_metadata)
        process_file_dict["transform_info"] = {"project_id": project_metadata["project_id"], "project_name": project_metadata["project_name"]} | transformed_dict

        if df_transformed.empty:
            logger.warning(f"Empty Transformed Dataframe: {raw_file_path}")
            process_file_dict["transform_info"] = {"transform_error": "empty_output_file" } | transformed_dict
            return False, process_file_dict
        
        logger.debug(f"Done processing dataframe.")
        #print(f"\nTransformer DICT READ::{transformed_dict}")

        data_week = pd.to_datetime(data_week, errors="coerce")
        df_transformed.insert(0, "reporting_week", data_week)
        df_transformed.insert(0, "project_id", project_id)

        name_label = pu.clean_filename(raw_filename)
        data_week_str = data_week.strftime("%Y-%m-%d")

        # Transform dataframe to Universal Quality V2 schema
        if df_transformed is not None and not df_transformed.empty:
            uqv2_df = pu.convert_to_uqv2(
                df_transformed.copy(),
                project_base=project_base,
                project_methodology=project_metadata.get("project_methodology", None),
                project_metric=project_metadata.get("project_metric", None),
                project_target=project_metadata.get("project_target", None),
            )
        

        # Generate output paths
        parquet_output_folder = os.path.join(PARQUET_BASE_DIR, project_id, data_week_str)
        os.makedirs(parquet_output_folder, exist_ok=True)
        
        uqv2_output_folder = os.path.join(UQV2_BASE_DIR, project_id, data_week_str)
        os.makedirs(uqv2_output_folder, exist_ok=True)

        parquet_filenames = []
        uqv2_filenames = []
        content_weeks_list = []

        unique_content_weeks = df_transformed['content_week'].unique().tolist()
        if len(unique_content_weeks) == 0:
            process_file_dict["transform_info"] = {"transform_error": "content_weeks_list_empty" } | transformed_dict
            return False, process_file_dict

        for content_week in unique_content_weeks:
            content_weeks_list.append(content_week)
            cw_str = pd.to_datetime(content_week, errors="coerce").strftime("%Y%m%d")
            
            # Legacy output
            if OUTPUT_LEGACY:
                parquet_output_name = f"{project_id}_{data_week_str}_{name_label}_{base_code}_{cw_str}.parquet"
                parquet_filenames.append(parquet_output_name)
                mask = df_transformed["content_week"] == content_week
                df_cw = df_transformed.loc[mask]
                write_parquet_atomic(df_cw, os.path.join(parquet_output_folder, parquet_output_name))

            # UQv2 output
            if OUTPUT_UQV2:
                uqv2_output_name = f"{project_id}_{data_week_str}_{name_label}_{cw_str}_UQv2.parquet"
                uqv2_filenames.append(uqv2_output_name)
                mask_uqv2 = uqv2_df["content_week"] == content_week
                uqv2_df_cw = uqv2_df.loc[mask_uqv2]
                write_parquet_atomic(uqv2_df_cw, os.path.join(uqv2_output_folder, uqv2_output_name))
        
        if OUTPUT_LEGACY:
            process_file_dict["output_filenames"]   = parquet_filenames
        elif OUTPUT_UQV2:
            process_file_dict["output_filenames"]   = uqv2_filenames

        process_file_dict["content_weeks"]      = content_weeks_list
        return True, process_file_dict

    except Exception as e:
        logger.error(f"Error transforming {raw_file_path}: {e} - Traceback: {traceback.format_exc()}")
        print(f"Error transforming {raw_file_path}: {e} - Traceback: {traceback.format_exc()}")
        #print(traceback.format_exc())
        return False, {"transform_info": {"transform_error": f"{e}"}}
    

# Process enqueued item to trasform

def process_item(item):
    project_id = item["project_id"]
    data_week = pd.to_datetime(item["data_week"], errors="coerce")
    raw_filename = item["filename"]

    project_metadata = pu.get_project_metadata(project_id, project_list_df)
    project_name = project_metadata["project_name"]

    process_item_dict = {}
    # Check if metadata is provided
    if not project_metadata or not isinstance(project_metadata, dict):
        logger.error(f"Invalid metadata provided for file: {raw_filename}")
        print(f"[ERROR] Invalid metadata provided for file: {raw_filename}")
        process_item_dict["transform_info"] = {"transform_error": "no_metadata_provided"}
        return False, process_item_dict

    # AGGREGATE projects have no granular data and never produce UQv2 parquet - they're
    # handled entirely by aggregate_engine, which re-globs the weekly raw folder for whatever
    # source files currently exist and writes OLAP CSVs directly.
    project_config = project_metadata.get("project_config", {}) or {}
    module = project_config.get("module", None)
    if module == "AGGREGATE":
        result, process_item_dict = process_aggregate_item(item, project_metadata)

        generate_report(
            folder=pu.get_week_folder(data_week, project_id, RAWDATA_BASE_DIR)["path"],
            rawfile=raw_filename,
            ingestion_result=result,
            project_id=item["project_id"],
            data_week=item["data_week"],
            project_metadata=project_metadata,
            log=process_item_dict.get("transform_info")
        )

        return result, {
            "transform_info": process_item_dict.get("transform_info"),
            "content_weeks": process_item_dict.get("content_weeks", ""),
            "output_filenames": process_item_dict.get("output_filenames", ""),
            "olap_sync": "true",
        }

    # Acquire file path
    raw_file_folder = pu.get_week_folder(data_week, project_id, RAWDATA_BASE_DIR)["path"]
    raw_file_path = os.path.join(raw_file_folder, raw_filename)

    logger.debug(f"Processing file: {raw_file_path} for project: {project_name} - Data Week: {data_week}")

    if not os.path.exists(raw_file_path):
        logger.error(f"Raw File Path does not exist: {raw_file_path}")
        print(f"Raw File Path does not exist: {raw_file_path}")
        process_item_dict["transform_info"] = {"transform_error": "source_file_doesnt_exist"}
        return False, process_item_dict

    # Process the file
    result, process_file_dict = process_file(raw_file_path, project_metadata, data_week)

    # Generate ingest report
    generate_report(
            folder=raw_file_folder, 
            rawfile=raw_filename, 
            ingestion_result=result,
            project_id=item["project_id"],
            data_week=item["data_week"],
            project_metadata=project_metadata, 
            log=process_file_dict.get("transform_info")
    )
    
    process_item_dict = {
        "transform_info"    : process_file_dict.get("transform_info"),
        "content_weeks"     : process_file_dict.get("content_weeks", ""),
        "output_filenames"  : process_file_dict.get("output_filenames", ""),
    }

    return result, process_item_dict


def transform_enqueued_items():
    total_enqueued = transformation_queue.count(status="enqueued")
    print(f"[INFO] Transforming enqueued files ({total_enqueued} files)")
    logger.info(f"Transforming enqueued files ({total_enqueued} files)")

    if total_enqueued > 0:
        refresh_queue_lookup_cache()
        print("Queue lookup cache refreshed.")

    success_count = 0

    for i in range(total_enqueued):
        enqueued_item = transformation_queue.pop()
        if not enqueued_item:
            logger.warning(f"Queue empty before expected!")
            break
        enqueued_item_id = enqueued_item['item_id']
        logger.debug(f"[{i+1}/{total_enqueued}] Processing Item ID {enqueued_item_id}: {enqueued_item}")

        print(f"[{i+1}/{total_enqueued}] Processing ItemID {enqueued_item_id} | {enqueued_item['project_id']} | {enqueued_item['project_name']} | WE {enqueued_item['data_week']}")

        # START PROCESSING ENQUEUED ITEM
        result, process_dict = process_item(enqueued_item)

        output_filenames    = process_dict.get("output_filenames", "")
        content_weeks       = process_dict.get("content_weeks", "")
        olap_sync           = process_dict.get("olap_sync", None)

        transform_info      = process_dict.get("transform_info", {})
        transform_error     = transform_info.get("transform_error", {})


        # Validate processing output
        if result:
            transform_result = "transformed"
            success_count += 1
            logger.info(f"Processed and saved: {output_filenames} - Content Weeks: {content_weeks}")
        else:
            transform_result = "failed"
            print(f"Transformation failed: {transform_error}")
            logger.error(f"Failed to process: {enqueued_item['filename']}")

        # Enqueue
        updates = {
            "output_filenames": json.dumps(output_filenames),
            "content_weeks": json.dumps(content_weeks),
            "transform_info": json.dumps(transform_info)
        }
        if olap_sync:
            updates["olap_sync"] = olap_sync
        transformation_queue.complete_transform(enqueued_item_id, transform_result, updates)

        # END PROCESSING ENQUEUED ITEM

    #print(f"[INFO] Transformation complete")
    logger.info(f"Transformation complete")

    return success_count
