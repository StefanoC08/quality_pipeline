# Project a01TR000011RENbYAO-2 — Waxmallow (Falcon Whatsapp External Ratings), segment "VSR MOS"
# (FOB-628): the VSR MOS workflow, which runs under the same Mercury project but is reported as a
# project of its own. SRT only, scored against the Meta-calibrated gold. All the logic lives in
# waxmallow_gold_qa.py, shared with the Main (SRT) and QF (ADAP) segments.
#
# Source: the PM's generate_qa_review_vsr.py pipeline export (Waxmallow_SRT_QA_Review_<date>_pipeline.csv).
# Its differences from the V5 export need no special handling in the shared reader:
#   phase = "VSR"          -> read from the row; also part of the weekly-diff key and auditor_id
#   env PROD only          -> the shared PROD filter is a no-op on it
#   rating_date (Pacific)  -> the script already emits the Pacific date; used as job_date as-is
#   degraded__/vsr_v222__  -> video filenames are job ids, never run through id_format_check
#   pair_id (last column)  -> extra column, ignored (columns are matched by name)
# The weekly diff (cumulative export) only looks at earlier week folders of THIS segment, so the
# VSR ratings never mix with the Main segment's V5 ones; ql-project still pools all segments.

from pipeline_lib.project_transformers import waxmallow_gold_qa


def transform(df, project_metadata):
    return waxmallow_gold_qa.transform(
        df, project_metadata, platform="SRT", etl_module="ADHOC-a01TR000011RENbYAO-2"
    )
