# Project a01TR000011RENbYAO-1 — Waxmallow (Falcon Whatsapp External Ratings), segment "QF":
# the ADAP side of the gold-label QA. All the logic lives in waxmallow_gold_qa.py, shared with
# the SRT segment (mod_a01TR000011RENbYAO-0_Waxmallow.py); this segment keeps ADAP rows only.

from pipeline_lib.project_transformers import waxmallow_gold_qa


def transform(df, project_metadata):
    return waxmallow_gold_qa.transform(
        df, project_metadata, platform="ADAP", etl_module="ADHOC-a01TR000011RENbYAO-1"
    )
