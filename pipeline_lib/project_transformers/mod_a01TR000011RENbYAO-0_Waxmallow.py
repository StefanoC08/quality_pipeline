# Project a01TR000011RENbYAO-0 — Waxmallow (Falcon Whatsapp External Ratings), segment "Main":
# the SRT side of the gold-label QA. All the logic lives in waxmallow_gold_qa.py, shared with
# the ADAP segment (mod_a01TR000011RENbYAO-1_Waxmallow.py); this segment keeps SRT rows only.
#
# Only used once the segment's masterfile config switches to "module": "ADHOC" - the weeks up to
# WE 2026-08-28 were HALO admin exports under the old (pre-V5) audit method, processed by the
# standard HALO module, and are not meant to be re-transformed through this one.

from pipeline_lib.project_transformers import waxmallow_gold_qa


def transform(df, project_metadata):
    return waxmallow_gold_qa.transform(
        df, project_metadata, platform="SRT", etl_module="ADHOC-a01TR000011RENbYAO-0"
    )
