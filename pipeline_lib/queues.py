import os
import time
import pandas as pd
import ast
from datetime import datetime, timezone

# Excel's CSV import treats a cell whose content starts with one of these chars as a
# formula, regardless of CSV quoting (pandas only quotes for the delimiter/quote/newline
# characters, not for this) - the ingestion report's own "====" banner line trips this on
# every row. Prefixing with a single quote is the standard defusal: Excel's General format
# treats a leading quote as a text marker and hides it, same as typing it by hand.
_CSV_FORMULA_TRIGGER_CHARS = ("=", "+", "-", "@")


def _defuse_csv_formula(value):
    if value and value[0] in _CSV_FORMULA_TRIGGER_CHARS:
        return "'" + value
    return value


class FileLock:
    def __init__(self, path):
        self.lock_path = f"{path}.lock"

    def acquire(self, timeout=30):
        start_time = time.time()
        while os.path.exists(self.lock_path):
            if time.time() - start_time > timeout:
                raise TimeoutError(f"Timeout while waiting for lock on {self.lock_path}")
            time.sleep(0.1)
        with open(self.lock_path, 'w') as f:
            f.write('locked')

    def release(self):
        if os.path.exists(self.lock_path):
            os.remove(self.lock_path)


class SnapshotManager:
    def __init__(self, filepath):
        self.filepath = filepath
        self.lock = FileLock(filepath)
        self.columns = [
            'timestamp', 
            'snapshot_id', 
            'project_id', 
            'project_name', 
            'data_week', 
            'folder_hash', 
            'has_any_data', 
            'has_weekly_data', 
            'file_number', 
            'file_list', 
            'valid_files_number', 
            'valid_files_list'
        ]
    
    def _generate_timestamp(self):
        return datetime.now(timezone.utc).isoformat(timespec="seconds")
    
    def _get_last_id(self):
        if not os.path.exists(self.filepath):
            return None
        
        df = pd.read_csv(self.filepath, usecols=lambda c: c == "snapshot_id" or False)
        if "snapshot_id" not in df.columns or df.empty:
            return None
        
        max_id = pd.to_numeric(df["snapshot_id"], errors="coerce").max()
        return int(max_id) if pd.notna(max_id) else None

    def _generate_id(self):
        last_id = self._get_last_id()
        return last_id + 1 if last_id is not None else 1
        
    def generate_snapshot_id(self):
        self.lock.acquire()
        try:
            return self._generate_id()
        finally:
            self.lock.release()
    
    def push(self, snapshot_id, entry_dict):
        self.lock.acquire()
        try:
            file_exists = os.path.exists(self.filepath)

            row = {col: "" for col in self.columns}
            row.update(entry_dict)
            row["snapshot_id"] = snapshot_id
            row["timestamp"] = self._generate_timestamp()

            df = pd.DataFrame([row], columns=self.columns)
            df = df.astype(str)

            with open(self.filepath, 'a', newline='') as f:
                df.to_csv(f, header=not file_exists, index=False)
        finally:
            self.lock.release()
    
    def add_snapshot(self, df):
        self.lock.acquire()
        try:
            file_exists = os.path.exists(self.filepath)

            snapshot_id = self._generate_id()

            df = df.copy()
            for col in self.columns:
                if col not in df.columns:
                    df[col] = ""

            df["timestamp"] = self._generate_timestamp()
            df["snapshot_id"] = snapshot_id

            df = df[self.columns]
            df = df.astype(str)
            df = df.apply(lambda col: col.str.replace('\x00', '', regex=False))

            with open(self.filepath, 'a', newline='') as f:
                df.to_csv(f, header=not file_exists, index=False)

        finally:
            self.lock.release()
    
    def get_snapshot(self, snapshot_id):
        self.lock.acquire()
        try:
            if not os.path.exists(self.filepath):
                return pd.DataFrame(columns=self.columns)
            df = pd.read_csv(self.filepath, low_memory=False)
            if "snapshot_id" not in df.columns:
                return pd.DataFrame(columns=df.columns)
            df["snapshot_id"] = pd.to_numeric(df["snapshot_id"], errors="coerce")
            return df[df["snapshot_id"] == snapshot_id].copy()
        finally:
            self.lock.release()

    def get_snapshot_item(self, item):
        self.lock.acquire()
        try:
            if not os.path.exists(self.filepath):
                return pd.DataFrame(columns=self.columns)
            df = pd.read_csv(self.filepath)
            if "snapshot_id" not in df.columns:
                return pd.DataFrame(columns=df.columns)
            df["snapshot_id"] = pd.to_numeric(df["snapshot_id"], errors="coerce")
            return df[df["snapshot_id"] == snapshot_id].copy()
        finally:
            self.lock.release()

    def get_last_snapshot_no(self):
        return self._get_last_id()

    def get_previous_snapshot_no(self):
        last_iter = self.get_last_snapshot_no()
        if last_iter is None or last_iter <= 1:
            return None
        return last_iter - 1

    def prune(self, keep_last_n=10):
        self.lock.acquire()
        try:
            if not os.path.exists(self.filepath):
                return {"removed_ids": 0, "removed_rows": 0, "kept_ids": 0}

            df = pd.read_csv(self.filepath, dtype=str, low_memory=False)
            if "snapshot_id" not in df.columns or df.empty:
                return {"removed_ids": 0, "removed_rows": 0, "kept_ids": 0}

            df["_sid_num"] = pd.to_numeric(df["snapshot_id"], errors="coerce")
            valid_ids = df["_sid_num"].dropna().unique()
            total_ids = len(valid_ids)

            if total_ids <= keep_last_n:
                df.drop(columns=["_sid_num"], inplace=True)
                return {"removed_ids": 0, "removed_rows": 0, "kept_ids": total_ids}

            keep_ids = set(pd.Series(valid_ids).nlargest(keep_last_n).tolist())
            kept_df = df[df["_sid_num"].isin(keep_ids)].copy()
            kept_df.drop(columns=["_sid_num"], inplace=True)

            removed_rows = len(df) - len(kept_df)
            removed_ids = total_ids - len(keep_ids)

            tmp_path = f"{self.filepath}.tmp"
            kept_df.to_csv(tmp_path, index=False)
            os.replace(tmp_path, self.filepath)

            return {
                "removed_ids": removed_ids,
                "removed_rows": removed_rows,
                "kept_ids": len(keep_ids),
            }
        finally:
            self.lock.release()




class TransformationQueueManager:
    def __init__(self, filepath):
        self.filepath = filepath
        self.lock = FileLock(filepath)
        self.columns = [
            'item_id',
            'timestamp',
            'snapshot_id',
            'project_id',
            'project_name',
            'data_week',
            'filename',
            'transform_status',
            'transform_info',
            'output_filenames',
            'content_weeks',
            'ql_sync',     # QL table ladder tracking: "" | true | failed | no_parquet | aggregate | skipped_backfill
            # No ingestion_report / market-resolution detail columns here on purpose:
            # both are unbounded freeform text (one grows with row-drop reasons, the other
            # with rater/queue count) and repeatedly broke this CSV when opened in Excel.
            # They're written as files next to the raw file instead - see
            # transform_rawdata.generate_report() (*_report_<ts>.txt and
            # *_market-resolution_<ts>.jsonl).
        ]

    def _clean_columns(self, df):
        """Reindex to the canonical column set/order before writing the queue
        back to disk. Drops any stray column (e.g. pandas-assigned "Unnamed: N"
        for a blank trailing header — these get baked into the file as literal
        text the moment any read-then-write cycle runs) and adds any canonical
        column missing from an older file as an empty string."""
        for col in self.columns:
            if col not in df.columns:
                df[col] = ""
        return df[self.columns]

    def _get_last_id(self):
        if not os.path.exists(self.filepath):
            return None

        df = pd.read_csv(self.filepath, usecols=lambda c: c == "item_id" or False)
        if "item_id" not in df.columns or df.empty:
            return None

        max_id = pd.to_numeric(df["item_id"], errors="coerce").max()
        return int(max_id) if pd.notna(max_id) else None

    def _generate_id(self):
        last_id = self._get_last_id()
        return last_id + 1 if last_id is not None else 1
    
    def _generate_timestamp(self):
        return datetime.now(timezone.utc).isoformat(timespec="seconds")
    
    def push(self, record_dict):
        self.lock.acquire()
        try:
            file_exists = os.path.exists(self.filepath)

            record = {
                "item_id": self._generate_id(),
                "timestamp": self._generate_timestamp(),
                "snapshot_id": str(record_dict["snapshot_id"]),
                "project_id": str(record_dict["project_id"]),
                "project_name": str(record_dict["project_name"]),
                "data_week": str(record_dict["data_week"]),
                "filename": str(record_dict["filename"]),
                "transform_status": "enqueued",
                "transform_info": "",
                "output_filenames": "",
                "content_weeks": "",
                "ql_sync": "",
            }
            for col in self.columns:
                if col not in record:
                    record[col] = ""

            if file_exists:
                # Align to whatever header is already on disk - an older file
                # can still carry the retired "olap_sync" column - so the
                # appended row never lands a value under the wrong header by
                # position. A full rewrite (pop/complete_transform/mark_ql_sync)
                # normalises the header to self.columns afterwards.
                file_columns = list(pd.read_csv(self.filepath, nrows=0).columns)
                for col in file_columns:
                    if col not in record:
                        record[col] = ""
                columns = file_columns
            else:
                columns = self.columns

            df = pd.DataFrame([{col: record[col] for col in columns}], columns=columns)
            with open(self.filepath, "a", newline="") as f:
                df.to_csv(f, header=not file_exists, index=False)

            return record["item_id"]
        finally:
            self.lock.release()

    def append_df(self, df):
        for _, row in df.iterrows():
            self.push(row.to_dict())

    def count(self, status="enqueued"):
        self.lock.acquire()
        try:
            if not os.path.exists(self.filepath):
                return 0
            df = pd.read_csv(self.filepath, dtype=str)

            if status in {"enqueued", "processing", "failed"}:
                return (df["transform_status"] == status).sum()
            
            elif status == "ql_sync_ready":
                transformed_series = df["transform_status"].fillna("").str.strip().str.lower()
                ql_sync_series = df.get("ql_sync", pd.Series("", index=df.index)).fillna("").str.strip().str.lower()
                condition = (transformed_series == "transformed") & (ql_sync_series == "")
                return condition.sum()

            else:
                raise ValueError(f"Unsupported status: {status}")
        finally:
            self.lock.release()

    def pop(self, mode="enqueued"):
        self.lock.acquire()
        try:
            if not os.path.exists(self.filepath):
                return None

            df = pd.read_csv(self.filepath, dtype=str)

            if mode == "enqueued":
                queue = df[df["transform_status"] == "enqueued"]

            elif mode == "ql_sync_ready":
                transformed_series = df["transform_status"].fillna("").str.strip().str.lower()
                ql_sync_series = df.get("ql_sync", pd.Series("", index=df.index)).fillna("").str.strip().str.lower()
                condition = (transformed_series == "transformed") & (ql_sync_series == "")
                queue = df[condition]

            else:
                raise ValueError(f"Unsupported mode: {mode}")

            if queue.empty:
                return None
            
            queue = queue.copy()
            queue["item_id_int"] = queue["item_id"].astype(int)
            oldest = queue.sort_values("item_id_int").iloc[0]
            record_id = oldest["item_id"]

            if mode == "transform":
                df.loc[df["item_id"] == record_id, "transform_status"] = "processing"

            result_row = df[df["item_id"] == record_id].iloc[0].to_dict()
            df = self._clean_columns(df)
            df.to_csv(self.filepath, index=False)

            return result_row

        finally:
            self.lock.release()


    def complete_transform(self, record_id, result, updates=None):
        self.lock.acquire()
        try:
            if not os.path.exists(self.filepath):
                raise FileNotFoundError("Queue file not found.")

            df = pd.read_csv(self.filepath, dtype=str)

            if record_id not in df["item_id"].values:
                raise ValueError(f"Item ID '{record_id}' not found.")

            # Reindex to the canonical columns *before* applying updates, not after - so a
            # column added to self.columns after some queue files were already created
            # exists on df in time for the update loop's column check below, instead of
            # raising on every pre-existing queue file.
            df = self._clean_columns(df)

            df.loc[df["item_id"] == record_id, "transform_status"] = result

            if updates:
                for key, value in updates.items():
                    if key not in df.columns:
                        raise ValueError(f"Column '{key}' not found in the table.")
                    # NUL bytes make the stdlib csv module raise on write/read - strip them,
                    # same convention as SnapshotManager.add_snapshot. Comma/quote/newline-
                    # safety is already handled by pandas' own CSV quoting on the to_csv()
                    # call below; the formula defusal guards against Excel's own CSV-import
                    # behavior, which quoting does not prevent (a leading =/+/-/@ is still
                    # read as a formula after Excel strips the surrounding quotes) - kept as
                    # a defense-in-depth net even though the two fields that actually hit
                    # this (ingestion_report, the market-resolution detail) are no longer
                    # columns here; see transform_rawdata.generate_report().
                    clean_value = str(value).replace('\x00', '')
                    clean_value = _defuse_csv_formula(clean_value)
                    df.loc[df["item_id"] == record_id, key] = clean_value

            df.to_csv(self.filepath, index=False)
        finally:
            self.lock.release()


    def mark_ql_sync(self, record_id, value="true"):
        """Record the QL-stage outcome for an item, honest about failure modes:
        "true" (all levels written), "failed" (re-runnable via
        reset_ql_sync), "no_parquet" (nothing to derive - e.g. AGGREGATE items),
        "aggregate" (marked at transform time), "skipped_backfill" (historical rows
        excluded from the first run by decision)."""
        self.lock.acquire()
        try:
            if not os.path.exists(self.filepath):
                return False

            df = pd.read_csv(self.filepath, dtype=str)
            if not (df["item_id"] == record_id).any():
                return False

            if "ql_sync" not in df.columns:
                df["ql_sync"] = ""
            df.loc[df["item_id"] == record_id, "ql_sync"] = str(value)
            df = self._clean_columns(df)
            df.to_csv(self.filepath, index=False)
            return True
        finally:
            self.lock.release()

    def reset_ql_sync(self, item_ids=None):
        """Clear "ql_sync" back to "" so ql_sync_ready picks the affected rows up again
        and regenerates their QL tables. item_ids=None resets every row."""
        self.lock.acquire()
        try:
            if not os.path.exists(self.filepath):
                return 0

            df = pd.read_csv(self.filepath, dtype=str)
            if "ql_sync" not in df.columns:
                df["ql_sync"] = ""
            mask = df["item_id"].isin(item_ids) if item_ids is not None else pd.Series(True, index=df.index)
            df.loc[mask, "ql_sync"] = ""
            df = self._clean_columns(df)
            df.to_csv(self.filepath, index=False)
            return int(mask.sum())
        finally:
            self.lock.release()

    def mark_ql_backfill_skipped(self):
        """One-shot deploy helper: mark every already-transformed row with an empty
        ql_sync as "skipped_backfill", so the first --ql run only picks up items
        transformed AFTER the QL stage was introduced (no-backfill decision). Historical
        weeks stay recoverable with reset_ql_sync(item_ids=...)."""
        self.lock.acquire()
        try:
            if not os.path.exists(self.filepath):
                return 0

            df = pd.read_csv(self.filepath, dtype=str)
            if "ql_sync" not in df.columns:
                df["ql_sync"] = ""
            transformed = df["transform_status"].fillna("").str.strip().str.lower() == "transformed"
            empty = df["ql_sync"].fillna("").str.strip() == ""
            mask = transformed & empty
            df.loc[mask, "ql_sync"] = "skipped_backfill"
            df = self._clean_columns(df)
            df.to_csv(self.filepath, index=False)
            return int(mask.sum())
        finally:
            self.lock.release()


