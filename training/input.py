"""Bounded Parquet ingestion into an ordinary in-memory LightGBM Dataset.

LightGBM's Sequence interface samples rows, then reads batches to build its
binned dataset. After construction, training uses that dataset in RAM and does
not read Parquet. Only one decoded row group is cached across all source files.
"""

from bisect import bisect_right
import logging

import lightgbm as lgb
import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from feature_schema import FEATURE_COLUMNS
from training_data import station_vocabulary

log = logging.getLogger(__name__)


class ParquetRows(lgb.Sequence):
    batch_size = 65_536

    def __init__(self,path,vocabulary,cache,rows=None):
        self.path, self.reader = str(path),pq.ParquetFile(path)
        self.vocabulary, self.cache = vocabulary,cache
        self.rows = min(rows,self.reader.metadata.num_rows) if rows is not None else self.reader.metadata.num_rows
        self.offsets = [0]
        for i in range(self.reader.metadata.num_row_groups):
            self.offsets.append(self.offsets[-1]+self.reader.metadata.row_group(i).num_rows)

    def __len__(self):
        return self.rows

    def group(self,number):
        key = (self.path,number)
        if self.cache.get("key") != key:
            self.cache.clear()  # Release the previous group's matrix before decoding another.
            frame = self.reader.read_row_group(number,columns=FEATURE_COLUMNS).to_pandas()
            if frame.station_id.isna().any():
                raise ValueError("Training rows require a station ID.")
            codes = self.vocabulary.get_indexer(frame.station_id.astype("string")).astype("float64")
            codes[codes<0] = np.nan
            frame["station_id"] = codes
            values = frame[FEATURE_COLUMNS].to_numpy(dtype="float64",na_value=np.nan)
            self.cache.update(key=key,values=np.ascontiguousarray(values))
        return self.cache["values"]

    def __getitem__(self,index):
        if isinstance(index,(int,np.integer)):
            if not 0 <= index < self.rows:
                raise IndexError(index)
            number = bisect_right(self.offsets,index)-1
            # Sampling collects many rows: copy this row so a tiny sample does
            # not accidentally retain every large cached group through views.
            return self.group(number)[index-self.offsets[number]].copy()
        if not isinstance(index,slice) or index.step not in (None,1):
            raise TypeError("ParquetRows supports individual rows and contiguous slices.")
        start,stop,_ = index.indices(self.rows)
        result = np.empty((stop-start,len(FEATURE_COLUMNS)),dtype="float64")
        position = 0
        while start < stop:
            number = bisect_right(self.offsets,start)-1
            end = min(stop,self.offsets[number+1])
            count = end-start
            result[position:position+count] = self.group(number)[start-self.offsets[number]:end-self.offsets[number]]
            position += count; start = end
        return result


def construct_dataset(files,target,params,vocabulary=None,reference=None,max_rows=None):
    vocabulary = list(vocabulary) if vocabulary is not None else station_vocabulary(files)
    if not vocabulary:
        raise ValueError("Training requires nonempty station IDs.")
    cache, sequences = {},[]
    remaining = max_rows
    try:
        for path in files:
            seq = ParquetRows(path,pd.Index(vocabulary),cache,remaining)
            sequences.append(seq)
            if remaining is not None:
                remaining -= len(seq)
                if remaining <= 0:
                    break
        rows = sum(len(seq) for seq in sequences)
        if not rows:
            raise ValueError("Training requires nonempty feature rows.")
        labels = np.empty(rows,dtype="float32")
        position = 0
        for seq in sequences:
            left = len(seq)
            for batch in seq.reader.iter_batches(columns=[target],batch_size=200_000):
                count = min(left,len(batch))
                values = batch.column(0).slice(0,count).to_numpy().astype("float32")
                if not np.isfinite(values).all() or (values<0).any():
                    raise ValueError("Training labels must be finite nonnegative counts.")
                labels[position:position+count] = values
                position += count; left -= count
                if not left:
                    break
        log.info("BINNING target=%s rows=%s batch_size=%s",target,f"{rows:,}",ParquetRows.batch_size)
        dataset = lgb.Dataset(sequences,label=labels,feature_name=FEATURE_COLUMNS,
                              categorical_feature=["station_id"],params=params,reference=reference,
                              free_raw_data=True).construct()
        return dataset,{"rows":rows,"station_ids":vocabulary,"input_format":"batched_parquet_sequence"}
    finally:
        cache.clear()
        for seq in sequences:
            seq.reader.close()
