"""Package the current model and one ready feature month for serving-only use."""

import argparse
from datetime import datetime
import math
from pathlib import Path
import shutil
import tempfile
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq

from feature_schema import FEATURE_COLUMNS
from inference.frozen_features import load_bundle
from inference.predictor import Predictor
from pipeline.database import connect, latest_history
from pipeline.files import checksum, write_json
from pipeline.models import available_model


def export_bundle(output="serving_bundle", model_root="models"):
    output = Path(output).resolve()
    if output.exists():
        raise ValueError("Output already exists. Export a new bundle directory; replace it only while serving is stopped.")
    model = available_model(model_root)
    if model is None:
        raise ValueError("No complete serving model is available to package.")
    output.parent.mkdir(parents=True,exist_ok=True)
    client = connect()
    try:
        now = datetime.now(ZoneInfo("America/New_York"))
        month,build = latest_history(client,now.date().replace(day=1))
        network = client.query(f"SELECT network_outflow_prev_month FROM {build}.network_activity").first_row[0]
        if not math.isfinite(network) or network < 0:
            raise ValueError("Invalid network activity in the historical build.")
        with tempfile.TemporaryDirectory(dir=output.parent,prefix=".serving-export-") as temporary:
            bundle = Path(temporary)/"bundle"
            (bundle/"model").mkdir(parents=True)
            (bundle/"features").mkdir()
            for target in ("inflow","outflow"):
                for name in (f"lightgbm_{target}.txt",f"{target}_metadata.json"):
                    shutil.copyfile(model/name,bundle/"model"/name)
            for table,filename,order in (("serving_activity","activity","station_id"),
                                         ("weekday_profiles","profiles","station_id,weekday,slot")):
                writer = None
                try:
                    with client.query_arrow_stream(f"SELECT * FROM {build}.{table} ORDER BY {order}",
                                                    settings={"max_threads":2,"max_block_size":65536}) as reader:
                        for batch in reader:
                            frame = pa.Table.from_batches([batch])
                            if writer is None:
                                writer = pq.ParquetWriter(bundle/f"features/{filename}.parquet",frame.schema,compression="zstd")
                            writer.write_table(frame,row_group_size=2016)
                    if writer is None:
                        raise ValueError(f"Cannot package an empty {table} table.")
                finally:
                    if writer is not None:
                        writer.close()
            manifest = {"format_version":1,"feature_columns":FEATURE_COLUMNS,
                        "model_version":Predictor(model,None).model_version,"history_month":month.strftime("%Y-%m"),
                        "feature_build":build,"network_outflow_prev_month":float(network),
                        "created_at":now.isoformat(),
                        "checksums":{str(p.relative_to(bundle)):checksum(p) for p in bundle.rglob("*") if p.is_file()}}
            write_json(bundle/"manifest.json",manifest)
            load_bundle(bundle)  # Check the package before publishing the directory.
            bundle.rename(output)
        return output
    finally:
        client.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output",default="serving_bundle")
    parser.add_argument("--model-root",default="models")
    args = parser.parse_args()
    print(export_bundle(args.output,args.model_root))


if __name__ == "__main__":
    main()
