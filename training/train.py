"""Select iterations on 11+1 months, then refit both targets on all 12."""

import argparse
import gc
import logging
from pathlib import Path
import resource
import time

import lightgbm as lgb
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from evaluation_metrics import CountMetricReport
from feature_schema import COMPACT_DTYPES, FEATURE_COLUMNS
from pipeline.files import checksum, fingerprint, read_json, write_json
from training_data import to_lightgbm_table
from training.input import construct_dataset

log = logging.getLogger(__name__)
PARAMS = {"objective":"poisson", "metric":["rmse","mae"], "learning_rate":0.05,
          "max_depth":6, "num_leaves":64, "max_bin":128, "force_col_wise":True,
          "histogram_pool_size":128, "num_threads":4, "seed":42, "verbosity":-1}


def release_memory():
    gc.collect()
    pa.default_memory_pool().release_unused()


def load_dataset(files, target, params, vocabulary=None, reference=None, max_rows=None):
    dataset,info = construct_dataset(files,target,params,vocabulary,reference,max_rows)
    release_memory()
    return dataset, info


def evaluate(model, record, target, vocabulary, max_rows=None):
    report = CountMetricReport(target, "selection_validation")
    seen = 0
    for batch in pq.ParquetFile(record["path"]).iter_batches(batch_size=200_000, columns=[*FEATURE_COLUMNS, target]):
        if max_rows:
            batch = batch.slice(0, min(len(batch), max_rows-seen))
        frame = batch.to_pandas()
        actual = frame[target].to_numpy()
        predictors = frame[FEATURE_COLUMNS].copy()
        predictors["station_id"] = pd.Categorical(predictors.station_id.astype("string"), categories=vocabulary)
        predictors = predictors.astype(COMPACT_DTYPES)
        prediction = model.predict(to_lightgbm_table(predictors), num_threads=PARAMS["num_threads"])
        year, month = map(int, record["month"].split("-"))
        report.update(year, month, actual, prediction)
        seen += len(frame)
        if max_rows and seen >= max_rows:
            break
    return report.records()


def train(manifest_path, model_root="models/versions", rounds=500, max_rows=None):
    manifest = read_json(manifest_path)
    records = manifest["months"]
    if manifest.get("status") != "ready" or len(records) != 12:
        raise ValueError("Training requires a ready 12-month dataset manifest.")
    months = [r["month"] for r in records]
    from pipeline.files import shift_month
    if any(shift_month(a, 1) != b for a,b in zip(months,months[1:])):
        raise ValueError("Training months must be consecutive and chronological.")
    if manifest["validation_month"] != months[-1]:
        raise ValueError("The newest month must be the selection-validation month.")
    if rounds < 1 or (max_rows is not None and max_rows < 1):
        raise ValueError("rounds and max_rows must be positive.")
    settings = {"params":PARAMS, "rounds":rounds, "max_rows":max_rows,
                "dataset_id":manifest["dataset_id"], "training_code":fingerprint({
                    "trainer":checksum(__file__),"input":checksum(Path(__file__).with_name('input.py'))})}
    version = f"rolling_{months[-1]}_{fingerprint(settings)[:12]}"
    directory = Path(model_root) / version
    state_path = directory / "training_manifest.json"
    if state_path.exists() and read_json(state_path).get("status") == "ready":
        try:
            validate_bundle(directory)
            return directory
        except (FileNotFoundError,ValueError,lgb.basic.LightGBMError):
            log.warning("Saved candidate is missing or damaged; rebuilding %s",directory)
    directory.mkdir(parents=True, exist_ok=True)
    state = {"version":version, "status":"training", "dataset_manifest":str(Path(manifest_path).resolve()),
             "dataset_id":manifest["dataset_id"], "training_months":months,
             "selection_training_months":months[:-1], "selection_validation_month":months[-1],
             "smoke": bool(max_rows or manifest.get("smoke")), **settings}
    write_json(state_path, state)
    write_json(directory / "dataset_manifest.json", manifest)
    all_files = [r["path"] for r in records]
    reports, phases = [], {}
    started = time.monotonic()
    try:
        for target in ("inflow", "outflow"):
            phase_start = time.monotonic()
            log.info("SELECTION target=%s train=%s..%s validate=%s", target, months[0],months[-2],months[-1])
            dtrain, train_info = load_dataset(all_files[:-1], target, PARAMS, max_rows=max_rows)
            dvalid, valid_info = load_dataset(all_files[-1:], target, PARAMS,
                                             train_info["station_ids"], dtrain, max_rows)
            evaluation_history = {}
            model = lgb.train(PARAMS, dtrain, num_boost_round=rounds, valid_sets=[dvalid], valid_names=["validation"],
                              callbacks=[lgb.early_stopping(30, first_metric_only=True, min_delta=0.001),
                                         lgb.record_evaluation(evaluation_history), lgb.log_evaluation(25)])
            iterations = model.best_iteration or model.current_iteration()
            del dtrain, dvalid
            release_memory()
            target_reports = evaluate(model, records[-1], target, train_info["station_ids"], max_rows)
            reports.extend(target_reports)
            selection_dir = directory / "selection"
            selection_dir.mkdir(exist_ok=True)
            model.save_model(str(selection_dir / f"lightgbm_{target}.txt"), num_iteration=iterations)
            write_json(selection_dir / f"{target}_metadata.json", {"station_ids":train_info["station_ids"], "feature_columns":FEATURE_COLUMNS})
            write_json(selection_dir / f"{target}_history.json", evaluation_history)
            phases[f"selection_{target}"] = {"seconds":time.monotonic()-phase_start, "iterations":iterations,
                "train_rows":train_info["rows"], "validation_rows":valid_info["rows"],
                "metrics":{k:v for k,v in target_reports[0].items() if isinstance(v,(int,float)) and np.isfinite(v)}}
            del model, train_info, valid_info
            release_memory()

            phase_start = time.monotonic()
            log.info("REFIT target=%s train=%s..%s iterations=%s", target,months[0],months[-1],iterations)
            dataset, final_info = load_dataset(all_files, target, PARAMS, max_rows=max_rows)
            final_model = lgb.train(PARAMS, dataset, num_boost_round=iterations)
            final_model.save_model(str(directory / f"lightgbm_{target}.txt"))
            metadata = {"target":target, "feature_columns":FEATURE_COLUMNS, "station_ids":final_info["station_ids"],
                        "train_months":months, "params":PARAMS, "best_iteration":iterations,
                        "history_policy":"Historical dbt builds pinned in dataset_manifest.json; no target-month predictors.",
                        "evaluation_note":"Validation metrics belong to the 11-month selection model. The final model refits all 12 months."}
            write_json(directory / f"{target}_metadata.json", metadata)
            phases[f"refit_{target}"] = {"seconds":time.monotonic()-phase_start, "iterations":iterations, "train_rows":final_info["rows"]}
            del dataset, final_model, final_info
            release_memory()
        pd.DataFrame(reports).to_csv(directory / "evaluation_metrics.csv", index=False)
        state.update(status="ready", phases=phases, seconds=time.monotonic()-started,
                     peak_process_rss_mib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1024,
                     validation_applies_to="selection_models_only", lightgbm_version=lgb.__version__)
        state["checksums"] = {p.name:checksum(p) for p in directory.iterdir()
                               if p.name.startswith(("lightgbm_", "inflow_metadata", "outflow_metadata"))}
        write_json(state_path, state)
        validate_bundle(directory)
        log.info("CANDIDATE READY version=%s seconds=%.1f peak_RSS_MiB=%.0f smoke=%s", version,state["seconds"],state["peak_process_rss_mib"],state["smoke"])
        return directory
    except Exception:
        state.update(status="failed", seconds=time.monotonic()-started)
        write_json(state_path, state)
        raise


def validate_bundle(directory):
    from inference.predictor import Predictor
    directory = Path(directory)
    state = read_json(directory / "training_manifest.json")
    if state.get("status") != "ready":
        raise ValueError("Model bundle is incomplete.")
    for name, digest in state["checksums"].items():
        if checksum(directory / name) != digest:
            raise ValueError(f"Model bundle checksum mismatch: {name}")
    predictor = Predictor(directory, None)
    # Construct one numeric row to catch an unreadable model or invalid output.
    from inference.predictor import feature_frame
    from datetime import datetime
    frame = feature_frame(predictor.station_ids[0], datetime(2026,1,1), {}, predictor.station_ids)
    for model in predictor.models.values():
        prediction = model.predict(to_lightgbm_table(frame), num_threads=1)
        if not np.isfinite(prediction).all() or (prediction < 0).any():
            raise ValueError("Model bundle fails its prediction smoke check.")
    return state


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset-manifest")
    parser.add_argument("--dataset-reference", help="JSON created by pipeline.datasets --output")
    parser.add_argument("--model-root", default="models/versions")
    parser.add_argument("--rounds", type=int, default=500)
    parser.add_argument("--max-rows", type=int, help="Explicit smoke test only; models cannot be promoted")
    parser.add_argument("--output", help="Write the model bundle path to a small JSON file")
    args = parser.parse_args()
    manifest_path = args.dataset_manifest or (read_json(args.dataset_reference)["dataset_manifest"] if args.dataset_reference else None)
    if not manifest_path:
        parser.error("Provide --dataset-manifest or --dataset-reference")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    bundle = train(manifest_path,args.model_root,args.rounds,args.max_rows)
    if args.output:
        write_json(args.output,{"bundle":str(bundle.resolve())})
    print(bundle)


if __name__ == "__main__":
    main()
