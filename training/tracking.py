"""Upload a completed local bundle; retries here never train a model again."""

import argparse
import logging
import math
import os
from pathlib import Path

from pipeline.files import read_json, write_json


def upload(bundle, uri=None):
    from mlflow import MlflowClient
    from training.train import validate_bundle
    directory = Path(bundle)
    state = validate_bundle(directory)
    client = MlflowClient(tracking_uri=uri or os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000"))
    name = os.getenv("MLFLOW_EXPERIMENT_NAME","bike-demand-rolling")
    experiment = client.get_experiment_by_name(name)
    experiment_id = experiment.experiment_id if experiment else client.create_experiment(name)

    def run_for(phase, parent=None):
        runs = client.search_runs([experiment_id], filter_string=f"tags.bundle_version = '{state['version']}' AND tags.phase = '{phase}'")
        if runs:
            run_id = runs[0].info.run_id
            client.update_run(run_id, status="RUNNING")
            return run_id
        tags = {"bundle_version":state["version"],"phase":phase,"smoke":str(state["smoke"])}
        if parent:
            tags["mlflow.parentRunId"] = parent
        return client.create_run(experiment_id, tags=tags, run_name=f"{state['version']} / {phase}").info.run_id

    parent = run_for("bundle")
    try:
        for key in ("dataset_id","selection_validation_month","validation_applies_to","training_code"):
            client.log_param(parent,key,state[key])
        client.log_param(parent,"training_months", ",".join(state["training_months"]))
        client.log_metric(parent,"seconds",state["seconds"])
        client.log_metric(parent,"peak_process_rss_mib",state["peak_process_rss_mib"])
        for phase, details in state["phases"].items():
            run_id = run_for(phase,parent)
            for key,value in state["params"].items():
                client.log_param(run_id,key,str(value))
            for key,value in details.items():
                if key != "metrics":
                    client.log_metric(run_id,key,value)
            for key,value in details.get("metrics",{}).items():
                if isinstance(value,(int,float)) and math.isfinite(value):
                    client.log_metric(run_id,f"selection_validation_{key}",value)
            client.set_terminated(run_id,"FINISHED")
        client.log_artifacts(parent,str(directory),artifact_path="model_bundle")
        client.set_terminated(parent,"FINISHED")
        write_json(directory / "tracking.json",{"run_id":parent,"experiment_id":experiment_id,"tracking_uri":client.tracking_uri})
    except Exception:
        client.set_terminated(parent,"FAILED")
        raise
    return parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bundle")
    parser.add_argument("--model-reference")
    args = parser.parse_args()
    bundle = args.bundle or (read_json(args.model_reference)["bundle"] if args.model_reference else None)
    if not bundle:
        parser.error("Provide --bundle or --model-reference")
    logging.basicConfig(level=logging.INFO)
    print(upload(bundle))


def log_promotion(bundle, report):
    """Add the gate outcome to the existing run without uploading weights again."""
    from mlflow import MlflowClient
    directory = Path(bundle)
    tracking = read_json(directory / "tracking.json")
    client = MlflowClient(tracking_uri=tracking["tracking_uri"])
    run = tracking["run_id"]
    client.set_tag(run,"promotion_decision",report["decision"])
    client.set_tag(run,"promotion_reason",report["reason"])
    client.set_tag(run,"compared_active_version",report["active_version"] or "none")
    for target, models in report["metrics"].items():
        for name, metrics in models.items():
            for metric, value in metrics.items():
                client.log_metric(run,f"promotion_{name}_{target}_{metric}",value)
    client.log_artifact(run,str(directory/"promotion_report.json"),artifact_path="model_bundle")


if __name__ == "__main__":
    main()
