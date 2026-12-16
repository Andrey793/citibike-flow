"""Compare a fresh candidate with the serving model, then promote if no worse."""

import argparse
from datetime import datetime, timezone
import math
from pathlib import Path
import re

from pipeline.files import read_json, write_json
from training.train import validate_bundle
from pipeline.cleanup import prune_models


def active_directory(root):
    from pipeline.models import available_model
    return available_model(root)


def last_seen_month(directory):
    """Include original model tuning months too, so the gate stays out of sample."""
    months = []
    for target in ("inflow", "outflow"):
        metadata = read_json(directory / f"{target}_metadata.json")
        months.extend(metadata.get("train_months", []))
        for key in ("train_files", "validation_files"):
            for name in metadata.get(key, []):
                match = re.match(r"(\d{4})(\d{2})_", Path(name).name)
                if match:
                    months.append(match[1]+"-"+match[2])
    if not months or not all(re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", m) for m in months):
        raise ValueError("Cannot establish the active model's training/validation months.")
    return max(months)


def metrics_not_worse(scores):
    """Both targets must pass both errors; allow only floating-point roundoff."""
    for target in ("inflow", "outflow"):
        candidate, active = scores[target]["candidate"], scores[target]["active"]
        if candidate["rows"] <= 0 or candidate["rows"] != active["rows"]:
            raise ValueError("Promotion requires the same nonempty validation rows.")
        for metric in ("rmse", "mae"):
            new, old = candidate[metric], active[metric]
            if not all(math.isfinite(v) and v >= 0 for v in (new, old)):
                raise ValueError("Promotion requires finite nonnegative metrics.")
            if new > old and not math.isclose(new, old, rel_tol=1e-9, abs_tol=1e-12):
                return False
    return True


def promote_if_better(bundle, root="models"):
    from inference.predictor import Predictor
    from training.train import evaluate

    directory, root = Path(bundle).resolve(), Path(root).resolve()
    if directory.parent != root / "versions":
        raise ValueError("Candidate must be inside models/versions.")
    state = validate_bundle(directory)
    active = active_directory(root)
    report_path = directory / "promotion_report.json"
    # Retry after a successful activation/MLflow outage without re-evaluating a
    # model on a month that its final refit has now seen.
    if active == directory and report_path.exists():
        report = read_json(report_path)
        if report["decision"] == "approved":
            report["decision"] = "promoted"
            write_json(report_path,report)
        return report
    report = {"candidate_version":state["version"], "active_version":active.name if active else None,
              "checked_at":datetime.now(timezone.utc).isoformat(), "metrics":{},
              "validation_month":state["selection_validation_month"]}

    def finish(decision, reason):
        report.update(decision=decision, reason=reason)
        write_json(report_path, report)
        return report

    if state["smoke"]:
        return finish("skipped", "Smoke-test models cannot be promoted.")
    if active == directory:
        return finish("already_active", "This candidate is already serving.")
    if active and last_seen_month(active) >= report["validation_month"]:
        return finish("rejected", "Validation must be newer than all data used by the active model.")

    manifest = read_json(directory / "dataset_manifest.json")
    record = manifest["months"][-1]
    if manifest["dataset_id"] != state["dataset_id"] or record["month"] != report["validation_month"]:
        raise ValueError("Candidate validation inputs do not match its training manifest.")
    # The selection models excluded this month. The refitted models include it
    # and therefore cannot supply an independent promotion score on this month.
    selection = Predictor(directory / "selection", None)
    incumbent = Predictor(active, None) if active else None
    for target in ("inflow", "outflow"):
        models = {"candidate":selection}
        if incumbent:
            models["active"] = incumbent
        report["metrics"][target] = {}
        for name, predictor in models.items():
            overall = evaluate(predictor.models[target], record, target, predictor.station_ids)[0]
            metrics = {k:overall[k] for k in ("rows", "rmse", "mae")}
            if metrics["rows"] <= 0 or not all(math.isfinite(metrics[k]) and metrics[k] >= 0 for k in ("rmse", "mae")):
                raise ValueError("Promotion requires nonempty validation and finite nonnegative metrics.")
            report["metrics"][target][name] = metrics
    if incumbent and not metrics_not_worse(report["metrics"]):
        return finish("rejected", "At least one validation RMSE/MAE is worse; current model stays active.")
    if active_directory(root) != active:
        raise ValueError("Active model changed during comparison; retry against the new active model.")
    # Persist the comparison before changing the pointer; a retry can recover.
    finish("approved", "Both targets' RMSE/MAE are no worse." if incumbent else "First full model; no incumbent exists.")
    promote(directory.name, root)
    return finish("promoted", report["reason"])


def promote(version, root="models"):
    """Low-level activation used after the gate (and by isolated policy tests)."""
    # Version is one path component; do not allow arbitrary paths/symlinks.
    if not re.fullmatch(r"[A-Za-z0-9_-]+", version):
        raise ValueError("Provide a model version name, not a path.")
    root = Path(root).resolve()
    directory = (root / "versions" / version).resolve()
    if directory.parent != root / "versions":
        raise ValueError("Model version must be inside models/versions.")
    state = validate_bundle(directory)
    if state["smoke"]:
        raise ValueError("Smoke-test models cannot be promoted. Run full-data training first.")
    write_json(root / "active.json",{"version":version,"promoted_at":datetime.now(timezone.utc).isoformat()})
    # Keep serving the old in-memory Booster until the next request reloads.
    # Only remove files after the new model and pointer have passed validation.
    prune_models(root, apply=True)
    return directory


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("version", nargs="?")
    parser.add_argument("--model-reference", help="JSON created by the training task")
    parser.add_argument("--root",default="models")
    parser.add_argument("--artifacts-dir",default="/mlartifacts")
    args = parser.parse_args()
    if bool(args.version) == bool(args.model_reference):
        parser.error("Provide a version or --model-reference.")
    bundle = read_json(args.model_reference)["bundle"] if args.model_reference else Path(args.root)/"versions"/args.version
    report = promote_if_better(bundle,args.root)
    if (Path(bundle)/"tracking.json").exists():
        from training.tracking import log_promotion
        log_promotion(bundle,report)
    if report["decision"] == "promoted":
        prune_models(args.root,artifacts_dir=args.artifacts_dir,apply=True)
    import json
    print(json.dumps(report,indent=2))


if __name__ == "__main__":
    main()
