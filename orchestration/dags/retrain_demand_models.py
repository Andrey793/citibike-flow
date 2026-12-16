"""Export -> select/refit -> MLflow -> compare/promote -> cleanup."""

from datetime import datetime, timedelta, timezone
import hashlib

from airflow.sdk import DAG, Param, get_current_context, task
from jobs import DockerOperator, cleanup_options, container_options

with DAG(
    "retrain_demand_models", schedule=None, start_date=datetime(2026,1,1,tzinfo=timezone.utc),
    catchup=False, max_active_runs=1, is_paused_upon_creation=True,
    render_template_as_native_obj=True,tags=["bike","training"],
    params={"latest_month":Param(None,type=["null","string"],pattern=r"^\d{4}-\d{2}$"),
            "smoke":Param(False,type="boolean")},
) as dag:
    @task
    def commands():
        context = get_current_context()
        month = context["params"]["latest_month"]
        if month:
            datetime.strptime(month,"%Y-%m")
        run = hashlib.sha256(context["run_id"].encode()).hexdigest()[:16]
        root = f"/app/data/jobs/retrain_{run}"
        export = ["-m","pipeline.datasets","--latest-month",month or "","--output",f"{root}/dataset.json"]
        expected = context["dag_run"].conf.get("dataset_id")
        if expected:
            export += ["--expected-dataset-id",expected]
        train = ["-m","training.train","--dataset-reference",f"{root}/dataset.json","--output",f"{root}/model.json"]
        if context["params"]["smoke"]:
            export += ["--max-stations","2"]
            train += ["--max-rows","5000","--rounds","5"]
        return {"export":export,"train":train,
                "track":["-m","training.tracking","--model-reference",f"{root}/model.json"],
                "promote":["-m","training.promote","--model-reference",f"{root}/model.json"],
                "record":["-m","pipeline.jobs","record-training","--model-reference",f"{root}/model.json"],
                "cleanup":["-m","pipeline.cleanup"] + ([] if context["params"]["smoke"] else ["--apply"])}

    setup = commands()
    exported = DockerOperator(task_id="export_training_dataset",command="{{ ti.xcom_pull(task_ids='commands')['export'] }}",
        retries=1,retry_delay=timedelta(minutes=2),execution_timeout=timedelta(hours=3),**container_options())
    fitted = DockerOperator(task_id="train_validate_refit",command="{{ ti.xcom_pull(task_ids='commands')['train'] }}",
        retries=0,execution_timeout=timedelta(hours=8),**container_options(training=True))
    options = container_options(training=True); options["mem_limit"] = "1g"
    tracked = DockerOperator(task_id="upload_mlflow",command="{{ ti.xcom_pull(task_ids='commands')['track'] }}",
        retries=3,retry_delay=timedelta(minutes=2),retry_exponential_backoff=True,
        execution_timeout=timedelta(minutes=30),**options)
    gate_options = container_options(training=True); gate_options["mem_limit"] = "2g"
    promoted = DockerOperator(task_id="compare_and_promote",command="{{ ti.xcom_pull(task_ids='commands')['promote'] }}",
        retries=2,retry_delay=timedelta(minutes=2),execution_timeout=timedelta(hours=1),**gate_options)
    recorded = DockerOperator(task_id="record_training_result",command="{{ ti.xcom_pull(task_ids='commands')['record'] }}",
        retries=2,execution_timeout=timedelta(minutes=5),**container_options())
    cleaned = DockerOperator(task_id="remove_unused_data",command="{{ ti.xcom_pull(task_ids='commands')['cleanup'] }}",
                             retries=2,retry_delay=timedelta(minutes=2),execution_timeout=timedelta(minutes=30),**cleanup_options())
    setup >> exported >> fitted >> tracked >> promoted >> recorded >> cleaned
