"""One visible repair/update branch, followed by the shared training decision."""

from datetime import datetime, timedelta, timezone
import hashlib
import json
import os

from airflow.sdk import DAG, Param, get_current_context, task
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from jobs import DockerOperator, container_options

with DAG(
    "update_historical_data", schedule=os.getenv("BIKE_UPDATE_SCHEDULE","0 6 * * *") or None,
    start_date=datetime(2026,1,1,tzinfo=timezone.utc),catchup=False,max_active_runs=1,
    is_paused_upon_creation=True,render_template_as_native_obj=True,tags=["bike","data"],
    params={"latest_month":Param(None,type=["null","string"],pattern=r"^\d{4}-\d{2}$"),
            "smoke":Param(False,type="boolean")},
) as dag:
    @task
    def commands():
        context = get_current_context()
        month = context["params"]["latest_month"]
        run = hashlib.sha256(context["run_id"].encode()).hexdigest()[:16]
        root = f"/app/data/jobs/update_{run}"
        inspect = ["-m","pipeline.bootstrap","inspect","--plan",f"{root}/history.json"]
        if month:
            inspect += ["--latest-month",month]
        plan = ["-m","pipeline.jobs","training-plan","--history-plan",f"{root}/history.json",
                "--request-id",run,"--output",f"{root}/training.json"]
        if context["params"]["smoke"]:
            plan += ["--smoke"]
        return {"inspect":inspect,"prepare":["-m","pipeline.bootstrap","prepare","--plan",f"{root}/history.json"],"plan":plan}

    setup = commands()
    options = container_options(); options["do_xcom_push"] = True
    inspected = DockerOperator(task_id="inspect_history",command="{{ ti.xcom_pull(task_ids='commands')['inspect'] }}",
        retries=2,retry_delay=timedelta(minutes=2),execution_timeout=timedelta(minutes=15),**options)

    @task.branch
    def choose_path(output):
        return json.loads(output)["branch"]

    branch = choose_path(inspected.output)
    # Both use the same small Python loop. The task names show why it is running.
    repaired = DockerOperator(task_id="repair_history",command="{{ ti.xcom_pull(task_ids='commands')['prepare'] }}",
        retries=2,retry_delay=timedelta(minutes=2),execution_timeout=timedelta(hours=12),**container_options())
    updated = DockerOperator(task_id="update_months",command="{{ ti.xcom_pull(task_ids='commands')['prepare'] }}",
        retries=2,retry_delay=timedelta(minutes=2),execution_timeout=timedelta(hours=12),**container_options())
    options = container_options(); options["do_xcom_push"] = True
    planned = DockerOperator(task_id="plan_retraining",command="{{ ti.xcom_pull(task_ids='commands')['plan'] }}",
        trigger_rule="none_failed_min_one_success",skip_on_exit_code=99,
        execution_timeout=timedelta(minutes=5),**options)

    @task
    def read_training_plan(output):
        return json.loads(output)

    resolved = read_training_plan(planned.output)
    trigger = TriggerDagRunOperator(task_id="trigger_retraining",trigger_dag_id="retrain_demand_models",
        trigger_run_id="{{ ti.xcom_pull(task_ids='read_training_plan')['run_id'] }}",
        conf=resolved,skip_when_already_exists=True,wait_for_completion=False)
    setup >> inspected
    branch >> [repaired,updated]
    [repaired,updated] >> planned
    resolved >> trigger
