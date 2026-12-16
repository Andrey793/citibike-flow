"""Shared Docker options only. Business logic stays outside the DAG files."""

import os
from docker.types import Mount
from airflow.providers.docker.operators.docker import DockerOperator as BaseDockerOperator


class DockerOperator(BaseDockerOperator):
    """Reuse Compose's mounts/network when the scheduler starts a job."""

    def execute(self, context):
        # LocalExecutor runs tasks in the scheduler container. Inspect its actual
        # mounts at execution time, so DAG parsing never needs Docker access.
        scheduler = self.cli.inspect_container(os.environ["HOSTNAME"])
        mounted = {m["Destination"]:m for m in scheduler["Mounts"]}
        for mount in self.mounts:
            source = mounted[mount["Target"]]
            mount["Type"] = source["Type"]
            mount["Source"] = source["Name"] if source["Type"] == "volume" else source["Source"]
        self.network_mode = scheduler["HostConfig"]["NetworkMode"]
        return super().execute(context)


def container_options(training=False):
    return {
        "image": "bike-training:local" if training else "bike-processing:local",
        "entrypoint": ["python"],
        "docker_url": "unix://var/run/docker.sock", "api_version":"auto",
        "mount_tmp_dir":False, "auto_remove":"force", "do_xcom_push":False,
        "user":"1000:1000",
        "mounts":[Mount("/app/data","/app/data",type="bind"),
                  Mount("/app/models","/app/models",type="bind")],
        "environment":{name:os.environ[name] for name in (
            "CLICKHOUSE_HOST","CLICKHOUSE_PORT","CLICKHOUSE_DATABASE","CLICKHOUSE_USER",
            "CLICKHOUSE_PASSWORD","MLFLOW_TRACKING_URI","MLFLOW_EXPERIMENT_NAME")},
        "pool":"heavy_jobs", "cpus":4 if training else 2,
        "mem_limit":os.getenv("TRAINING_MEMORY_LIMIT","15g") if training else "2g",
        "labels":{"bike.project":"bike-demand","bike.job":"training" if training else "processing"},
    }


def cleanup_options():
    options = container_options()
    # MLflow's server owns its files; cleanup needs access to remove old artifacts.
    options["user"] = "0:0"
    options["mounts"].append(Mount("/mlartifacts","/mlartifacts",type="volume"))
    return options
