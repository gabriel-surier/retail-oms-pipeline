"""
@File    :   rop_fl003_0000_erp_gcp_main.py
@Time    :   2026-12-16
@Author  :   Gabriel SURIER
@Purpose :   Create the Airflow DAG that extracts the OLTP tables to Cloud Storage

@Description :
The night run extracts the last ROP_DELTA_DAYS days (J-5 to J-1 by default) of the
oms tables to Parquet files on Cloud Storage. A manual run with the parameter
load_mod set to INIT extracts the whole tables instead. The files are replaced at
every run, so a rerun gives the same result. max_active_runs=1 keeps the runs,
scheduled or manual, strictly one after the other.
"""

import logging
import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import Param, Variable
from airflow.sdk.definitions.param import ParamsDict
from docker.types import Mount

logger = logging.getLogger(__name__)

ETL_IMAGE = "{{ var.value.ROP_ETL_IMAGE }}"
# ASSUMPTION: the containers of db-net reach Cloud Storage through the Docker
# gateway of the host, no other network is needed for the Internet.
ETL_NETWORK = "db-net"
ETL_COMMAND = "python -m etl.rop_fl003_erp_gcp"

# The service account key stays outside the image and the repository. The source is
# a path of the host, identical on the PC and on the VPS, mounted read-only.
GCS_KEY_HOST_PATH = "/srv/secrets/sa-oms-gcs.json"
GCS_KEY_CONTAINER_PATH = "/run/secrets/sa-oms-gcs.json"

# ASSUMPTION: the hosts follow docker-compose.yaml, service postgres. Set the real
# values in Admin > Variables, the defaults are only a fallback.
VARIABLE_KEYS = {
    "ROP_STOP_ON_ERROR": "true",
    "ROP_LOAD_MOD": "DELTA",
    "ROP_DELTA_DAYS": "5",
    "ROP_INIT_DATE": "2026-01-01",
    "ROP_SEED": "42",
    "ROP_TIMEZONE": "Europe/Paris",
    "ROP_POSTGRES_HOST": "postgres",
    "ROP_POSTGRES_USER": "",
    "ROP_POSTGRES_PASSWORD": "",
    "ROP_POSTGRES_DB": "",
    "ROP_POSTGRES_PORT": "5432",
    "ROP_POSTGRES_DRIVER": "postgresql+psycopg",
    "ROP_GCS_BUCKET": "demo-oms-bucket",
}

# Every key of VARIABLE_KEYS becomes a templated container variable. The load mode
# comes from the run, so it replaces the value of the variable: INIT extracts every
# row, any other value is DELTA.
ETL_ENVIRONMENT = {
    "AIRFLOW_CTX_DAG_RUN_ID": "{{ run_id }}",
    "AIRFLOW_CTX_EXECUTION_DATE": "{{ ts }}",
    **{key: "{{ resolve_value('" + key + "') }}" for key in VARIABLE_KEYS},
    "ROP_LOAD_MOD": "{{ 'INIT' if params.load_mod == 'INIT' else 'DELTA' }}",
    "GOOGLE_APPLICATION_CREDENTIALS": GCS_KEY_CONTAINER_PATH,
}

default_args = {
    "owner": "gabriel.surier",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def resolve(key: str) -> tuple[str, str]:
    """Resolve a key from Airflow Variable, then environment, then default.

    Called at runtime only (task execution or template rendering), so a
    variable created at any time is picked up on the next run.

    Args:
        key: Name of the variable to resolve, must be in VARIABLE_KEYS.

    Returns:
        A tuple (value, source), source being "airflow_variable", "env"
        or "default".
    """
    value = Variable.get(key, default=None)
    if value is not None:
        return value, "airflow_variable"
    value = os.getenv(key)
    if value is not None:
        return value, "env"
    return VARIABLE_KEYS[key], "default"


def resolve_value(key: str) -> str:
    """Return only the resolved value, for use in Jinja templates.

    Args:
        key: Name of the variable to resolve, must be in VARIABLE_KEYS.

    Returns:
        The resolved value, whatever its source.
    """
    return resolve(key)[0]


def log_and_resolve_variables() -> None:
    """Log each resolved variable with its source.

    Values from Airflow Variables or defaults are logged (masked by
    Airflow when the key name is sensitive). Any value coming from the
    environment (.env) is hidden and triggers a warning.
    """
    for key in VARIABLE_KEYS:
        value, source = resolve(key)
        if source == "env":
            logger.warning("%s loaded from .env (value hidden)", key)
        else:
            logger.info("%s=%s (source=%s)", key, value, source)


with DAG(
    dag_id="rop_fl003_0000_erp_gcp_main",
    default_args=default_args,
    description="retail oms pipeline workflow # 03",
    start_date=pendulum.datetime(2026, 12, 16, tz="Europe/Paris"),
    # Schedule: Admin > Variables > ROP_FL003_SCHEDULE, a cron (Europe/Paris), default
    # "0 2 * * *" every night at 02:00. Example: "30 3 * * 1-5" weekdays 03:30.
    schedule=str(Variable.get("ROP_FL003_SCHEDULE", default="0 2 * * *")).strip(),
    catchup=False,
    max_active_runs=1,
    # Manual run: parameter load_mod = DELTA (last ROP_DELTA_DAYS days) or INIT (all).
    params=ParamsDict(
        {
            "load_mod": Param(
                "DELTA",
                enum=["DELTA", "INIT"],
                description="DELTA: last ROP_DELTA_DAYS days, INIT: whole tables",
            )
        }
    ),
    tags={"rop", "demo"},
    user_defined_macros={"resolve_value": resolve_value},
) as dag:

    log_variables = PythonOperator(
        task_id="log_and_resolve_variables",
        python_callable=log_and_resolve_variables,
    )

    run_main = DockerOperator(
        task_id="rop_fl003_0000_erp_gcp_run_main",
        image=ETL_IMAGE,
        docker_url="unix://var/run/docker.sock",
        network_mode=ETL_NETWORK,
        command=ETL_COMMAND,
        environment=ETL_ENVIRONMENT,
        mounts=[
            Mount(
                source=GCS_KEY_HOST_PATH,
                target=GCS_KEY_CONTAINER_PATH,
                type="bind",
                read_only=True,
            )
        ],
        auto_remove="success",
        mount_tmp_dir=False,
    )

    log_variables >> run_main  # pylint: disable=pointless-statement
