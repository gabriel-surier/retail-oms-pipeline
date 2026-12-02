"""
@File    :   rop_fl002_0000_api_erp_main.py
@Time    :   2026-12-02
@Author  :   Gabriel SURIER
@Purpose :   Create the Airflow DAG that loads the OMS API events into the OLTP

@Description :
Scheduled runs load one window of ROP_REPLAY_INTERVAL_MIN minutes, the Airflow data
interval, with the four flows in foreign key order: customer, order, line, outbox.
A manual run with the parameter load_mod set to INIT loads the whole history instead.
max_active_runs=1 keeps the runs, scheduled or manual, strictly one after the other.
"""

import logging
import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import Param, Variable, chain

logger = logging.getLogger(__name__)

ETL_IMAGE = "retail-oms-etl:latest"
ETL_NETWORK = "airflow-net"
ETL_PACKAGE = "etl.rop_fl002_api_erp"
# One task per flow, so a failed flow is retried alone: every flow is idempotent.
FLOWS = (
    "rop_fl002_0100_api_erp_customer",
    "rop_fl002_0200_api_erp_sales_order",
    "rop_fl002_0300_api_erp_order_line",
    "rop_fl002_0400_api_erp_outbox",
)

# Read from the process environment, not from the Airflow database, because the
# schedule is needed every time the file is parsed.
REPLAY_INTERVAL_MIN = int(os.getenv("ROP_REPLAY_INTERVAL_MIN", "5"))

# ASSUMPTION: the hosts follow docker-compose.yaml: service postgres, container
# rop-api listening on port 8000 inside the airflow-net network.
VARIABLE_KEYS = {
    "ROP_LOAD_MOD": "DELTA",
    "ROP_DELTA_DAYS": "1",
    "ROP_INIT_DATE": "2026-01-01",
    "ROP_SEED": "42",
    "ROP_TIMEZONE": "Europe/Paris",
    "ROP_POSTGRES_HOST": "postgres",
    "ROP_POSTGRES_USER": "",
    "ROP_POSTGRES_PASSWORD": "",
    "ROP_POSTGRES_DB": "",
    "ROP_POSTGRES_PORT": "5432",
    "ROP_POSTGRES_DRIVER": "postgresql+psycopg",
    "ROP_API_URL": "http://rop-api:8000",
    "ROP_EVENTS_PATH": "/oms/events",
    "ROP_WINDOW_PATH": "/oms/events/window",
    "ROP_INIT_MODE": "INIT",
}

# A manual run has an empty data interval (start equals end): its window is then the
# last REPLAY_INTERVAL_MIN minutes before the end, so a manual DELTA run reloads the
# latest window. It is safe to repeat, the flows ignore what is already stored.
WINDOW_START_TEMPLATE = (
    "{% if data_interval_end %}{{ (data_interval_start "
    "if data_interval_start != data_interval_end "
    f"else data_interval_end.subtract(minutes={REPLAY_INTERVAL_MIN})).isoformat() }}}}"
    "{% endif %}"
)

# Every key of VARIABLE_KEYS becomes a templated container variable. The load mode
# and the window come from the run, so they replace the values of the variables.
# An empty window (INIT run without data interval) is ignored by the settings.
ETL_ENVIRONMENT = {
    "AIRFLOW_CTX_DAG_RUN_ID": "{{ run_id }}",
    "AIRFLOW_CTX_EXECUTION_DATE": "{{ ts }}",
    **{key: "{{ resolve_value('" + key + "') }}" for key in VARIABLE_KEYS},
    "ROP_LOAD_MOD": "{{ params.load_mod }}",
    "ROP_WINDOW_START": WINDOW_START_TEMPLATE,
    "ROP_WINDOW_END": "{{ data_interval_end.isoformat() if data_interval_end else '' }}",
}

default_args = {
    "owner": "gabriel.surier",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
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
    dag_id="rop_fl002_0000_api_erp_main",
    default_args=default_args,
    description="retail oms pipeline workflow # 02",
    # ASSUMPTION: set start_date to the day of the go-live, catchup replays every
    # window since this date, and a replayed window changes nothing (idempotence).
    start_date=pendulum.datetime(2026, 12, 2, tz="Europe/Paris"),
    schedule=timedelta(minutes=REPLAY_INTERVAL_MIN),
    catchup=True,
    max_active_runs=1,
    params={"load_mod": Param("DELTA", enum=["DELTA", "INIT"])},
    tags={"rop", "demo"},
    user_defined_macros={"resolve_value": resolve_value},
) as dag:

    log_variables = PythonOperator(
        task_id="log_and_resolve_variables",
        python_callable=log_and_resolve_variables,
    )

    flow_tasks = [
        DockerOperator(
            task_id=f"{flow}_run",
            image=ETL_IMAGE,
            docker_url="unix://var/run/docker.sock",
            network_mode=ETL_NETWORK,
            command=f"python -m {ETL_PACKAGE}.{flow}",
            environment=ETL_ENVIRONMENT,
            auto_remove="success",
            mount_tmp_dir=False,
        )
        for flow in FLOWS
    ]

    chain(log_variables, *flow_tasks)
