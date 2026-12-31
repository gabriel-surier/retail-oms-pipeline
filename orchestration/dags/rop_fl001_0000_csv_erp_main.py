"""
@File    :   rop_fl001_0000_csv_erp_main.py
@Time    :   2026-10-30
@Author  :   Gabriel SURIER
@Purpose :   Create the Airflow DAG to orchestrate the rop csv erp workflows

"""

import logging
import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import Variable
from airflow.sdk.log import mask_secret

logger = logging.getLogger(__name__)

# ASSUMPTION: image name, network and command are placeholders to adjust.
# The command follows the folder seen in the traceback: etl/01_rop_f001_csv_erp.
ETL_IMAGE = "{{ var.value.ROP_ETL_IMAGE}}"
# Read at parse time (not a templated field), the DAG does not import if it is missing.
ROP_ETL_NETWORK = str(Variable.get("ROP_ETL_NETWORK")).strip()
ETL_COMMAND = "python -m etl.rop_fl001_csv_erp"


# Fallback values, the real ones are set in Admin > Variables.
VARIABLE_KEYS = {
    "ROP_STOP_ON_ERROR": "true",
    "ROP_POSTGRES_HOST": "localhost",
    "ROP_POSTGRES_USER": "",
    "ROP_POSTGRES_PASSWORD": "",
    "ROP_POSTGRES_DB": "",
    "ROP_POSTGRES_PORT": "",
    "ROP_POSTGRES_DRIVER": "postgresql+psycopg",
}

# Read by this DAG only, never passed to the container, with the default used by the
# DAG, empty for a mandatory variable. Only for the log.
GLOBAL_KEYS = {
    "ROP_ETL_IMAGE": "",
    "ROP_ETL_NETWORK": "",
    "ROP_FL001_SCHEDULE": "0 8 * * *",
}

# Every key of VARIABLE_KEYS becomes a templated container variable
ETL_ENVIRONMENT = {
    "AIRFLOW_CTX_DAG_RUN_ID": "{{ run_id }}",
    "AIRFLOW_CTX_EXECUTION_DATE": "{{ ts }}",
    **{key: "{{ resolve_value('" + key + "') }}" for key in VARIABLE_KEYS},
}

default_args = {
    "owner": "gabriel.surier",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def is_secret(key: str) -> bool:
    """Tell from its name if a variable holds a secret.

    Args:
        key: Name of the variable.

    Returns:
        True for a password, a secret or a token.
    """
    return any(word in key for word in ("PASSWORD", "SECRET", "TOKEN"))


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
        if is_secret(key):
            # Airflow masks its own Variables, not the values of the environment.
            mask_secret(value)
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


def log_variable(key: str, value: str, source: str) -> None:
    """Log the value and the source of a variable, ****** for a secret.

    Args:
        key: Name of the variable.
        value: Its value.
        source: "airflow_variable", "env" or "default".
    """
    shown = "******" if is_secret(key) else value
    # A value of the .env is a warning: it should be an Airflow Variable.
    level = logging.WARNING if source == "env" else logging.INFO
    logger.log(level, "%s=%s (source=%s)", key, shown, source)


def log_and_resolve_variables() -> None:
    """Log the variables read by this DAG, then those passed to the container."""
    logger.info("************LOG GLOBAL ENV**************")
    for key, fallback in GLOBAL_KEYS.items():
        value = Variable.get(key, default=None)
        if value is None:
            log_variable(key, fallback, "default")
        else:
            log_variable(key, value, "airflow_variable")
    logger.info("************END GLOBAL LOG**************")
    logger.info("************LOG WORKFLOW ENV************")
    for key in VARIABLE_KEYS:
        log_variable(key, *resolve(key))
    logger.info("************END LOG WORKFLOW************")


with DAG(
    dag_id="rop_fl001_0000_csv_erp_main",
    default_args=default_args,
    description="retail oms pipeline workflow # 01",
    start_date=pendulum.datetime(2026, 10, 30, tz="Europe/Paris"),
    # Schedule: Admin > Variables > ROP_FL001_SCHEDULE, a cron (Europe/Paris), default
    # "0 8 * * *". Examples: "30 7 * * 1-5" weekdays 07:30, "*/15 * * * *" every 15 min.
    schedule=str(Variable.get("ROP_FL001_SCHEDULE", default="0 8 * * *")).strip(),
    catchup=False,
    tags={"rop", "demo"},
    user_defined_macros={"resolve_value": resolve_value},
) as dag:

    log_variables = PythonOperator(
        task_id="log_and_resolve_variables",
        python_callable=log_and_resolve_variables,
    )

    run_main = DockerOperator(
        task_id="rop_fl001_0000_csv_erp_run_main",
        image=ETL_IMAGE,
        docker_url="unix://var/run/docker.sock",
        network_mode=ROP_ETL_NETWORK,
        command=ETL_COMMAND,
        environment=ETL_ENVIRONMENT,
        auto_remove="success",
        mount_tmp_dir=False,
    )

    log_variables >> run_main  # pylint: disable=pointless-statement
