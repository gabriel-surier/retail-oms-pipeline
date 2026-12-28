"""
@File    :   rop_fl003_0200_erp_gcp_runDataform.py
@Time    :   2026-12-26
@Author  :   Gabriel SURIER
@Purpose :   Compile and run the whole Dataform workflow, then wait for its end.

@Description :
The Dataform repository (ROP_DATAFORM_REPOSITORY) is compiled from one Git branch
(ROP_DATAFORM_GIT_COMMITISH). Only gcs_bucket and gcs_prefix are overridden: the
place of the Parquet files written by 0100. Every action runs, under the service
account of Dataform. The invocation is polled every ROP_DATAFORM_DELAY seconds, for
ROP_DATAFORM_TIMEOUT seconds at most. Its full name is the last line written on
stdout, so the DAG can pass it to the audit (0300). Google reads the credentials.
"""

# pylint: disable=invalid-name
# The module name follows the project naming sheet, which is not snake_case.

import logging
import sys
import time
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from typing import Final

from google.api_core.exceptions import GoogleAPIError
from google.auth.exceptions import DefaultCredentialsError
from google.cloud import dataform_v1
from pydantic import ValidationError

from etl.rop_fl003_erp_gcp.rop_fl003_0100_erp_gcp_extractToGCS import PREFIX
from shared.rop_common.rop_errors import IngestionError
from shared.rop_common.rop_logging import configure_logging
from shared.rop_common.rop_settings import DataformRunSettings, GcsSettings

logger = logging.getLogger(__name__)

FLOW_NAME: Final[str] = "erp_gcp_runDataform"
STATE: Final = dataform_v1.WorkflowInvocation.State
TERMINAL_STATES: Final[frozenset[int]] = frozenset(
    {STATE.SUCCEEDED, STATE.FAILED, STATE.CANCELLED}
)


@contextmanager
def google_call(what: str) -> Iterator[None]:
    """Turns a failed Google API call into an IngestionError.

    Example: with google_call("Dataform compilation"): ... raises
    'Dataform compilation failed: <error>'.

    Args:
        what: The call being made, at the start of the error message.

    Yields:
        Nothing, the call to protect runs in the body of the with.

    Raises:
        IngestionError: If the body raises a Google API error.
    """
    try:
        yield
    except GoogleAPIError as exc:
        raise IngestionError(f"{what} failed: {exc}") from exc


def open_client() -> dataform_v1.DataformClient:
    """Opens the Dataform client with the credentials of the environment.

    Returns:
        The Dataform client.

    Raises:
        IngestionError: If Google finds no credentials.
    """
    try:
        return dataform_v1.DataformClient()
    except DefaultCredentialsError as exc:
        raise IngestionError(
            "No Google credentials, check GOOGLE_APPLICATION_CREDENTIALS"
        ) from exc


def compile_repository(
    client: dataform_v1.DataformClient, settings: DataformRunSettings, bucket: str
) -> str:
    """Compiles the Git branch of the repository with the location of the extracts.

    Example: bucket 'demo-oms-bucket' gives gcs_bucket=demo-oms-bucket and
    gcs_prefix=rop_fl003_0100_erp_gcp_extractToGCS/raw to the SQLX files.

    Args:
        client: The Dataform client.
        settings: The repository and the branch to compile.
        bucket: The Cloud Storage bucket of the Parquet files.

    Returns:
        The full name of the compilation result.

    Raises:
        IngestionError: If the call fails or the SQLX files do not compile.
    """
    compilation = dataform_v1.CompilationResult(
        git_commitish=settings.rop_dataform_git_commitish,
        code_compilation_config=dataform_v1.CodeCompilationConfig(
            vars={"gcs_bucket": bucket, "gcs_prefix": PREFIX}
        ),
    )
    with google_call("Dataform compilation"):
        result = client.create_compilation_result(
            parent=settings.rop_dataform_repository, compilation_result=compilation
        )
    if result.compilation_errors:
        raise IngestionError(
            f"Dataform compilation has errors: {result.compilation_errors[0].message}"
        )
    return str(result.name)


def start_invocation(
    client: dataform_v1.DataformClient,
    settings: DataformRunSettings,
    compilation_name: str,
) -> str:
    """Starts every action of a compilation, under the Dataform service account.

    Args:
        client: The Dataform client.
        settings: The repository and the service account that runs the SQL.
        compilation_name: The full name of the compilation result to run.

    Returns:
        The full name of the workflow invocation.

    Raises:
        IngestionError: If the call fails.
    """
    invocation = dataform_v1.WorkflowInvocation(
        compilation_result=compilation_name,
        invocation_config=dataform_v1.InvocationConfig(
            service_account=settings.rop_dataform_service_account
        ),
    )
    with google_call("Dataform invocation"):
        created = client.create_workflow_invocation(
            parent=settings.rop_dataform_repository, workflow_invocation=invocation
        )
    return str(created.name)


def wait_for_end(
    client: dataform_v1.DataformClient, invocation_name: str, delay: int, timeout: int
) -> dataform_v1.WorkflowInvocation.State:
    """Reads the invocation until it ends and logs the actions by state at each read.

    The reads are metadata calls of the Dataform API, Cloud Logging is not used.
    Example log: 'state=RUNNING actions={"RUNNING": 1, "SUCCEEDED": 4}'.

    Args:
        client: The Dataform client.
        invocation_name: The full name of the workflow invocation.
        delay: Seconds between two reads.
        timeout: Seconds after which the invocation is cancelled.

    Returns:
        The final state: SUCCEEDED, FAILED or CANCELLED.

    Raises:
        IngestionError: If a read fails or the timeout is reached.
    """
    deadline = time.monotonic() + timeout
    while True:
        with google_call("Dataform invocation read"):
            state = client.get_workflow_invocation(name=invocation_name).state
            actions = client.query_workflow_invocation_actions(
                request={"name": invocation_name}
            )
            counts = Counter(action.state.name for action in actions)
        logger.info("state=%s actions=%s", state.name, dict(counts))
        if state in TERMINAL_STATES:
            return state
        if time.monotonic() >= deadline:
            # Stop the run, otherwise it goes on and is billed without a reader.
            with suppress(GoogleAPIError):
                client.cancel_workflow_invocation(request={"name": invocation_name})
            raise IngestionError(f"Dataform invocation not ended after {timeout} s")
        time.sleep(delay)


def run() -> tuple[int, str]:
    """Runs the Dataform workflow and waits for its end.

    Returns:
        0 when every action succeeded, 1 otherwise, then the full name of the
        invocation, empty if it never started.
    """
    configure_logging()
    logger.info("START flow=%s", FLOW_NAME)
    invocation_name = ""
    try:
        settings = DataformRunSettings()
        client = open_client()
        compilation_name = compile_repository(
            client, settings, GcsSettings().rop_gcs_bucket
        )
        invocation_name = start_invocation(client, settings, compilation_name)
        state = wait_for_end(
            client,
            invocation_name,
            settings.rop_dataform_delay,
            settings.rop_dataform_timeout,
        )
        if state != STATE.SUCCEEDED:
            raise IngestionError(f"Dataform invocation ended in state {state.name}")
    except (IngestionError, ValidationError):
        logger.exception("FAIL flow=%s", FLOW_NAME)
        return 1, invocation_name
    logger.info("OK flow=%s invocation=%s", FLOW_NAME, invocation_name)
    return 0, invocation_name


def main() -> int:
    """Runs the workflow and writes the invocation name as the last stdout line.

    The name is also written when the run fails, so the DAG can pass it to the audit.

    Returns:
        0 when every action succeeded, 1 otherwise.
    """
    status, invocation_name = run()
    if invocation_name:
        sys.stdout.write(f"{invocation_name}\n")
        sys.stdout.flush()
    return status


if __name__ == "__main__":
    sys.exit(main())
