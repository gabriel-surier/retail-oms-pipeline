"""
@File    :   test_run_dataform.py
@Time    :   2026-12-31
@Author  :   Gabriel SURIER
@Purpose :   Unit test of the variables sent to Dataform by the flow 3
"""

from unittest.mock import Mock

import pytest

from etl.rop_fl003_erp_gcp.rop_fl003_0200_erp_gcp_runDataform import (
    build_variables,
    compile_repository,
)
from shared.rop_common.rop_settings import DataformRunSettings


@pytest.mark.parametrize(
    ("load_mod", "expected"),
    [("INIT", "INIT"), ("init", "INIT"), ("DELTA", "DELTA"), ("other", "DELTA")],
)
def test_variables_sent_to_dataform(
    monkeypatch: pytest.MonkeyPatch, load_mod: str, expected: str
) -> None:
    """Checks the five variables received by Dataform for a run of flow 3.

    Args:
        monkeypatch: The pytest fixture used to set the environment.
        load_mod: The value of ROP_LOAD_MOD.
        expected: The load mode that Dataform must receive.
    """
    environment = {
        "ROP_LOAD_MOD": load_mod,
        "ROP_DELTA_DAYS": "5",
        "ROP_INIT_DATE": "2026-02-03",
        "ROP_SEED": "42",
        "ROP_TIMEZONE": "Europe/Paris",
        "ROP_GCS_BUCKET": "test-bucket",
        "ROP_GCP_PROJECT": "test-project",
        "ROP_RAW_STATUS_EVENT_TABLE": "raw.raw_status_event_dev",
        "ROP_DATAFORM_REPOSITORY": "test-repository",
    }
    for key, value in environment.items():
        monkeypatch.setenv(key, value)
    client = Mock()
    client.create_compilation_result.return_value.compilation_errors = []

    compile_repository(client, DataformRunSettings(), build_variables())

    sent = client.create_compilation_result.call_args.kwargs["compilation_result"]
    assert dict(sent.code_compilation_config.vars) == {
        "gcs_bucket": "test-bucket",
        "gcs_prefix": "rop_fl003_0100_erp_gcp_extractToGCS/raw",
        "rop_load_mod": expected,
        "rop_init_date_dataform": "2026-02-03",
        "raw_status_event_table": "raw_status_event_dev",
    }
