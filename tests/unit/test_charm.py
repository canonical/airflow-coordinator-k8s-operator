# Copyright 2025 Canonical Ltd.
# See LICENSE file for licensing details.
#
# To learn more about testing, see https://documentation.ubuntu.com/ops/latest/explanation/testing/

import configparser
import copy
import dataclasses
import io
import json
import logging
import re
import unittest.mock

import charms.airflow_coordinator_k8s.v0.airflow_coordinator as airflow_coordinator
import charms.git_integrator.v0.git as git
import charms.spark_integration_hub_k8s.v0.spark_service_account as spark_service_account
import cosl
import cosl.loki_logger
import ops
import ops.testing
import pytest
from conftest import (
    MOCK_KUBERNETES_EXECUTOR_CONFIG,
    MOCK_KUBERNETES_EXECUTOR_POD_SPEC,
    S3_INTEGRATOR_DATA,
    TEST_MODEL,
)

import command_executor
import constants
import database_name
import security_events
from charm import AirflowCoordinatorK8SOperatorCharm
from connection_manager import S3ConnectionInfo

MOCK_CONFIG_TEMPLATE_WITH_RUNTIME_SECRETS = """[core]
executor = {{ executor | default('LocalExecutor') }}
fernet_key = {{ core__fernet_key }}

[api]
secret_key = {{ api__secret_key }}

[api_auth]
jwt_secret = {{ api_auth__jwt_secret }}
"""


def test_non_leader_unit(context, state, mock_command_executor):
    state = dataclasses.replace(state, leader=False)

    unit_status_before = state.unit_status

    state_out = context.run(context.on.start(), state)

    assert state_out.unit_status == unit_status_before


def test_container_not_ready(
    context, state, mock_command_executor, workload_container, all_required_relations
):
    container_not_ready = dataclasses.replace(workload_container, can_connect=False)
    state = dataclasses.replace(
        state, relations=all_required_relations, containers=[container_not_ready]
    )

    state_out = context.run(context.on.start(), state)

    assert state_out.unit_status == ops.WaitingStatus(constants.WAITING_FOR_CONTAINER_MESSAGE)


def test_missing_fernet_key_secret_config(context, state):
    """Test with missing fernet_key_secret config."""
    config = state.config.copy()
    config.pop(constants.FERNET_KEY_SECRET_CONFIG)

    state = dataclasses.replace(state, config=config)

    state_out = context.run(context.on.config_changed(), state)

    assert state_out.unit_status == ops.BlockedStatus(
        constants.MISSING_FERNET_KEY_SECRET_CONFIG_MESSAGE
    )

    for relation in state_out.get_relations(constants.AIRFLOW_COORDINATOR_RELATION_NAME):
        assert relation.local_app_data == {}


@pytest.mark.parametrize("exception", [ops.SecretNotFoundError, ops.ModelError])
def test_invalid_fernet_key_secret(context, state, exception):
    """Test error while accessing the fernet key secret."""
    with unittest.mock.patch("ops.Model.get_secret", side_effect=exception):
        state_out = context.run(context.on.config_changed(), state)

        assert state_out.unit_status == ops.BlockedStatus(
            constants.INVALID_FERNET_KEY_SECRET_MESSAGE
        )

        for relation in state_out.get_relations(constants.AIRFLOW_COORDINATOR_RELATION_NAME):
            assert relation.local_app_data == {}


def test_missing_fernet_key_in_secret(context, state):
    """Test for missing fernet key in provided secret."""
    empty_secret = ops.testing.Secret(
        {
            "key-except-fernet-key": "random-value",
        }
    )
    config = state.config.copy()
    config[constants.FERNET_KEY_SECRET_CONFIG] = empty_secret.id

    state = dataclasses.replace(state, secrets=[empty_secret], config=config)

    state_out = context.run(context.on.config_changed(), state)

    assert state_out.unit_status == ops.BlockedStatus(
        constants.MISSING_FERNET_KEY_IN_SECRET_MESSAGE
    )

    for relation in state_out.get_relations(constants.AIRFLOW_COORDINATOR_RELATION_NAME):
        assert relation.local_app_data == {}


def test_missing_postgres_relation(
    context, state, all_required_relations, postgres_relation, mock_command_executor
):
    all_required_relations.remove(postgres_relation)
    state = dataclasses.replace(state, relations=all_required_relations)

    state_out = context.run(context.on.start(), state)

    assert state_out.unit_status == ops.BlockedStatus(
        constants.MISSING_POSTGRES_INTEGRATION_MESSAGE
    )

    failures = json.dumps(
        [
            {
                "component": "coordinator",
                "code": airflow_coordinator.AirflowCoreValidationErrorEnum.WAITING_FOR_DEPENDENCIES,  # noqa: E501
            }
        ]
    )

    for relation in state_out.get_relations("airflow-coordinator"):
        assert relation.local_app_data == {
            "validation-failures": failures,
        }


def test_missing_postgres_relation_data(
    context, state, all_required_relations, postgres_relation, mock_command_executor
):
    empty_postgres_relation = dataclasses.replace(postgres_relation, remote_app_data={})

    all_required_relations.remove(postgres_relation)
    all_required_relations.append(empty_postgres_relation)
    state = dataclasses.replace(state, relations=all_required_relations)

    state_out = context.run(context.on.start(), state)

    assert state_out.unit_status == ops.WaitingStatus(
        constants.WAITING_FOR_DATABASE_TO_BE_CREATED_MESSAGE
    )

    for relation in state_out.get_relations("airflow-coordinator"):
        assert relation.local_app_data == {}


def test_missing_airflow_api_server_requires_relation(
    context,
    state,
    all_required_relations,
    airflow_api_server_requires_relation,
    mock_command_executor,
):
    all_required_relations.remove(airflow_api_server_requires_relation)
    state = dataclasses.replace(state, relations=all_required_relations)

    state_out = context.run(context.on.start(), state)

    assert state_out.unit_status == ops.BlockedStatus(
        constants.WAITING_FOR_API_SERVER_RELATION_MESSAGE
    )

    failures = json.dumps(
        [
            {
                "component": "coordinator",
                "code": airflow_coordinator.AirflowCoreValidationErrorEnum.WAITING_FOR_DEPENDENCIES,  # noqa: E501
            }
        ]
    )

    for relation in state_out.get_relations("airflow-coordinator"):
        assert relation.local_app_data == {
            "validation-failures": failures,
        }


def test_missing_airflow_api_server_requires_relation_data(
    context,
    state,
    all_required_relations,
    airflow_api_server_requires_relation,
    mock_command_executor,
):
    missing_data_relation = dataclasses.replace(
        airflow_api_server_requires_relation, remote_app_data={}
    )

    all_required_relations.remove(airflow_api_server_requires_relation)
    all_required_relations.append(missing_data_relation)

    state = dataclasses.replace(state, relations=all_required_relations)

    state_out = context.run(context.on.start(), state)

    assert state_out.unit_status == ops.WaitingStatus(
        constants.WAITING_FOR_API_SERVER_HOST_PORT_MESSAGE
    )

    for relation in state_out.get_relations("airflow-coordinator"):
        assert relation.local_app_data == {}


def test_missing_core_charm_relations(
    context,
    state,
    all_required_relations,
    scheduler_relation,
    triggerer_relation,
    mock_command_executor,
):
    all_required_relations.remove(scheduler_relation)
    all_required_relations.remove(triggerer_relation)
    state = dataclasses.replace(state, relations=all_required_relations)

    state_out = context.run(context.on.start(), state)

    assert state_out.unit_status == ops.BlockedStatus(
        constants.MISSING_INTEGRATIONS_MESSAGE_TEMPLATE.format(
            missing_core_components="scheduler, triggerer"
        )
    )

    failures = json.dumps(
        [
            {
                "component": "scheduler",
                "code": "missing_component",
            },
            {
                "component": "triggerer",
                "code": "missing_component",
            },
        ]
    )

    for relation in state_out.get_relations("airflow-coordinator"):
        assert relation.local_app_data == {
            "validation-failures": failures,
        }


def test_invalid_core_charm_airflow_version(
    context,
    state,
    all_required_relations,
    scheduler_data,
    scheduler_relation,
    mock_command_executor,
):
    scheduler_data["airflow_version"] = "0.0.0"
    modified_scheduler_relation = dataclasses.replace(
        scheduler_relation, remote_app_data=scheduler_data
    )

    scheduler_relation_index = [
        index
        for index, relation in enumerate(all_required_relations)
        if hasattr(relation, "remote_app_data")
        and relation.remote_app_data.get("component") == "scheduler"
    ][0]
    del all_required_relations[scheduler_relation_index]
    all_required_relations.append(modified_scheduler_relation)

    state = dataclasses.replace(state, relations=all_required_relations)

    state_out = context.run(context.on.start(), state)

    assert state_out.unit_status == ops.BlockedStatus(
        constants.MISMATCHED_AIRFLOW_VERSIONS_MESSAGE
    )

    failures = json.dumps(
        [
            {
                "component": "scheduler",
                "code": airflow_coordinator.AirflowCoreValidationErrorEnum.INCONSISTENT_AIRFLOW_VERSION,  # noqa: E501
            },
        ]
    )

    for relation in state_out.get_relations("airflow-coordinator"):
        assert relation.local_app_data == {
            "validation-failures": failures,
        }


def test_invalid_core_charm_workload_image_hash(
    context,
    state,
    all_required_relations,
    scheduler_data,
    scheduler_relation,
    mock_command_executor,
):
    scheduler_data["workload_image_hash"] = "invalidhash"
    modified_scheduler_relation = dataclasses.replace(
        scheduler_relation, remote_app_data=scheduler_data
    )

    scheduler_relation_index = [
        index
        for index, relation in enumerate(all_required_relations)
        if hasattr(relation, "remote_app_data")
        and relation.remote_app_data.get("component") == "scheduler"
    ][0]
    del all_required_relations[scheduler_relation_index]
    all_required_relations.append(modified_scheduler_relation)

    state = dataclasses.replace(state, relations=all_required_relations)

    state_out = context.run(context.on.start(), state)

    assert state_out.unit_status == ops.BlockedStatus(
        constants.MISMATCHED_WORKLOAD_IMAGE_HASHES_MESSAGE
    )

    failures = json.dumps(
        [
            {
                "component": "scheduler",
                "code": airflow_coordinator.AirflowCoreValidationErrorEnum.INCONSISTENT_WORKLOAD_IMAGE_HASH,  # noqa: E501
            },
        ]
    )

    for relation in state_out.get_relations("airflow-coordinator"):
        assert relation.local_app_data == {"validation-failures": failures}


def test_db_migration_does_not_run_on_state_true(
    context,
    state,
    all_required_relations,
    mock_command_executor,
    workload_container,
    peer_relation,
):
    """Verify that database migration does not happen when peer relation state is True."""
    # Update peer relation with migration already ran
    peer_relation_with_state = dataclasses.replace(
        peer_relation, local_app_data={"db_migration_ran": "true"}
    )
    relations = [r for r in all_required_relations if r.endpoint != constants.PEER_RELATION_NAME]
    relations.append(peer_relation_with_state)

    state = dataclasses.replace(state, relations=relations)

    with unittest.mock.patch(
        "config_generator.AirflowConfigGenerator.config_template",
        new_callable=unittest.mock.PropertyMock(
            return_value="[core]\nexecutor = {{ executor | default('LocalExecutor') }}\n"
        ),
    ):
        state_in = dataclasses.replace(state, relations=relations)

        context.run(
            context.on.pebble_ready(workload_container),
            state_in,
        )

    mock_command_executor["run_db_migrate"].assert_not_called()


def test_db_migration_runs_on_state_false(
    context,
    state,
    mock_command_executor,
    workload_container,
):
    """Verify that database migration happens when peer relation state is False."""
    # Peer relation with no migration state (defaults to False)
    with unittest.mock.patch(
        "config_generator.AirflowConfigGenerator.config_template",
        new_callable=unittest.mock.PropertyMock(
            return_value="[core]\nexecutor = {{ executor | default('LocalExecutor') }}\n"
        ),
    ):
        context.run(
            context.on.pebble_ready(workload_container),
            state,
        )

    mock_command_executor["run_db_migrate"].assert_called_once()


def test_db_migration_failure(context, state, mock_command_executor, workload_container):
    mock_command_executor["run_db_migrate"].return_value = command_executor.CommandExecutionResult(
        success=False, stdout="", parsed_stdout=None, stderr="Migration failed", return_code=1
    )

    with unittest.mock.patch(
        "config_generator.AirflowConfigGenerator.config_template",
        new_callable=unittest.mock.PropertyMock(
            return_value="[core]\nexecutor = {{ executor | default('LocalExecutor') }}\n"
        ),
    ):
        state_out = context.run(context.on.pebble_ready(workload_container), state)

    assert state_out.unit_status == ops.BlockedStatus(constants.DB_MIGRATION_FAILED_MESSAGE)

    # Verify that config was not distributed to core charms
    for relation in state_out.get_relations("airflow-coordinator"):
        assert "config-template" not in relation.local_app_data


class TestDagBundles:
    def test_issue_querying_airflow_connections(self, context, state, mock_command_executor):
        """Ensure proper handling if there is an issue querying Airflow connections."""
        mock_command_executor[
            "list_airflow_connections"
        ].return_value = command_executor.CommandExecutionResult(
            success=True,
            stdout="",
            parsed_stdout=None,
            stderr="Some sqlalchemy error",
            return_code=0,
        )

        state_out = context.run(context.on.start(), state)

        assert state_out.unit_status == ops.BlockedStatus(
            constants.ISSUE_RECONCILING_AIRFLOW_CONNECTIONS_MESSAGE
        )

    def test_invalid_data_from_s3_integrators(
        self,
        context,
        state_without_git,
        s3_integrator_relation,
    ):
        """Charm goes into BlockedStatus if related s3-integrator data invalid."""
        invalid_s3_relation_data = copy.deepcopy(S3_INTEGRATOR_DATA)
        invalid_s3_relation_data.pop("bucket")

        invalid_s3_relation = dataclasses.replace(
            s3_integrator_relation,
            remote_app_data=invalid_s3_relation_data,
        )

        relations_with_invalid_s3 = [
            relation
            for relation in state_without_git.relations
            if relation.endpoint != constants.S3_ENDPOINT_NAME
        ]
        relations_with_invalid_s3.append(invalid_s3_relation)

        state_without_git = dataclasses.replace(
            state_without_git, relations=relations_with_invalid_s3
        )

        state_out = context.run(context.on.start(), state_without_git)

        assert state_out.unit_status == ops.BlockedStatus(
            constants.INVALID_S3_RELATIONS_MESSAGE_TEMPLATE.format(
                relation_ids=str(s3_integrator_relation.id)
            )
        )

    def test_s3_relation_without_tls_ca_chain_succeeds(
        self,
        context,
        state_without_git,
        s3_integrator_relation,
    ):
        """Charm goes Active when S3 relation data lacks tls-ca-chain (non-TLS backend)."""
        s3_data_no_tls = {k: v for k, v in S3_INTEGRATOR_DATA.items() if k != "tls-ca-chain"}
        no_tls_relation = dataclasses.replace(
            s3_integrator_relation, remote_app_data=s3_data_no_tls
        )

        relations = [
            r for r in state_without_git.relations if r.endpoint != constants.S3_ENDPOINT_NAME
        ] + [no_tls_relation]

        state_out = context.run(
            context.on.start(), dataclasses.replace(state_without_git, relations=relations)
        )
        assert state_out.unit_status == ops.ActiveStatus()

    def test_empty_s3_relation_succeeds(
        self, context, state_without_git, s3_integrator_relation_empty
    ):
        """An empty s3 relation is skipped from DAG bundles until data is ready."""
        relations_with_empty_s3 = [
            relation
            for relation in state_without_git.relations
            if relation.endpoint != constants.S3_ENDPOINT_NAME
        ]
        relations_with_empty_s3.append(s3_integrator_relation_empty)

        state_without_git = dataclasses.replace(
            state_without_git, relations=relations_with_empty_s3
        )

        state_out = context.run(context.on.start(), state_without_git)

        assert state_out.unit_status == ops.ActiveStatus()

        for relation in state_out.get_relations("airflow-coordinator"):
            config_template = relation.local_app_data.get("config-template", "")
            parsed = configparser.ConfigParser()
            parsed.read_string(config_template)

            try:
                parsed.get("dag_processor", "dag_bundle_config_list")

                assert False
            except (configparser.NoSectionError, configparser.NoOptionError):
                pass

    def test_valid_s3_relations_succeed(
        self,
        context,
        state_without_git,
        s3_integrator_relation,
        s3_integrator_relation2,
    ):
        """Valid DAG bundles configured when multiple related s3-integrators."""
        state_out = context.run(context.on.start(), state_without_git)

        assert state_out.unit_status == ops.ActiveStatus()

        for relation in state_out.get_relations("airflow-coordinator"):
            config_template = relation.local_app_data.get("config-template", "")
            parsed = configparser.ConfigParser()
            parsed.read_string(config_template)

            assert json.loads(parsed.get("dag_processor", "dag_bundle_config_list")) == [
                {
                    "name": f"s3_{relation_id}_dag_bundle",
                    "classpath": "airflow.providers.amazon.aws.bundles.s3.S3DagBundle",
                    "kwargs": {
                        "aws_conn_id": f"s3_relation_{relation_id}_connection",
                        "bucket_name": connection_info["bucket"],
                        "prefix": connection_info["path"],
                    },
                }
                for relation_id, connection_info in sorted(
                    {
                        s3_integrator_relation.id: s3_integrator_relation.remote_app_data,
                        s3_integrator_relation2.id: s3_integrator_relation2.remote_app_data,
                    }.items()
                )
            ]

            # S3 connection URIs present in sensitive_data for worker pod env var injection
            sensitive_secret_id = relation.local_app_data["secret-sensitive-data"]
            sensitive_data = json.loads(
                state_out.get_secret(id=sensitive_secret_id).latest_content["sensitive-data"]
            )
            for s3_relation in [s3_integrator_relation, s3_integrator_relation2]:
                conn_key = f"connections__s3_relation_{s3_relation.id}_connection"
                assert conn_key in sensitive_data
                conn = json.loads(sensitive_data[conn_key])
                assert conn["conn_type"] == "aws"
                assert conn["login"] == s3_relation.remote_app_data["access-key"]
                assert conn["password"] == s3_relation.remote_app_data["secret-key"]
                assert conn["extra"]["region_name"] == s3_relation.remote_app_data["region"]
                assert conn["extra"]["endpoint_url"] == s3_relation.remote_app_data["endpoint"]

    def test_valid_s3_relations_non_leader(self, context, state_without_git):
        """Non-leader coordinator units no-op."""
        state_without_git = dataclasses.replace(state_without_git, leader=False)

        state_out = context.run(context.on.start(), state_without_git)

        assert state_out.unit_status == state_without_git.unit_status

        for relation in state_out.get_relations("airflow-coordinator"):
            config_template = relation.local_app_data.get("config-template", "")
            parsed = configparser.ConfigParser()
            parsed.read_string(config_template)

            try:
                parsed.get("dag_processor", "dag_bundle_config_list")

                assert False
            except (configparser.NoSectionError, configparser.NoOptionError):
                pass

    def test_no_s3_or_git_relations(self, context, state, all_required_relations):
        """Lack of S3 integrators valid (S3 integrator relations are optional)."""
        relations_without_s3_or_git = [
            relation
            for relation in all_required_relations
            if relation.endpoint != constants.S3_ENDPOINT_NAME
            and relation.endpoint != constants.GIT_ENDPOINT_NAME
        ]
        state = dataclasses.replace(state, relations=relations_without_s3_or_git)

        state_out = context.run(context.on.start(), state)

        assert state_out.unit_status == ops.ActiveStatus()

        for relation in state_out.get_relations("airflow-coordinator"):
            config_template = relation.local_app_data.get("config-template", "")
            parsed = configparser.ConfigParser()
            parsed.read_string(config_template)

            try:
                parsed.get("dag_processor", "dag_bundle_config_list")

                assert False
            except (configparser.NoSectionError, configparser.NoOptionError):
                pass

    def test_change_in_s3_connection(
        self,
        context,
        state_without_git,
        s3_integrator_relation,
        s3_integrator_relation2,
        mock_command_executor,
        mock_container_pull,
        workload_container,
    ):
        """Test change in one of the S3 relation's connection information."""
        airflow_connections = [
            {
                "conn_id": f"s3_relation_{relation_id}_connection",
                "conn_type": "aws",
                "login": "test-access-key",
                "password": "test-secret-key",
                "extra_dejson": {
                    "region_name": "test-region",
                    "endpoint_url": "test-endpoint",
                },
            }
            for relation_id in [s3_integrator_relation.id, s3_integrator_relation2.id]
        ]

        mock_container_pull.side_effect = [
            io.StringIO("\n".join(json.loads(S3_INTEGRATOR_DATA["tls-ca-chain"]))),
            io.StringIO("\n".join(json.loads(S3_INTEGRATOR_DATA["tls-ca-chain"]))),
        ]

        mock_command_executor["list_airflow_connections"].side_effect = [
            command_executor.CommandExecutionResult(
                success=True, stdout="[]", parsed_stdout=[], stderr="", return_code=0
            ),
            command_executor.CommandExecutionResult(
                success=True, stdout="[]", parsed_stdout=[], stderr="", return_code=0
            ),
            command_executor.CommandExecutionResult(
                success=True, stdout="[]", parsed_stdout=[], stderr="", return_code=0
            ),
            command_executor.CommandExecutionResult(
                success=True,
                stdout=json.dumps(airflow_connections),
                parsed_stdout=airflow_connections,
                stderr="",
                return_code=0,
            ),
            command_executor.CommandExecutionResult(
                success=True,
                stdout=json.dumps(airflow_connections),
                parsed_stdout=airflow_connections,
                stderr="",
                return_code=0,
            ),
            command_executor.CommandExecutionResult(
                success=True,
                stdout=json.dumps(airflow_connections),
                parsed_stdout=airflow_connections,
                stderr="",
                return_code=0,
            ),
        ]

        state_out = context.run(context.on.start(), state_without_git)

        assert state_out.unit_status == ops.ActiveStatus()

        for relation in state_out.get_relations("airflow-coordinator"):
            config_template = relation.local_app_data.get("config-template", "")
            parsed = configparser.ConfigParser()
            parsed.read_string(config_template)

            assert json.loads(parsed.get("dag_processor", "dag_bundle_config_list")) == [
                {
                    "name": f"s3_{relation_id}_dag_bundle",
                    "classpath": "airflow.providers.amazon.aws.bundles.s3.S3DagBundle",
                    "kwargs": {
                        "aws_conn_id": f"s3_relation_{relation_id}_connection",
                        "bucket_name": connection_info["bucket"],
                        "prefix": connection_info["path"],
                    },
                }
                for relation_id, connection_info in {
                    s3_integrator_relation.id: s3_integrator_relation.remote_app_data,
                    s3_integrator_relation2.id: s3_integrator_relation2.remote_app_data,
                }.items()
            ]

        assert mock_command_executor["add_airflow_s3_connection"].call_count == 2
        mock_command_executor["add_airflow_s3_connection"].reset_mock()

        modified_s3_relation2 = ops.testing.Relation(
            constants.S3_ENDPOINT_NAME,
            id=s3_integrator_relation2.id,
            remote_app_data={
                **S3_INTEGRATOR_DATA,
                "access-key": "modified-access-key",
            },
        )

        relations_with_modified_s3 = [
            relation
            for relation in state_without_git.relations
            if relation.endpoint != constants.S3_ENDPOINT_NAME
        ]
        relations_with_modified_s3.extend([s3_integrator_relation, modified_s3_relation2])

        state_modified = dataclasses.replace(
            state_without_git,
            relations=relations_with_modified_s3,
            containers=[workload_container],
        )

        # note: we're using update_status to trigger reconciler
        # (due to an issue with object_storage charm lib emitting storage_connection_info_changed)
        state_out = context.run(context.on.update_status(), state_modified)

        assert state_out.unit_status == ops.ActiveStatus()

        for relation in state_out.get_relations("airflow-coordinator"):
            config_template = relation.local_app_data.get("config-template", "")
            parsed = configparser.RawConfigParser()
            parsed.read_string(config_template)

            assert json.loads(parsed.get("dag_processor", "dag_bundle_config_list")) == [
                {
                    "name": f"s3_{relation_id}_dag_bundle",
                    "classpath": "airflow.providers.amazon.aws.bundles.s3.S3DagBundle",
                    "kwargs": {
                        "aws_conn_id": f"s3_relation_{relation_id}_connection",
                        "bucket_name": connection_info["bucket"],
                        "prefix": connection_info["path"],
                    },
                }
                for relation_id, connection_info in {
                    s3_integrator_relation.id: s3_integrator_relation.remote_app_data,
                    modified_s3_relation2.id: modified_s3_relation2.remote_app_data,
                }.items()
            ]

        mock_command_executor["add_airflow_s3_connection"].mock_calls == [
            unittest.mock.call(
                f"s3_relation_{modified_s3_relation2.id}_connection",
                S3ConnectionInfo.from_s3_info(modified_s3_relation2.remote_app_data),
            ),
        ]

    def test_removed_s3_relation_results_in_airflow_connection_deletion(
        self,
        context,
        state_without_git,
        s3_integrator_relation,
        s3_integrator_relation2,
        mock_command_executor,
        mock_container_pull,
        workload_container,
    ):
        """Ensure stale s3 airflow connections removed if corresponding relation removed."""
        airflow_connections = [
            {
                "conn_id": f"s3_relation_{s3_integrator_relation.id}_connection",
                "conn_type": "aws",
                "login": "test-access-key",
                "password": "test-secret-key",
                "extra_dejson": {
                    "region_name": "test-region",
                    "endpoint_url": "test-endpoint",
                },
            },
        ]

        mock_container_pull.side_effect = [
            io.StringIO("\n".join(json.loads(S3_INTEGRATOR_DATA["tls-ca-chain"]))),
            # io.StringIO("\n".join(json.loads(S3_INTEGRATOR_DATA["tls-ca-chain"]))),
        ]

        mock_command_executor["list_airflow_connections"].side_effect = [
            command_executor.CommandExecutionResult(
                success=True, stdout="[]", parsed_stdout=[], stderr="", return_code=0
            ),
            command_executor.CommandExecutionResult(
                success=True, stdout="[]", parsed_stdout=[], stderr="", return_code=0
            ),
            command_executor.CommandExecutionResult(
                success=True, stdout="[]", parsed_stdout=[], stderr="", return_code=0
            ),
            command_executor.CommandExecutionResult(
                success=True,
                stdout=json.dumps(airflow_connections),
                parsed_stdout=airflow_connections,
                stderr="",
                return_code=0,
            ),
            command_executor.CommandExecutionResult(
                success=True,
                stdout=json.dumps(airflow_connections),
                parsed_stdout=airflow_connections,
                stderr="",
                return_code=0,
            ),
            command_executor.CommandExecutionResult(
                success=True,
                stdout=json.dumps(airflow_connections),
                parsed_stdout=airflow_connections,
                stderr="",
                return_code=0,
            ),
        ]

        state_out = context.run(context.on.start(), state_without_git)

        assert state_out.unit_status == ops.ActiveStatus()

        for relation in state_out.get_relations("airflow-coordinator"):
            config_template = relation.local_app_data.get("config-template", "")
            parsed = configparser.ConfigParser()
            parsed.read_string(config_template)

            assert json.loads(parsed.get("dag_processor", "dag_bundle_config_list")) == [
                {
                    "name": f"s3_{relation_id}_dag_bundle",
                    "classpath": "airflow.providers.amazon.aws.bundles.s3.S3DagBundle",
                    "kwargs": {
                        "aws_conn_id": f"s3_relation_{relation_id}_connection",
                        "bucket_name": connection_info["bucket"],
                        "prefix": connection_info["path"],
                    },
                }
                for relation_id, connection_info in {
                    s3_integrator_relation.id: s3_integrator_relation.remote_app_data,
                    s3_integrator_relation2.id: s3_integrator_relation2.remote_app_data,
                }.items()
            ]

        assert mock_command_executor["add_airflow_s3_connection"].call_count == 2
        mock_command_executor["add_airflow_s3_connection"].reset_mock()

        relations_with_removed_s3_relation = [
            relation
            for relation in state_without_git.relations
            if relation.endpoint != constants.S3_ENDPOINT_NAME
        ]
        relations_with_removed_s3_relation.append(s3_integrator_relation)

        state_modified = dataclasses.replace(
            state_without_git,
            relations=relations_with_removed_s3_relation,
            containers=[workload_container],
        )

        # note: we're using update_status to trigger reconciler
        # (due to an issue with object_storage charm lib emitting storage_connection_info_changed)
        state_out = context.run(context.on.update_status(), state_modified)

        assert state_out.unit_status == ops.ActiveStatus()

        for relation in state_out.get_relations("airflow-coordinator"):
            config_template = relation.local_app_data.get("config-template", "")
            parsed = configparser.ConfigParser()
            parsed.read_string(config_template)

            assert json.loads(parsed.get("dag_processor", "dag_bundle_config_list")) == [
                {
                    "name": f"s3_{s3_integrator_relation.id}_dag_bundle",
                    "classpath": "airflow.providers.amazon.aws.bundles.s3.S3DagBundle",
                    "kwargs": {
                        "aws_conn_id": f"s3_relation_{s3_integrator_relation.id}_connection",
                        "bucket_name": s3_integrator_relation.remote_app_data["bucket"],
                        "prefix": s3_integrator_relation.remote_app_data["path"],
                    },
                },
            ]

        mock_command_executor["add_airflow_s3_connection"].assert_not_called()
        mock_command_executor["delete_airflow_connection"].mock_calls == [
            unittest.mock.call(f"s3_relation_{s3_integrator_relation2.id}_connection"),
        ]

    def test_invalid_data_from_git_integrators(
        self,
        context,
        state,
        all_required_relations,
        git_unauthenticated_relation,
    ):
        """Charm goes into BlockedStatus if related git-integrator data invalid."""
        invalid_git_relation_data = copy.deepcopy(git_unauthenticated_relation.remote_app_data)
        invalid_git_relation_data.pop("repository-url")

        invalid_git_relation = dataclasses.replace(
            git_unauthenticated_relation,
            remote_app_data=invalid_git_relation_data,
        )

        relations_with_invalid_git = [
            relation
            for relation in all_required_relations
            if relation.endpoint != constants.GIT_ENDPOINT_NAME
        ]
        relations_with_invalid_git.append(invalid_git_relation)

        state = dataclasses.replace(state, relations=relations_with_invalid_git)

        state_out = context.run(context.on.start(), state)

        assert state_out.unit_status == ops.BlockedStatus(
            constants.INVALID_GIT_RELATIONS_MESSAGE_TEMPLATE.format(
                relation_ids=str(invalid_git_relation.id)
            )
        )

    def test_empty_git_relation_succeeds(
        self, context, state_without_s3, git_integrator_relation_empty
    ):
        """An empty git relation is skipped from DAG bundles until data is ready."""
        relations_with_empty_git = [
            relation
            for relation in state_without_s3.relations
            if relation.endpoint != constants.GIT_ENDPOINT_NAME
        ]
        relations_with_empty_git.append(git_integrator_relation_empty)

        state_without_s3 = dataclasses.replace(
            state_without_s3, relations=relations_with_empty_git
        )

        state_out = context.run(context.on.start(), state_without_s3)

        assert state_out.unit_status == ops.ActiveStatus()

        for relation in state_out.get_relations("airflow-coordinator"):
            config_template = relation.local_app_data.get("config-template", "")
            parsed = configparser.ConfigParser()
            parsed.read_string(config_template)

            try:
                parsed.get("dag_processor", "dag_bundle_config_list")

                assert False
            except (configparser.NoSectionError, configparser.NoOptionError):
                pass

    @pytest.mark.parametrize("ssh_options", [False, True])
    def test_valid_git_relations_succeed(
        self,
        context,
        state_without_s3,
        git_unauthenticated_relation,
        git_credentials_relation,
        git_ssh_relation,
        git_ssh_secret,
        ssh_options,
    ):
        """Valid DAG bundles configured when multiple related git-integrators."""
        expected_ssh_extra = {"private_key": "test-key", "strict_host_key_checking": True}
        if ssh_options:
            git_ssh_relation = dataclasses.replace(
                git_ssh_relation,
                remote_app_data={
                    **git_ssh_relation.remote_app_data,
                    "secret-ssh-passphrase": git_ssh_secret.id,
                    "ssh-strict-host-key-checking": "false",
                    "ssh-port": "2222",
                },
            )
            git_ssh_secret = dataclasses.replace(
                git_ssh_secret,
                latest_content={
                    "ssh-private-key": "private-key\nsecond-line",
                    "ssh-passphrase": "passphrase",
                },
            )
            state_without_s3 = dataclasses.replace(
                state_without_s3,
                relations=[
                    git_ssh_relation if relation.id == git_ssh_relation.id else relation
                    for relation in state_without_s3.relations
                ],
                secrets=[
                    git_ssh_secret if secret.id == git_ssh_secret.id else secret
                    for secret in state_without_s3.secrets
                ],
            )
            expected_ssh_extra = {
                "private_key": "private-key\nsecond-line",
                "private_key_passphrase": "passphrase",
                "strict_host_key_checking": False,
                "ssh_port": "2222",
            }

        state_out = context.run(context.on.start(), state_without_s3)

        assert state_out.unit_status == ops.ActiveStatus()

        for relation in state_out.get_relations("airflow-coordinator"):
            config_template = relation.local_app_data.get("config-template", "")
            parsed = configparser.ConfigParser()
            parsed.read_string(config_template)

            assert json.loads(parsed.get("dag_processor", "dag_bundle_config_list")) == [
                {
                    "name": f"git_{relation_id}_dag_bundle",
                    "classpath": "airflow.providers.git.bundles.git.GitDagBundle",
                    "kwargs": {
                        key: value
                        for key, value in {
                            "git_conn_id": f"git_relation_{relation_id}_connection"
                            if connection_info.get("authentication-method")
                            else None,
                            "repo_url": connection_info["repository-url"],
                            "tracking_ref": connection_info.get("tracking-ref"),
                            "subdir": connection_info.get("path"),
                            "submodules": False,
                            "prune_dotgit_folder": True,
                        }.items()
                        if value is not None
                    },
                }
                for relation_id, connection_info in {
                    git_unauthenticated_relation.id: git_unauthenticated_relation.remote_app_data,
                    git_credentials_relation.id: git_credentials_relation.remote_app_data,
                    git_ssh_relation.id: git_ssh_relation.remote_app_data,
                }.items()
            ]

            sensitive_secret_id = relation.local_app_data["secret-sensitive-data"]
            sensitive_data = json.loads(
                state_out.get_secret(id=sensitive_secret_id).latest_content["sensitive-data"]
            )
            assert json.loads(
                sensitive_data[
                    f"connections__git_relation_{git_credentials_relation.id}_connection"
                ]
            ) == {
                "conn_type": "git",
                "host": "test-repo-url2",
                "login": "user",
                "password": "test-token",
            }
            assert json.loads(
                sensitive_data[f"connections__git_relation_{git_ssh_relation.id}_connection"]
            ) == {
                "conn_type": "git",
                "host": "test-repo-url3",
                "extra": expected_ssh_extra,
            }
            assert (
                f"connections__git_relation_{git_unauthenticated_relation.id}_connection"
                not in sensitive_data
            )

    def test_change_in_git_connection(
        self,
        context,
        state_without_s3,
        git_unauthenticated_relation,
        git_credentials_relation,
        git_ssh_relation,
        mock_command_executor,
        mock_container_pull,
        workload_container,
    ):
        """Test change in one of the git relation's connection information."""
        airflow_connections = [
            {
                "conn_id": f"git_relation_{git_credentials_relation.id}_connection",
                "conn_type": "git",
                "host": "test-repo-url2",
                "login": "user",
                "password": "test-token",
                "extra_dejson": {},
            },
            {
                "conn_id": f"git_relation_{git_ssh_relation.id}_connection",
                "conn_type": "git",
                "host": "test-repo-url3",
                "extra_dejson": {
                    "private_key": "test-key",
                    "strict_host_key_checking": "true",
                },
            },
        ]

        mock_command_executor["list_airflow_connections"].side_effect = [
            command_executor.CommandExecutionResult(
                success=True, stdout="[]", parsed_stdout=[], stderr="", return_code=0
            ),
            command_executor.CommandExecutionResult(
                success=True, stdout="[]", parsed_stdout=[], stderr="", return_code=0
            ),
            command_executor.CommandExecutionResult(
                success=True, stdout="[]", parsed_stdout=[], stderr="", return_code=0
            ),
            command_executor.CommandExecutionResult(
                success=True,
                stdout=json.dumps(airflow_connections),
                parsed_stdout=airflow_connections,
                stderr="",
                return_code=0,
            ),
            command_executor.CommandExecutionResult(
                success=True,
                stdout=json.dumps(airflow_connections),
                parsed_stdout=airflow_connections,
                stderr="",
                return_code=0,
            ),
            command_executor.CommandExecutionResult(
                success=True,
                stdout=json.dumps(airflow_connections),
                parsed_stdout=airflow_connections,
                stderr="",
                return_code=0,
            ),
        ]

        state_out = context.run(context.on.start(), state_without_s3)

        assert state_out.unit_status == ops.ActiveStatus()

        for relation in state_out.get_relations("airflow-coordinator"):
            config_template = relation.local_app_data.get("config-template", "")
            parsed = configparser.ConfigParser()
            parsed.read_string(config_template)

            assert json.loads(parsed.get("dag_processor", "dag_bundle_config_list")) == [
                {
                    "name": f"git_{relation_id}_dag_bundle",
                    "classpath": "airflow.providers.git.bundles.git.GitDagBundle",
                    "kwargs": {
                        key: value
                        for key, value in {
                            "git_conn_id": f"git_relation_{relation_id}_connection"
                            if connection_info.get("authentication-method")
                            else None,
                            "repo_url": connection_info["repository-url"],
                            "tracking_ref": connection_info.get("tracking-ref")
                            if connection_info.get("tracking-ref")
                            else None,
                            "subdir": connection_info.get("path")
                            if connection_info.get("path")
                            else None,
                            "submodules": False,
                            "prune_dotgit_folder": True,
                        }.items()
                        if value is not None
                    },
                }
                for relation_id, connection_info in {
                    git_unauthenticated_relation.id: git_unauthenticated_relation.remote_app_data,
                    git_credentials_relation.id: git_credentials_relation.remote_app_data,
                    git_ssh_relation.id: git_ssh_relation.remote_app_data,
                }.items()
            ]

        expected_add_airflow_connection_calls = [
            unittest.mock.call(
                "git_default",
                git.GitProviderModel(repository_url="https://github.com"),
            ),
            unittest.mock.call(
                f"git_relation_{git_credentials_relation.id}_connection",
                git.GitProviderModel(
                    **git_credentials_relation.remote_app_data,
                    credentials_personal_access_token="test-token",
                ),
            ),
            unittest.mock.call(
                f"git_relation_{git_ssh_relation.id}_connection",
                git.GitProviderModel(
                    **git_ssh_relation.remote_app_data,
                    ssh_private_key="test-key",
                ),
            ),
        ]

        assert sorted(mock_command_executor["add_airflow_git_connection"].mock_calls) == sorted(
            expected_add_airflow_connection_calls
        )
        mock_command_executor["add_airflow_git_connection"].reset_mock()

        modified_git_unauthenticated_relation = ops.testing.Relation(
            constants.GIT_ENDPOINT_NAME,
            id=git_unauthenticated_relation.id,
            remote_app_data={
                **git_unauthenticated_relation.remote_app_data,
                "repository_url": "modified-repo_url",
            },
        )

        relations_with_modified_git = [
            relation
            for relation in state_without_s3.relations
            if relation.endpoint != constants.GIT_ENDPOINT_NAME
        ]
        relations_with_modified_git.extend(
            [modified_git_unauthenticated_relation, git_credentials_relation, git_ssh_relation]
        )

        state_modified = dataclasses.replace(
            state_without_s3,
            relations=relations_with_modified_git,
            containers=[workload_container],
        )

        # note: we're using update_status to trigger reconciler
        # (due to an issue with object_storage charm lib emitting storage_connection_info_changed)
        state_out = context.run(context.on.update_status(), state_modified)

        assert state_out.unit_status == ops.ActiveStatus()

        for relation in state_out.get_relations("airflow-coordinator"):
            config_template = relation.local_app_data.get("config-template", "")
            parsed = configparser.RawConfigParser()
            parsed.read_string(config_template)

            assert json.loads(parsed.get("dag_processor", "dag_bundle_config_list")) == [
                {
                    "name": f"git_{relation_id}_dag_bundle",
                    "classpath": "airflow.providers.git.bundles.git.GitDagBundle",
                    "kwargs": {
                        key: value
                        for key, value in {
                            "git_conn_id": f"git_relation_{relation_id}_connection"
                            if connection_info.get("authentication-method")
                            else None,
                            "repo_url": connection_info["repository-url"],
                            "tracking_ref": connection_info.get("tracking-ref")
                            if connection_info.get("tracking-ref")
                            else None,
                            "subdir": connection_info.get("path")
                            if connection_info.get("path")
                            else None,
                            "submodules": False,
                            "prune_dotgit_folder": True,
                        }.items()
                        if value is not None
                    },
                }
                for relation_id, connection_info in {
                    modified_git_unauthenticated_relation.id: modified_git_unauthenticated_relation.remote_app_data,  # noqa: E501
                    git_credentials_relation.id: git_credentials_relation.remote_app_data,
                    git_ssh_relation.id: git_ssh_relation.remote_app_data,
                }.items()
            ]

        mock_command_executor["add_airflow_git_connection"].mock_calls == [
            unittest.mock.call(
                f"git_relation_{modified_git_unauthenticated_relation.id}_connection",
                git.GitProviderModel.model_validate(
                    modified_git_unauthenticated_relation.remote_app_data
                ),
            ),
        ]

    def test_removed_git_relation_results_in_airflow_connection_deletion(
        self,
        context,
        state_without_s3,
        git_unauthenticated_relation,
        git_credentials_relation,
        git_ssh_relation,
        mock_command_executor,
        mock_container_pull,
        workload_container,
    ):
        """Ensure stale git airflow connections removed if corresponding relation removed."""
        airflow_connections = [
            {
                "conn_id": f"git_relation_{git_credentials_relation.id}_connection",
                "conn_type": "git",
                "host": "test-repo-url2",
                "login": "user",
                "password": "test-token",
                "extra_dejson": {},
            },
            {
                "conn_id": f"git_relation_{git_ssh_relation.id}_connection",
                "conn_type": "git",
                "host": "test-repo-url3",
                "extra_dejson": {
                    "private_key": "test-key",
                    "strict_host_key_checking": "true",
                },
            },
            {
                "conn_id": "git_default",
                "conn_type": "git",
                "host": "https://github.com",
            },
        ]

        mock_command_executor["list_airflow_connections"].side_effect = [
            command_executor.CommandExecutionResult(
                success=True, stdout="[]", parsed_stdout=[], stderr="", return_code=0
            ),
            command_executor.CommandExecutionResult(
                success=True, stdout="[]", parsed_stdout=[], stderr="", return_code=0
            ),
            command_executor.CommandExecutionResult(
                success=True,
                stdout=json.dumps(airflow_connections[3:]),
                parsed_stdout=airflow_connections[3:],
                stderr="",
                return_code=0,
            ),
            command_executor.CommandExecutionResult(
                success=True,
                stdout=json.dumps(airflow_connections[1:]),
                parsed_stdout=airflow_connections[1:],
                stderr="",
                return_code=0,
            ),
            command_executor.CommandExecutionResult(
                success=True,
                stdout=json.dumps(airflow_connections[1:]),
                parsed_stdout=airflow_connections[1:],
                stderr="",
                return_code=0,
            ),
        ]

        state_out = context.run(context.on.start(), state_without_s3)

        assert state_out.unit_status == ops.ActiveStatus()

        for relation in state_out.get_relations("airflow-coordinator"):
            sensitive_secret_id = relation.local_app_data["secret-sensitive-data"]
            sensitive_data = json.loads(
                state_out.get_secret(id=sensitive_secret_id).latest_content["sensitive-data"]
            )
            assert (
                f"connections__git_relation_{git_credentials_relation.id}_connection"
                in sensitive_data
            )
            assert f"connections__git_relation_{git_ssh_relation.id}_connection" in sensitive_data

            config_template = relation.local_app_data.get("config-template", "")
            parsed = configparser.ConfigParser()
            parsed.read_string(config_template)

            assert json.loads(parsed.get("dag_processor", "dag_bundle_config_list")) == [
                {
                    "name": f"git_{relation_id}_dag_bundle",
                    "classpath": "airflow.providers.git.bundles.git.GitDagBundle",
                    "kwargs": {
                        key: value
                        for key, value in {
                            "git_conn_id": f"git_relation_{relation_id}_connection"
                            if connection_info.get("authentication-method")
                            else None,
                            "repo_url": connection_info["repository-url"],
                            "tracking_ref": connection_info.get("tracking-ref")
                            if connection_info.get("tracking-ref")
                            else None,
                            "subdir": connection_info.get("path")
                            if connection_info.get("path")
                            else None,
                            "submodules": False,
                            "prune_dotgit_folder": True,
                        }.items()
                        if value is not None
                    },
                }
                for relation_id, connection_info in {
                    git_unauthenticated_relation.id: git_unauthenticated_relation.remote_app_data,
                    git_credentials_relation.id: git_credentials_relation.remote_app_data,
                    git_ssh_relation.id: git_ssh_relation.remote_app_data,
                }.items()
            ]

        expected_add_airflow_connection_calls = [
            unittest.mock.call(
                "git_default",
                git.GitProviderModel(repository_url="https://github.com"),
            ),
            unittest.mock.call(
                f"git_relation_{git_credentials_relation.id}_connection",
                git.GitProviderModel(
                    **git_credentials_relation.remote_app_data,
                    credentials_personal_access_token="test-token",
                ),
            ),
            unittest.mock.call(
                f"git_relation_{git_ssh_relation.id}_connection",
                git.GitProviderModel(
                    **git_ssh_relation.remote_app_data,
                    ssh_private_key="test-key",
                ),
            ),
        ]

        assert sorted(mock_command_executor["add_airflow_git_connection"].mock_calls) == sorted(
            expected_add_airflow_connection_calls
        )
        mock_command_executor["add_airflow_git_connection"].reset_mock()

        relations_with_removed_git_relation = [
            relation
            for relation in state_out.relations
            if relation.endpoint != constants.GIT_ENDPOINT_NAME
        ]
        relations_with_removed_git_relation.append(git_ssh_relation)

        state_modified = dataclasses.replace(
            state_out,
            relations=relations_with_removed_git_relation,
            containers=[workload_container],
        )

        # note: we're using update_status to trigger reconciler
        # (due to an issue with object_storage charm lib emitting storage_connection_info_changed)
        state_out = context.run(context.on.update_status(), state_modified)

        assert state_out.unit_status == ops.ActiveStatus()

        for relation in state_out.get_relations("airflow-coordinator"):
            sensitive_secret_id = relation.local_app_data["secret-sensitive-data"]
            sensitive_data = json.loads(
                state_out.get_secret(id=sensitive_secret_id).latest_content["sensitive-data"]
            )
            assert (
                f"connections__git_relation_{git_credentials_relation.id}_connection"
                not in sensitive_data
            )
            assert json.loads(
                sensitive_data[f"connections__git_relation_{git_ssh_relation.id}_connection"]
            ) == {
                "conn_type": "git",
                "host": "test-repo-url3",
                "extra": {"private_key": "test-key", "strict_host_key_checking": True},
            }

            config_template = relation.local_app_data.get("config-template", "")
            parsed = configparser.ConfigParser()
            parsed.read_string(config_template)

            assert json.loads(parsed.get("dag_processor", "dag_bundle_config_list")) == [
                {
                    "name": f"git_{git_ssh_relation.id}_dag_bundle",
                    "classpath": "airflow.providers.git.bundles.git.GitDagBundle",
                    "kwargs": {
                        "git_conn_id": f"git_relation_{git_ssh_relation.id}_connection",
                        "repo_url": git_ssh_relation.remote_app_data["repository-url"],
                        "tracking_ref": git_ssh_relation.remote_app_data["tracking-ref"],
                        "subdir": git_ssh_relation.remote_app_data["path"],
                        "submodules": False,
                        "prune_dotgit_folder": True,
                    },
                },
            ]

        mock_command_executor["add_airflow_git_connection"].assert_called_once_with(
            "git_default",
            git.GitProviderModel(repository_url="https://github.com"),
        )
        mock_command_executor["delete_airflow_connection"].mock_calls == [
            unittest.mock.call(f"git_relation_{git_credentials_relation.id}_connection"),
        ]


def test_runtime_secrets_generated_and_stored_in_app_secret(
    context, state, mock_command_executor, workload_container
):
    """Verify runtime secrets are generated and stored in a Juju application secret."""
    with unittest.mock.patch(
        "config_generator.AirflowConfigGenerator.config_template",
        new_callable=unittest.mock.PropertyMock(
            return_value=MOCK_CONFIG_TEMPLATE_WITH_RUNTIME_SECRETS
        ),
    ):
        state_out = context.run(context.on.pebble_ready(workload_container), state)

    peer = state_out.get_relations(constants.PEER_RELATION_NAME)[0]

    # Secret ID stored in peer data, no plaintext fields
    assert constants.AIRFLOW_KEYS_SECRET in peer.local_app_data
    assert "secret_key" not in peer.local_app_data
    assert "jwt_secret" not in peer.local_app_data

    # Verify secret contents have expected lengths
    secret = [
        s for s in state_out.secrets if s.tracked_content and "secret-key" in s.tracked_content
    ][0]
    assert len(secret.tracked_content["secret-key"]) == 64  # token_hex(32)
    assert len(secret.tracked_content["jwt-secret"]) == 64

    # Verify distributed config includes secret fields
    for relation in state_out.get_relations("airflow-coordinator"):
        config_template = relation.local_app_data["config-template"]
        assert "secret_key =" in config_template
        assert "jwt_secret =" in config_template

        sensitive_secret_id = relation.local_app_data["secret-sensitive-data"]
        sensitive_data = json.loads(
            state_out.get_secret(id=sensitive_secret_id).latest_content["sensitive-data"]
        )
        assert sensitive_data["api__secret_key"]
        assert sensitive_data["api_auth__jwt_secret"]


def test_runtime_secrets_reused_across_events(
    context,
    state,
    all_required_relations,
    mock_command_executor,
    workload_container,
    peer_relation,
):
    """Verify the same application secret is reused on subsequent events."""
    with unittest.mock.patch(
        "config_generator.AirflowConfigGenerator.config_template",
        new_callable=unittest.mock.PropertyMock(
            return_value=MOCK_CONFIG_TEMPLATE_WITH_RUNTIME_SECRETS
        ),
    ):
        state_out = context.run(
            context.on.pebble_ready(workload_container),
            state,
        )

    peer = state_out.get_relations(constants.PEER_RELATION_NAME)[0]
    first_secret_id = peer.local_app_data[constants.AIRFLOW_KEYS_SECRET]
    first_secret = [s for s in state_out.secrets if s.id == first_secret_id][0]

    # Run again with existing secret and peer data
    peer_with_secret_id = dataclasses.replace(
        peer_relation,
        local_app_data={
            constants.AIRFLOW_KEYS_SECRET: first_secret_id,
            "db_migration_ran": "true",
        },
    )
    relations = [r for r in all_required_relations if r.endpoint != constants.PEER_RELATION_NAME]
    relations.append(peer_with_secret_id)

    state = dataclasses.replace(state, relations=relations, secrets=[*state.secrets, first_secret])

    with unittest.mock.patch(
        "config_generator.AirflowConfigGenerator.config_template",
        new_callable=unittest.mock.PropertyMock(
            return_value=MOCK_CONFIG_TEMPLATE_WITH_RUNTIME_SECRETS
        ),
    ):
        state_in = dataclasses.replace(
            state, relations=relations, secrets=[*state.secrets, first_secret]
        )
        state_out_2 = context.run(
            context.on.start(),
            state_in,
        )

    peer_2 = state_out_2.get_relations(constants.PEER_RELATION_NAME)[0]
    assert peer_2.local_app_data[constants.AIRFLOW_KEYS_SECRET] == first_secret_id

    # Verify mapped secret values are present in relation sensitive-data secret.
    for relation in state_out_2.get_relations("airflow-coordinator"):
        sensitive_secret_id = relation.local_app_data["secret-sensitive-data"]
        sensitive_data = json.loads(
            state_out_2.get_secret(id=sensitive_secret_id).latest_content["sensitive-data"]
        )
        assert sensitive_data["api__secret_key"]
        assert sensitive_data["api_auth__jwt_secret"]


def test_runtime_secret_created_when_peer_has_no_plaintext_fields(
    context,
    state,
    all_required_relations,
    mock_command_executor,
    workload_container,
    peer_relation,
):
    """Verify runtime secret is created and only secret ID is stored in peer app data."""
    clean_peer = dataclasses.replace(peer_relation, local_app_data={})
    relations = [r for r in all_required_relations if r.endpoint != constants.PEER_RELATION_NAME]
    relations.append(clean_peer)

    state_in = dataclasses.replace(state, relations=relations)

    with unittest.mock.patch(
        "config_generator.AirflowConfigGenerator.config_template",
        new_callable=unittest.mock.PropertyMock(
            return_value=MOCK_CONFIG_TEMPLATE_WITH_RUNTIME_SECRETS
        ),
    ):
        state_out = context.run(
            context.on.pebble_ready(workload_container),
            state_in,
        )

    peer = state_out.get_relations(constants.PEER_RELATION_NAME)[0]

    # No plaintext fields and secret ID present
    assert "secret_key" not in peer.local_app_data
    assert "jwt_secret" not in peer.local_app_data
    assert constants.AIRFLOW_KEYS_SECRET in peer.local_app_data

    # Secret content contains generated values
    secret = [
        s for s in state_out.secrets if s.tracked_content and "secret-key" in s.tracked_content
    ][0]
    assert len(secret.tracked_content["secret-key"]) == 64
    assert len(secret.tracked_content["jwt-secret"]) == 64

    for relation in state_out.get_relations("airflow-coordinator"):
        config_template = relation.local_app_data["config-template"]
        assert "secret_key =" in config_template
        assert "jwt_secret =" in config_template

        sensitive_secret_id = relation.local_app_data["secret-sensitive-data"]
        sensitive_data = json.loads(
            state_out.get_secret(id=sensitive_secret_id).latest_content["sensitive-data"]
        )
        assert sensitive_data["api__secret_key"]
        assert sensitive_data["api_auth__jwt_secret"]


class TestAirflowConfigurability:
    @pytest.mark.parametrize(
        "config_option_values",
        [
            (constants.CORE_MAX_ACTIVE_RUNS_PER_DAG_CONFIG, -1),
            (constants.CORE_MAX_ACTIVE_TASKS_PER_DAG_CONFIG, -1),
            (constants.CORE_PARALLELISM_CONFIG, -1),
            (constants.DAG_PROCESSOR_PARSING_PROCESSES_CONFIG, 0),
            (constants.DAG_PROCESSOR_PARSING_PROCESSES_CONFIG, -1),
            (constants.DATABASE_SQL_ALCHEMY_POOL_SIZE_CONFIG, -1),
            (constants.TRIGGERER_CAPACITY_CONFIG, -1),
            (constants.TRIGGERER_CAPACITY_CONFIG, 0),
        ],
    )
    def test_negative_value_configs(
        self, context, state, mock_command_executor, config_option_values
    ):
        """Ensure negative values integer configs are not accepted."""
        state = dataclasses.replace(
            state,
            config={
                **state.config,
                config_option_values[0]: config_option_values[1],
            },
        )

        state_out = context.run(context.on.config_changed(), state)

        assert state_out.unit_status == ops.BlockedStatus(
            constants.INVALID_CONFIG_MESSAGE.format(config_name=config_option_values[0])
        )

    def test_invalid_timezone_config(self, context, state, mock_command_executor):
        """Ensure invalid timezone configs are not accepted."""
        state = dataclasses.replace(
            state,
            config={
                **state.config,
                constants.CORE_DEFAULT_TIMEZONE_CONFIG: "invalid",
            },
        )

        state_out = context.run(context.on.config_changed(), state)

        assert state_out.unit_status == ops.BlockedStatus(
            constants.INVALID_CONFIG_MESSAGE.format(
                config_name=constants.CORE_DEFAULT_TIMEZONE_CONFIG
            )
        )

    @pytest.mark.parametrize("valid_timezone", ["utc", "system", "America/New_York"])
    def test_valid_configs_update_airflow_cfg(
        self, context, state, mock_command_executor, valid_timezone
    ):
        """Ensure properly specified configs are accepted."""
        airflow_configs = {
            constants.CORE_DEFAULT_TIMEZONE_CONFIG: valid_timezone,
            constants.CORE_MAX_ACTIVE_RUNS_PER_DAG_CONFIG: 6,
            constants.CORE_MAX_ACTIVE_TASKS_PER_DAG_CONFIG: 6,
            constants.CORE_PARALLELISM_CONFIG: 6,
            constants.DAG_PROCESSOR_PARSING_PROCESSES_CONFIG: 6,
            constants.DATABASE_SQL_ALCHEMY_POOL_SIZE_CONFIG: 6,
            constants.TRIGGERER_CAPACITY_CONFIG: 6,
        }
        state = dataclasses.replace(
            state,
            config={
                **state.config,
                **airflow_configs,
            },
        )

        state_out = context.run(context.on.config_changed(), state)

        assert state_out.unit_status == ops.ActiveStatus()

        for relation in state_out.get_relations("airflow-coordinator"):
            config_template = relation.local_app_data.get("config-template", "")
            parsed = configparser.ConfigParser()
            parsed.read_string(config_template)

            # Ensure config options propagate to airflow.cfg
            assert parsed["core"]["default_timezone"] == valid_timezone
            assert parsed["core"]["max_active_runs_per_dag"] == "6"
            assert parsed["core"]["max_active_tasks_per_dag"] == "6"
            assert parsed["core"]["parallelism"] == "6"

            assert parsed["dag_processor"]["parsing_processes"] == "6"

            assert parsed["database"]["sql_alchemy_pool_size"] == "6"

            assert parsed["triggerer"]["capacity"] == "6"

            # Ensure configs with updated default propagate to airflow.cfg
            assert parsed["api"]["enable_swagger_ui"] == "False"

            assert parsed["core"]["dagbag_import_error_tracebacks"] == "False"
            assert parsed["core"]["check_migrations"] == "False"
            assert parsed["core"]["load_examples"] == "False"

            assert parsed["scheduler"]["enable_healthcheck"] == "True"


class TestKubernetesExecutorConfig:
    def test_kubernetes_executor_config_returns_none_without_relation(
        self, context, state, mock_command_executor
    ):
        """Verify _kubernetes_executor_config returns None when relation is absent."""
        with context(context.on.start(), state) as manager:
            charm = manager.charm
            assert charm._kubernetes_executor_config is None

    def test_kubernetes_executor_config_returns_none_when_relation_empty(
        self,
        context,
        state,
        all_required_relations,
        kubernetes_executor_config_relation_empty,
        mock_command_executor,
    ):
        """Verify _kubernetes_executor_config returns None when relation has no data yet."""
        all_required_relations.append(kubernetes_executor_config_relation_empty)

        state = dataclasses.replace(state, relations=all_required_relations)

        with context(context.on.start(), state) as manager:
            charm = manager.charm
            assert charm._kubernetes_executor_config is None

    def test_kubernetes_executor_config_merges_into_distributed_template(
        self, context, state, mock_command_executor
    ):
        """Verify executor config sections are merged into the distributed config template."""
        with (
            unittest.mock.patch(
                "config_generator.AirflowConfigGenerator.config_template",
                new_callable=unittest.mock.PropertyMock(
                    return_value="[core]\nexecutor = {{ executor | default('LocalExecutor') }}\n"
                ),
            ),
            unittest.mock.patch.object(
                AirflowCoordinatorK8SOperatorCharm,
                "_kubernetes_executor_config",
                new_callable=unittest.mock.PropertyMock(
                    return_value=MOCK_KUBERNETES_EXECUTOR_CONFIG
                ),
            ),
        ):
            state_out = context.run(context.on.start(), state)

        assert state_out.unit_status == ops.ActiveStatus()

        for relation in state_out.get_relations("airflow-coordinator"):
            config_template = relation.local_app_data.get("config-template", "")
            parsed = configparser.ConfigParser()
            parsed.read_string(config_template)
            assert parsed["core"]["executor"] == "KubernetesExecutor"
            assert parsed["kubernetes_executor"]["namespace"] == "airflow-ns"
            assert parsed["kubernetes_executor"]["base_image"] == "airflow:latest"

    def test_kubernetes_executor_pod_spec_returns_none_without_relation(
        self, context, state, mock_command_executor
    ):
        """Verify _kubernetes_executor_pod_spec returns None when relation is absent."""
        with context(context.on.start(), state) as manager:
            charm = manager.charm
            assert charm._kubernetes_executor_pod_spec is None

    def test_kubernetes_executor_pod_spec_distributed_to_core_charms(
        self, context, state, mock_command_executor
    ):
        """Verify the pod spec template is distributed to core charms."""
        with (
            unittest.mock.patch(
                "config_generator.AirflowConfigGenerator.config_template",
                new_callable=unittest.mock.PropertyMock(
                    return_value="[core]\nexecutor = {{ executor | default('LocalExecutor') }}\n"
                ),
            ),
            unittest.mock.patch.object(
                AirflowCoordinatorK8SOperatorCharm,
                "_kubernetes_executor_config",
                new_callable=unittest.mock.PropertyMock(
                    return_value=MOCK_KUBERNETES_EXECUTOR_CONFIG
                ),
            ),
            unittest.mock.patch.object(
                AirflowCoordinatorK8SOperatorCharm,
                "_kubernetes_executor_pod_spec",
                new_callable=unittest.mock.PropertyMock(
                    return_value=MOCK_KUBERNETES_EXECUTOR_POD_SPEC
                ),
            ),
        ):
            state_out = context.run(context.on.start(), state)

        for relation in state_out.get_relations("airflow-coordinator"):
            assert (
                relation.local_app_data.get("kubernetes-executor-pod-spec")
                == MOCK_KUBERNETES_EXECUTOR_POD_SPEC
            )

    def test_default_executor_is_local_without_kubernetes_executor_relation(
        self, context, state, mock_command_executor
    ):
        """Verify executor defaults to LocalExecutor when no executor relation exists."""
        with unittest.mock.patch(
            "config_generator.AirflowConfigGenerator.config_template",
            new_callable=unittest.mock.PropertyMock(
                return_value="[core]\nexecutor = {{ executor | default('LocalExecutor') }}\n"
            ),
        ):
            state_out = context.run(context.on.start(), state)

        for relation in state_out.get_relations("airflow-coordinator"):
            config_template = relation.local_app_data.get("config-template", "")
            assert "executor = KubernetesExecutor" not in config_template


def test_base_url_uses_ingress_path_when_available(
    context,
    state,
    all_required_relations,
    airflow_api_server_requires_relation,
    mock_command_executor,
):
    """Verify base_url appends ingress path when api-server shares one."""
    ingress_relation = dataclasses.replace(
        airflow_api_server_requires_relation,
        remote_app_data={
            "host": "test-host",
            "port": "test-port",
            "ingress_path": "test-airflow-api-server-k8s",
        },
    )
    all_required_relations.remove(airflow_api_server_requires_relation)
    all_required_relations.append(ingress_relation)

    state = dataclasses.replace(state, relations=all_required_relations)

    state_out = context.run(context.on.start(), state)
    assert state_out.unit_status == ops.ActiveStatus()

    for relation in state_out.get_relations("airflow-coordinator"):
        config_template = relation.local_app_data.get("config-template", "")
        assert "http://test-host:test-port/test-airflow-api-server-k8s" in config_template


def test_base_url_falls_back_to_internal_url_without_ingress(
    context,
    state,
    mock_command_executor,
):
    """Verify base_url uses internal host:port when no ingress path."""
    state_out = context.run(context.on.start(), state)
    assert state_out.unit_status == ops.ActiveStatus()

    for relation in state_out.get_relations("airflow-coordinator"):
        config_template = relation.local_app_data.get("config-template", "")
        assert "http://test-host:test-port" in config_template


def test_base_url_uses_ingress_url_when_available(
    context,
    state,
    all_required_relations,
    airflow_api_server_requires_relation,
    mock_command_executor,
):
    """Verify base_url uses the external ingress_url (subdomain routing).

    When the api-server shares a full ingress_url it must be used instead of
    the internal host/port, and any trailing slash (which Traefik always adds
    in subdomain mode) must be stripped.
    """
    ingress_relation = dataclasses.replace(
        airflow_api_server_requires_relation,
        remote_app_data={
            "host": "test-host",
            "port": "test-port",
            "ingress_url": "https://airflow.example.com/",
        },
    )
    all_required_relations.remove(airflow_api_server_requires_relation)
    all_required_relations.append(ingress_relation)

    state = dataclasses.replace(state, relations=all_required_relations)

    state_out = context.run(context.on.start(), state)
    assert state_out.unit_status == ops.ActiveStatus()

    for relation in state_out.get_relations("airflow-coordinator"):
        config_template = relation.local_app_data.get("config-template", "")
        assert "base_url = https://airflow.example.com\n" in config_template
        assert "https://airflow.example.com/" not in config_template
        assert "base_url = http://test-host:test-port" not in config_template


def test_base_url_prefers_ingress_url_over_ingress_path(
    context,
    state,
    all_required_relations,
    airflow_api_server_requires_relation,
    mock_command_executor,
):
    """Verify ingress_url wins when both ingress_url and ingress_path are set."""
    ingress_relation = dataclasses.replace(
        airflow_api_server_requires_relation,
        remote_app_data={
            "host": "test-host",
            "port": "test-port",
            "ingress_path": "test-airflow-api-server-k8s",
            "ingress_url": "https://airflow.example.com/",
        },
    )
    all_required_relations.remove(airflow_api_server_requires_relation)
    all_required_relations.append(ingress_relation)

    state = dataclasses.replace(state, relations=all_required_relations)

    state_out = context.run(context.on.start(), state)
    assert state_out.unit_status == ops.ActiveStatus()

    for relation in state_out.get_relations("airflow-coordinator"):
        config_template = relation.local_app_data.get("config-template", "")
        assert "base_url = https://airflow.example.com\n" in config_template
        assert "base_url = http://test-host:test-port" not in config_template


def test_base_url_falls_back_after_ingress_url_removed(
    context,
    state,
    all_required_relations,
    airflow_api_server_requires_relation,
    mock_command_executor,
):
    """Verify base_url reverts to internal host:port once ingress_url is gone.

    Simulates removing the ingress relation after an external URL had been
    configured: the regenerated base_url must fall back to the internal host
    and port instead of retaining the previous external URL.
    """
    external_relation = dataclasses.replace(
        airflow_api_server_requires_relation,
        remote_app_data={
            "host": "test-host",
            "port": "test-port",
            "ingress_url": "https://airflow.example.com/",
        },
    )
    all_required_relations.remove(airflow_api_server_requires_relation)
    all_required_relations.append(external_relation)
    state = dataclasses.replace(state, relations=all_required_relations)

    state_out = context.run(context.on.start(), state)
    for relation in state_out.get_relations("airflow-coordinator"):
        config_template = relation.local_app_data.get("config-template", "")
        assert "base_url = https://airflow.example.com\n" in config_template

    internal_relation = dataclasses.replace(
        external_relation,
        remote_app_data={
            "host": "test-host",
            "port": "test-port",
        },
    )
    all_required_relations.remove(external_relation)
    all_required_relations.append(internal_relation)
    state = dataclasses.replace(state, relations=all_required_relations)

    state_out = context.run(context.on.start(), state)
    assert state_out.unit_status == ops.ActiveStatus()

    for relation in state_out.get_relations("airflow-coordinator"):
        config_template = relation.local_app_data.get("config-template", "")
        assert "base_url = http://test-host:test-port\n" in config_template
        assert "airflow.example.com" not in config_template


@pytest.mark.parametrize(
    ("ingress_data", "expected_base_url", "expected_execution_url"),
    [
        pytest.param(
            {},
            "http://test-host:test-port",
            "http://test-host:test-port/execution/",
            id="no_ingress",
        ),
        pytest.param(
            {"ingress_path": "model-api"},
            "http://test-host:test-port/model-api",
            "http://test-host:test-port/model-api/execution/",
            id="ingress_path",
        ),
        pytest.param(
            {"ingress_url": "https://airflow.example.com/"},
            "https://airflow.example.com",
            "http://test-host:test-port/execution/",
            id="ingress_url_subdomain",
        ),
        pytest.param(
            {"ingress_path": "model-api", "ingress_url": "https://10.0.0.1/model-api/"},
            "https://10.0.0.1/model-api",
            "http://test-host:test-port/model-api/execution/",
            id="ingress_url_and_path",
        ),
    ],
)
def test_execution_api_server_url_uses_internal_address(
    context,
    state,
    all_required_relations,
    airflow_api_server_requires_relation,
    mock_command_executor,
    ingress_data,
    expected_base_url,
    expected_execution_url,
):
    """Task workers reach the execution API in-cluster, never through the external ingress.

    The external ingress certificate may not be trusted by task processes or pods, so only
    [api] base_url follows the ingress; the execution API URL uses the internal service.
    """
    relation = dataclasses.replace(
        airflow_api_server_requires_relation,
        remote_app_data={"host": "test-host", "port": "test-port", **ingress_data},
    )
    all_required_relations.remove(airflow_api_server_requires_relation)
    all_required_relations.append(relation)
    state = dataclasses.replace(state, relations=all_required_relations)

    state_out = context.run(context.on.start(), state)
    assert state_out.unit_status == ops.ActiveStatus()

    for core_relation in state_out.get_relations("airflow-coordinator"):
        parsed = configparser.RawConfigParser()
        parsed.read_string(core_relation.local_app_data["config-template"])
        assert parsed.get("api", "base_url") == expected_base_url
        assert parsed.get("core", "execution_api_server_url") == expected_execution_url


@pytest.mark.parametrize(
    "ingress_data",
    [
        pytest.param({"ingress_path": "model-api"}, id="ingress_path"),
        pytest.param(
            {"ingress_path": "model-api", "ingress_url": "https://10.0.0.1/model-api/"},
            id="ingress_url_and_path",
        ),
    ],
)
def test_execution_api_server_url_drops_path_after_ingress_removed(
    context,
    state,
    all_required_relations,
    airflow_api_server_requires_relation,
    mock_command_executor,
    ingress_data,
):
    """Removing path-based ingress drops the path prefix from the execution API URL."""

    def run_with(remote_app_data):
        relation = dataclasses.replace(
            airflow_api_server_requires_relation, remote_app_data=remote_app_data
        )
        relations = [
            relation if r is airflow_api_server_requires_relation else r
            for r in all_required_relations
        ]
        state_out = context.run(
            context.on.start(), dataclasses.replace(state, relations=relations)
        )
        assert state_out.unit_status == ops.ActiveStatus()
        urls = set()
        for core_relation in state_out.get_relations("airflow-coordinator"):
            parsed = configparser.RawConfigParser()
            parsed.read_string(core_relation.local_app_data["config-template"])
            urls.add(parsed.get("core", "execution_api_server_url"))
        assert len(urls) == 1
        return urls.pop()

    internal = {"host": "test-host", "port": "test-port"}
    assert run_with({**internal, **ingress_data}) == (
        "http://test-host:test-port/model-api/execution/"
    )
    assert run_with(internal) == "http://test-host:test-port/execution/"


class TestPebbleLayer:
    def test_pebble_layer_structure(
        self, context, state, mock_command_executor, workload_container
    ):
        with context(context.on.start(), state) as manager:
            charm = manager.charm
            layer = charm._airflow_coordinator_layer

        assert "services" in layer
        assert "airflow" in layer["services"]
        assert layer["services"]["airflow"]["override"] == "merge"
        assert layer["services"]["airflow"]["startup"] == "disabled"

    def test_pebble_layer_disables_health_check(
        self, context, state, mock_command_executor, workload_container
    ):
        with context(context.on.start(), state) as manager:
            charm = manager.charm
            layer = charm._airflow_coordinator_layer

        assert "checks" in layer
        assert "airflow-running" in layer["checks"]
        assert layer["checks"]["airflow-running"]["override"] == "replace"
        assert layer["checks"]["airflow-running"]["exec"]["command"] == "/bin/true"


class TestSparkServiceAccount:
    def test_spark_service_account_data_returns_none_without_relation(
        self, context, state, mock_command_executor, workload_container
    ):
        with context(context.on.start(), state) as manager:
            charm = manager.charm
            assert charm._spark_service_account_data is None

    def test_spark_service_account_data_returns_dict_with_relation_data(
        self, context, state, mock_command_executor, workload_container
    ):
        """_spark_service_account_data parses 'namespace:username' into a dict."""
        with unittest.mock.patch.object(
            spark_service_account.SparkServiceAccountRequirer,
            "fetch_relation_field",
            return_value="airflow-spark:spark",
        ):
            spark_relation = ops.testing.Relation(constants.SPARK_SERVICE_ACCOUNT_RELATION_NAME)
            state_with_spark = dataclasses.replace(
                state,
                relations=list(state.relations) + [spark_relation],
            )
            with context(context.on.start(), state_with_spark) as manager:
                charm = manager.charm
                result = charm._spark_service_account_data

        assert result == {"spark_namespace": "airflow-spark", "spark_username": "spark"}

    def test_spark_service_account_data_returns_none_when_field_empty(
        self, context, state, mock_command_executor, workload_container
    ):
        """_spark_service_account_data returns None when the relation field is empty."""
        with unittest.mock.patch.object(
            spark_service_account.SparkServiceAccountRequirer,
            "fetch_relation_field",
            return_value=None,
        ):
            spark_relation = ops.testing.Relation(constants.SPARK_SERVICE_ACCOUNT_RELATION_NAME)
            state_with_spark = dataclasses.replace(
                state,
                relations=list(state.relations) + [spark_relation],
            )
            with context(context.on.start(), state_with_spark) as manager:
                charm = manager.charm
                result = charm._spark_service_account_data

        assert result is None


class TestSendOtlp:
    def test_otlp_endpoint_returns_none_without_relation(
        self, context, state, mock_command_executor, workload_container
    ):
        """Verify _otlp_endpoint returns None and charm is Active when send-otlp is absent."""
        with context(context.on.start(), state) as manager:
            state_out = manager.run()
            assert manager.charm._otlp_endpoint is None

        assert state_out.unit_status == ops.ActiveStatus()

        for relation in state_out.get_relations(constants.AIRFLOW_COORDINATOR_RELATION_NAME):
            assert "otlp-endpoint" not in relation.local_app_data
            parsed = configparser.RawConfigParser()
            parsed.read_string(relation.local_app_data["config-template"])
            assert not parsed.has_section("metrics")
            assert not parsed.has_section("traces")

    def test_otlp_endpoint_returns_http_endpoint_and_publishes_databag(
        self, context, state, mock_command_executor, workload_container
    ):
        """Verify _otlp_endpoint selects HTTP, renders OTel config, and sets otlp-endpoint."""
        send_otlp_relation = ops.testing.Relation(
            constants.SEND_OTLP_RELATION_NAME,
            remote_app_data={
                "endpoints": json.dumps(
                    [
                        {
                            "protocol": "grpc",
                            "endpoint": "1.2.3.4:4317",
                            "telemetries": ["logs", "metrics", "traces"],
                            "insecure": True,
                        },
                        {
                            "protocol": "http",
                            "endpoint": "http://1.2.3.4:4318",
                            "telemetries": ["logs", "metrics", "traces"],
                            "insecure": True,
                        },
                    ]
                ),
            },
        )
        state_with_otlp = dataclasses.replace(
            state,
            relations=[*state.relations, send_otlp_relation],
        )

        with context(context.on.relation_changed(send_otlp_relation), state_with_otlp) as manager:
            state_out = manager.run()
            assert manager.charm._otlp_endpoint == "http://1.2.3.4:4318"

        assert state_out.unit_status == ops.ActiveStatus()
        otlp_relation_out = state_out.get_relation(send_otlp_relation.id)
        assert "metadata" in otlp_relation_out.local_app_data
        assert "rules" in otlp_relation_out.local_app_data

        expected_otel_section = {
            "otel_on": "True",
            "otel_host": "1.2.3.4",
            "otel_port": "4318",
            "otel_service": "{{ otel_service | default('airflow') }}",
            "otel_ssl_active": "False",
        }
        for relation in state_out.get_relations(constants.AIRFLOW_COORDINATOR_RELATION_NAME):
            assert relation.local_app_data.get("otlp-endpoint") == "http://1.2.3.4:4318"
            parsed = configparser.RawConfigParser()
            parsed.read_string(relation.local_app_data["config-template"])
            assert dict(parsed.items("metrics")) == expected_otel_section
            assert dict(parsed.items("traces")) == expected_otel_section

        coordinator_fs = state_out.get_container(constants.WORKLOAD_CONTAINER_NAME).get_filesystem(
            context
        )
        coordinator_cfg_text = (
            coordinator_fs / constants.AIRFLOW_CONFIG_PATH.lstrip("/")
        ).read_text()
        coordinator_parsed = configparser.RawConfigParser()
        coordinator_parsed.read_string(coordinator_cfg_text)
        assert coordinator_parsed.get("metrics", "otel_service") == "airflow-coordinator-k8s"
        assert coordinator_parsed.get("traces", "otel_service") == "airflow-coordinator-k8s"

    def test_otlp_endpoint_defaults_port_to_4318_when_omitted(
        self, context, state, mock_command_executor, workload_container
    ):
        """Verify telemetry_config falls back to port 4318 when the endpoint URL omits a port."""
        send_otlp_relation = ops.testing.Relation(
            constants.SEND_OTLP_RELATION_NAME,
            remote_app_data={
                "endpoints": json.dumps(
                    [
                        {
                            "protocol": "http",
                            "endpoint": "http://otelcol.airflow.svc.cluster.local",
                            "telemetries": ["logs", "metrics", "traces"],
                            "insecure": True,
                        },
                    ]
                ),
            },
        )
        state_with_otlp = dataclasses.replace(
            state,
            relations=[*state.relations, send_otlp_relation],
        )

        state_out = context.run(context.on.relation_changed(send_otlp_relation), state_with_otlp)
        assert state_out.unit_status == ops.ActiveStatus()

        for relation in state_out.get_relations(constants.AIRFLOW_COORDINATOR_RELATION_NAME):
            parsed = configparser.RawConfigParser()
            parsed.read_string(relation.local_app_data["config-template"])
            assert parsed.get("metrics", "otel_host") == "otelcol.airflow.svc.cluster.local"
            assert parsed.get("metrics", "otel_port") == "4318"
            assert parsed.get("traces", "otel_host") == "otelcol.airflow.svc.cluster.local"
            assert parsed.get("traces", "otel_port") == "4318"

    def test_https_otlp_endpoint_sets_otel_ssl_active_true(
        self, context, state, mock_command_executor, workload_container
    ):
        """Verify an https:// OTLP endpoint sets otel_ssl_active = True."""
        send_otlp_relation = ops.testing.Relation(
            constants.SEND_OTLP_RELATION_NAME,
            remote_app_data={
                "endpoints": json.dumps(
                    [
                        {
                            "protocol": "http",
                            "endpoint": "https://otelcol.airflow.svc.cluster.local:4318",
                            "telemetries": ["logs", "metrics", "traces"],
                            "insecure": False,
                        },
                    ]
                ),
            },
        )
        state_with_otlp = dataclasses.replace(
            state,
            relations=[*state.relations, send_otlp_relation],
        )

        state_out = context.run(context.on.relation_changed(send_otlp_relation), state_with_otlp)
        assert state_out.unit_status == ops.ActiveStatus()

        for relation in state_out.get_relations(constants.AIRFLOW_COORDINATOR_RELATION_NAME):
            parsed = configparser.RawConfigParser()
            parsed.read_string(relation.local_app_data["config-template"])
            assert parsed.get("metrics", "otel_ssl_active") == "True"
            assert parsed.get("traces", "otel_ssl_active") == "True"

    @pytest.mark.parametrize(
        "malformed_endpoint",
        [
            "http://otelcol:invalid",
            "http://otelcol:99999",
            "http://[::1",
            "otelcol:4318",
            "http://:4318",
        ],
    )
    def test_malformed_otlp_endpoint_is_ignored_without_failing_reconcile(
        self, context, state, mock_command_executor, workload_container, malformed_endpoint
    ):
        """Verify malformed OTLP endpoints are caught and omitted without failing reconcile."""
        send_otlp_relation = ops.testing.Relation(
            constants.SEND_OTLP_RELATION_NAME,
            remote_app_data={
                "endpoints": json.dumps(
                    [
                        {
                            "protocol": "http",
                            "endpoint": malformed_endpoint,
                            "telemetries": ["logs", "metrics", "traces"],
                            "insecure": True,
                        },
                    ]
                ),
            },
        )
        state_with_otlp = dataclasses.replace(
            state,
            relations=[*state.relations, send_otlp_relation],
        )

        with context(context.on.relation_changed(send_otlp_relation), state_with_otlp) as manager:
            state_out = manager.run()
            assert manager.charm._otlp_endpoint is None

        assert state_out.unit_status == ops.ActiveStatus()

        for relation in state_out.get_relations(constants.AIRFLOW_COORDINATOR_RELATION_NAME):
            assert "otlp-endpoint" not in relation.local_app_data
            parsed = configparser.RawConfigParser()
            parsed.read_string(relation.local_app_data["config-template"])
            assert not parsed.has_section("metrics")
            assert not parsed.has_section("traces")

    def test_otlp_endpoint_updated_in_place_on_relation_changed(
        self, context, state, mock_command_executor, workload_container
    ):
        """Verify an endpoint change on an active send-otlp relation updates host and port."""
        initial_otlp_relation = ops.testing.Relation(
            constants.SEND_OTLP_RELATION_NAME,
            remote_app_data={
                "endpoints": json.dumps(
                    [
                        {
                            "protocol": "http",
                            "endpoint": "http://10.0.0.1:4318",
                            "telemetries": ["logs", "metrics", "traces"],
                            "insecure": True,
                        },
                    ]
                ),
            },
        )
        state_initial = dataclasses.replace(
            state,
            relations=[*state.relations, initial_otlp_relation],
        )

        with context(context.on.relation_changed(initial_otlp_relation), state_initial) as manager:
            state_after_first = manager.run()
            assert manager.charm._otlp_endpoint == "http://10.0.0.1:4318"

        for relation in state_after_first.get_relations(
            constants.AIRFLOW_COORDINATOR_RELATION_NAME
        ):
            assert relation.local_app_data.get("otlp-endpoint") == "http://10.0.0.1:4318"
            parsed = configparser.RawConfigParser()
            parsed.read_string(relation.local_app_data["config-template"])
            assert parsed.get("metrics", "otel_host") == "10.0.0.1"
            assert parsed.get("metrics", "otel_port") == "4318"
            assert parsed.get("traces", "otel_host") == "10.0.0.1"
            assert parsed.get("traces", "otel_port") == "4318"

        # Update the endpoint in-place on the same active send-otlp relation.
        existing_otlp_rel = state_after_first.get_relation(initial_otlp_relation.id)
        updated_otlp_relation = dataclasses.replace(
            existing_otlp_rel,
            remote_app_data={
                "endpoints": json.dumps(
                    [
                        {
                            "protocol": "http",
                            "endpoint": "http://10.0.0.2:4319",
                            "telemetries": ["logs", "metrics", "traces"],
                            "insecure": True,
                        },
                    ]
                ),
            },
        )
        relations_with_updated_otlp = [
            updated_otlp_relation if r.id == initial_otlp_relation.id else r
            for r in state_after_first.relations
        ]
        state_updated = dataclasses.replace(
            state_after_first,
            relations=relations_with_updated_otlp,
            containers=[workload_container],
        )

        with context(context.on.relation_changed(updated_otlp_relation), state_updated) as manager:
            state_out = manager.run()
            assert manager.charm._otlp_endpoint == "http://10.0.0.2:4319"

        assert state_out.unit_status == ops.ActiveStatus()
        for relation in state_out.get_relations(constants.AIRFLOW_COORDINATOR_RELATION_NAME):
            assert relation.local_app_data.get("otlp-endpoint") == "http://10.0.0.2:4319"
            parsed = configparser.RawConfigParser()
            parsed.read_string(relation.local_app_data["config-template"])
            assert parsed.get("metrics", "otel_host") == "10.0.0.2"
            assert parsed.get("metrics", "otel_port") == "4319"
            assert parsed.get("traces", "otel_host") == "10.0.0.2"
            assert parsed.get("traces", "otel_port") == "4319"

        coordinator_fs = state_out.get_container(constants.WORKLOAD_CONTAINER_NAME).get_filesystem(
            context
        )
        coordinator_cfg_text = (
            coordinator_fs / constants.AIRFLOW_CONFIG_PATH.lstrip("/")
        ).read_text()
        coordinator_parsed = configparser.RawConfigParser()
        coordinator_parsed.read_string(coordinator_cfg_text)
        assert coordinator_parsed.get("metrics", "otel_host") == "10.0.0.2"
        assert coordinator_parsed.get("metrics", "otel_port") == "4319"
        assert coordinator_parsed.get("traces", "otel_host") == "10.0.0.2"
        assert coordinator_parsed.get("traces", "otel_port") == "4319"

    def test_otlp_endpoint_returns_none_when_relation_broken(
        self, context, state, mock_command_executor, workload_container
    ):
        """Verify breaking send-otlp removes [metrics]/[traces] and clears otlp-endpoint."""
        send_otlp_relation = ops.testing.Relation(
            constants.SEND_OTLP_RELATION_NAME,
            remote_app_data={
                "endpoints": json.dumps(
                    [
                        {
                            "protocol": "grpc",
                            "endpoint": "1.2.3.4:4317",
                            "telemetries": ["logs", "metrics", "traces"],
                            "insecure": True,
                        },
                        {
                            "protocol": "http",
                            "endpoint": "http://1.2.3.4:4318",
                            "telemetries": ["logs", "metrics", "traces"],
                            "insecure": True,
                        },
                    ]
                ),
            },
        )
        state_with_otlp = dataclasses.replace(
            state,
            relations=[*state.relations, send_otlp_relation],
        )
        state_after_changed = dataclasses.replace(
            context.run(context.on.relation_changed(send_otlp_relation), state_with_otlp),
            containers=[workload_container],
        )
        send_otlp_after_changed = state_after_changed.get_relation(send_otlp_relation.id)

        with context(
            context.on.relation_broken(send_otlp_after_changed), state_after_changed
        ) as manager:
            state_out = manager.run()
            assert manager.charm._otlp_endpoint is None

        assert state_out.unit_status == ops.ActiveStatus()
        for relation in state_out.get_relations(constants.AIRFLOW_COORDINATOR_RELATION_NAME):
            assert "otlp-endpoint" not in relation.local_app_data
            parsed = configparser.RawConfigParser()
            parsed.read_string(relation.local_app_data["config-template"])
            assert not parsed.has_section("metrics")
            assert not parsed.has_section("traces")

    def test_otlp_publishes_databag_when_charm_waiting_or_blocked(
        self, context, state, mock_command_executor, workload_container
    ):
        """Verify publish() runs even when _perform_checks raises (container not ready)."""
        container_not_ready = dataclasses.replace(workload_container, can_connect=False)
        send_otlp_relation = ops.testing.Relation(
            constants.SEND_OTLP_RELATION_NAME,
            remote_app_data={},
        )
        state_not_ready = dataclasses.replace(
            state,
            relations=[*state.relations, send_otlp_relation],
            containers=[container_not_ready],
        )

        state_out = context.run(context.on.relation_changed(send_otlp_relation), state_not_ready)

        assert state_out.unit_status == ops.WaitingStatus(constants.WAITING_FOR_CONTAINER_MESSAGE)
        otlp_relation_out = state_out.get_relation(send_otlp_relation.id)
        assert "metadata" in otlp_relation_out.local_app_data
        assert "rules" in otlp_relation_out.local_app_data

    def test_otlp_publishes_prometheus_and_loki_alert_rules(
        self, context, state, mock_command_executor, workload_container
    ):
        """Verify default PromQL and LogQL alert rules are loaded, scoped, and published."""
        send_otlp_relation = ops.testing.Relation(
            "send-otlp",
            remote_app_data={},
        )
        state_with_otlp = dataclasses.replace(
            state,
            relations=[*state.relations, send_otlp_relation],
        )

        state_out = context.run(context.on.relation_changed(send_otlp_relation), state_with_otlp)

        assert state_out.unit_status == ops.ActiveStatus()
        otlp_relation_out = state_out.get_relation(send_otlp_relation.id)
        decompressed_rules = json.loads(
            cosl.LZMABase64.decompress(otlp_relation_out.local_app_data["rules"])
        )

        promql_rules_by_name = {
            rule["alert"]: rule
            for group in decompressed_rules["promql"]["groups"]
            for rule in group["rules"]
        }
        expected_promql_alerts = {
            "ApacheAirflowStarvingPoolTasks": (
                "airflow_pool_starving_tasks",
                'juju_charm="airflow-scheduler-k8s"',
                "5m",
            ),
            "ApacheAirflowDAGScheduleDelayCritical": (
                "airflow_dagrun_schedule_delay",
                'juju_charm="airflow-scheduler-k8s"',
                "1m",
            ),
            "ApacheAirflowDAGFailures": (
                "count_over_time(airflow_dagrun_duration_failed",
                'juju_charm="airflow-scheduler-k8s"',
                "1m",
            ),
            "AirflowSchedulerUnhealthy": (
                "airflow_scheduler_heartbeat",
                'juju_charm="airflow-scheduler-k8s"',
                "5m",
            ),
            "AirflowDAGProcessorUnhealthy": (
                "airflow_dag_processor_heartbeat",
                'juju_charm="airflow-dag-processor-k8s"',
                "5m",
            ),
            "AirflowTriggererUnhealthy": (
                "airflow_triggerer_heartbeat",
                'juju_charm="airflow-triggerer-k8s"',
                "5m",
            ),
        }
        for alert_name, (metric_name, charm_matcher, duration) in expected_promql_alerts.items():
            assert alert_name in promql_rules_by_name
            rule = promql_rules_by_name[alert_name]
            assert rule["for"] == duration
            expected_severity = (
                "warning" if alert_name == "ApacheAirflowDAGFailures" else "critical"
            )
            assert rule["labels"]["severity"] == expected_severity
            assert rule["labels"]["juju_model"] == state_out.model.name
            assert rule["labels"]["juju_model_uuid"] == state_out.model.uuid
            assert rule["labels"]["juju_application"] == "airflow-coordinator-k8s"
            expr = rule["expr"]
            assert metric_name in expr
            assert 'juju_model=~".*"' in expr
            assert 'juju_model_uuid=~".*"' in expr
            assert 'juju_application=~".*"' in expr
            assert "target_info{" in expr
            assert charm_matcher in expr
            # Explicit juju_application matcher prevents cos-tool from injecting
            # juju_application="airflow-coordinator-k8s" when rules are processed by otelcol.
            assert 'juju_application=~".+"' in expr

        for heartbeat_alert in (
            "AirflowSchedulerUnhealthy",
            "AirflowDAGProcessorUnhealthy",
            "AirflowTriggererUnhealthy",
        ):
            assert "absent_over_time((" in promql_rules_by_name[heartbeat_alert]["expr"]
            assert "[5m:1m])" in promql_rules_by_name[heartbeat_alert]["expr"]

        logql_rules_by_name = {
            rule["alert"]: rule
            for group in decompressed_rules["logql"]["groups"]
            for rule in group["rules"]
        }
        assert "HighErrorLogRate" in logql_rules_by_name
        loki_rule = logql_rules_by_name["HighErrorLogRate"]
        assert loki_rule["for"] == "5m"
        assert loki_rule["labels"]["severity"] == "critical"
        assert loki_rule["labels"]["juju_model"] == state_out.model.name
        assert loki_rule["labels"]["juju_model_uuid"] == state_out.model.uuid
        assert loki_rule["labels"]["juju_application"] == "airflow-coordinator-k8s"
        loki_expr = loki_rule["expr"]
        assert 'juju_charm=~"airflow-(scheduler|dag-processor|triggerer|api-server)-k8s"' in (
            loki_expr
        )
        assert 'juju_application=~".+"' in loki_expr
        assert 'job!="charm-logs"' in loki_expr
        assert '| detected_level="error"' in loki_expr

    def test_otlp_rules_not_published_on_non_leader(
        self, context, state, mock_command_executor, workload_container
    ):
        """Verify non-leader unit does not write rules or metadata to send-otlp app databag."""
        send_otlp_relation = ops.testing.Relation(
            "send-otlp",
            remote_app_data={},
        )
        state_non_leader = dataclasses.replace(
            state,
            leader=False,
            relations=[*state.relations, send_otlp_relation],
        )

        state_out = context.run(context.on.relation_changed(send_otlp_relation), state_non_leader)

        otlp_relation_out = state_out.get_relation(send_otlp_relation.id)
        assert "metadata" not in otlp_relation_out.local_app_data
        assert "rules" not in otlp_relation_out.local_app_data


class TestGrafanaDashboards:
    def test_grafana_dashboards_absent(
        self, context, state, mock_command_executor, workload_container
    ):
        """Verify charm is Active when grafana-dashboards relation is absent."""
        state_out = context.run(context.on.start(), state)

        assert state_out.unit_status == ops.ActiveStatus()

    def test_grafana_dashboards_published_when_related(
        self, context, state, mock_command_executor, workload_container
    ):
        """Verify dashboard template is compressed and published in application databag."""
        state_active = dataclasses.replace(
            context.run(context.on.start(), state),
            containers=[workload_container],
        )
        grafana_relation = ops.testing.Relation("grafana-dashboards")
        state_with_grafana = dataclasses.replace(
            state_active,
            relations=[*state_active.relations, grafana_relation],
        )

        state_out = context.run(context.on.relation_created(grafana_relation), state_with_grafana)

        assert state_out.unit_status == ops.ActiveStatus()
        relation_out = state_out.get_relation(grafana_relation.id)
        assert "dashboards" in relation_out.local_app_data

        dashboards_data = json.loads(relation_out.local_app_data["dashboards"])
        assert "uuid" in dashboards_data
        assert "templates" in dashboards_data
        assert "file:apache-airflow-overview" in dashboards_data["templates"]

        template_entry = dashboards_data["templates"]["file:apache-airflow-overview"]
        assert template_entry["charm"] == "airflow-coordinator-k8s"
        assert template_entry["juju_topology"] == {
            "model": state_out.model.name,
            "model_uuid": state_out.model.uuid,
            "application": "airflow-coordinator-k8s",
            "unit": "airflow-coordinator-k8s/0",
        }

        decompressed = json.loads(cosl.LZMABase64.decompress(template_entry["content"]))
        assert decompressed["title"] == "Apache Airflow overview"
        data_panels = [panel for panel in decompressed["panels"] if panel.get("type") != "row"]
        assert [panel["title"] for panel in data_panels] == [
            "Component heartbeats",
            "DAG file parsing errors",
            "DAG failures",
            "DAG schedule delay",
            "Scheduler tasks",
            "Executor tasks",
            "Pool task slots",
            "Airflow component logs",
        ]
        for panel in data_panels:
            expected_ds_uid = (
                "${lokids}" if panel["title"] == "Airflow component logs" else "${prometheusds}"
            )
            assert panel["datasource"]["uid"] == expected_ds_uid
            assert panel.get("targets"), f"Panel {panel['title']} has no targets"
            for target in panel["targets"]:
                assert target["datasource"]["uid"] == expected_ds_uid
                assert target.get("expr"), f"Panel {panel['title']} has an empty target expr"

        dag_failures_panel = next(p for p in data_panels if p["title"] == "DAG failures")
        dag_failures_expr = dag_failures_panel["targets"][0]["expr"]
        assert "count_over_time(airflow_dagrun_duration_failed" in dag_failures_expr
        assert 'juju_charm="airflow-scheduler-k8s"' in dag_failures_expr

        templating_vars = {var["name"]: var for var in decompressed["templating"]["list"]}
        assert set(templating_vars) == {
            "prometheusds",
            "lokids",
            "juju_model",
            "juju_model_uuid",
            "juju_application",
            "juju_unit",
            "job",
            "pool_name",
        }
        for var_name in (
            "juju_model",
            "juju_model_uuid",
            "juju_application",
            "juju_unit",
            "job",
            "pool_name",
        ):
            var = templating_vars[var_name]
            assert var["datasource"]["uid"] == "${prometheusds}"
            assert var.get("query"), f"Variable {var_name} has an empty query"

    def test_grafana_dashboards_not_published_on_non_leader(
        self, context, state, mock_command_executor, workload_container
    ):
        """Verify non-leader unit does not write dashboards to the application databag."""
        grafana_relation = ops.testing.Relation("grafana-dashboards")
        state_non_leader = dataclasses.replace(
            state,
            leader=False,
            relations=[*state.relations, grafana_relation],
        )

        state_out = context.run(context.on.relation_created(grafana_relation), state_non_leader)

        relation_out = state_out.get_relation(grafana_relation.id)
        assert "dashboards" not in relation_out.local_app_data

    def test_grafana_dashboards_idempotent_across_config_changed_and_removed_cleanly(
        self, context, state, mock_command_executor, workload_container
    ):
        """Verify dashboard UUID is stable on config-changed and relation removal succeeds."""
        grafana_relation = ops.testing.Relation("grafana-dashboards")
        state_with_grafana = dataclasses.replace(
            state,
            relations=[*state.relations, grafana_relation],
        )

        state_after_created = dataclasses.replace(
            context.run(context.on.relation_created(grafana_relation), state_with_grafana),
            containers=[workload_container],
        )
        first_data = json.loads(
            state_after_created.get_relation(grafana_relation.id).local_app_data["dashboards"]
        )

        state_after_config = dataclasses.replace(
            context.run(context.on.config_changed(), state_after_created),
            containers=[workload_container],
        )
        second_data = json.loads(
            state_after_config.get_relation(grafana_relation.id).local_app_data["dashboards"]
        )
        assert second_data["uuid"] == first_data["uuid"]
        assert second_data["templates"] == first_data["templates"]

        # Break relation and verify charm reconciles cleanly
        grafana_relation_after_config = state_after_config.get_relation(grafana_relation.id)
        state_out = context.run(
            context.on.relation_broken(grafana_relation_after_config),
            state_after_config,
        )

        assert state_out.unit_status == ops.ActiveStatus()


class TestCharmLogging:
    def test_loki_endpoints_empty_without_logging_relation(
        self, context, state, mock_command_executor, workload_container
    ):
        """Verify _loki_push_api_endpoints is empty when logging relation is absent."""
        with context(context.on.start(), state) as manager:
            assert manager.charm._loki_push_api_endpoints == []
            state_out = manager.run()

        assert state_out.unit_status == ops.ActiveStatus()
        for relation in state_out.get_relations("airflow-coordinator"):
            assert json.loads(relation.local_app_data.get("loki-endpoints", "[]")) == []

    def test_logging_relation_configures_loki_handler_and_propagates_endpoints(
        self, context, state, mock_command_executor, workload_container
    ):
        """Verify logging relation attaches LokiHandler with juju_* topology and propagates URL."""
        endpoint_url = "http://otel-collector-0.otel-collector-endpoints:3500/loki/api/v1/push"
        logging_relation = ops.testing.Relation(
            "logging",
            remote_units_data={0: {"endpoint": json.dumps({"url": endpoint_url})}},
        )
        state_with_logging = dataclasses.replace(
            state,
            relations=[*state.relations, logging_relation],
        )

        root_logger = logging.getLogger()
        before_handlers = list(root_logger.handlers)
        try:
            with (
                unittest.mock.patch.object(cosl.loki_logger.LokiHandler, "emit") as mock_emit,
                context(context.on.relation_changed(logging_relation), state_with_logging) as mgr,
            ):
                assert mgr.charm._loki_push_api_endpoints == [endpoint_url]
                loki_handlers = [
                    h
                    for h in root_logger.handlers
                    if h not in before_handlers and isinstance(h, cosl.loki_logger.LokiHandler)
                ]
                assert len(loki_handlers) == 1
                labels = loki_handlers[0].emitter.labels
                assert labels["model"] == state.model.name
                assert labels["model_uuid"] == state.model.uuid
                assert labels["application"] == "airflow-coordinator-k8s"
                assert labels["charm_name"] == "airflow-coordinator-k8s"
                assert labels["unit"] == "airflow-coordinator-k8s/0"
                assert labels["service_name"] == "airflow-coordinator-k8s"
                assert "juju_hook_name" in labels

                # Verify _JujuTopologyLogFilter attaches juju_* + job='charm-logs',
                # preserves custom record.labels, and prevents topology/job spoofing.
                mock_emit.reset_mock()
                logging.getLogger("test.preserve").info(
                    "preserve-labels-check",
                    extra={
                        "labels": {
                            "custom_label": "kept",
                            "juju_application": "spoofed",
                            "job": "spoofed",
                        }
                    },
                )
                preserved_records = [
                    call.args[0]
                    for call in mock_emit.call_args_list
                    if call.args[0].getMessage() == "preserve-labels-check"
                ]
                assert len(preserved_records) == 1
                built_labels = loki_handlers[0].emitter.build_labels(preserved_records[0])
                assert built_labels["juju_model"] == state.model.name
                assert built_labels["juju_model_uuid"] == state.model.uuid
                assert built_labels["juju_application"] == "airflow-coordinator-k8s"
                assert built_labels["juju_charm"] == "airflow-coordinator-k8s"
                assert built_labels["juju_unit"] == "airflow-coordinator-k8s/0"
                assert built_labels["job"] == "charm-logs"
                assert built_labels["custom_label"] == "kept"

                # Verify OWASP security events propagate through the root logger to LokiHandler
                mock_emit.reset_mock()
                security_events.emit_admin_action(
                    appid="airflow.coordinator",
                    target="airflow-coordinator-k8s",
                    action="rotate_fernet_key",
                    description="Test OWASP event",
                    data={"test": True},
                )
                assert any(
                    "rotate_fernet_key" in str(call.args[0].getMessage())
                    for call in mock_emit.call_args_list
                )

                state_out = mgr.run()
        finally:
            root_logger.handlers[:] = before_handlers

        assert state_out.unit_status == ops.ActiveStatus()
        for relation in state_out.get_relations("airflow-coordinator"):
            assert json.loads(relation.local_app_data["loki-endpoints"]) == [endpoint_url]

        # Re-running hooks in the same process does not duplicate LokiHandler,
        # and breaking the logging relation self-cleans the Airflow-owned handler
        # without touching unrelated LokiHandlers.
        unrelated_loki = cosl.loki_logger.LokiHandler(url="http://unrelated:3100/loki/api/v1/push")
        root_logger.addHandler(unrelated_loki)
        try:
            with context(context.on.relation_changed(logging_relation), state_with_logging):
                pass
            with context(
                context.on.update_status(),
                dataclasses.replace(state_out, containers=[workload_container]),
            ):
                airflow_handlers = [
                    h
                    for h in root_logger.handlers
                    if getattr(h, "_airflow_charm_logging_handler", False)
                ]
                assert len(airflow_handlers) == 1

            state_for_broken = dataclasses.replace(state_out, containers=[workload_container])
            logging_rel_after = state_for_broken.get_relation(logging_relation.id)
            with context(context.on.relation_broken(logging_rel_after), state_for_broken) as mgr:
                assert mgr.charm._loki_push_api_endpoints == []
                state_broken = mgr.run()
            assert [
                h
                for h in root_logger.handlers
                if getattr(h, "_airflow_charm_logging_handler", False)
            ] == []
            assert unrelated_loki in root_logger.handlers
        finally:
            root_logger.removeHandler(unrelated_loki)
            unrelated_loki.close()
            root_logger.handlers[:] = before_handlers

        for relation in state_broken.get_relations("airflow-coordinator"):
            assert json.loads(relation.local_app_data.get("loki-endpoints", "[]")) == []


LEGACY_DATABASE_NAME = "airflow_coordinator_k8s_00000000_0000_4000_8000_000000000001"
VALID_POSTGRES_IDENTIFIER = re.compile(r"^[a-z_][a-z0-9_]*$")


@pytest.mark.parametrize(
    "app_name",
    ["airflow-coordinator-k8s", "airflow-coordinator", "a" * 63, "9-Airflow.Coordinator"],
)
def test_generated_database_name_is_valid(app_name):
    name = database_name.generate_database_name(app_name, TEST_MODEL.uuid)

    assert len(name) <= 49
    assert VALID_POSTGRES_IDENTIFIER.match(name)
    assert name not in {"databases", "postgres", "template0", "template1"}


def test_generated_database_name_is_deterministic_and_unique():
    uuid_a = "00000000-0000-4000-8000-000000000001"
    uuid_b = "00000000-0000-4000-8000-000000000002"
    app = "airflow-coordinator-k8s"

    assert database_name.generate_database_name(
        app, uuid_a
    ) == database_name.generate_database_name(app, uuid_a)
    assert database_name.generate_database_name(
        app, uuid_a
    ) != database_name.generate_database_name(app, uuid_b)
    # Long names sharing the truncated prefix must still differ.
    assert database_name.generate_database_name(
        "a" * 60 + "x", uuid_a
    ) != database_name.generate_database_name("a" * 60 + "y", uuid_a)


def test_generated_database_name_keeps_legacy_name_when_valid():
    assert (
        database_name.generate_database_name("airflow", TEST_MODEL.uuid)
        == "airflow_00000000_0000_4000_8000_000000000001"
    )


def test_postgres_relation_created_requests_valid_database_name(context, peer_relation):
    postgres_relation = ops.testing.Relation(constants.POSTGRES_RELATION_NAME)
    state = ops.testing.State(
        leader=True, model=TEST_MODEL, relations=[postgres_relation, peer_relation]
    )

    state_out = context.run(context.on.relation_created(postgres_relation), state)

    requested = state_out.get_relation(postgres_relation.id).local_app_data["database"]
    assert len(requested) <= 49
    assert requested == database_name.generate_database_name(
        "airflow-coordinator-k8s", TEST_MODEL.uuid
    )


def test_database_name_pinned_in_peer_databag(context, state, peer_relation):
    state_out = context.run(context.on.config_changed(), state)

    pinned = state_out.get_relation(peer_relation.id).local_app_data[
        constants.POSTGRES_DATABASE_NAME_KEY
    ]
    assert pinned == database_name.generate_database_name(
        "airflow-coordinator-k8s", TEST_MODEL.uuid
    )


def test_upgrade_keeps_legacy_database_name(
    context, state, all_required_relations, postgres_relation, peer_relation
):
    """An existing relation requesting the legacy name keeps that name after upgrade."""
    legacy_postgres_relation = dataclasses.replace(
        postgres_relation, local_app_data={"database": LEGACY_DATABASE_NAME}
    )
    all_required_relations.remove(postgres_relation)
    all_required_relations.append(legacy_postgres_relation)
    state = dataclasses.replace(state, relations=all_required_relations)

    state_out = context.run(context.on.config_changed(), state)

    peer_data = state_out.get_relation(peer_relation.id).local_app_data
    assert peer_data[constants.POSTGRES_DATABASE_NAME_KEY] == LEGACY_DATABASE_NAME


def test_recreated_postgres_relation_requests_pinned_database_name(context):
    """Re-integrating postgres must request the pinned database, not a new empty one."""
    peer_relation = ops.testing.PeerRelation(
        constants.PEER_RELATION_NAME,
        local_app_data={constants.POSTGRES_DATABASE_NAME_KEY: LEGACY_DATABASE_NAME},
    )
    postgres_relation = ops.testing.Relation(constants.POSTGRES_RELATION_NAME)
    state = ops.testing.State(
        leader=True, model=TEST_MODEL, relations=[postgres_relation, peer_relation]
    )

    state_out = context.run(context.on.relation_created(postgres_relation), state)

    assert (
        state_out.get_relation(postgres_relation.id).local_app_data["database"]
        == LEGACY_DATABASE_NAME
    )
