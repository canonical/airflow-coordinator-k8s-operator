# Copyright 2025 Canonical Ltd.
# See LICENSE file for licensing details.

"""Tests for the Airflow Coordinator charm lib."""

import abc
import dataclasses
import io
import json
import logging
import pathlib
import tempfile
import typing
import unittest

import charms.airflow_coordinator_k8s.v0.airflow_coordinator as airflow_coordinator
import jinja2
import ops
import ops.testing
import pytest

import constants

logger = logging.getLogger(__name__)

AIRFLOW_COORDINATOR_RELATION_INTERFACE = "airflow-coordinator"


class AirflowCoordinatorBaseRequiresCharm(ops.CharmBase):
    """Mock charm using AirflowCoordinatorRequires (base class, no workload container)."""

    def __init__(self, *args):
        super().__init__(*args)

        self.requirer = airflow_coordinator.AirflowCoordinatorRequires(
            self,
            AIRFLOW_COORDINATOR_RELATION_INTERFACE,
            callback=self.reconcile,
        )

    def reconcile(self, event) -> None:
        logger.info(f"§BaseRequirer reacting to event: {type(event)}")


class AirflowCoreApplicationCharm(ops.CharmBase):
    """Mock core charm using AirflowCoordinatorCoreRequires."""

    def __init__(self, *args):
        super().__init__(*args)

        self.requirer = airflow_coordinator.AirflowCoordinatorCoreRequires(
            self,
            AIRFLOW_COORDINATOR_RELATION_INTERFACE,
            component="scheduler",
            workload_container=self.unit.get_container("workload-container"),
            callback=self.reconcile,
        )

    def reconcile(self, event) -> None:
        logger.info(f"§Requirer reacting to event: {type(event)}")


class AirflowCoordianatorCharmBase(ops.CharmBase):
    """Mock coordinator charm base class to enable testing Airflow Coordinator charm libs."""

    def __init__(self, *args):
        super().__init__(*args)

        self.provider = airflow_coordinator.AirflowCoordinatorProvides(
            self,
            AIRFLOW_COORDINATOR_RELATION_INTERFACE,
            callback=self.reconcile,
            dependencies_check_callable=self.dependencies_check_callable,
        )

    def reconcile(self, event) -> None:
        logger.info(f"§Provider reacting to event: {type(event)}")

    @abc.abstractmethod
    def dependencies_check_callable(self) -> bool:
        pass


class AirflowCoordianatorCharmReady(AirflowCoordianatorCharmBase):
    """Mock coordinator charm that presents all dependencies available."""

    def __init__(self, *args):
        super().__init__(*args)

    def dependencies_check_callable(self) -> bool:
        return True


class AirflowCoordianatorCharmWaiting(AirflowCoordianatorCharmBase):
    """Mock coordinator charm that presents all dependencies as waiting."""

    def __init__(self, *args):
        super().__init__(*args)

    def dependencies_check_callable(self) -> bool:
        return False


@pytest.fixture(scope="function")
def coordinator_relation_secret():
    return ops.testing.Secret(
        {
            "sensitive-data": json.dumps(
                {
                    "secret": "s3cret",
                }
            ),
        },
    )


@pytest.fixture(scope="function")
def missing_components_relation_data():
    return {
        "validation-failures": json.dumps(
            [
                {
                    "component": "scheduler",
                    "code": airflow_coordinator.AirflowCoreValidationErrorEnum.MISSING_COMPONENT,
                },
                {
                    "component": "triggerer",
                    "code": airflow_coordinator.AirflowCoreValidationErrorEnum.MISSING_COMPONENT,
                },
            ],
        ),
    }


@pytest.fixture(scope="function")
def invalid_airflow_version_relation_data():
    return {
        "validation-failures": json.dumps(
            [
                {
                    "component": "scheduler",
                    "code": airflow_coordinator.AirflowCoreValidationErrorEnum.INCONSISTENT_AIRFLOW_VERSION,  # noqa: E501
                },
            ],
        ),
    }


@pytest.fixture(scope="function")
def invalid_workload_image_hash_relation_data():
    return {
        "validation-failures": json.dumps(
            [
                {
                    "component": "scheduler",
                    "code": airflow_coordinator.AirflowCoreValidationErrorEnum.INCONSISTENT_WORKLOAD_IMAGE_HASH,  # noqa: E501
                },
            ],
        ),
    }


@pytest.fixture(scope="function")
def coordinator_awaiting_dependencies_relation_data():
    return {
        "validation-failures": json.dumps(
            [
                {
                    "component": "coordinator",
                    "code": airflow_coordinator.AirflowCoreValidationErrorEnum.WAITING_FOR_DEPENDENCIES,  # noqa: E501
                },
            ],
        ),
    }


@pytest.fixture(scope="function")
def valid_relation_data(coordinator_relation_secret):
    return {
        "config-template": "test-config: {{ secret }}",
        "kubernetes-executor-pod-spec": "test-pod-spec: {{ secret }}",
        "secret-sensitive-data": coordinator_relation_secret.id,
        "tls-ca-chains": json.dumps(
            {
                "/file1": "chain1",
                "/file2": "chain2\nchain3",
            }
        ),
        "webserver-config-template": "test-webserver-config: {{ secret }}",
    }


@pytest.fixture(scope="function")
def application_airflow_coordinator_relation(valid_relation_data):
    return ops.testing.Relation(
        "airflow-coordinator",
        interface="airflow_coordinator",
        remote_app_data=valid_relation_data,
    )


@pytest.fixture(scope="function")
def base_requires_context():
    return ops.testing.Context(
        charm_type=AirflowCoordinatorBaseRequiresCharm,
        meta={
            "name": "airflow-base-requires-application",
            "requires": {
                "airflow-coordinator": {
                    "interface": "airflow_coordinator",
                    "limit": 1,
                },
            },
        },
    )


@pytest.fixture(scope="function")
def base_application_state(
    application_airflow_coordinator_relation,
    coordinator_relation_secret,
):
    """State for the base requires charm — no workload container."""
    return ops.testing.State(
        leader=True,
        relations=[application_airflow_coordinator_relation],
        secrets=[coordinator_relation_secret],
    )


@pytest.fixture(scope="function")
def application_context():
    return ops.testing.Context(
        charm_type=AirflowCoreApplicationCharm,
        meta={
            "name": "airflow-core-application",
            "containers": {
                "workload-container": {
                    "resource": "workload-container-image",
                    "channel": "latest/edge",
                    "architectures": [
                        "amd64",
                    ],
                },
            },
            "requires": {
                "airflow-coordinator": {
                    "interface": "airflow_coordinator",
                    "limit": 1,
                },
            },
        },
    )


@pytest.fixture(scope="function")
def application_workload_container():
    return ops.testing.Container(
        "workload-container",
        can_connect=True,
    )


@pytest.fixture(scope="function")
def application_state(
    application_workload_container,
    application_airflow_coordinator_relation,
    coordinator_relation_secret,
):
    return ops.testing.State(
        leader=True,
        containers=[application_workload_container],
        relations=[application_airflow_coordinator_relation],
        secrets=[coordinator_relation_secret],
    )


@pytest.fixture(scope="function")
def coordinator_context():
    return ops.testing.Context(
        charm_type=AirflowCoordianatorCharmReady,
        meta={
            "name": "airflow-coordinator-application",
            "provides": {
                "airflow-coordinator": {
                    "interface": "airflow_coordinator",
                },
            },
        },
    )


@pytest.fixture(scope="function")
def coordinator_waiting_context():
    return ops.testing.Context(
        charm_type=AirflowCoordianatorCharmWaiting,
        meta={
            "name": "airflow-coordinator-application",
            "provides": {
                "airflow-coordinator": {
                    "interface": "airflow_coordinator",
                },
            },
        },
    )


def core_charm_relation(
    component: str,
    airflow_version: str = "3.1.0",
    workload_image_hash: str = "somehash",
) -> ops.testing.Relation:
    return ops.testing.Relation(
        "airflow-coordinator",
        interface="airflow_coordinator",
        remote_app_data={
            "component": component,
            "airflow_version": airflow_version,
            "workload_image_hash": workload_image_hash,
        },
    )


def generate_coordinator_state(
    component_permutations: dict[str, typing.Any] = {
        "scheduler": {},
        "api-server": {},
        "triggerer": {},
        "dag-processor": {},
    },
) -> ops.testing.State:
    return ops.testing.State(
        leader=True,
        relations=[
            core_charm_relation(component, **variation)
            for component, variation in component_permutations.items()
        ],
    )


class TestAirflowCoordinatorRequires:
    def test_core_requires_is_subclass(self):
        assert issubclass(
            airflow_coordinator.AirflowCoordinatorCoreRequires,
            airflow_coordinator.AirflowCoordinatorRequires,
        )

    def test_initializes_without_error_when_no_relation_exists(self, base_requires_context):
        """Charm initializes cleanly when no airflow-coordinator relation is present."""
        state = ops.testing.State(leader=True)
        state_out = base_requires_context.run(base_requires_context.on.start(), state)
        assert state_out is not None

    def test_can_write_airflow_config_with_valid_data(
        self,
        base_requires_context,
        base_application_state,
        application_airflow_coordinator_relation,
    ):
        with base_requires_context(
            base_requires_context.on.relation_changed(application_airflow_coordinator_relation),
            base_application_state,
        ) as manager:
            manager.run()
            assert manager.charm.requirer.can_write_airflow_config

    def test_can_write_airflow_config_returns_false_with_no_content(
        self,
        base_requires_context,
        application_airflow_coordinator_relation,
        coordinator_relation_secret,
    ):
        empty_relation = dataclasses.replace(
            application_airflow_coordinator_relation, remote_app_data={}
        )
        state = ops.testing.State(
            leader=True,
            relations=[empty_relation],
            secrets=[coordinator_relation_secret],
        )

        with base_requires_context(
            base_requires_context.on.relation_changed(empty_relation),
            state,
        ) as manager:
            manager.run()
            assert not manager.charm.requirer.can_write_airflow_config

    def test_write_airflow_config_writes_to_local_filesystem(
        self,
        base_requires_context,
        base_application_state,
        application_airflow_coordinator_relation,
    ):
        with tempfile.NamedTemporaryFile(suffix=".cfg") as tmp_file:
            config_path = tmp_file.name

            with base_requires_context(
                base_requires_context.on.relation_changed(
                    application_airflow_coordinator_relation
                ),
                base_application_state,
            ) as manager:
                manager.run()
                manager.charm.requirer.write_airflow_config(config_path)

            assert pathlib.Path(config_path).exists()
            assert pathlib.Path(config_path).read_text() == "test-config: s3cret"

    def test_write_airflow_config_creates_parent_directories(
        self,
        base_requires_context,
        base_application_state,
        application_airflow_coordinator_relation,
    ):
        with tempfile.TemporaryDirectory() as tmp_dir:
            config_path = str(pathlib.Path(tmp_dir) / "deeply" / "nested" / "dir" / "airflow.cfg")

            with base_requires_context(
                base_requires_context.on.relation_changed(
                    application_airflow_coordinator_relation
                ),
                base_application_state,
            ) as manager:
                manager.run()
                manager.charm.requirer.write_airflow_config(config_path)

            assert pathlib.Path(config_path).exists()

    def test_provider_content_returns_model_with_valid_data(
        self,
        base_requires_context,
        base_application_state,
        application_airflow_coordinator_relation,
    ):
        with base_requires_context(
            base_requires_context.on.relation_changed(application_airflow_coordinator_relation),
            base_application_state,
        ) as manager:
            manager.run()
            content = manager.charm.requirer.provider_content
            assert content is not None
            assert content.config_template == "test-config: {{ secret }}"
            assert content.kubernetes_executor_pod_spec == "test-pod-spec: {{ secret }}"

    def test_provider_content_has_no_config_with_empty_databag(
        self,
        base_requires_context,
        application_airflow_coordinator_relation,
        coordinator_relation_secret,
    ):
        """All provider model fields are optional: an empty databag returns an all-None model."""
        empty_relation = dataclasses.replace(
            application_airflow_coordinator_relation, remote_app_data={}
        )
        state = ops.testing.State(
            leader=True,
            relations=[empty_relation],
            secrets=[coordinator_relation_secret],
        )

        with base_requires_context(
            base_requires_context.on.relation_changed(empty_relation),
            state,
        ) as manager:
            manager.run()
            content = manager.charm.requirer.provider_content
            assert content is not None
            assert content.config_template is None
            assert content.sensitive_data is None

    def test_otlp_endpoint_returns_none_when_no_relation(self, base_requires_context):
        state = ops.testing.State(leader=True)
        with base_requires_context(base_requires_context.on.start(), state) as manager:
            manager.run()
            assert manager.charm.requirer.otlp_endpoint is None

    def test_otlp_endpoint_returns_none_when_not_in_databag(
        self,
        base_requires_context,
        base_application_state,
        application_airflow_coordinator_relation,
    ):
        with base_requires_context(
            base_requires_context.on.relation_changed(application_airflow_coordinator_relation),
            base_application_state,
        ) as manager:
            manager.run()
            assert manager.charm.requirer.otlp_endpoint is None

    def test_otlp_endpoint_returns_endpoint_when_present(
        self,
        base_requires_context,
        application_airflow_coordinator_relation,
        coordinator_relation_secret,
        valid_relation_data,
    ):
        relation_with_otlp = dataclasses.replace(
            application_airflow_coordinator_relation,
            remote_app_data={
                **valid_relation_data,
                "otlp-endpoint": "http://1.2.3.4:4318",
            },
        )
        state = ops.testing.State(
            leader=True,
            relations=[relation_with_otlp],
            secrets=[coordinator_relation_secret],
        )

        with base_requires_context(
            base_requires_context.on.relation_changed(relation_with_otlp),
            state,
        ) as manager:
            manager.run()
            assert manager.charm.requirer.otlp_endpoint == "http://1.2.3.4:4318"

    def test_otlp_endpoint_returns_none_during_relation_broken(
        self,
        base_requires_context,
        application_airflow_coordinator_relation,
        coordinator_relation_secret,
        valid_relation_data,
    ):
        relation_with_otlp = dataclasses.replace(
            application_airflow_coordinator_relation,
            remote_app_data={
                **valid_relation_data,
                "otlp-endpoint": "http://1.2.3.4:4318",
            },
        )
        state = ops.testing.State(
            leader=True,
            relations=[relation_with_otlp],
            secrets=[coordinator_relation_secret],
        )

        with base_requires_context(
            base_requires_context.on.relation_broken(relation_with_otlp),
            state,
        ) as manager:
            manager.run()
            assert manager.charm.requirer.otlp_endpoint is None

    def test_write_airflow_config_renders_otel_service(
        self,
        base_requires_context,
        application_airflow_coordinator_relation,
        coordinator_relation_secret,
        valid_relation_data,
    ):
        relation_with_otel = dataclasses.replace(
            application_airflow_coordinator_relation,
            remote_app_data={
                **valid_relation_data,
                "config-template": "test-config: {{ secret }}\notel_service = {{ otel_service }}",
            },
        )
        state = ops.testing.State(
            leader=True,
            relations=[relation_with_otel],
            secrets=[coordinator_relation_secret],
        )

        with tempfile.NamedTemporaryFile(suffix=".cfg") as tmp_file:
            config_path = tmp_file.name

            with base_requires_context(
                base_requires_context.on.relation_changed(relation_with_otel),
                state,
            ) as manager:
                manager.run()
                manager.charm.requirer.write_airflow_config(config_path)

            assert (
                pathlib.Path(config_path).read_text()
                == "test-config: s3cret\notel_service = airflow-base-requires-application"
            )


class TestAirflowCoordinatorCoreRequires:
    def get_juju_log_line(self, log_level: str, event: ops.EventBase):
        return ops.testing.JujuLogLine(
            level=log_level, message=f"§Requirer reacting to event: {event}"
        )

    @pytest.mark.parametrize("relation_key", ["webserver-config-template", "tls-ca-chains"])
    @pytest.mark.parametrize(
        ("before", "after", "expected_updates"),
        [
            pytest.param(None, "new template", 1, id="added"),
            pytest.param("old template", "new template", 1, id="changed"),
            pytest.param("old template", None, 1, id="removed"),
            pytest.param("old template", "old template", 0, id="unchanged"),
        ],
    )
    def test_isolated_config_change_notifies_core(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
        relation_key,
        before,
        after,
        expected_updates,
    ):
        """An isolated config change triggers the callback once, but unchanged data does not."""
        if relation_key == "tls-ca-chains":
            before = json.dumps({"/file1": before}) if before is not None else None
            after = json.dumps({"/file1": after}) if after is not None else None
        relation_data = dict(application_airflow_coordinator_relation.remote_app_data)
        relation_data.pop(relation_key)
        initial_relation = dataclasses.replace(
            application_airflow_coordinator_relation,
            remote_app_data=(
                relation_data if before is None else {**relation_data, relation_key: before}
            ),
        )
        initial_state = dataclasses.replace(application_state, relations=[initial_relation])
        state_out = application_context.run(
            application_context.on.relation_changed(initial_relation),
            initial_state,
        )
        updated_relation = dataclasses.replace(
            state_out.get_relation(initial_relation.id),
            remote_app_data=(
                relation_data if after is None else {**relation_data, relation_key: after}
            ),
        )
        updated_state = dataclasses.replace(state_out, relations=[updated_relation])

        updated_log = self.get_juju_log_line("INFO", airflow_coordinator.AirflowConfigUpdatedEvent)
        previous_updates = application_context.juju_log.count(updated_log)
        application_context.run(
            application_context.on.relation_changed(updated_relation),
            updated_state,
        )

        assert (
            application_context.juju_log.count(updated_log) - previous_updates == expected_updates
        )

    def test_airflow_core_validation_failures(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
    ):
        with application_context(
            application_context.on.relation_changed(application_airflow_coordinator_relation),
            application_state,
        ) as manager:
            manager.run()
            assert (
                self.get_juju_log_line("INFO", airflow_coordinator.AirflowConfigAvailableEvent)
                in application_context.juju_log
            )

            assert len(manager.charm.requirer.airflow_core_validation_failures) == 0

    def test_validation_failure_messages(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
    ):
        with application_context(
            application_context.on.relation_changed(application_airflow_coordinator_relation),
            application_state,
        ) as manager:
            manager.run()

            assert len(manager.charm.requirer.validation_failure_messages) == 0

    def test_waiting_for_dependencies_sets_not_ready(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
        coordinator_awaiting_dependencies_relation_data,
    ):
        relation_awaiting_dependencies = dataclasses.replace(
            application_airflow_coordinator_relation,
            remote_app_data=coordinator_awaiting_dependencies_relation_data,
        )
        state_awaiting_dependencies = dataclasses.replace(
            application_state, relations=[relation_awaiting_dependencies]
        )

        with application_context(
            application_context.on.relation_changed(relation_awaiting_dependencies),
            state_awaiting_dependencies,
        ) as manager:
            manager.run()

            assert not manager.charm.requirer._ready

            assert len(manager.charm.requirer.airflow_core_validation_failures) == 1
            assert len(manager.charm.requirer.validation_failure_messages) == 1

            assert sorted(manager.charm.requirer.validation_failure_messages) == [
                failure["code"]
                for failure in json.loads(
                    coordinator_awaiting_dependencies_relation_data["validation-failures"]
                )
            ]

    def test_airflow_core_validation_failures_with_missing_components_failures(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
        missing_components_relation_data,
    ):
        relation_missing_commponents = dataclasses.replace(
            application_airflow_coordinator_relation,
            remote_app_data=missing_components_relation_data,
        )
        state_mismatched_airflow_versions = dataclasses.replace(
            application_state, relations=[relation_missing_commponents]
        )

        with application_context(
            application_context.on.relation_changed(relation_missing_commponents),
            state_mismatched_airflow_versions,
        ) as manager:
            manager.run()

            assert len(manager.charm.requirer.airflow_core_validation_failures) == 2

            assert sorted(manager.charm.requirer.airflow_core_validation_failures) == [
                failure["code"]
                for failure in json.loads(missing_components_relation_data["validation-failures"])
            ]

    def test_validation_failure_messages_only_include_own_component(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
        missing_components_relation_data,
    ):
        """Only failures for the charm's component (scheduler) are surfaced."""
        relation_missing_commponents = dataclasses.replace(
            application_airflow_coordinator_relation,
            remote_app_data=missing_components_relation_data,
        )
        state_mismatched_airflow_versions = dataclasses.replace(
            application_state, relations=[relation_missing_commponents]
        )

        with application_context(
            application_context.on.relation_changed(relation_missing_commponents),
            state_mismatched_airflow_versions,
        ) as manager:
            manager.run()

            assert len(manager.charm.requirer.validation_failure_messages) == 1

            assert sorted(manager.charm.requirer.validation_failure_messages) == [
                failure["code"]
                for failure in json.loads(missing_components_relation_data["validation-failures"])
                if failure["component"] == "scheduler"
            ]

    def test_write_airflow_config_to_workload_container(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
    ):
        with application_context(
            application_context.on.relation_changed(application_airflow_coordinator_relation),
            application_state,
        ) as manager:
            state_out = manager.run()
            assert (
                self.get_juju_log_line("INFO", airflow_coordinator.AirflowConfigAvailableEvent)
                in application_context.juju_log
            )

            assert manager.charm.requirer.can_write_airflow_config

            manager.charm.requirer.write_airflow_config(
                "/config/path",
                user=constants.WORKLOAD_USER,
                group=constants.WORKLOAD_GROUP,
            )

            filesystem = state_out.get_container("workload-container").get_filesystem(
                application_context
            )

            config_file_path = pathlib.Path(f"{filesystem.absolute()}/config/path")

            assert config_file_path.exists()
            assert config_file_path.is_file()
            assert config_file_path.read_text(encoding="utf-8") == "test-config: s3cret"
            assert config_file_path.stat().st_mode & 0o777 == 0o644

    def test_airflow_config_needs_update_returns_true_when_config_absent(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
    ):
        """Return True when the config file does not yet exist on disk."""
        with application_context(
            application_context.on.relation_changed(application_airflow_coordinator_relation),
            application_state,
        ) as manager:
            manager.run()

            assert manager.charm.requirer.airflow_config_needs_update("/config/path")

    def test_airflow_config_needs_update_returns_false_when_config_unchanged(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
    ):
        """Return False when the rendered config matches the file already on disk."""
        with application_context(
            application_context.on.relation_changed(application_airflow_coordinator_relation),
            application_state,
        ) as manager:
            manager.run()

            manager.charm.requirer.write_airflow_config(
                "/config/path",
                user=constants.WORKLOAD_USER,
                group=constants.WORKLOAD_GROUP,
            )
            assert not manager.charm.requirer.airflow_config_needs_update("/config/path")

    def test_airflow_config_needs_update_returns_true_when_config_changed(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
    ):
        """Return True when the rendered config differs from the file already on disk."""
        with application_context(
            application_context.on.relation_changed(application_airflow_coordinator_relation),
            application_state,
        ) as manager:
            manager.run()

            manager.charm.unit.get_container("workload-container").push(
                "/config/path",
                "test-config: old-value",
                make_dirs=True,
            )

            assert manager.charm.requirer.airflow_config_needs_update("/config/path")

    def test_write_airflow_config_and_needs_update_render_otel_service(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
        valid_relation_data,
    ):
        """Both write_airflow_config and airflow_config_needs_update render otel_service."""
        relation_with_otel = dataclasses.replace(
            application_airflow_coordinator_relation,
            remote_app_data={
                **valid_relation_data,
                "config-template": "test-config: {{ secret }}\notel_service = {{ otel_service }}",
            },
        )
        state_with_otel = dataclasses.replace(application_state, relations=[relation_with_otel])

        with application_context(
            application_context.on.relation_changed(relation_with_otel),
            state_with_otel,
        ) as manager:
            state_out = manager.run()
            assert manager.charm.requirer.airflow_config_needs_update("/config/path")

            manager.charm.requirer.write_airflow_config(
                "/config/path",
                user=constants.WORKLOAD_USER,
                group=constants.WORKLOAD_GROUP,
            )

            assert not manager.charm.requirer.airflow_config_needs_update("/config/path")

            filesystem = state_out.get_container("workload-container").get_filesystem(
                application_context
            )
            config_file_path = pathlib.Path(f"{filesystem.absolute()}/config/path")
            assert (
                config_file_path.read_text(encoding="utf-8")
                == "test-config: s3cret\notel_service = airflow-core-application"
            )

    def test_otlp_endpoint_and_config_updated_in_place(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
        valid_relation_data,
    ):
        """Updating otlp-endpoint and config-template in-place emits AirflowConfigUpdatedEvent."""
        initial_relation = dataclasses.replace(
            application_airflow_coordinator_relation,
            remote_app_data={
                **valid_relation_data,
                "config-template": (
                    "test-config: {{ secret }}\n"
                    "otel_host = 10.0.0.1\n"
                    "otel_port = 4318\n"
                    "otel_service = {{ otel_service }}"
                ),
                "otlp-endpoint": "http://10.0.0.1:4318",
            },
        )
        state_initial = dataclasses.replace(application_state, relations=[initial_relation])

        with application_context(
            application_context.on.relation_changed(initial_relation),
            state_initial,
        ) as manager:
            state_after_first = manager.run()
            assert manager.charm.requirer.otlp_endpoint == "http://10.0.0.1:4318"
            manager.charm.requirer.write_airflow_config(
                "/config/path",
                user=constants.WORKLOAD_USER,
                group=constants.WORKLOAD_GROUP,
            )

        application_context.juju_log.clear()
        existing_rel = state_after_first.get_relation(initial_relation.id)
        updated_relation = dataclasses.replace(
            existing_rel,
            remote_app_data={
                **valid_relation_data,
                "config-template": (
                    "test-config: {{ secret }}\n"
                    "otel_host = 10.0.0.2\n"
                    "otel_port = 4319\n"
                    "otel_service = {{ otel_service }}"
                ),
                "otlp-endpoint": "http://10.0.0.2:4319",
            },
        )
        state_updated = dataclasses.replace(state_after_first, relations=[updated_relation])

        with application_context(
            application_context.on.relation_changed(updated_relation),
            state_updated,
        ) as manager:
            state_out = manager.run()
            assert (
                self.get_juju_log_line("INFO", airflow_coordinator.AirflowConfigUpdatedEvent)
                in application_context.juju_log
            )
            assert manager.charm.requirer.otlp_endpoint == "http://10.0.0.2:4319"
            assert manager.charm.requirer.airflow_config_needs_update("/config/path")

            manager.charm.requirer.write_airflow_config(
                "/config/path",
                user=constants.WORKLOAD_USER,
                group=constants.WORKLOAD_GROUP,
            )
            assert not manager.charm.requirer.airflow_config_needs_update("/config/path")

            filesystem = state_out.get_container("workload-container").get_filesystem(
                application_context
            )
            config_file_path = pathlib.Path(f"{filesystem.absolute()}/config/path")
            assert config_file_path.read_text(encoding="utf-8") == (
                "test-config: s3cret\n"
                "otel_host = 10.0.0.2\n"
                "otel_port = 4319\n"
                "otel_service = airflow-core-application"
            )

    def test_can_write_airflow_config_blocked_by_mismatched_airflow_version(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
        invalid_airflow_version_relation_data,
    ):
        relation_mismatched_airflow_versions = dataclasses.replace(
            application_airflow_coordinator_relation,
            remote_app_data=invalid_airflow_version_relation_data,
        )
        state_mismatched_airflow_versions = dataclasses.replace(
            application_state, relations=[relation_mismatched_airflow_versions]
        )

        with application_context(
            application_context.on.relation_changed(relation_mismatched_airflow_versions),
            state_mismatched_airflow_versions,
        ) as manager:
            manager.run()
            assert (
                self.get_juju_log_line(
                    "INFO", airflow_coordinator.AirflowCoreMetadataValidationFailed
                )
                in application_context.juju_log
            )

            assert not manager.charm.requirer.can_write_airflow_config

    def test_can_write_airflow_config_blocked_by_mismatched_workload_image_hash(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
        invalid_workload_image_hash_relation_data,
    ):
        relation_mismatched_workload_image_hash = dataclasses.replace(
            application_airflow_coordinator_relation,
            remote_app_data=invalid_workload_image_hash_relation_data,
        )
        state_mismatched_airflow_versions = dataclasses.replace(
            application_state, relations=[relation_mismatched_workload_image_hash]
        )

        with application_context(
            application_context.on.relation_changed(relation_mismatched_workload_image_hash),
            state_mismatched_airflow_versions,
        ) as manager:
            manager.run()
            assert (
                self.get_juju_log_line(
                    "INFO", airflow_coordinator.AirflowCoreMetadataValidationFailed
                )
                in application_context.juju_log
            )

            assert not manager.charm.requirer.can_write_airflow_config

    def test_can_write_airflow_config_blocked_when_container_not_connectable(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
        application_workload_container,
    ):
        container_not_ready = dataclasses.replace(
            application_workload_container, can_connect=False
        )
        state = dataclasses.replace(application_state, containers=[container_not_ready])

        with application_context(
            application_context.on.relation_changed(application_airflow_coordinator_relation),
            state,
        ) as manager:
            manager.run()
            assert not manager.charm.requirer.can_write_airflow_config

    def test_can_write_airflow_config_blocked_by_missing_core_components(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
        missing_components_relation_data,
    ):
        relation_missing_components = dataclasses.replace(
            application_airflow_coordinator_relation,
            remote_app_data=missing_components_relation_data,
        )
        state_missing_components = dataclasses.replace(
            application_state, relations=[relation_missing_components]
        )

        with application_context(
            application_context.on.relation_changed(relation_missing_components),
            state_missing_components,
        ) as manager:
            manager.run()
            assert manager.charm.requirer.missing_core_components_exist
            assert not manager.charm.requirer.can_write_airflow_config

    def test_write_k8s_executor_pod_spec_to_workload_container(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
    ):
        with application_context(
            application_context.on.relation_changed(application_airflow_coordinator_relation),
            application_state,
        ) as manager:
            state_out = manager.run()
            assert (
                self.get_juju_log_line("INFO", airflow_coordinator.AirflowConfigAvailableEvent)
                in application_context.juju_log
            )

            assert manager.charm.requirer.can_write_kubernetes_executor_pod_spec

            manager.charm.requirer.write_kubernetes_executor_pod_spec(
                "/k8s_executor_pod_spec/path",
                user=constants.WORKLOAD_USER,
                group=constants.WORKLOAD_GROUP,
            )

            filesystem = state_out.get_container("workload-container").get_filesystem(
                application_context
            )

            config_file_path = pathlib.Path(f"{filesystem.absolute()}/k8s_executor_pod_spec/path")

            assert config_file_path.exists()
            assert config_file_path.is_file()
            assert config_file_path.read_text(encoding="utf-8") == "test-pod-spec: s3cret"
            assert config_file_path.stat().st_mode & 0o777 == 0o644

    def test_can_write_k8s_executor_pod_spec_blocked_by_mismatched_airflow_version(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
        invalid_airflow_version_relation_data,
    ):
        relation_mismatched_airflow_versions = dataclasses.replace(
            application_airflow_coordinator_relation,
            remote_app_data=invalid_airflow_version_relation_data,
        )
        state_mismatched_airflow_versions = dataclasses.replace(
            application_state, relations=[relation_mismatched_airflow_versions]
        )

        with application_context(
            application_context.on.relation_changed(relation_mismatched_airflow_versions),
            state_mismatched_airflow_versions,
        ) as manager:
            manager.run()
            assert (
                self.get_juju_log_line(
                    "INFO", airflow_coordinator.AirflowCoreMetadataValidationFailed
                )
                in application_context.juju_log
            )

            assert not manager.charm.requirer.can_write_kubernetes_executor_pod_spec

    def test_can_write_k8s_executor_pod_spec_blocked_by_mismatched_workload_image_hash(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
        invalid_workload_image_hash_relation_data,
    ):
        relation_mismatched_workload_image_hash = dataclasses.replace(
            application_airflow_coordinator_relation,
            remote_app_data=invalid_workload_image_hash_relation_data,
        )
        state_mismatched_airflow_versions = dataclasses.replace(
            application_state, relations=[relation_mismatched_workload_image_hash]
        )

        with application_context(
            application_context.on.relation_changed(relation_mismatched_workload_image_hash),
            state_mismatched_airflow_versions,
        ) as manager:
            manager.run()
            assert (
                self.get_juju_log_line(
                    "INFO", airflow_coordinator.AirflowCoreMetadataValidationFailed
                )
                in application_context.juju_log
            )

            assert not manager.charm.requirer.can_write_kubernetes_executor_pod_spec

    def test_can_write_tls_ca_chains_blocked_by_mismatched_airflow_version(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
        invalid_airflow_version_relation_data,
    ):
        relation_mismatched_airflow_versions = dataclasses.replace(
            application_airflow_coordinator_relation,
            remote_app_data=invalid_airflow_version_relation_data,
        )
        state_mismatched_airflow_versions = dataclasses.replace(
            application_state, relations=[relation_mismatched_airflow_versions]
        )

        with application_context(
            application_context.on.relation_changed(relation_mismatched_airflow_versions),
            state_mismatched_airflow_versions,
        ) as manager:
            manager.run()
            assert (
                self.get_juju_log_line(
                    "INFO", airflow_coordinator.AirflowCoreMetadataValidationFailed
                )
                in application_context.juju_log
            )

            assert not manager.charm.requirer.can_write_tls_ca_chain

    def test_can_write_k8s_executor_pod_spec_blocked_when_container_not_connectable(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
        application_workload_container,
    ):
        container_not_ready = dataclasses.replace(
            application_workload_container, can_connect=False
        )
        state = dataclasses.replace(application_state, containers=[container_not_ready])

        with application_context(
            application_context.on.relation_changed(application_airflow_coordinator_relation),
            state,
        ) as manager:
            manager.run()
            assert not manager.charm.requirer.can_write_kubernetes_executor_pod_spec

    def test_can_write_tls_ca_chains_container_not_connectable(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
        application_workload_container,
    ):
        container_not_ready = dataclasses.replace(
            application_workload_container, can_connect=False
        )
        state = dataclasses.replace(application_state, containers=[container_not_ready])

        with application_context(
            application_context.on.relation_changed(application_airflow_coordinator_relation),
            state,
        ) as manager:
            manager.run()
            assert not manager.charm.requirer.can_write_tls_ca_chain

    def test_write_tls_ca_chains_to_workload_container(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
    ):
        with application_context(
            application_context.on.relation_changed(application_airflow_coordinator_relation),
            application_state,
        ) as manager:
            state_out = manager.run()
            assert (
                self.get_juju_log_line("INFO", airflow_coordinator.AirflowConfigAvailableEvent)
                in application_context.juju_log
            )

            assert manager.charm.requirer.can_write_tls_ca_chain

            manager.charm.requirer.write_tls_ca_chains(
                constants.WORKLOAD_USER, constants.WORKLOAD_GROUP
            )

            filesystem = state_out.get_container("workload-container").get_filesystem(
                application_context
            )

            tls_ca_chains_file1 = pathlib.Path(f"{filesystem.absolute()}/file1")
            tls_ca_chains_file2 = pathlib.Path(f"{filesystem.absolute()}/file2")

            assert tls_ca_chains_file1.exists()
            assert tls_ca_chains_file1.is_file()
            assert tls_ca_chains_file1.read_text(encoding="utf-8") == "chain1"
            assert tls_ca_chains_file1.stat().st_mode & 0o777 == 0o644

            assert tls_ca_chains_file2.exists()
            assert tls_ca_chains_file2.is_file()
            assert tls_ca_chains_file2.read_text(encoding="utf-8") == "chain2\nchain3"
            assert tls_ca_chains_file2.stat().st_mode & 0o777 == 0o644

            with unittest.mock.patch("ops.Container.push") as mock_push:
                # Ensure re-invoked write_tls_ca_chains does not update files if no changes
                manager.charm.requirer.write_tls_ca_chains(
                    constants.WORKLOAD_USER, constants.WORKLOAD_GROUP
                )

                mock_push.assert_not_called()

                # Ensure update of one file's contents results in update of only that file
                tls_ca_chains_file1.write_text("changed-chain")

                manager.charm.requirer.write_tls_ca_chains(
                    constants.WORKLOAD_USER, constants.WORKLOAD_GROUP
                )

                mock_push.assert_called_once_with(
                    "/file1",
                    "chain1",
                    user=constants.WORKLOAD_USER,
                    group=constants.WORKLOAD_GROUP,
                    make_dirs=True,
                )

                # Ensure update to both files if both file contents changed
                tls_ca_chains_file2.write_text("changed-chain2")

                manager.charm.requirer.write_tls_ca_chains(
                    constants.WORKLOAD_USER, constants.WORKLOAD_GROUP
                )

                mock_push.mock_calls == [
                    unittest.mock.call(
                        "/file1",
                        "chain1",
                        user=constants.WORKLOAD_USER,
                        group=constants.WORKLOAD_GROUP,
                        make_dirs=True,
                    ),
                    unittest.mock.call(
                        "/file2",
                        "chain2\nchain3",
                        user=constants.WORKLOAD_USER,
                        group=constants.WORKLOAD_GROUP,
                        make_dirs=True,
                    ),
                ]

    def test_can_write_webserver_config_container_not_connectable(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
        application_workload_container,
    ):
        container_not_ready = dataclasses.replace(
            application_workload_container, can_connect=False
        )
        state = dataclasses.replace(application_state, containers=[container_not_ready])

        with application_context(
            application_context.on.relation_changed(application_airflow_coordinator_relation),
            state,
        ) as manager:
            manager.run()
            assert not manager.charm.requirer.can_write_webserver_config

    def test_can_write_webserver_config_provider_data_not_present(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
        valid_relation_data,
    ):
        relation_data_without_webserver_config = valid_relation_data
        relation_data_without_webserver_config.pop("webserver-config-template", None)

        relation_without_webserver_config = dataclasses.replace(
            application_airflow_coordinator_relation,
            remote_app_data=relation_data_without_webserver_config,
        )

        state_without_webserver_config = dataclasses.replace(
            application_state, relations=[relation_without_webserver_config]
        )

        with application_context(
            application_context.on.relation_changed(relation_without_webserver_config),
            state_without_webserver_config,
        ) as manager:
            manager.run()
            assert not manager.charm.requirer.can_write_webserver_config

    @pytest.mark.parametrize(
        [
            "disk_file_exists",
            "disk_content",
            "relation_content",
            "update_required",
            "expected_error",
        ],
        [
            pytest.param(
                False, None, None, False, False, id="no_disk_content_no_relation_content"
            ),
            pytest.param(
                False, None, "content1", True, False, id="no_disk_content_relation_content_exists"
            ),
            pytest.param(
                True,
                io.StringIO("content1"),
                "content1",
                False,
                False,
                id="disk_and_relation_content_same",
            ),
            pytest.param(
                True,
                io.StringIO("content1"),
                "content2",
                True,
                False,
                id="relation_content_different_than_disk",
            ),
            pytest.param(
                True,
                io.StringIO("content1"),
                None,
                True,
                False,
                id="disk_content_no_relation_content",
            ),
            pytest.param(
                True,
                ops.pebble.PathError("test", "test error"),
                "content2",
                None,
                ops.pebble.PathError,
                id="error_retrieving_disk_content",
            ),
            pytest.param(
                True,
                io.StringIO("content1"),
                jinja2.exceptions.TemplateSyntaxError("test-error", lineno=1),
                None,
                jinja2.exceptions.TemplateSyntaxError,
                id="error_rendering_relation_content",
            ),
        ],
    )
    def test_webserver_config_needs_update(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
        disk_file_exists,
        disk_content,
        relation_content,
        update_required,
        expected_error,
    ):
        with (
            unittest.mock.patch("ops.Container.exists", return_value=disk_file_exists),
            unittest.mock.patch.object(
                ops.Container,
                "list_files",
                return_value=[
                    unittest.mock.Mock(
                        permissions=airflow_coordinator.WEBSERVER_CONFIG_PERMISSIONS
                    )
                ],
            ),
            unittest.mock.patch.object(ops.Container, "pull", side_effect=[disk_content]),
            unittest.mock.patch.object(jinja2.Template, "render", side_effect=[relation_content]),
        ):
            with application_context(
                application_context.on.relation_changed(application_airflow_coordinator_relation),
                application_state,
            ) as manager:
                if expected_error:
                    with pytest.raises(expected_error):
                        manager.charm.requirer.webserver_config_needs_update("/test/file")
                else:
                    assert (
                        manager.charm.requirer.webserver_config_needs_update("/test/file")
                        == update_required
                    )

    def test_write_webserver_config(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
    ):
        with (
            unittest.mock.patch.object(
                jinja2.Template, "render", side_effect=["relation-content"]
            ),
            unittest.mock.patch("ops.Container.push") as mock_push,
        ):
            with application_context(
                application_context.on.relation_changed(application_airflow_coordinator_relation),
                application_state,
            ) as manager:
                manager.charm.requirer.write_webserver_config("/test/file", "ubuntu", "ubuntu")

                mock_push.assert_called_once_with(
                    "/test/file",
                    "relation-content",
                    user="ubuntu",
                    group="ubuntu",
                    permissions=airflow_coordinator.WEBSERVER_CONFIG_PERMISSIONS,
                    make_dirs=True,
                )

    def test_webserver_config_permissions_are_restricted(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
        application_workload_container,
        tmp_path,
    ):
        config_file = tmp_path / "webserver_config.py"
        config_file.write_text("test-webserver-config: s3cret")
        config_file.chmod(0o644)
        container = dataclasses.replace(
            application_workload_container,
            mounts={"airflow": ops.testing.Mount(location="/opt/airflow", source=tmp_path)},
        )
        state = dataclasses.replace(application_state, containers=[container])

        with application_context(
            application_context.on.relation_changed(application_airflow_coordinator_relation),
            state,
        ) as manager:
            requirer = manager.charm.requirer
            path = "/opt/airflow/webserver_config.py"
            assert requirer.webserver_config_needs_update(path)
            requirer.write_webserver_config(path, "ubuntu", "ubuntu")
            assert not requirer.webserver_config_needs_update(path)

        assert config_file.read_text() == "test-webserver-config: s3cret"
        assert config_file.stat().st_mode & 0o777 == 0o600

    @pytest.mark.parametrize(
        "webserver_template",
        ["test-webserver-config: {{ secret }}", "CLIENT_SECRET = {{ secret | tojson }}"],
    )
    def test_webserver_config_missing_render_value_is_not_written(
        self,
        application_context,
        application_state,
        application_airflow_coordinator_relation,
        application_workload_container,
        coordinator_relation_secret,
        tmp_path,
        webserver_template,
    ):
        secret_content = {"sensitive-data": json.dumps({"other": "value"})}
        secret = dataclasses.replace(
            coordinator_relation_secret,
            tracked_content=secret_content,
            latest_content=secret_content,
        )
        relation = dataclasses.replace(
            application_airflow_coordinator_relation,
            remote_app_data={
                **application_airflow_coordinator_relation.remote_app_data,
                "webserver-config-template": webserver_template,
            },
        )
        container = dataclasses.replace(
            application_workload_container,
            mounts={"airflow": ops.testing.Mount(location="/opt/airflow", source=tmp_path)},
        )
        state = dataclasses.replace(
            application_state, containers=[container], relations=[relation], secrets=[secret]
        )

        with application_context(
            application_context.on.relation_changed(relation),
            state,
        ) as manager:
            requirer = manager.charm.requirer
            path = "/opt/airflow/webserver_config.py"
            assert requirer.can_write_webserver_config
            with pytest.raises(jinja2.UndefinedError, match="secret"):
                requirer.webserver_config_needs_update(path)
            with pytest.raises(jinja2.UndefinedError, match="secret"):
                requirer.write_webserver_config(path, "ubuntu", "ubuntu")

        assert not (tmp_path / "webserver_config.py").exists()


class TestAirflowCoordinatorProvides:
    def get_juju_log_line(self, log_level: str, event: ops.EventBase):
        return ops.testing.JujuLogLine(
            level=log_level, message=f"§Provider reacting to event: {event}"
        )

    def test_set_validation_errors_with_no_issues(self, coordinator_context):
        state = generate_coordinator_state()

        with coordinator_context(
            coordinator_context.on.relation_changed(state.get_relations("airflow-coordinator")[0]),
            state,
        ) as manager:
            state_out = manager.run()
            assert (
                self.get_juju_log_line(
                    "INFO", airflow_coordinator.AirflowCoreMetadataAvailableEvent
                )
                in coordinator_context.juju_log
            )

            manager.charm.provider.set_validation_errors()

            for relation in state_out.relations:
                assert "validation-failures" not in relation.local_app_data

    def test_provider_methods_with_missing_required_dependencies(
        self, coordinator_waiting_context
    ):
        state = generate_coordinator_state()

        with coordinator_waiting_context(
            coordinator_waiting_context.on.relation_changed(
                state.get_relations("airflow-coordinator")[0]
            ),
            state,
        ) as manager:
            state_out = manager.run()
            assert (
                self.get_juju_log_line(
                    "INFO", airflow_coordinator.AirflowCoreMetadataAvailableEvent
                )
                in coordinator_waiting_context.juju_log
            )

            manager.charm.provider.set_validation_errors()

            for relation in state_out.relations:
                validation_failures = json.loads(relation.local_app_data["validation-failures"])

                assert validation_failures == [
                    {
                        "component": "coordinator",
                        "code": airflow_coordinator.AirflowCoreValidationErrorEnum.WAITING_FOR_DEPENDENCIES,  # noqa: E501
                    }
                ]

    def test_provider_methods_when_missing_components(
        self, coordinator_context, missing_components_relation_data
    ):
        missing_components = {
            failure["component"]
            for failure in json.loads(missing_components_relation_data["validation-failures"])
        }
        present_components = set(airflow_coordinator.AirflowCoreComponentEnum) - missing_components

        state = generate_coordinator_state({component: {} for component in present_components})

        with coordinator_context(
            coordinator_context.on.relation_changed(state.get_relations("airflow-coordinator")[0]),
            state,
        ) as manager:
            state_out = manager.run()
            assert (
                self.get_juju_log_line(
                    "INFO", airflow_coordinator.AirflowCoreMetadataAvailableEvent
                )
                in coordinator_context.juju_log
            )

            assert manager.charm.provider.missing_core_components

            manager.charm.provider.set_validation_errors()

            for relation in state_out.relations:
                assert (
                    relation.local_app_data["validation-failures"]
                    == missing_components_relation_data["validation-failures"]
                )

    def test_provider_methods_when_invalid_airflow_version(
        self, coordinator_context, invalid_airflow_version_relation_data
    ):
        invalid_components = {
            failure["component"]
            for failure in json.loads(invalid_airflow_version_relation_data["validation-failures"])
        }

        component_permutations = {
            component: {"airflow_version": "0.0.0"} for component in invalid_components
        }
        for component in set(airflow_coordinator.AirflowCoreComponentEnum) - invalid_components:
            component_permutations[component] = {}

        state = generate_coordinator_state(component_permutations)

        with coordinator_context(
            coordinator_context.on.relation_changed(state.get_relations("airflow-coordinator")[0]),
            state,
        ) as manager:
            state_out = manager.run()
            assert (
                self.get_juju_log_line(
                    "INFO", airflow_coordinator.AirflowCoreMetadataAvailableEvent
                )
                in coordinator_context.juju_log
            )

            assert not manager.charm.provider.missing_core_components
            assert not manager.charm.provider.are_airflow_versions_consistent
            assert manager.charm.provider.are_workload_image_hashes_consistent

            manager.charm.provider.set_validation_errors()

            for relation in state_out.relations:
                assert (
                    relation.local_app_data["validation-failures"]
                    == invalid_airflow_version_relation_data["validation-failures"]
                )

    def test_provider_methods_when_invalid_workload_image_hash(
        self, coordinator_context, invalid_workload_image_hash_relation_data
    ):
        invalid_components = {
            failure["component"]
            for failure in json.loads(
                invalid_workload_image_hash_relation_data["validation-failures"]
            )
        }

        component_permutations = {
            component: {"workload_image_hash": "0.0.0"} for component in invalid_components
        }
        for component in set(airflow_coordinator.AirflowCoreComponentEnum) - invalid_components:
            component_permutations[component] = {}

        state = generate_coordinator_state(component_permutations)

        with coordinator_context(
            coordinator_context.on.relation_changed(state.get_relations("airflow-coordinator")[0]),
            state,
        ) as manager:
            state_out = manager.run()
            assert (
                self.get_juju_log_line(
                    "INFO", airflow_coordinator.AirflowCoreMetadataAvailableEvent
                )
                in coordinator_context.juju_log
            )

            assert not manager.charm.provider.missing_core_components
            assert manager.charm.provider.are_airflow_versions_consistent
            assert not manager.charm.provider.are_workload_image_hashes_consistent

            manager.charm.provider.set_validation_errors()

            for relation in state_out.relations:
                assert (
                    relation.local_app_data["validation-failures"]
                    == invalid_workload_image_hash_relation_data["validation-failures"]
                )

    def test_set_airflow_config(self, coordinator_context):
        state = generate_coordinator_state()

        tls_ca_chains = {
            "/file1": "chain1",
            "/file2": "chain2",
        }

        with coordinator_context(
            coordinator_context.on.relation_changed(state.get_relations("airflow-coordinator")[0]),
            state,
        ) as manager:
            airflow_config_params = {
                "config_template": "test-config-template",
                "k8s_executor_pod_spec_template": "test-k8s-executor-pod-spec",
                "sensitive_data": {
                    "secret": "s3cret",
                },
                "tls_ca_chains": tls_ca_chains,
                "webserver_config_template": "test-webserver-config-template",
            }

            assert manager.charm.provider.set_airflow_config(**airflow_config_params) is None

            state_out = manager.run()
            assert (
                self.get_juju_log_line(
                    "INFO", airflow_coordinator.AirflowCoreMetadataAvailableEvent
                )
                in coordinator_context.juju_log
            )

            for relation in state_out.relations:
                assert "validation-failures" not in relation.local_app_data

                assert (
                    relation.local_app_data["config-template"]
                    == airflow_config_params["config_template"]
                )
                assert (
                    relation.local_app_data["kubernetes-executor-pod-spec"]
                    == airflow_config_params["k8s_executor_pod_spec_template"]
                )

                secret_id = relation.local_app_data["secret-sensitive-data"]
                assert secret_id is not None

                assert state_out.get_secret(id=secret_id).latest_content == {
                    "sensitive-data": json.dumps(airflow_config_params["sensitive_data"])
                }

                assert relation.local_app_data["tls-ca-chains"] == json.dumps(tls_ca_chains)

                assert (
                    relation.local_app_data["webserver-config-template"]
                    == airflow_config_params["webserver_config_template"]
                )

    def test_set_airflow_config_with_extra_data(self, coordinator_context):
        state = generate_coordinator_state()
        extra_data = {"spark_namespace": "test-ns", "spark_username": "spark"}

        with coordinator_context(
            coordinator_context.on.relation_changed(state.get_relations("airflow-coordinator")[0]),
            state,
        ) as manager:
            manager.charm.provider.set_airflow_config(
                config_template="template",
                sensitive_data={"secret": "val"},
                extra_data=extra_data,
            )
            state_out = manager.run()

        for relation in state_out.relations:
            assert relation.local_app_data.get("extra-data") == json.dumps(extra_data)

    def test_set_airflow_config_omits_extra_data_when_none(self, coordinator_context):
        state = generate_coordinator_state()

        with coordinator_context(
            coordinator_context.on.relation_changed(state.get_relations("airflow-coordinator")[0]),
            state,
        ) as manager:
            manager.charm.provider.set_airflow_config(
                config_template="template",
                sensitive_data={"secret": "val"},
            )
            state_out = manager.run()

        for relation in state_out.relations:
            assert "extra-data" not in relation.local_app_data

    def test_set_airflow_config_with_and_without_otlp_endpoint(self, coordinator_context):
        state = generate_coordinator_state()

        with coordinator_context(
            coordinator_context.on.relation_changed(state.get_relations("airflow-coordinator")[0]),
            state,
        ) as manager:
            manager.charm.provider.set_airflow_config(
                config_template="template",
                sensitive_data={"secret": "val"},
                otlp_endpoint="http://1.2.3.4:4318",
            )
            state_with_otlp = manager.run()

        for relation in state_with_otlp.relations:
            assert relation.local_app_data.get("otlp-endpoint") == "http://1.2.3.4:4318"

        with coordinator_context(
            coordinator_context.on.relation_changed(
                state_with_otlp.get_relations("airflow-coordinator")[0]
            ),
            state_with_otlp,
        ) as manager:
            manager.charm.provider.set_airflow_config(
                config_template="template",
                sensitive_data={"secret": "val"},
                otlp_endpoint=None,
            )
            state_without_otlp = manager.run()

        for relation in state_without_otlp.relations:
            assert "otlp-endpoint" not in relation.local_app_data

    def test_set_validation_errors_clears_otlp_endpoint(self, coordinator_waiting_context):
        state = generate_coordinator_state()

        with coordinator_waiting_context(
            coordinator_waiting_context.on.relation_changed(
                state.get_relations("airflow-coordinator")[0]
            ),
            state,
        ) as manager:
            manager.charm.provider.set_airflow_config(
                config_template="template",
                sensitive_data={"secret": "val"},
                otlp_endpoint="http://1.2.3.4:4318",
            )
            state_with_otlp = manager.run()

        for relation in state_with_otlp.relations:
            assert relation.local_app_data.get("otlp-endpoint") == "http://1.2.3.4:4318"

        with coordinator_waiting_context(
            coordinator_waiting_context.on.relation_changed(
                state_with_otlp.get_relations("airflow-coordinator")[0]
            ),
            state_with_otlp,
        ) as manager:
            manager.charm.provider.set_validation_errors()
            state_with_errors = manager.run()

        for relation in state_with_errors.relations:
            assert "otlp-endpoint" not in relation.local_app_data
            assert "validation-failures" in relation.local_app_data

    def test_set_airflow_config_with_and_without_loki_endpoints(self, coordinator_context):
        state = generate_coordinator_state()
        endpoints = ["http://otel-collector-0.otel-collector-endpoints:3500/loki/api/v1/push"]

        with coordinator_context(
            coordinator_context.on.relation_changed(state.get_relations("airflow-coordinator")[0]),
            state,
        ) as manager:
            manager.charm.provider.set_airflow_config(
                config_template="template",
                sensitive_data={"secret": "val"},
                loki_endpoints=endpoints,
            )
            state_with_loki = manager.run()

        for relation in state_with_loki.relations:
            assert json.loads(relation.local_app_data.get("loki-endpoints")) == endpoints

        with coordinator_context(
            coordinator_context.on.relation_changed(
                state_with_loki.get_relations("airflow-coordinator")[0]
            ),
            state_with_loki,
        ) as manager:
            manager.charm.provider.set_airflow_config(
                config_template="template",
                sensitive_data={"secret": "val"},
                loki_endpoints=None,
            )
            state_without_loki = manager.run()

        for relation in state_without_loki.relations:
            assert json.loads(relation.local_app_data.get("loki-endpoints", "[]")) == []

    def test_set_validation_errors_preserves_loki_endpoints(self, coordinator_waiting_context):
        state = generate_coordinator_state()
        endpoints = ["http://otel-collector-0.otel-collector-endpoints:3500/loki/api/v1/push"]

        with coordinator_waiting_context(
            coordinator_waiting_context.on.relation_changed(
                state.get_relations("airflow-coordinator")[0]
            ),
            state,
        ) as manager:
            manager.charm.provider.set_airflow_config(
                config_template="template",
                sensitive_data={"secret": "val"},
                loki_endpoints=endpoints,
            )
            state_with_loki = manager.run()

        with coordinator_waiting_context(
            coordinator_waiting_context.on.relation_changed(
                state_with_loki.get_relations("airflow-coordinator")[0]
            ),
            state_with_loki,
        ) as manager:
            manager.charm.provider.set_validation_errors()
            state_with_errors = manager.run()

        for relation in state_with_errors.relations:
            assert json.loads(relation.local_app_data.get("loki-endpoints", "[]")) == endpoints
            assert "validation-failures" in relation.local_app_data
