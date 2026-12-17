#!/usr/bin/env python3
# Copyright 2025 Canonical Ltd.
# See LICENSE file for licensing details.

"""The Airflow Coordinator charm application."""

import configparser
import dataclasses
import functools
import json
import logging
import re
import secrets
import zoneinfo

import airflow_provider_configurator as provider_config
import charms.airflow_api_server_k8s.v0.airflow_api_server as airflow_api_server
import charms.airflow_coordinator_k8s.v0.airflow_coordinator as airflow_coordinator
import charms.data_platform_libs.v0.data_interfaces as data_interfaces_v0
import charms.git_integrator.v0.git as git
import charms.grafana_k8s.v0.grafana_dashboard as grafana_dashboard
import charms.hydra.v0.oauth as oauth
import charms.loki_k8s.v0.charm_logging as charm_logging
import charms.loki_k8s.v1.loki_push_api as loki_push_api
import charms.spark_integration_hub_k8s.v0.spark_service_account as spark_service_account
import cosl
import cosl.loki_logger
import jsonschema
import mergedeep
import object_storage
import ops
from charmlibs.interfaces import otlp
from ops.pebble import LayerDict

import command_executor
import config_generator
import connection_manager
import constants
import database_name
import security_events
import webserver_config_generator

logger = logging.getLogger(__name__)

# otelcol's attributes/send-loki-logs only promotes juju_* and job to Loki stream labels;
# upstream charm_logging emits unprefixed keys, which otelcol strips without this filter.
_JUJU_TOPOLOGY_LABEL_MAP = {
    "model": "juju_model",
    "model_uuid": "juju_model_uuid",
    "application": "juju_application",
    "unit": "juju_unit",
    "charm_name": "juju_charm",
}
_AIRFLOW_LOKI_HANDLER_ATTR = "_airflow_charm_logging_handler"


class _JujuTopologyLogFilter(logging.Filter):
    """Attach Juju topology labels and ``job='charm-logs'`` to log records."""

    def __init__(self, labels: dict[str, str]) -> None:
        super().__init__()
        self._labels = labels

    def filter(self, record: logging.LogRecord) -> bool:
        """Merge Juju topology labels and ``job='charm-logs'`` into ``record.labels``."""
        existing = getattr(record, "labels", {})
        merged = dict(existing) if isinstance(existing, dict) else {}
        merged.update(self._labels)
        merged["job"] = "charm-logs"
        record.labels = merged
        return True


def _with_juju_topology_log_filter(charm_cls: type[ops.CharmBase]) -> type[ops.CharmBase]:
    """Manage Airflow-owned ``LokiHandler`` lifecycle and attach ``_JujuTopologyLogFilter``."""
    original_init = charm_cls.__init__

    def wrapped_init(self: ops.CharmBase, framework: ops.Framework, *args, **kwargs) -> None:
        root_logger = logging.getLogger()
        for existing in list(root_logger.handlers):
            if getattr(existing, _AIRFLOW_LOKI_HANDLER_ATTR, False):
                root_logger.removeHandler(existing)
                existing.close()

        before_ids = {id(h) for h in root_logger.handlers}
        original_init(self, framework, *args, **kwargs)
        if not getattr(self, "_loki_push_api_endpoints", None):
            return
        topology_labels = dict(
            cosl.JujuTopology.from_charm(self).as_dict(remapped_keys=_JUJU_TOPOLOGY_LABEL_MAP)
        )
        log_filter = _JujuTopologyLogFilter(topology_labels)
        for handler in root_logger.handlers:
            if id(handler) not in before_ids and isinstance(handler, cosl.loki_logger.LokiHandler):
                setattr(handler, _AIRFLOW_LOKI_HANDLER_ATTR, True)
                handler.addFilter(log_filter)

    charm_cls.__init__ = wrapped_init
    return charm_cls


# Opening Jinja2 delimiters. Only the opening ones need neutralising: a stray
# `}}`/`%}`/`#}` with no matching opener is plain text to Jinja2.
# A trailing `{` is also escaped: on its own it is inert, but the sanitiser
# stitches escaped segments back together around surviving placeholders, so a
# segment ending in `{` would otherwise fuse with the following `{{ ... }}` into
# an unparsable `{{{ ... }}` and crash every charm that renders the template.
_JINJA_OPENING_DELIMITERS = re.compile(r"\{\{|\{%|\{#|\{\Z")

# A well-formed sensitive-value placeholder as emitted by the provider
# configurator, e.g. `{{ provider__gcs__password }}`.
_PROVIDER_PLACEHOLDER = re.compile(
    r"\{\{\s*(" + constants.PROVIDER_SENSITIVE_KEY_PREFIX + r"[A-Za-z0-9_]+)\s*\}\}"
)


def _escape_jinja(text: str) -> str:
    """Return ``text`` with every Jinja2 opening delimiter rendered inert.

    Each delimiter is replaced by an expression that evaluates back to the
    literal characters, so ``{{ ti.dag_id }}`` survives rendering as the literal
    string ``{{ ti.dag_id }}`` instead of being evaluated.
    """
    return _JINJA_OPENING_DELIMITERS.sub(lambda match: "{{ '" + match.group(0) + "' }}", text)


def _sanitise_provider_value(value: str, known_placeholders: set[str]) -> tuple[str, bool]:
    """Neutralise Jinja2 syntax in a provider value, keeping real placeholders live.

    Only ``{{ provider__* }}`` placeholders that are actually backed by a
    sensitive value are left intact. Everything else -- arbitrary expressions,
    statement blocks, and placeholders with no backing value -- is escaped, so
    that untrusted repository content can neither execute during rendering nor
    silently render as an empty credential.

    Returns the sanitised value and whether anything had to be escaped.
    """
    parts: list[str] = []
    escaped = False
    cursor = 0
    for match in _PROVIDER_PLACEHOLDER.finditer(value):
        if match.group(1) not in known_placeholders:
            # Unbacked placeholder: leave it in the segment so it gets escaped.
            continue
        segment = _escape_jinja(value[cursor : match.start()])
        escaped = escaped or segment != value[cursor : match.start()]
        parts.append(segment)
        parts.append(match.group(0))
        cursor = match.end()
    tail = _escape_jinja(value[cursor:])
    escaped = escaped or tail != value[cursor:]
    parts.append(tail)
    return "".join(parts), escaped


def _secret_unique_id(secret_id: str | None) -> str | None:
    """Return the globally-unique part of a secret URI, as ``ops.Secret.unique_identifier`` does.

    Secret URIs can arrive as ``secret:<id>`` or ``secret://<model-uuid>/<id>``,
    so comparing raw strings would report the same secret as changed.
    """
    if not secret_id:
        return None
    return secret_id.rsplit("/", 1)[-1].removeprefix("secret:")


@dataclasses.dataclass(frozen=True)
class _ProviderPayload:
    """Validated provider configuration, ready to merge into the airflow config.

    ``config`` and ``sensitive_data`` are always consistent with each other: if
    the sensitive values cannot be read, both are empty rather than distributing
    a configuration whose placeholders would render blank.
    """

    config: dict = dataclasses.field(default_factory=dict)
    sensitive_data: dict = dataclasses.field(default_factory=dict)


class ExceptionWithStatusError(Exception):
    """Base class of exceptions for when a method has an opinion on the unit status."""

    def __init__(self, message: str, status_type):
        super().__init__(str(message))
        self.message = str(message)
        self.status_type = status_type

    @property
    def status(self):
        """Returns an instance of self.status_type with a message."""
        return self.status_type(self.message)


@_with_juju_topology_log_filter
@charm_logging.log_charm(logging_endpoints="_loki_push_api_endpoints")
class AirflowCoordinatorK8SOperatorCharm(ops.CharmBase):
    """Charm the application."""

    def __init__(self, framework: ops.Framework):
        super().__init__(framework)

        # Non-blocking notices raised while reconciling, surfaced on ActiveStatus.
        self._status_messages: list[str] = []

        self._container = self.unit.get_container(constants.WORKLOAD_CONTAINER_NAME)
        self._config_generator = config_generator.AirflowConfigGenerator(self)
        self._webserver_config_generator = webserver_config_generator.WebserverConfigGenerator(
            self
        )
        self._command_executor = command_executor.CommandExecutor(self._container)
        self._connection_manager = connection_manager.AirflowConnectionManager(
            self, self._container
        )

        self._database_requires = data_interfaces_v0.DatabaseRequires(
            self,
            constants.POSTGRES_RELATION_NAME,
            database_name=self._postgres_database_name,
        )
        self._config_provider = airflow_coordinator.AirflowCoordinatorProvides(
            self,
            constants.AIRFLOW_COORDINATOR_RELATION_NAME,
            callback=self._reconcile,
            dependencies_check_callable=self._required_dependencies_exist,
        )
        self._api_server_requires = airflow_api_server.AirflowAPIServerRequires(
            self,
            constants.AIRFLOW_API_SERVER_ENDPOINT_NAME,
            callback=self._reconcile,
        )
        self._s3_requires = object_storage.S3Requirer(self, constants.S3_ENDPOINT_NAME)

        self._git_requires = git.GitRequires(self, constants.GIT_ENDPOINT_NAME, self._reconcile)

        self._kubernetes_executor_requires = airflow_coordinator.AirflowCoordinatorRequires(
            self,
            constants.AIRFLOW_KUBERNETES_EXECUTOR_CONFIG_RELATION_NAME,
            callback=self._reconcile,
        )

        self._provider_config_requires = provider_config.AirflowProviderConfiguratorRequires(
            self,
            constants.AIRFLOW_PROVIDER_CONFIGURATION_RELATION_NAME,
        )

        self._oauth_requirer = oauth.OAuthRequirer(
            self, relation_name=constants.OAUTH_ENDPOINT_NAME
        )
        self._spark_service_account_requirer = spark_service_account.SparkServiceAccountRequirer(
            self,
            relation_name=constants.SPARK_SERVICE_ACCOUNT_RELATION_NAME,
            service_account=f"{constants.SPARK_NAMESPACE}:{constants.SPARK_USERNAME}",
            skip_creation=False,
        )

        rules = (
            otlp.RuleStore(cosl.JujuTopology.from_charm(self))
            .add_promql_path(constants.PROMETHEUS_ALERT_RULES_PATH)
            .add_logql_path(constants.LOKI_ALERT_RULES_PATH)
        )
        self._otlp_requirer = otlp.OtlpRequirer(
            self,
            relation_name=constants.SEND_OTLP_RELATION_NAME,
            protocols=["http"],
            telemetries=["logs", "metrics", "traces"],
            rules=rules,
        )

        self._grafana_dashboards = grafana_dashboard.GrafanaDashboardProvider(
            self,
            relation_name=constants.GRAFANA_DASHBOARDS_RELATION_NAME,
            dashboards_path="src/grafana_dashboards",
        )

        self._logging = loki_push_api.LokiPushApiConsumer(
            self,
            relation_name=constants.LOGGING_RELATION_NAME,
            forward_alert_rules=False,
        )

        for event in [
            self.on.start,
            self.on.config_changed,
            self.on.update_status,
            self.on[constants.WORKLOAD_CONTAINER_NAME].pebble_ready,
            self._database_requires.on.database_created,
            self._database_requires.on.endpoints_changed,
            self.on[constants.POSTGRES_RELATION_NAME].relation_broken,
            self.on[constants.AIRFLOW_KUBERNETES_EXECUTOR_CONFIG_RELATION_NAME].relation_changed,
            self.on[constants.AIRFLOW_PROVIDER_CONFIGURATION_RELATION_NAME].relation_changed,
            self.on[constants.AIRFLOW_PROVIDER_CONFIGURATION_RELATION_NAME].relation_broken,
            self.on[constants.SEND_OTLP_RELATION_NAME].relation_changed,
            self.on[constants.SEND_OTLP_RELATION_NAME].relation_broken,
            self._logging.on.loki_push_api_endpoint_joined,
            self._logging.on.loki_push_api_endpoint_departed,
            self.on[constants.LOGGING_RELATION_NAME].relation_broken,
            self._s3_requires.on.storage_connection_info_changed,
            self._s3_requires.on.storage_connection_info_gone,
            self._oauth_requirer.on.oauth_info_changed,
            self._oauth_requirer.on.oauth_info_removed,
            self._spark_service_account_requirer.on.account_granted,
            self._spark_service_account_requirer.on.account_gone,
            self._spark_service_account_requirer.on.properties_changed,
        ]:
            self.framework.observe(event, self._reconcile)
        self.framework.observe(self.on.secret_changed, self._on_secret_changed)

    @property
    def _all_database_connection_details_present(self) -> bool:
        """Confirm if all database connection details present in postgres relation."""
        if not self._database_requires.relations:
            return False

        postgres_relation_id = self._database_requires.relations[0].id
        postgres_relation_data = self._database_requires.fetch_relation_data(
            [postgres_relation_id]
        )[postgres_relation_id]

        return all(
            field in postgres_relation_data
            for field in ["username", "password", "endpoints", "database"]
        )

    @property
    def _airflow_coordinator_layer(self) -> LayerDict:
        """Return the service Pebble layer."""
        # Pebble layer to disable the default airflow service and health check from the rock.
        # The rock runs "airflow standalone" by default with an "airflow-running" health check,
        # but the coordinator only needs to run "airflow db migrate" and should not run
        # the service.
        layer: LayerDict = {
            "summary": "Airflow coordinator layer",
            "description": "Pebble layer for Airflow coordinator to run db migrations",
            "services": {
                "airflow": {
                    "override": "merge",
                    "startup": "disabled",
                }
            },
            "checks": {
                "airflow-running": {
                    "override": "replace",
                    "level": "alive",
                    "exec": {
                        "command": "/bin/true",
                    },
                }
            },
        }
        return layer

    @property
    def _peer_relation(self) -> ops.Relation:
        """Return the peer relation.

        Raises:
            ExceptionWithStatusError: If peer relation is not available.
        """
        peer_relation = self.model.get_relation(constants.PEER_RELATION_NAME)
        if not peer_relation:
            raise ExceptionWithStatusError(
                constants.WAITING_FOR_PEER_RELATION_MESSAGE, ops.WaitingStatus
            )
        return peer_relation

    @property
    def _spark_service_account_data(self) -> dict | None:
        """Return Spark service account namespace, username from the Integration Hub relation."""
        relation = self.model.get_relation(constants.SPARK_SERVICE_ACCOUNT_RELATION_NAME)
        if not relation:
            return None
        service_account = self._spark_service_account_requirer.fetch_relation_field(
            relation.id, "service-account"
        )
        if not service_account:
            return None
        namespace, username = service_account.split(":", 1)
        return {"spark_namespace": namespace, "spark_username": username}

    @property
    def _peer_application_data(self) -> ops.RelationDataContent:
        """Return the application databag of the peer relation."""
        return self._peer_relation.data[self.app]

    @functools.cached_property
    def _postgres_database_name(self) -> str:
        """Return the PostgreSQL database name to request.

        DatabaseRequires only sends the requested name on ``relation-created``, so a
        changed name would only take effect when the postgres relation is recreated,
        and would then silently point Airflow at a new, empty database. To keep the
        existing database, the name is resolved in this order:

        1. the name pinned in the peer application databag;
        2. the name already requested on an existing postgres relation, which covers
           upgrades from revisions that did not pin it (possibly a legacy name longer
           than the PostgreSQL 16 limit, which PostgreSQL 14 accepted);
        3. a freshly generated name.
        """
        peer_relation = self.model.get_relation(constants.PEER_RELATION_NAME)
        if peer_relation:
            stored = peer_relation.data[self.app].get(constants.POSTGRES_DATABASE_NAME_KEY)
            if stored:
                return stored

        # Only the leader may read its own application databag.
        if self.unit.is_leader():
            for relation in self.model.relations[constants.POSTGRES_RELATION_NAME]:
                requested = relation.data[self.app].get("database")
                if requested:
                    return requested

        return database_name.generate_database_name(self.app.name, self.model.uuid)

    def _pin_postgres_database_name(self) -> None:
        """Persist the requested database name in the peer application databag."""
        peer_relation = self.model.get_relation(constants.PEER_RELATION_NAME)
        if not peer_relation:
            return
        peer_data = peer_relation.data[self.app]
        if not peer_data.get(constants.POSTGRES_DATABASE_NAME_KEY):
            peer_data[constants.POSTGRES_DATABASE_NAME_KEY] = self._postgres_database_name

    def _generate_keys_secret_content(self) -> dict[str, str]:
        """Generate the content for the airflow keys secret."""
        return {
            "secret-key": secrets.token_hex(32),
            "jwt-secret": secrets.token_hex(32),
        }

    def _ensure_airflow_keys_generated(self) -> None:
        """Ensure the Juju application secret holding airflow keys exists.

        Creates the secret on first call and stores the secret ID in the
        peer relation databag.  Subsequent calls are a no-op.
        """
        if self._peer_application_data.get(constants.AIRFLOW_KEYS_SECRET):
            return

        try:
            content = self._generate_keys_secret_content()
            keys_secret = self.app.add_secret(content, label=constants.AIRFLOW_KEYS_SECRET_LABEL)
            if not keys_secret.id:
                raise ValueError("Secret created without an ID")
            self._peer_application_data[constants.AIRFLOW_KEYS_SECRET] = keys_secret.id
        except ValueError:
            logger.error(constants.AIRFLOW_KEYS_SECRET_ADD_ERROR_MESSAGE)
            raise ExceptionWithStatusError(
                constants.AIRFLOW_KEYS_SECRET_ADD_ERROR_MESSAGE, ops.BlockedStatus
            )

    @property
    def _hydra_client_credential_ids(self) -> tuple[str | None, str | None]:
        """Return the Hydra ``client_id`` and ``client_secret_id`` from the oauth relation."""
        relation = self.model.get_relation(constants.OAUTH_ENDPOINT_NAME)
        if not relation or not relation.app:
            return None, None
        relation_data = relation.data[relation.app]
        return relation_data.get("client_id"), relation_data.get("client_secret_id")

    def _security_audit_snapshot(self) -> dict:
        """Return non-secret policy and credential metadata for audit.

        Revisions are only readable for secrets this charm owns. For consumed
        secrets (the user's fernet key secret and Hydra's client secret) only the
        secret ID is recorded here; new revisions are audited in
        :meth:`_on_secret_changed`.
        """
        policy = {
            name: self.config.get(name)
            for name in (
                constants.ENABLE_USER_REGISTRATION_CONFIG,
                constants.IDP_GROUPS_FOR_ADMIN_CONFIG,
                constants.IDP_GROUPS_FOR_OP_CONFIG,
                constants.IDP_GROUPS_FOR_USER_CONFIG,
                constants.IDP_GROUPS_FOR_VIEWER_CONFIG,
                constants.IDP_GROUPS_FOR_PUBLIC_CONFIG,
            )
        }
        policy["oauth_enabled"] = self._oauth_active

        credentials = {
            "airflow_signing_keys_revision": self.get_keys_secret().get_info().revision,
            "fernet_key_secret_id": self.config.get(constants.FERNET_KEY_SECRET_CONFIG),
        }
        client_id, client_secret_id = self._hydra_client_credential_ids
        if client_id and client_secret_id:
            credentials["hydra_client_id"] = client_id
            credentials["hydra_client_secret_id"] = client_secret_id

        return {"policy": policy, "credentials": credentials}

    def _emit_fernet_key_changed(self, observed_via: str) -> None:
        security_events.emit_admin_action(
            appid=constants.APP_ID,
            target=self.app.name,
            action="rotate_fernet_key",
            description="Airflow fernet key secret changed.",
            data={
                "credential_set": "airflow_fernet_key",
                "observed_via": observed_via,
                "actor_attribution": "juju_audit_log",
            },
        )

    def _emit_client_secret_changed(self, client_id: str, observed_via: str) -> None:
        security_events.emit_admin_action(
            appid=constants.APP_ID,
            target=self.app.name,
            action="update_client_secret",
            description="Hydra OAuth client credential changed.",
            data={
                "credential_type": "hydra_client_secret",
                "client_id": client_id,
                "observed_via": observed_via,
                "actor_attribution": "juju_audit_log",
            },
        )

    def _on_secret_changed(self, event: ops.SecretChangedEvent) -> None:
        """Track and audit new revisions of consumed credential secrets, then reconcile.

        Juju only tells consumers that a new revision exists; until the charm
        refreshes, ``get_content()`` keeps returning the tracked (old) revision.
        Every unit refreshes so a future leader renders the current value, but
        only the leader emits the audit event, matching :meth:`_reconcile`.
        """
        changed_id = event.secret.unique_identifier
        client_id, client_secret_id = self._hydra_client_credential_ids
        if changed_id and changed_id == _secret_unique_id(
            self.config.get(constants.FERNET_KEY_SECRET_CONFIG)
        ):
            if self._track_latest_revision(event.secret) and self.unit.is_leader():
                self._emit_fernet_key_changed(observed_via="juju_secret_changed")
        elif client_id and changed_id and changed_id == _secret_unique_id(client_secret_id):
            if self._track_latest_revision(event.secret) and self.unit.is_leader():
                self._emit_client_secret_changed(client_id, observed_via="juju_secret_changed")

        self._reconcile(event)

    @staticmethod
    def _track_latest_revision(secret: ops.Secret) -> bool:
        """Move a consumed secret to its latest revision; return whether that succeeded."""
        try:
            secret.get_content(refresh=True)
        except (ops.SecretNotFoundError, ops.ModelError):
            logger.exception("Could not refresh changed secret %s", secret.unique_identifier)
            return False
        return True

    def _audit_security_state(self, current: dict) -> None:
        """Log security-relevant configuration or credential changes."""
        state = self._peer_application_data
        previous_raw = state.get(constants.SECURITY_AUDIT_STATE)
        previous = json.loads(previous_raw) if previous_raw else None
        if previous is None:
            state[constants.SECURITY_AUDIT_STATE] = json.dumps(current, sort_keys=True)
            return

        changed_settings = security_events.changed_fields(
            previous.get("policy", {}), current["policy"]
        )
        if changed_settings:
            security_events.emit_admin_action(
                appid=constants.APP_ID,
                target=self.app.name,
                action="update_security_config",
                description="Security-related Airflow configuration changed.",
                data={
                    "changed_settings": changed_settings,
                    "observed_via": "coordinator_config_reconcile",
                    "actor_attribution": "juju_audit_log",
                },
            )

        previous_credentials = previous.get("credentials", {})
        current_credentials = current["credentials"]
        previous_keys_revision = previous_credentials.get("airflow_signing_keys_revision")
        current_keys_revision = current_credentials.get("airflow_signing_keys_revision")
        if previous_keys_revision is not None and previous_keys_revision != current_keys_revision:
            security_events.emit_admin_action(
                appid=constants.APP_ID,
                target=self.app.name,
                action="rotate_signing_key",
                description="Airflow API signing-key secret revision changed.",
                data={
                    "credential_set": "airflow_api_signing_keys",
                    "observed_via": "juju_secret_revision",
                    "actor_attribution": "juju_audit_log",
                },
            )

        previous_fernet_id = _secret_unique_id(previous_credentials.get("fernet_key_secret_id"))
        current_fernet_id = _secret_unique_id(current_credentials.get("fernet_key_secret_id"))
        if previous_fernet_id and current_fernet_id and previous_fernet_id != current_fernet_id:
            self._emit_fernet_key_changed(observed_via="charm_config")

        previous_oauth = (
            previous_credentials.get("hydra_client_id"),
            _secret_unique_id(previous_credentials.get("hydra_client_secret_id")),
        )
        current_oauth = (
            current_credentials.get("hydra_client_id"),
            _secret_unique_id(current_credentials.get("hydra_client_secret_id")),
        )
        if all(previous_oauth) and all(current_oauth) and previous_oauth != current_oauth:
            self._emit_client_secret_changed(current_oauth[0], observed_via="oauth_relation_data")

        state[constants.SECURITY_AUDIT_STATE] = json.dumps(current, sort_keys=True)

    def get_keys_secret(self) -> ops.Secret:
        """Retrieve the Juju application secret containing airflow keys."""
        keys_secret_id = self._peer_application_data.get(constants.AIRFLOW_KEYS_SECRET)
        if not keys_secret_id:
            raise ExceptionWithStatusError(
                constants.AIRFLOW_KEYS_SECRET_ERROR_MESSAGE, ops.BlockedStatus
            )
        try:
            return self.model.get_secret(
                id=keys_secret_id, label=constants.AIRFLOW_KEYS_SECRET_LABEL
            )
        except (ops.SecretNotFoundError, ops.ModelError):
            logger.error(constants.AIRFLOW_KEYS_SECRET_ERROR_MESSAGE)
            raise ExceptionWithStatusError(
                constants.AIRFLOW_KEYS_SECRET_ERROR_MESSAGE, ops.BlockedStatus
            )

    @property
    def _fernet_key(self) -> str:
        """Fernet key from juju user secret in configuration."""
        try:
            secret = self.model.get_secret(
                id=self.config[constants.FERNET_KEY_SECRET_CONFIG],
                label=constants.FERNET_KEY,
            )
        except (ops.SecretNotFoundError, ops.ModelError):
            logger.exception("Issue retrieving fernet key secret")
            raise ExceptionWithStatusError(
                constants.INVALID_FERNET_KEY_SECRET_MESSAGE,
                ops.BlockedStatus,
            )

        fernet_key = secret.get_content().get(constants.FERNET_KEY)
        if not fernet_key:
            raise ExceptionWithStatusError(
                constants.MISSING_FERNET_KEY_IN_SECRET_MESSAGE,
                ops.BlockedStatus,
            )

        return fernet_key

    @property
    def _db_migration_ran(self) -> bool:
        """Check if database migration has been run."""
        return self._peer_application_data.get("db_migration_ran") == "true"

    @_db_migration_ran.setter
    def _db_migration_ran(self, value: bool) -> None:
        """Set database migration state."""
        # We need to cast the bool to str, Juju relation data bags can only store strings
        self._peer_application_data["db_migration_ran"] = str(value).lower()

    @property
    def s3_relation_connections(self) -> dict[int, connection_manager.S3ConnectionInfo]:
        """S3 connections for DAG bundles from related S3 integrator charms."""
        if not self._s3_requires.relations:
            return {}

        # valid relations include:
        # - empty databags (waiting for relation data) => S3ConnectionInfo = None
        # - relation data that contains bucket, access-key and secret-key => S3ConnectionInfo
        return {
            relation.id: connection_info
            for relation in self._s3_requires.relations
            if relation
            and (
                connection_info := connection_manager.S3ConnectionInfo.from_s3_info(
                    self._s3_requires.get_storage_connection_info(relation)
                )
            )
            is not None
        }

    @property
    def git_relation_connections(self) -> dict[int, git.GitProviderModel]:
        """Git connections for DAG bundles from relation git integrator charms."""
        if not self._git_requires.relations:
            return {}

        return self._git_requires.get_git_connection_information()

    @property
    def s3_tls_ca_chains(self) -> dict[str, str]:
        """TLS CA chain paths for S3 connections."""
        return {
            constants.TLS_CA_CHAIN_FILEPATH_TEMPLATE.format(
                filename=f"s3_relation_{relation_id}_connection"
            ): tls_ca_chain
            for relation_id, connection_info in self.s3_relation_connections.items()
            if (tls_ca_chain := "\n".join(connection_info.tls_ca_chain))
        }

    def _required_dependencies_exist(self) -> bool:
        """Returns whether all required dependencies for the coordinator exist."""
        return all(
            [
                self.model.get_relation(constants.POSTGRES_RELATION_NAME),
                self.model.get_relation(constants.AIRFLOW_API_SERVER_ENDPOINT_NAME),
            ]
        )

    @property
    def _kubernetes_executor_config(self) -> dict | None:
        """Return the parsed executor config dict from the executor relation.

        The executor stores its config as a JSON-serialised dict in the
        ``config_template`` field of the relation databag.

        Returns None when the executor relation is not established or
        the executor has not yet shared its configuration.
        """
        if not self.model.get_relation(constants.AIRFLOW_KUBERNETES_EXECUTOR_CONFIG_RELATION_NAME):
            return None
        content = self._kubernetes_executor_requires.provider_content
        if not content or not content.config_template:
            logger.warning(constants.WAITING_FOR_KUBERNETES_EXECUTOR_CONFIG_MESSAGE)
            return None
        if isinstance(content.config_template, dict):
            return content.config_template
        try:
            return json.loads(content.config_template)
        except (json.JSONDecodeError, TypeError):
            logger.warning(constants.WAITING_FOR_KUBERNETES_EXECUTOR_CONFIG_MESSAGE)
            return None

    @property
    def _kubernetes_executor_pod_spec(self) -> str | None:
        """Return the rendered pod spec template from the K8s executor relation.

        Returns None when the executor relation is not established or
        the executor has not yet shared its pod spec.
        """
        if not self.model.get_relation(constants.AIRFLOW_KUBERNETES_EXECUTOR_CONFIG_RELATION_NAME):
            return None
        content = self._kubernetes_executor_requires.provider_content
        if not content or not content.kubernetes_executor_pod_spec:
            logger.warning(constants.WAITING_FOR_KUBERNETES_EXECUTOR_CONFIG_MESSAGE)
            return None
        return content.kubernetes_executor_pod_spec

    @property
    def _provider_config_relation(self) -> ops.Relation | None:
        """Return the active provider-configuration relation, if any.

        Guards on ``relation.active`` (not just presence) so that during the
        ``relation-broken`` hook -- when ``get_relation`` still returns the
        departing relation -- provider configuration is treated as absent and
        removed from the distributed airflow.cfg entirely (spec: config must be
        gone on relation_broken).
        """
        relation = self.model.get_relation(constants.AIRFLOW_PROVIDER_CONFIGURATION_RELATION_NAME)
        if relation and relation.active:
            return relation
        return None

    def _report_unreadable_provider_secret(self, exc: Exception) -> None:
        """Report an unreadable provider secret as a notice, dropping its config.

        Transient and operator-resolvable, so a status message rather than a block.
        """
        logger.warning("%s: %r", constants.WAITING_FOR_PROVIDER_CONFIG_SECRET_MESSAGE, exc)
        self._status_messages.append(constants.WAITING_FOR_PROVIDER_CONFIG_SECRET_MESSAGE)
        return None

    def _read_provider_sensitive_data(self) -> dict | None:
        """Return the provider's sensitive values, or None if they are unavailable.

        Returns:
            The decoded placeholder -> value map, or None when the backing secret
            cannot be read, or can be read but does not hold the shape the
            interface promises. In both cases the caller must drop the provider
            configuration entirely rather than render blank credentials.

        Raises:
            ops.ModelError: if reading the secret failed for any reason other
                than the grant having been withdrawn.
        """
        try:
            sensitive_data = self._provider_config_requires.get_sensitive_data()
        except provider_config.SecretNotReadyError as exc:
            # Shared but not granted yet.
            return self._report_unreadable_provider_secret(exc)
        except ops.ModelError as exc:
            # Revoked grant. Anything else is a real model failure: keep it raising.
            if constants.SECRET_PERMISSION_DENIED_MARKER not in str(exc).lower():
                raise
            return self._report_unreadable_provider_secret(exc)
        except (KeyError, ValueError, TypeError) as exc:
            # Readable but malformed: missing `sensitive-data` key, or invalid JSON.
            logger.warning("%s: %r", constants.INVALID_PROVIDER_SENSITIVE_DATA_MESSAGE, exc)
            self._status_messages.append(constants.INVALID_PROVIDER_SENSITIVE_DATA_MESSAGE)
            return None

        if not isinstance(sensitive_data, dict):
            # Valid JSON, but an array or scalar rather than the promised object.
            logger.warning(
                "%s: expected an object, got %s",
                constants.INVALID_PROVIDER_SENSITIVE_DATA_MESSAGE,
                type(sensitive_data).__name__,
            )
            self._status_messages.append(constants.INVALID_PROVIDER_SENSITIVE_DATA_MESSAGE)
            return None
        return sensitive_data

    @functools.cached_property
    def _provider_payload(self) -> _ProviderPayload:
        """Return the validated provider configuration and its sensitive values.

        Both halves are computed together so they can never disagree, and cached
        because the charm object is rebuilt per event -- the relation databag and
        the backing secret are therefore read at most once per reconcile.

        The provider configurator is another application, so its data is
        untrusted. Three things happen here before it is allowed anywhere near
        the rendered config:

        * Sensitive values are restricted to the ``provider__`` namespace, so a
          provider cannot overwrite a coordinator-owned placeholder such as
          ``core__fernet_key``.
        * Jinja2 syntax in the configuration is escaped unless it is a
          placeholder backed by one of those sensitive values, which prevents
          both template injection and blank-rendering credentials.
        * If the sensitive values cannot be read at all, the configuration is
          dropped wholesale rather than distributed with empty placeholders.

        Per spec section 3.4, a provider contribution that cannot be used is
        logged and surfaced as a status message, but never blocks the unit: the
        coordinator keeps distributing its own configuration regardless of what
        another application sends.
        """
        if not self._provider_config_relation:
            return _ProviderPayload()

        template = self._provider_config_requires.configurations()
        if not template:
            logger.warning(constants.WAITING_FOR_PROVIDER_CONFIG_MESSAGE)
            self._status_messages.append(constants.WAITING_FOR_PROVIDER_CONFIG_MESSAGE)
            return _ProviderPayload()

        raw_sensitive_data = self._read_provider_sensitive_data()
        if raw_sensitive_data is None:
            return _ProviderPayload()

        sensitive_data = {
            key: value
            for key, value in raw_sensitive_data.items()
            if key.startswith(constants.PROVIDER_SENSITIVE_KEY_PREFIX)
        }
        if dropped := sorted(set(raw_sensitive_data) - set(sensitive_data)):
            logger.warning(
                "%s: %s", constants.DROPPED_PROVIDER_SENSITIVE_KEYS_MESSAGE, ", ".join(dropped)
            )
            self._status_messages.append(constants.DROPPED_PROVIDER_SENSITIVE_KEYS_MESSAGE)

        # Deliberately left on configparser's default `optionxform`, which
        # lowercases option names. The downstream generator does the same, so
        # folding here keeps this dict faithful to what actually reaches
        # airflow.cfg -- and means the Layer 1 collision checks built on it
        # cannot be bypassed by spelling a reserved key as `Fernet_Key`.
        parser = configparser.RawConfigParser()
        try:
            parser.read_string(template)
        except configparser.Error as e:
            logger.warning("%s: %r", constants.INVALID_PROVIDER_CONFIG_MESSAGE, e)
            self._status_messages.append(constants.INVALID_PROVIDER_CONFIG_MESSAGE)
            return _ProviderPayload()

        known_placeholders = set(sensitive_data)
        config: dict = {}
        escaped = False
        for section in parser.sections():
            # Section and option names can carry Jinja2 too, and never legitimately
            # contain a placeholder, so they are escaped unconditionally.
            safe_section = _escape_jinja(section)
            escaped = escaped or safe_section != section
            options: dict = {}
            for option in parser.options(section):
                safe_option = _escape_jinja(option)
                escaped = escaped or safe_option != option
                safe_value, value_escaped = _sanitise_provider_value(
                    parser.get(section, option, raw=True), known_placeholders
                )
                escaped = escaped or value_escaped
                options[safe_option] = safe_value
            config[safe_section] = options

        if escaped:
            logger.warning(constants.ESCAPED_PROVIDER_TEMPLATE_SYNTAX_MESSAGE)
            self._status_messages.append(constants.ESCAPED_PROVIDER_TEMPLATE_SYNTAX_MESSAGE)

        config, sensitive_data = self._apply_layer_1(config, sensitive_data)

        return _ProviderPayload(config=config, sensitive_data=sensitive_data)

    def _apply_layer_1(self, config: dict, sensitive_data: dict) -> tuple[dict, dict]:
        """Drop provider keys that collide with coordinator-owned config (Layer 1).

        Spec 3.2.1: any provider ``section.option`` that the coordinator itself
        sets is dropped, so a provider can never override coordinator-owned
        configuration -- including the base-template keys (``core.fernet_key``,
        ``database.sql_alchemy_conn``, ...) that merge order alone leaves exposed.
        The owned-key set is computed from the coordinator's rendered config, so
        it moves with the relations and charm config and is current each reconcile.

        Non-blocking (spec 3.4): each collision is logged at WARNING naming the
        key and the layer, and a single status notice is raised; the unit stays
        Active. Sensitive values whose placeholder is no longer referenced by a
        surviving option are dropped too, so config and sensitive data stay
        consistent.

        The provider side of the comparison is the sanitised, option-lowercased
        ``_provider_config`` -- the keys that actually reach airflow.cfg -- rather
        than the interface's ``configuration_keys()`` the spec (4.2/5) names.
        That re-parses the raw databag with ``optionxform=str``, so it is
        case-sensitive and would let ``[CORE] FERNET_KEY`` slip past; checking the
        keys we are about to merge is a strict superset of that check and matches
        what we drop, so the two can never disagree.
        """
        owned_keys = self._config_generator.owned_keys(self._owned_extra_config)

        collisions: list[str] = []
        filtered_config: dict = {}
        for section, options in config.items():
            kept = {}
            for option, value in options.items():
                if f"{section}.{option}".lower() in owned_keys:
                    collisions.append(f"{section}.{option}")
                else:
                    kept[option] = value
            if kept:
                filtered_config[section] = kept

        if collisions:
            for key in sorted(collisions):
                logger.warning(constants.LAYER_1_COLLISION_LOG, key)
            self._status_messages.append(constants.DROPPED_COLLIDING_PROVIDER_KEYS_MESSAGE)

        # Keep the sensitive map consistent with the filtered config: retain only
        # placeholders still referenced by a surviving option.
        referenced = {
            match.group(1)
            for options in filtered_config.values()
            for value in options.values()
            for match in _PROVIDER_PLACEHOLDER.finditer(value)
        }
        filtered_sensitive = {k: v for k, v in sensitive_data.items() if k in referenced}

        return filtered_config, filtered_sensitive

    @property
    def _provider_sensitive_data(self) -> dict:
        """Return the sensitive provider values keyed for the config template."""
        return self._provider_payload.sensitive_data

    @property
    def _provider_config(self) -> dict:
        """Return provider configuration sections in ``{section: {option: value}}`` shape.

        Option keys are lowercased, matching both configparser's default and the
        downstream generator's output, so Layer 1 collision checks performed on
        this dict see the same keys that reach the rendered airflow.cfg.

        Provider-supplied keys that collide with coordinator-owned configuration
        have already been dropped by Layer 1 validation (see ``_apply_layer_1``),
        which compares against the owned-key set computed from the rendered config.
        """
        return self._provider_payload.config

    @property
    def _oauth_active(self) -> bool:
        """Return True when the oauth relation has valid provider credentials."""
        if not self.model.get_relation(constants.OAUTH_ENDPOINT_NAME):
            return False

        provider_info = self._oauth_requirer.get_provider_info()

        return bool(provider_info and provider_info.client_id and provider_info.client_secret)

    @property
    def _otlp_endpoint(self) -> str | None:
        """Return the validated HTTP OTLP endpoint URL from an active send-otlp relation."""
        relation = self.model.get_relation(constants.SEND_OTLP_RELATION_NAME)
        if not relation or not relation.active:
            return None
        endpoint_obj = self._otlp_requirer.endpoints.get(relation.id)
        if not endpoint_obj or not endpoint_obj.endpoint:
            return None
        if not self._config_generator.parse_otlp_endpoint(endpoint_obj.endpoint):
            return None
        return endpoint_obj.endpoint

    @property
    def _loki_push_api_endpoints(self) -> list[str]:
        """Return Loki push API endpoint URLs from an active logging relation."""
        relation = self.model.get_relation(constants.LOGGING_RELATION_NAME)
        if not relation or not relation.active:
            return []
        return [
            endpoint["url"] for endpoint in self._logging.loki_endpoints if endpoint.get("url")
        ]

    @functools.cached_property
    def _owned_extra_config(self) -> dict:
        """The coordinator's own config contribution on top of the base template.

        Single source of truth for what the coordinator sets beyond the base
        template: ``_airflow_config_template`` layers it over the provider
        contribution, and Layer 1 (``_apply_layer_1``) derives the owned-key set
        from it. Keeping one definition means a new coordinator source cannot be
        added to the rendered config without also becoming off-limits to
        providers -- there is no second list to forget to update.

        Cached because both consumers run per reconcile and the charm object is
        rebuilt per event: this walks the S3 and git relations and serialises the
        DAG bundle list, so it is recomputed at most once per event.
        """
        return mergedeep.merge(
            {},
            self._config_generator.api_server_uri_config,
            self._config_generator.dag_bundle_config,
            (self._kubernetes_executor_config or {}),
            self._config_generator.coordinator_charm_core_config,
            self._config_generator.auth_manager_config,
            self._config_generator.telemetry_config,
        )

    @property
    def _airflow_config_template(self) -> str:
        """Airflow config template merged with additional runtime compiled configs."""
        # Provider config is merged FIRST so every coordinator-managed extra wins
        # over it under mergedeep's last-wins semantics. On its own this would not
        # protect keys that exist only in the base template (extras always layer
        # over it, provider config never reaches them); Layer 1 validation closes
        # that gap by dropping colliding provider keys before this merge, so by
        # the time `_provider_config` lands here it can no longer shadow anything
        # the coordinator owns.
        return self._config_generator.config_template_with_extra_config(
            **mergedeep.merge({}, self._provider_config, self._owned_extra_config),
        )

    def _validate_configs(self):
        """Ensure validity of charm configurations."""
        if not self.config:
            return

        if not self.config.get(constants.FERNET_KEY_SECRET_CONFIG):
            raise ExceptionWithStatusError(
                constants.MISSING_FERNET_KEY_SECRET_CONFIG_MESSAGE,
                ops.BlockedStatus,
            )

        # Ensures validity of provided secret and proper retrieval of fernet key
        self._fernet_key

        if self.config[constants.IDP_DEFAULT_ROLE_CONFIG] not in (
            webserver_config_generator.VALID_IDP_DEFAULT_ROLES
        ):
            raise ExceptionWithStatusError(
                "Invalid value for `idp_default_role` config; choose Op, User, Viewer, or Public",
                ops.BlockedStatus,
            )

        try:
            timezone = self.config.get(constants.CORE_DEFAULT_TIMEZONE_CONFIG, "")

            if timezone.lower() not in ["utc", "system"]:
                zoneinfo.ZoneInfo(timezone)
        except zoneinfo.ZoneInfoNotFoundError:
            raise ExceptionWithStatusError(
                constants.INVALID_CONFIG_MESSAGE.format(
                    config_name=constants.CORE_DEFAULT_TIMEZONE_CONFIG
                ),
                ops.BlockedStatus,
            )

        for config, first_valid_value in [
            (constants.CORE_MAX_ACTIVE_RUNS_PER_DAG_CONFIG, 0),
            (constants.CORE_MAX_ACTIVE_TASKS_PER_DAG_CONFIG, 0),
            (constants.CORE_PARALLELISM_CONFIG, 0),
            (constants.DATABASE_SQL_ALCHEMY_POOL_SIZE_CONFIG, 0),
            (constants.DAG_PROCESSOR_PARSING_PROCESSES_CONFIG, 1),
            (constants.TRIGGERER_CAPACITY_CONFIG, 1),
        ]:
            if self.config[config] < first_valid_value:
                raise ExceptionWithStatusError(
                    constants.INVALID_CONFIG_MESSAGE.format(config_name=config),
                    ops.BlockedStatus,
                )

    def _perform_dag_bundle_connection_checks(self) -> None:
        """Check validity of all present S3/git relations."""
        if self._s3_requires.relations:
            erroneous_relation_ids = [
                str(relation.id)
                for relation in self._s3_requires.relations
                if relation.id not in self.s3_relation_connections
                and self._s3_requires.get_storage_connection_info(relation)
            ]

            if erroneous_relation_ids:
                raise ExceptionWithStatusError(
                    constants.INVALID_S3_RELATIONS_MESSAGE_TEMPLATE.format(
                        relation_ids=", ".join(erroneous_relation_ids)
                    ),
                    ops.BlockedStatus,
                )

        if self._git_requires.relations:
            erroneous_relation_ids = [
                str(relation.id)
                for relation in self._git_requires.relations
                if relation.id not in self.git_relation_connections and relation.data[relation.app]
            ]

            if erroneous_relation_ids:
                raise ExceptionWithStatusError(
                    constants.INVALID_GIT_RELATIONS_MESSAGE_TEMPLATE.format(
                        relation_ids=", ".join(erroneous_relation_ids)
                    ),
                    ops.BlockedStatus,
                )

    def _perform_database_related_checks(self) -> None:
        """Check validity of database relation."""
        if not self.model.get_relation(constants.POSTGRES_RELATION_NAME):
            self._config_provider.set_validation_errors()
            raise ExceptionWithStatusError(
                constants.MISSING_POSTGRES_INTEGRATION_MESSAGE, ops.BlockedStatus
            )

        if not self._database_requires.is_resource_created():
            raise ExceptionWithStatusError(
                constants.WAITING_FOR_DATABASE_TO_BE_CREATED_MESSAGE, ops.WaitingStatus
            )

        if not self._all_database_connection_details_present:
            raise ExceptionWithStatusError(
                constants.WAITING_FOR_DATABASE_CONNECTION_MESSAGE, ops.WaitingStatus
            )

    def _perform_checks(self) -> None:
        """Checks to ensure the charm is able to generate and distribute configs."""
        self._validate_configs()

        if not self._container.can_connect():
            raise ExceptionWithStatusError(
                constants.WAITING_FOR_CONTAINER_MESSAGE, ops.WaitingStatus
            )

        self._perform_database_related_checks()

        try:
            # Validates proper oauth relation data if oauth relation exists
            self._oauth_active
        except oauth.DataValidationError as e:
            cause = e.__cause__
            if isinstance(cause, jsonschema.ValidationError) and cause.validator == "required":
                missing = [field for field in cause.validator_value if field not in cause.instance]
                raise ExceptionWithStatusError(
                    f"Missing OAuth provider fields: {', '.join(missing)}",
                    ops.BlockedStatus,
                ) from e
            raise ExceptionWithStatusError(
                constants.INVALID_OAUTH_RELATION_MESSAGE,
                ops.BlockedStatus,
            ) from e
        except Exception:
            raise ExceptionWithStatusError(
                constants.INVALID_OAUTH_RELATION_MESSAGE,
                ops.BlockedStatus,
            )

        if not self.model.get_relation(constants.AIRFLOW_API_SERVER_ENDPOINT_NAME):
            self._config_provider.set_validation_errors()
            raise ExceptionWithStatusError(
                constants.WAITING_FOR_API_SERVER_RELATION_MESSAGE, ops.BlockedStatus
            )

        if (
            not self._api_server_requires.api_server_host
            or not self._api_server_requires.api_server_port
        ):
            raise ExceptionWithStatusError(
                constants.WAITING_FOR_API_SERVER_HOST_PORT_MESSAGE, ops.WaitingStatus
            )

        missing_core_components = self._config_provider.missing_core_components
        if missing_core_components:
            self._config_provider.set_validation_errors()

            raise ExceptionWithStatusError(
                constants.MISSING_INTEGRATIONS_MESSAGE_TEMPLATE.format(
                    missing_core_components=", ".join(missing_core_components)
                ),
                ops.BlockedStatus,
            )

        if not self._config_provider.are_airflow_versions_consistent:
            self._config_provider.set_validation_errors()

            raise ExceptionWithStatusError(
                constants.MISMATCHED_AIRFLOW_VERSIONS_MESSAGE, ops.BlockedStatus
            )

        if not self._config_provider.are_workload_image_hashes_consistent:
            self._config_provider.set_validation_errors()

            raise ExceptionWithStatusError(
                constants.MISMATCHED_WORKLOAD_IMAGE_HASHES_MESSAGE, ops.BlockedStatus
            )

        self._perform_dag_bundle_connection_checks()

    def _reconcile_dag_bundle_remote_connections(self) -> None:
        """Create/delete necessary Airflow connections for DAG bundle remotes."""
        if not self.unit.is_leader():
            return

        try:
            self._connection_manager.delete_stale_connections()
            self._connection_manager.create_or_update_s3_connections()
            self._connection_manager.create_or_update_git_connections()
        except (
            command_executor.CommandExecutionError,
            ops.pebble.PathError,
            connection_manager.InvalidAirflowConnectionsError,
        ):
            raise ExceptionWithStatusError(
                constants.ISSUE_RECONCILING_AIRFLOW_CONNECTIONS_MESSAGE,
                ops.BlockedStatus,
            )

    def _configure_pebble_layer(self) -> None:
        """Configure the Pebble layer to disable the default airflow service.

        The rock image runs 'airflow standalone' by default, but the coordinator
        only needs to run 'airflow db migrate'. This method disables the default
        service to ensure Airflow components are not running during migration.
        """
        self._container.add_layer(
            "airflow-coordinator", self._airflow_coordinator_layer, combine=True
        )
        self._container.replan()

    def _write_airflow_config(self) -> None:
        """Write the Airflow configuration file to the container."""
        airflow_coordinator.write_airflow_config(
            self._container,
            constants.AIRFLOW_CONFIG_PATH,
            self._airflow_config_template,
            {
                # Provider values first: coordinator-owned secrets must win any
                # clash. The `provider__` namespace filter already makes a clash
                # impossible; ordering keeps that true if the filter ever moves.
                **self._provider_sensitive_data,
                **self._config_generator.sensitive_config_values,
                "render_sensitive_data": True,
                "otel_service": self.app.name,
            },
            user=constants.WORKLOAD_USER,
            group=constants.WORKLOAD_GROUP,
        )

    def _run_db_migrate(self) -> None:
        """Run database migration in the workload container."""
        result = self._command_executor.run_db_migrate()
        if not result.success:
            raise ExceptionWithStatusError(
                constants.DB_MIGRATION_FAILED_MESSAGE, ops.BlockedStatus
            )

    def _update_oauth_config(self) -> None:
        """Update OAuth client config if relation exists."""
        if self.model.get_relation(constants.OAUTH_ENDPOINT_NAME):
            try:
                self._oauth_requirer.update_client_config(
                    oauth.ClientConfig(
                        redirect_uri=(
                            f"{self._config_generator._api_server_base_url}"
                            f"/{constants.OAUTH_REDIRECT_PATH}"
                        ),
                        scope=constants.OAUTH_SCOPE,
                        grant_types=["authorization_code", "refresh_token"],
                    )
                )
            except Exception:
                raise ExceptionWithStatusError(
                    constants.OAUTH_CLIENT_CONFIG_UPDATE_FAILED_MESSAGE, ops.BlockedStatus
                )

    @property
    def _active_status_message(self) -> str:
        """Return a single-line summary of the non-blocking notices, if any.

        `juju status` renders the message in a table column, so joining several
        sentences makes the first one unreadable. Only the most severe notice is
        shown and the rest are counted; every notice is logged at WARNING in full
        as it is raised.

        Notices are raised in the order reconciling happens to reach them, which
        is not the order an operator cares about, so they are sorted by severity
        before the first is picked.
        """
        if not self._status_messages:
            return ""
        severity = constants.PROVIDER_NOTICE_SEVERITY
        # `sorted` is stable, so anything not ranked keeps its arrival order
        # behind everything that is.
        first, *rest = sorted(
            self._status_messages,
            key=lambda message: severity.index(message) if message in severity else len(severity),
        )
        if not rest:
            return first
        return f"{first} (+{len(rest)} more, see logs)"

    def _reconcile(self, event: ops.EventBase) -> None:
        """Idempotent reconcile method to handle most relevant charm events."""
        if not self.unit.is_leader():
            return

        try:
            self._pin_postgres_database_name()
            self._otlp_requirer.publish()
            self._perform_checks()
            self._ensure_airflow_keys_generated()
            self._update_oauth_config()
            self._configure_pebble_layer()
            self._write_airflow_config()

            # Use peer relation data to track if db migration has run
            # TODO: once we have upgrade logic, we'll need to change the
            # conditions under which this state will be True/False.
            if not self._db_migration_ran:
                self._run_db_migrate()
                self._db_migration_ran = True

            self._reconcile_dag_bundle_remote_connections()

            sensitive_data = {
                # Provider values first; see _write_airflow_config.
                **self._provider_sensitive_data,
                **self._config_generator.sensitive_config_values,
                **self._webserver_config_generator.sensitive_values,
                "render_sensitive_data": True,
            }

            # We can decide which extra config we want to pass to the config_generator
            # Right now we only have one extra, but in the future we can make decisions
            # based on executors, providers, etc.
            self._config_provider.set_airflow_config(
                self._airflow_config_template,
                k8s_executor_pod_spec_template=self._kubernetes_executor_pod_spec,
                webserver_config_template=self._webserver_config_generator.webserver_config_template,
                sensitive_data=sensitive_data,
                tls_ca_chains=self.s3_tls_ca_chains,
                otlp_endpoint=self._otlp_endpoint,
                loki_endpoints=self._loki_push_api_endpoints,
                **(
                    {"extra_data": self._spark_service_account_data}
                    if self._spark_service_account_data
                    else {}
                ),
            )
            self._audit_security_state(self._security_audit_snapshot())

        except ExceptionWithStatusError as e:
            logger.error(e)
            self.unit.status = e.status
            return
        except webserver_config_generator.WebserverConfigError as e:
            self.unit.status = ops.BlockedStatus(str(e))
            return
        except command_executor.CommandExecutionError as e:
            logger.error(e)
            self.unit.status = ops.BlockedStatus(e.message)
            return

        # Dropped provider configuration is reported without blocking (spec 3.4).
        self.unit.status = ops.ActiveStatus(self._active_status_message)


if __name__ == "__main__":  # pragma: nocover
    ops.main(AirflowCoordinatorK8SOperatorCharm)
