# Copyright 2025 Canonical Ltd.
# See LICENSE file for licensing details.

"""Constants to be used in the Airflow Coordinator charm."""

AIRFLOW_COORDINATOR_RELATION_NAME = "airflow-coordinator"
AIRFLOW_API_SERVER_ENDPOINT_NAME = "airflow-api-server"
S3_ENDPOINT_NAME = "s3"
GIT_ENDPOINT_NAME = "git"
OAUTH_ENDPOINT_NAME = "oauth"
AIRFLOW_KUBERNETES_EXECUTOR_CONFIG_RELATION_NAME = "airflow-kubernetes-executor-config"
AIRFLOW_PROVIDER_CONFIGURATION_RELATION_NAME = "airflow-provider-configuration"
SEND_OTLP_RELATION_NAME = "send-otlp"
LOGGING_RELATION_NAME = "logging"
GRAFANA_DASHBOARDS_RELATION_NAME = "grafana-dashboards"
PROMETHEUS_ALERT_RULES_PATH = "src/alert_rules/prometheus"
LOKI_ALERT_RULES_PATH = "src/alert_rules/loki"
DEFAULT_OTEL_HTTP_PORT = 4318

PEER_RELATION_NAME = "coordinator-peers"

POSTGRES_RELATION_NAME = "postgres"

# postgresql-k8s 16 (and pgbouncer-k8s) create `charmed_<db>_owner` roles, so they
# reject database names longer than 49 characters (PostgreSQL identifiers are max 63).
POSTGRES_DATABASE_NAME_MAX_LENGTH = 49
POSTGRES_DATABASE_NAME_HASH_LENGTH = 12
POSTGRES_RESERVED_DATABASE_NAMES = frozenset({"databases", "postgres", "template0", "template1"})
# Peer app databag key pinning the requested database name across hooks and upgrades.
POSTGRES_DATABASE_NAME_KEY = "postgres_database_name"

WORKLOAD_CONTAINER_NAME = "airflow-coordinator"
AIRFLOW_HOME = "/opt/airflow"
AIRFLOW_CONFIG_PATH = f"{AIRFLOW_HOME}/airflow.cfg"
TLS_CA_CHAIN_FILEPATH_TEMPLATE = AIRFLOW_HOME + "/connection_certs/{filename}.pem"

WORKLOAD_USER = "ubuntu"
WORKLOAD_GROUP = "ubuntu"

SPARK_NAMESPACE = "airflow-spark"
SPARK_USERNAME = "spark"
SPARK_SERVICE_ACCOUNT_RELATION_NAME = "spark-service-account"

MISSING_POSTGRES_INTEGRATION_MESSAGE = "Missing integration with postgres"
WAITING_FOR_DATABASE_TO_BE_CREATED_MESSAGE = "Waiting for airflow database to be created"
WAITING_FOR_DATABASE_CONNECTION_MESSAGE = "Waiting for database connection info from postgres"
WAITING_FOR_CONTAINER_MESSAGE = "Waiting for workload container"
WAITING_FOR_PEER_RELATION_MESSAGE = "Waiting for peer relation"
DB_MIGRATION_FAILED_MESSAGE = "Database migration failed"
WAITING_FOR_API_SERVER_RELATION_MESSAGE = "Waiting for airflow_api_server interface integration"
WAITING_FOR_API_SERVER_HOST_PORT_MESSAGE = "Waiting for host+port information from api server"
MISMATCHED_AIRFLOW_VERSIONS_MESSAGE = "Integrated apps with mismatched airflow versions"
MISMATCHED_WORKLOAD_IMAGE_HASHES_MESSAGE = "Integrated apps with mismatched workload image hashes"
MISSING_INTEGRATIONS_MESSAGE_TEMPLATE = "Missing integrations with: {missing_core_components}"
INVALID_S3_RELATIONS_MESSAGE_TEMPLATE = "Invalid S3 relations: {relation_ids}"
INVALID_GIT_RELATIONS_MESSAGE_TEMPLATE = "Invalid git relations: {relation_ids}"
AIRFLOW_KEYS_SECRET_ERROR_MESSAGE = "Issue retrieving secret hosting airflow keys"
AIRFLOW_KEYS_SECRET_ADD_ERROR_MESSAGE = "Issue adding secret for airflow keys"
WAITING_FOR_KUBERNETES_EXECUTOR_CONFIG_MESSAGE = (
    "Waiting for configuration from the kubernetes executor charm"
)
WAITING_FOR_PROVIDER_CONFIG_MESSAGE = (
    "Waiting for configuration from the provider configurator charm"
)
WAITING_FOR_PROVIDER_CONFIG_SECRET_MESSAGE = (
    "Waiting for the provider configuration secret to be granted"
)
INVALID_PROVIDER_CONFIG_MESSAGE = "Ignored provider configuration: not valid INI"
INVALID_PROVIDER_SENSITIVE_DATA_MESSAGE = "Ignored provider configuration: invalid sensitive data"

# Juju's stderr for a withdrawn secret grant; ops has no typed exception for it.
SECRET_PERMISSION_DENIED_MARKER = "permission denied"

# Namespace every provider-supplied sensitive value must live under, so that it
# can never shadow a coordinator-owned placeholder such as `core__fernet_key`.
PROVIDER_SENSITIVE_KEY_PREFIX = "provider__"
DROPPED_PROVIDER_SENSITIVE_KEYS_MESSAGE = (
    f"Dropped provider sensitive values outside the `{PROVIDER_SENSITIVE_KEY_PREFIX}` namespace"
)
ESCAPED_PROVIDER_TEMPLATE_SYNTAX_MESSAGE = "Escaped template syntax in provider configuration"
# Layer 1 collision (spec 3.2.1 / 3.4): a provider key the coordinator itself
# sets is dropped and reported, non-blocking. The log names each dropped key; the
# status message is a single summary (the log carries the full list).
LAYER_1_COLLISION_LOG = (
    "Layer 1 collision: dropped provider configuration key '%s' set by the coordinator"
)
DROPPED_COLLIDING_PROVIDER_KEYS_MESSAGE = (
    "Dropped provider configuration that collides with coordinator configuration"
)

# Non-blocking provider notices, most severe first. `juju status` shows only the
# first one, so a notice meaning "the whole provider contribution was dropped"
# must never be hidden behind one meaning "part of it was adjusted" -- which is
# otherwise possible, since the sensitive-key and escaping notices are raised
# before the configuration is parsed.
PROVIDER_NOTICE_SEVERITY = (
    INVALID_PROVIDER_CONFIG_MESSAGE,
    INVALID_PROVIDER_SENSITIVE_DATA_MESSAGE,
    WAITING_FOR_PROVIDER_CONFIG_SECRET_MESSAGE,
    WAITING_FOR_PROVIDER_CONFIG_MESSAGE,
    DROPPED_PROVIDER_SENSITIVE_KEYS_MESSAGE,
    DROPPED_COLLIDING_PROVIDER_KEYS_MESSAGE,
    ESCAPED_PROVIDER_TEMPLATE_SYNTAX_MESSAGE,
)
MISSING_FERNET_KEY_SECRET_CONFIG_MESSAGE = "Waiting for fernet key secret configuration"
INVALID_FERNET_KEY_SECRET_MESSAGE = "Fernet key secret not valid"
MISSING_FERNET_KEY_IN_SECRET_MESSAGE = "Missing fernet key in secret"
ISSUE_RECONCILING_AIRFLOW_CONNECTIONS_MESSAGE = (
    "Internal issue while reconciling S3/git Airflow connections"
)

CORE_DEFAULT_TIMEZONE_CONFIG = "core_default_timezone"
CORE_MAX_ACTIVE_RUNS_PER_DAG_CONFIG = "core_max_active_runs_per_dag"
CORE_MAX_ACTIVE_TASKS_PER_DAG_CONFIG = "core_max_active_tasks_per_dag"
CORE_PARALLELISM_CONFIG = "core_parallelism"
DAG_PROCESSOR_PARSING_PROCESSES_CONFIG = "dag_processor_parsing_processes"
DATABASE_SQL_ALCHEMY_POOL_SIZE_CONFIG = "database_sql_alchemy_pool_size"
TRIGGERER_CAPACITY_CONFIG = "triggerer_capacity"
ENABLE_USER_REGISTRATION_CONFIG = "enable_user_registration"

INVALID_CONFIG_MESSAGE = "Invalid value for `{config_name}` config"

AIRFLOW_KEYS_SECRET = "airflow_keys_secret_id"
AIRFLOW_KEYS_SECRET_LABEL = "airflow-keys-secret"
APP_ID = "airflow.coordinator"
SECURITY_AUDIT_STATE = "security_audit_state"

FERNET_KEY_SECRET_CONFIG = "fernet_key_secret"
FERNET_KEY = "fernet-key"

IDP_GROUPS_FOR_ADMIN_CONFIG = "idp_groups_for_admin"
IDP_GROUPS_FOR_OP_CONFIG = "idp_groups_for_op"
IDP_GROUPS_FOR_USER_CONFIG = "idp_groups_for_user"
IDP_GROUPS_FOR_VIEWER_CONFIG = "idp_groups_for_viewer"
IDP_GROUPS_FOR_PUBLIC_CONFIG = "idp_groups_for_public"
IDP_DEFAULT_ROLE_CONFIG = "idp_default_role"

IDP_GROUPS_CONFIGS = [
    IDP_GROUPS_FOR_ADMIN_CONFIG,
    IDP_GROUPS_FOR_OP_CONFIG,
    IDP_GROUPS_FOR_USER_CONFIG,
    IDP_GROUPS_FOR_VIEWER_CONFIG,
    IDP_GROUPS_FOR_PUBLIC_CONFIG,
]

# Airflow 3's FAB auth manager mounts its views under `/auth`, so FAB builds
# its OAuth callback as `/auth/oauth-authorized/<provider>`. The redirect_uri
# registered with the provider must match this exactly, otherwise the
# authorization request is rejected as unregistered.
OAUTH_REDIRECT_PATH = "auth/oauth-authorized/hydra"
OAUTH_SCOPE = "openid email profile offline"

OAUTH_CLIENT_CONFIG_UPDATE_FAILED_MESSAGE = "Failed to update OAuth client config"
WAITING_FOR_OAUTH_PROVIDER_INFO_MESSAGE = "Waiting for OAuth provider info from relation"
INVALID_OAUTH_RELATION_MESSAGE = "Invalid OAuth relation data"

FAB_AUTH_MANAGER_CLASS = "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager"
