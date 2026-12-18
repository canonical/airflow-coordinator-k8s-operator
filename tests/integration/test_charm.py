# Copyright 2025 Canonical Ltd.
# See LICENSE file for licensing details.
#
# The integration tests use the Jubilant library. See https://documentation.ubuntu.com/jubilant/
# To learn more about testing, see https://documentation.ubuntu.com/ops/latest/explanation/testing/

import collections.abc
import json
import logging
import pathlib
import re
import time
import urllib.parse

import cosl
import cryptography.fernet
import jubilant
import yaml

import constants

logger = logging.getLogger(__name__)

CORE_CHARM_METADATA = yaml.safe_load(
    pathlib.Path("tests/integration/mock-core-charm/charmcraft.yaml").read_text()
)
CHARMCRAFT_FILE = yaml.safe_load(pathlib.Path("./charmcraft.yaml").read_text())
WORKLOAD_IMAGE = image_path = CHARMCRAFT_FILE["resources"]["airflow-coordinator-image"][
    "upstream-source"
]
AIRFLOW_VERSION = "3.1.0"
WORKLOAD_IMAGE_HASH = "somehash"
AIRFLOW_COMPONENTS = sorted(
    [
        "scheduler",
        "api-server",
        "triggerer",
        "dag-processor",
    ]
)

# Populated during test_relate_and_config_validation so later tests can
# verify the airflow keys remain identical across relation break/recreate cycles.
_initial_airflow_keys: dict[str, str] = {}


def test_deploy(juju: jubilant.Juju, charm: pathlib.Path, mock_core_charm: pathlib.Path):
    """Deploy the charm under test."""
    logger.info("Deploying coordinator + postgresql")

    fernet_key = cryptography.fernet.Fernet.generate_key().decode()

    fernet_key_secret_uri = juju.add_secret(
        name="fernet-key-secret",
        content={
            constants.FERNET_KEY: fernet_key,
        },
    )

    juju.deploy(
        charm.resolve(),
        app="airflow-coordinator-k8s",
        resources={"airflow-coordinator-image": WORKLOAD_IMAGE},
    )

    juju.grant_secret(fernet_key_secret_uri, "airflow-coordinator-k8s")

    juju.config(
        "airflow-coordinator-k8s",
        {
            constants.FERNET_KEY_SECRET_CONFIG: fernet_key_secret_uri,
        },
    )

    # TODO: change postgres to 16/stable once released
    juju.deploy(
        "postgresql-k8s",
        channel="14/stable",
        trust=True,
    )

    juju.wait(
        lambda status: (
            jubilant.all_blocked(status, "airflow-coordinator-k8s")
            and status.apps["airflow-coordinator-k8s"].app_status.message
            == constants.MISSING_POSTGRES_INTEGRATION_MESSAGE
        )
    )

    logger.info("Integrating coordinator <-> postgres")

    juju.integrate("airflow-coordinator-k8s", "postgresql-k8s")

    juju.wait(lambda status: jubilant.all_blocked(status, "airflow-coordinator-k8s"))

    logger.info("Deploying mocked core charms")

    for component in AIRFLOW_COMPONENTS:
        juju.deploy(
            mock_core_charm.resolve(),
            app=f"airflow-{component}-mock",
            config={
                "component": component,
                "airflow_version": AIRFLOW_VERSION,
                "workload_image_hash": WORKLOAD_IMAGE_HASH,
            },
            resources={
                "workload-container": CORE_CHARM_METADATA["resources"]["workload-container"][
                    "upstream-source"
                ],
            },
        )

    for component in AIRFLOW_COMPONENTS:
        assert (
            juju.run(
                f"airflow-{component}-mock/0",
                "check-ready",
            ).results["ready"]
            == "False"
        )


def test_relate_and_config_validation(juju: jubilant.Juju):
    """Relate all the components and confirm proper transfer of config and sensitive data."""
    logger.info(
        "Integrating coordinator:airflow-api-server <-> mocked api-server:airflow-api-server"
    )

    juju.integrate(
        "airflow-coordinator-k8s:airflow-api-server", "airflow-api-server-mock:airflow-api-server"
    )

    logger.info("Integrating coordinator <-> mocked core charms")

    for component in AIRFLOW_COMPONENTS:
        juju.integrate(
            "airflow-coordinator-k8s:airflow-coordinator",
            f"airflow-{component}-mock:airflow-coordinator",
        )

    juju.wait(jubilant.all_active)

    airflow_configs, all_sensitive_data = set(), []

    for component in AIRFLOW_COMPONENTS:
        assert (
            juju.run(
                f"airflow-{component}-mock/0",
                "check-ready",
            ).results["ready"]
            == "True"
        )

        config = juju.run(f"airflow-{component}-mock/0", "get-airflow-config").results[
            "airflow-config"
        ]
        airflow_configs.add(config)

        sensitive_data = juju.run(
            f"airflow-{component}-mock/0",
            "get-relation-sensitive-data",
        ).results["sensitive-data"]

        if sensitive_data not in all_sensitive_data:
            all_sensitive_data.append(sensitive_data)

    assert len(airflow_configs) == 1
    assert len(all_sensitive_data) == 1

    internal_url = f"http://airflow-api-server-mock-endpoints.{juju.model}.svc.cluster.local:8080"
    config = next(iter(airflow_configs))
    assert f"base_url = {internal_url}" in config
    assert f"execution_api_server_url = {internal_url}/execution/" in config

    sensitive = json.loads(all_sensitive_data[0])
    assert "postgresql+psycopg2://" in sensitive["database__sql_alchemy_conn"]
    assert "api__secret_key" in sensitive
    assert "api_auth__jwt_secret" in sensitive
    assert "core__fernet_key" in sensitive
    assert len(sensitive["api__secret_key"]) == 64
    assert len(sensitive["api_auth__jwt_secret"]) == 64
    # Fernet key is base64-encoded 32 bytes = 44 chars
    assert len(sensitive["core__fernet_key"]) == 44

    # Verify secret_key and jwt_secret are rendered in the config file
    config = next(iter(airflow_configs))
    assert f"secret_key = {sensitive['api__secret_key']}" in config
    assert f"jwt_secret = {sensitive['api_auth__jwt_secret']}" in config
    assert f"fernet_key = {sensitive['core__fernet_key']}" in config

    # Store initial key values for persistence checks in later tests
    _initial_airflow_keys["api__secret_key"] = sensitive["api__secret_key"]
    _initial_airflow_keys["api_auth__jwt_secret"] = sensitive["api_auth__jwt_secret"]
    _initial_airflow_keys["core__fernet_key"] = sensitive["core__fernet_key"]


def test_remove_and_recreate_integrations(juju: jubilant.Juju):
    """Remove and recreate integrations to ensure appropriate behavior."""
    logger.info("Cleaning files in mock core charms")
    for component in AIRFLOW_COMPONENTS:
        juju.run(
            f"airflow-{component}-mock/0",
            "clean-files",
        )

    logger.info("Breaking integrations between coordinator <-> mocked core charms")

    for component in AIRFLOW_COMPONENTS:
        juju.remove_relation(
            "airflow-coordinator-k8s:airflow-coordinator",
            f"airflow-{component}-mock:airflow-coordinator",
        )

    juju.wait(
        lambda status: (
            jubilant.all_blocked(status, "airflow-coordinator-k8s")
            and status.apps["airflow-coordinator-k8s"].app_status.message
            == constants.MISSING_INTEGRATIONS_MESSAGE_TEMPLATE.format(
                missing_core_components=", ".join(AIRFLOW_COMPONENTS)
            )
        )
    )

    for component in AIRFLOW_COMPONENTS:
        assert (
            juju.run(
                f"airflow-{component}-mock/0",
                "check-ready",
            ).results["ready"]
            == "False"
        )

    for component in AIRFLOW_COMPONENTS:
        juju.integrate(
            "airflow-coordinator-k8s:airflow-coordinator",
            f"airflow-{component}-mock:airflow-coordinator",
        )

    juju.wait(jubilant.all_active)

    airflow_configs, all_sensitive_data = set(), []

    for component in AIRFLOW_COMPONENTS:
        assert (
            juju.run(
                f"airflow-{component}-mock/0",
                "check-ready",
            ).results["ready"]
            == "True"
        )

        config = juju.run(f"airflow-{component}-mock/0", "get-airflow-config").results[
            "airflow-config"
        ]
        airflow_configs.add(config)

        sensitive_data = juju.run(
            f"airflow-{component}-mock/0",
            "get-relation-sensitive-data",
        ).results["sensitive-data"]

        if sensitive_data not in all_sensitive_data:
            all_sensitive_data.append(sensitive_data)

    assert len(airflow_configs) == 1
    assert len(all_sensitive_data) == 1

    sensitive = json.loads(all_sensitive_data[0])
    assert "postgresql+psycopg2://" in sensitive["database__sql_alchemy_conn"]
    assert "api__secret_key" in sensitive
    assert "api_auth__jwt_secret" in sensitive
    assert "core__fernet_key" in sensitive
    assert len(sensitive["api__secret_key"]) == 64
    assert len(sensitive["api_auth__jwt_secret"]) == 64
    assert len(sensitive["core__fernet_key"]) == 44


def test_remove_and_recreate_limited_integrations(juju: jubilant.Juju):
    """Remove and recreate limited integrations to ensure appropriate behavior."""
    logger.info("Cleaning files in mock core charms")
    for component in AIRFLOW_COMPONENTS:
        juju.run(
            f"airflow-{component}-mock/0",
            "clean-files",
        )

    logger.info("Breaking integrations between coordinator <-> some mocked core charms")

    unrelated_components = ["api-server", "scheduler"]

    for component in unrelated_components:
        juju.remove_relation(
            "airflow-coordinator-k8s:airflow-coordinator",
            f"airflow-{component}-mock:airflow-coordinator",
        )

    juju.wait(
        lambda status: (
            jubilant.all_blocked(status, "airflow-coordinator-k8s")
            and status.apps["airflow-coordinator-k8s"].app_status.message
            == constants.MISSING_INTEGRATIONS_MESSAGE_TEMPLATE.format(
                missing_core_components=", ".join(unrelated_components)
            )
        )
    )

    for component in AIRFLOW_COMPONENTS:
        assert (
            juju.run(
                f"airflow-{component}-mock/0",
                "check-ready",
            ).results["ready"]
            == "False"
        )

    for component in unrelated_components:
        juju.integrate(
            "airflow-coordinator-k8s:airflow-coordinator",
            f"airflow-{component}-mock:airflow-coordinator",
        )

    juju.wait(jubilant.all_active)

    airflow_configs, all_sensitive_data = set(), []

    for component in AIRFLOW_COMPONENTS:
        assert (
            juju.run(
                f"airflow-{component}-mock/0",
                "check-ready",
            ).results["ready"]
            == "True"
        )

        config = juju.run(f"airflow-{component}-mock/0", "get-airflow-config").results[
            "airflow-config"
        ]
        airflow_configs.add(config)

        sensitive_data = juju.run(
            f"airflow-{component}-mock/0",
            "get-relation-sensitive-data",
        ).results["sensitive-data"]

        if sensitive_data not in all_sensitive_data:
            all_sensitive_data.append(sensitive_data)

    assert len(airflow_configs) == 1
    assert len(all_sensitive_data) == 1

    sensitive = json.loads(all_sensitive_data[0])
    assert "postgresql+psycopg2://" in sensitive["database__sql_alchemy_conn"]
    assert "api__secret_key" in sensitive
    assert "api_auth__jwt_secret" in sensitive
    assert "core__fernet_key" in sensitive
    assert len(sensitive["api__secret_key"]) == 64
    assert len(sensitive["api_auth__jwt_secret"]) == 64
    assert len(sensitive["core__fernet_key"]) == 44


def test_break_and_recreate_postgres_relation(juju: jubilant.Juju):
    """Ensure breaking postgres relation halts cluster + recreating relation resumes cluster."""
    logger.info("Breaking integration between coordinator <-> postgres")

    juju.remove_relation("airflow-coordinator-k8s", "postgresql-k8s")

    juju.wait(
        lambda status: (
            jubilant.all_blocked(status, "airflow-coordinator-k8s")
            and status.apps["airflow-coordinator-k8s"].app_status.message
            == constants.MISSING_POSTGRES_INTEGRATION_MESSAGE
        )
    )

    for component in AIRFLOW_COMPONENTS:
        assert juju.run(f"airflow-{component}-mock/0", "check-ready").results["ready"] == "False"

    logger.info("Recreate integration between coordinator <-> postgres")

    juju.integrate("airflow-coordinator-k8s", "postgresql-k8s")

    juju.wait(jubilant.all_active)

    airflow_configs, all_sensitive_data = set(), []

    for component in AIRFLOW_COMPONENTS:
        assert (
            juju.run(
                f"airflow-{component}-mock/0",
                "check-ready",
            ).results["ready"]
            == "True"
        )

        config = juju.run(f"airflow-{component}-mock/0", "get-airflow-config").results[
            "airflow-config"
        ]
        airflow_configs.add(config)

        sensitive_data = juju.run(
            f"airflow-{component}-mock/0",
            "get-relation-sensitive-data",
        ).results["sensitive-data"]

        if sensitive_data not in all_sensitive_data:
            all_sensitive_data.append(sensitive_data)

    assert len(airflow_configs) == 1
    assert len(all_sensitive_data) == 1

    sensitive = json.loads(all_sensitive_data[0])
    assert "postgresql+psycopg2://" in sensitive["database__sql_alchemy_conn"]
    assert "api__secret_key" in sensitive
    assert "api_auth__jwt_secret" in sensitive
    assert "core__fernet_key" in sensitive
    assert len(sensitive["api__secret_key"]) == 64
    assert len(sensitive["api_auth__jwt_secret"]) == 64
    assert len(sensitive["core__fernet_key"]) == 44


def test_airflow_keys_persist_across_relation_cycles(juju: jubilant.Juju):
    """Verify airflow keys remain identical after all relation break/recreate cycles."""
    assert _initial_airflow_keys, (
        "Initial keys not captured from test_relate_and_config_validation"
    )

    for component in AIRFLOW_COMPONENTS:
        sensitive_data = juju.run(
            f"airflow-{component}-mock/0",
            "get-relation-sensitive-data",
        ).results["sensitive-data"]

        sensitive = json.loads(sensitive_data)
        assert sensitive["api__secret_key"] == _initial_airflow_keys["api__secret_key"], (
            f"{component}: api__secret_key changed after relation cycles"
        )
        assert (
            sensitive["api_auth__jwt_secret"] == _initial_airflow_keys["api_auth__jwt_secret"]
        ), f"{component}: api_auth__jwt_secret changed after relation cycles"
        assert sensitive["core__fernet_key"] == _initial_airflow_keys["core__fernet_key"], (
            f"{component}: core__fernet_key changed after relation cycles"
        )


# --------------------------------------------------------------------------- #
# Provider configuration (airflow_provider_configuration relation)
#
# These run against the deployment built up by the tests above, so the
# assertions can check that provider configuration reaches every core charm,
# not just the coordinator. The mock provider publishes without validating, which
# is what makes it useful: the coordinator's sanitiser is the component under
# test and it must hold even when the provider is hostile or broken.
# --------------------------------------------------------------------------- #

PROVIDER_APP = "mock-provider"

# A template exercising every Jinja2 construct the sanitiser neutralises. The
# `leak` option is the important one: `core__fernet_key` is a real key in the
# coordinator's own render context, so if escaping regressed this renders the
# live Fernet key into a provider-controlled option.
HOSTILE_TEMPLATE = """\
[provider_escaping]
ssti = {{ ''.__class__.__mro__[1].__subclasses__() }}
leak = {{ core__fernet_key }}
loop = {% for x in range(3) %}x{% endfor %}
comment = {# hidden #}
fused = {{{ provider__demo__token }}
resolved = {{ provider__demo__token }}
"""

PROVIDER_TOKEN = "s3cr3t-provider-token"


def _core_charm_config(juju: jubilant.Juju, component: str) -> str:
    """Return the airflow.cfg one mocked core charm currently holds."""
    return juju.run(f"airflow-{component}-mock/0", "get-airflow-config").results["airflow-config"]


def _core_charm_configs(juju: jubilant.Juju) -> set[str]:
    """Return the distinct airflow.cfg contents across all mocked core charms."""
    return {_core_charm_config(juju, component) for component in AIRFLOW_COMPONENTS}


_OTELCOL_METRIC_LINE_RE = re.compile(
    r"^otelcol_receiver_accepted_metric_points(?:\{([^}]*)\})?\s+([0-9.eE+-]+)$",
    re.MULTILINE,
)


def _otelcol_accepted_metric_points(juju: jubilant.Juju) -> float | None:
    """Return the HTTP OTLP accepted metric points counter from otelcol self-monitoring.

    Returns None when the series has not been emitted yet (before any OTLP metric
    point has been received by the collector).
    """
    out = juju.ssh("otelcol/0", "curl -s http://localhost:8888/metrics")
    for match in _OTELCOL_METRIC_LINE_RE.finditer(out):
        labels = match.group(1) or ""
        if 'receiver="otlp' in labels and 'transport="http"' in labels:
            return float(match.group(2))
    return None


def _assert_airflow_metric_reaches_otelcol(juju: jubilant.Juju, timeout: int = 60) -> None:
    """Emit an Airflow metric using /airflow.cfg and poll until otelcol records it."""
    before_points = _otelcol_accepted_metric_points(juju) or 0.0
    deadline = time.monotonic() + timeout
    last_points: float | None = None

    while time.monotonic() < deadline:
        juju.ssh(
            "airflow-scheduler-mock/0",
            "AIRFLOW_CONFIG=/airflow.cfg python3 -c "
            '"from opentelemetry import metrics; from airflow.stats import Stats; '
            "Stats.incr('test_metric'); "
            "assert type(Stats.instance).__name__ == 'SafeOtelLogger', "
            "type(Stats.instance).__name__; "
            'metrics.get_meter_provider().force_flush()"',
            container="workload",
        )
        last_points = _otelcol_accepted_metric_points(juju)
        if last_points is not None and last_points > before_points:
            return
        time.sleep(5)

    raise AssertionError(
        f"Expected otelcol_receiver_accepted_metric_points > {before_points} within {timeout}s, "
        f"got {last_points!r}"
    )


def _wait_for_core_configs(
    juju: jubilant.Juju,
    predicate: collections.abc.Callable[[str], bool],
    timeout: int = 300,
) -> str:
    """Return the config once every core charm agrees on one satisfying ``predicate``.

    Publishing provider configuration never takes any unit out of ``active``, so
    waiting on ``all_active`` would return before the relation-changed hooks have
    even fired and assert against the previous config. The settled state has to be
    identified by its content instead.

    Requiring a single distinct config across all four core charms also makes this
    assert propagation rather than just the coordinator's local view. Polling all
    four every pass is wasteful though -- an action costs several times what a
    status call does -- so each pass probes a single charm and the agreement check
    only runs once that probe looks settled.

    A charm that chokes on the published configuration lands in ``error`` and stays
    there, so ``all_active`` can never come true and the wait would otherwise burn
    its full timeout and report nothing but "timed out". Tripping on ``any_error``
    instead fails in seconds and puts the offending unit's status in the message.
    """
    deadline = time.monotonic() + timeout
    configs: set[str] = set()

    while True:
        # Without an explicit timeout `juju.wait` uses its own (far longer)
        # default, so a model that never reaches `all_active` would overrun this
        # helper's advertised deadline by minutes.
        remaining = deadline - time.monotonic()
        if remaining > 0:
            juju.wait(jubilant.all_active, error=jubilant.any_error, timeout=remaining)

            # Cheap single-charm probe first: if the coordinator has not even
            # rendered the expected config yet, there is nothing for the other
            # three to have converged on.
            if predicate(_core_charm_config(juju, AIRFLOW_COMPONENTS[0])):
                configs = _core_charm_configs(juju)
                if len(configs) == 1 and predicate(next(iter(configs))):
                    return next(iter(configs))

        if time.monotonic() > deadline:
            raise AssertionError(
                f"Core charms did not converge on the expected config within {timeout}s "
                f"({len(configs)} distinct config(s) observed)"
            )
        time.sleep(5)


def test_provider_configuration_is_merged_and_distributed(
    juju: jubilant.Juju, mock_provider_charm: pathlib.Path
):
    """Provider config reaches every core charm with its sensitive values resolved."""
    logger.info("Deploying mock provider configurator")

    juju.deploy(mock_provider_charm.resolve(), app=PROVIDER_APP)
    juju.wait(lambda status: jubilant.all_active(status, PROVIDER_APP))

    juju.integrate(
        "airflow-coordinator-k8s:airflow-provider-configuration",
        f"{PROVIDER_APP}:airflow-provider-configuration",
    )

    juju.run(
        f"{PROVIDER_APP}/0",
        "set-configuration",
        {
            "configuration": "[provider_demo]\nconn_id = {{ provider__demo__token }}\n",
            "sensitive-data": json.dumps({"provider__demo__token": PROVIDER_TOKEN}),
        },
    )

    config = _wait_for_core_configs(juju, lambda c: "[provider_demo]" in c)

    assert f"conn_id = {PROVIDER_TOKEN}" in config

    # Coordinator-owned configuration must survive the merge untouched.
    assert f"fernet_key = {_initial_airflow_keys['core__fernet_key']}" in config


def test_provider_configuration_jinja_is_escaped(juju: jubilant.Juju):
    """A hostile template renders as literal text instead of being evaluated."""
    juju.run(
        f"{PROVIDER_APP}/0",
        "set-configuration",
        {
            "configuration": HOSTILE_TEMPLATE,
            "sensitive-data": json.dumps({"provider__demo__token": PROVIDER_TOKEN}),
        },
    )

    config = _wait_for_core_configs(juju, lambda c: "[provider_escaping]" in c)

    # Every construct survives as the literal characters the provider sent.
    assert "ssti = {{ ''.__class__.__mro__[1].__subclasses__() }}" in config
    assert "loop = {% for x in range(3) %}x{% endfor %}" in config
    assert "comment = {# hidden #}" in config

    # The coordinator's Fernet key is in scope while this template renders, so
    # this asserts the escaping actually prevents exfiltration rather than just
    # producing syntactically inert output.
    assert "leak = {{ core__fernet_key }}" in config
    fernet_key = _initial_airflow_keys["core__fernet_key"]
    assert f"leak = {fernet_key}" not in config

    # Namespaced placeholders are still substituted, including one deliberately
    # fused against a stray brace, which previously produced `{{{ ... }}` and
    # crashed every charm rendering the template.
    assert f"fused = {{{PROVIDER_TOKEN}" in config
    assert f"resolved = {PROVIDER_TOKEN}" in config


def test_provider_sensitive_keys_outside_namespace_are_dropped(juju: jubilant.Juju):
    """A provider cannot override coordinator-owned sensitive values."""
    juju.run(
        f"{PROVIDER_APP}/0",
        "set-configuration",
        {
            "configuration": "[provider_demo]\nconn_id = {{ provider__demo__token }}\n",
            "sensitive-data": json.dumps(
                {
                    "provider__demo__token": PROVIDER_TOKEN,
                    # Not in the `provider__` namespace: must never reach the
                    # render context, or a provider could rewrite the key that
                    # protects every stored Airflow connection.
                    "core__fernet_key": "attacker-controlled-fernet-key",
                }
            ),
        },
    )

    juju.wait(
        lambda status: (
            jubilant.all_active(status)
            and constants.DROPPED_PROVIDER_SENSITIVE_KEYS_MESSAGE
            in status.apps["airflow-coordinator-k8s"].app_status.message
        ),
        error=jubilant.any_error,
    )

    config = _wait_for_core_configs(juju, lambda c: "[provider_demo]" in c)

    assert f"fernet_key = {_initial_airflow_keys['core__fernet_key']}" in config
    assert "attacker-controlled-fernet-key" not in config


def test_provider_malformed_config_does_not_stop_distribution(juju: jubilant.Juju):
    """Malformed provider INI is dropped without wedging the coordinator.

    Blocking here would stop `set_airflow_config` running at all, so a single
    malformed character in another application's file would withhold every
    configuration update from every core charm -- a cheaper denial of service
    than any of the injection paths this suite covers. Only an integration test
    can show distribution genuinely continues, since the failure is in what the
    coordinator does *after* rendering.
    """
    juju.run(
        f"{PROVIDER_APP}/0",
        "set-configuration",
        {
            # No section header: configparser.MissingSectionHeaderError.
            "configuration": "key_without_section = value\n",
            "sensitive-data": json.dumps({"provider__demo__token": PROVIDER_TOKEN}),
        },
    )

    juju.wait(
        lambda status: (
            jubilant.all_active(status)
            and constants.INVALID_PROVIDER_CONFIG_MESSAGE
            in status.apps["airflow-coordinator-k8s"].app_status.message
        ),
        error=jubilant.any_error,
    )

    config = _wait_for_core_configs(juju, lambda c: "[provider_demo]" not in c)

    # The provider contribution is gone, but the coordinator's own configuration
    # still reached every core charm.
    assert "key_without_section" not in config
    assert f"fernet_key = {_initial_airflow_keys['core__fernet_key']}" in config

    # Restore a usable configuration so the following tests start from a state
    # where the provider contribution is actually present, and to show the
    # notice clears without operator intervention.
    juju.run(
        f"{PROVIDER_APP}/0",
        "set-configuration",
        {
            "configuration": "[provider_demo]\nconn_id = {{ provider__demo__token }}\n",
            "sensitive-data": json.dumps({"provider__demo__token": PROVIDER_TOKEN}),
        },
    )

    _wait_for_core_configs(juju, lambda c: "[provider_demo]" in c)


def test_provider_colliding_keys_are_dropped(juju: jubilant.Juju):
    """Layer 1: keys the coordinator renders are dropped, their siblings are not.

    ``[scheduler]`` rather than ``[core]`` because the configurator's Layer 2
    denylist strips ``[core]``, ``[database]`` and ``[api]`` upstream, leaving
    Layer 1 as the only guard on the sections Layer 2 allows through.
    """
    juju.run(
        f"{PROVIDER_APP}/0",
        "set-configuration",
        {
            "configuration": (
                "[provider_demo]\nconn_id = {{ provider__demo__token }}\n"
                # enable_healthcheck is rendered by the coordinator; the other is not.
                "[scheduler]\nenable_healthcheck = False\nmax_tis_per_query = 1\n"
            ),
            "sensitive-data": json.dumps({"provider__demo__token": PROVIDER_TOKEN}),
        },
    )

    juju.wait(
        lambda status: (
            jubilant.all_active(status)
            and constants.DROPPED_COLLIDING_PROVIDER_KEYS_MESSAGE
            in status.apps["airflow-coordinator-k8s"].app_status.message
        ),
        error=jubilant.any_error,
    )

    config = _wait_for_core_configs(juju, lambda c: "max_tis_per_query" in c)

    # The coordinator's value reaches airflow.cfg; the provider's is gone.
    assert "enable_healthcheck = True" in config
    assert "enable_healthcheck = False" not in config

    # An option in the same section that the coordinator does not render is
    # unaffected -- only the collision is dropped, not the section.
    assert "max_tis_per_query = 1" in config

    # Restore the plain provider contribution, which also shows the notice
    # clearing without operator intervention (spec 3.4: drops are non-blocking).
    juju.run(
        f"{PROVIDER_APP}/0",
        "set-configuration",
        {
            "configuration": "[provider_demo]\nconn_id = {{ provider__demo__token }}\n",
            "sensitive-data": json.dumps({"provider__demo__token": PROVIDER_TOKEN}),
        },
    )

    juju.wait(
        lambda status: (
            jubilant.all_active(status)
            and constants.DROPPED_COLLIDING_PROVIDER_KEYS_MESSAGE
            not in status.apps["airflow-coordinator-k8s"].app_status.message
        ),
        error=jubilant.any_error,
    )

    _wait_for_core_configs(juju, lambda c: "max_tis_per_query" not in c)


def test_provider_configuration_dropped_when_secret_unreadable(juju: jubilant.Juju):
    """Revoking the secret drops provider config without blocking the coordinator.

    This is the branch that only exists because a revoked secret surfaces as a
    bare ModelError. No Scenario test can reach it, since the behaviour comes
    from Juju rather than from ops.
    """
    juju.run(f"{PROVIDER_APP}/0", "revoke-secret")

    juju.wait(
        lambda status: (
            jubilant.all_active(status)
            and constants.WAITING_FOR_PROVIDER_CONFIG_SECRET_MESSAGE
            in status.apps["airflow-coordinator-k8s"].app_status.message
        ),
        error=jubilant.any_error,
    )

    config = _wait_for_core_configs(juju, lambda c: "[provider_demo]" not in c)

    # The whole provider contribution is withdrawn: partially rendered config
    # with empty placeholders would be worse than none at all.
    assert PROVIDER_TOKEN not in config
    assert f"fernet_key = {_initial_airflow_keys['core__fernet_key']}" in config


def test_provider_relation_removed_restores_baseline(juju: jubilant.Juju):
    """Removing the provider relation returns the config to its pre-provider state."""
    juju.remove_relation(
        "airflow-coordinator-k8s:airflow-provider-configuration",
        f"{PROVIDER_APP}:airflow-provider-configuration",
    )

    juju.wait(
        lambda status: (
            jubilant.all_active(status)
            and status.apps["airflow-coordinator-k8s"].app_status.message == ""
        ),
        error=jubilant.any_error,
    )

    config = _wait_for_core_configs(juju, lambda c: "provider_demo" not in c)

    assert "provider_escaping" not in config
    assert f"fernet_key = {_initial_airflow_keys['core__fernet_key']}" in config


def test_send_otlp_integration(juju: jubilant.Juju):
    """Deploy opentelemetry-collector-k8s and verify send-otlp integration."""
    logger.info("Deploying opentelemetry-collector-k8s")
    juju.deploy(
        "opentelemetry-collector-k8s",
        app="otelcol",
        channel="0.130/stable",
        trust=True,
    )

    try:
        logger.info("Integrating coordinator:send-otlp <-> otelcol:receive-otlp")
        juju.integrate(
            "airflow-coordinator-k8s:send-otlp",
            "otelcol:receive-otlp",
        )

        juju.wait(
            lambda status: (
                jubilant.all_active(
                    status,
                    "airflow-coordinator-k8s",
                    *[f"airflow-{c}-mock" for c in AIRFLOW_COMPONENTS],
                )
                and jubilant.all_blocked(status, "otelcol")
                and jubilant.all_agents_idle(status)
            ),
            error=jubilant.any_error,
            successes=3,
            delay=5,
        )

        status = juju.status()
        assert "send-otlp" in status.apps["airflow-coordinator-k8s"].relations

        # Verify coordinator -> collector direction (published metadata & rules)
        otelcol_unit_info = json.loads(
            juju.cli("show-unit", "otelcol/0", "--endpoint", "receive-otlp", "--format", "json")
        )
        otelcol_app_data = otelcol_unit_info["otelcol/0"]["relation-info"][0]["application-data"]
        assert "metadata" in otelcol_app_data
        assert "rules" in otelcol_app_data
        decompressed_rules = json.loads(cosl.LZMABase64.decompress(otelcol_app_data["rules"]))
        promql_rules_by_name = {
            rule["alert"]: rule
            for group in decompressed_rules["promql"]["groups"]
            for rule in group["rules"]
        }
        expected_promql_alerts = {
            "ApacheAirflowStarvingPoolTasks",
            "ApacheAirflowDAGScheduleDelayCritical",
            "ApacheAirflowDAGFailures",
            "AirflowSchedulerUnhealthy",
            "AirflowDAGProcessorUnhealthy",
            "AirflowTriggererUnhealthy",
        }
        assert expected_promql_alerts.issubset(promql_rules_by_name)
        for alert_name in expected_promql_alerts:
            rule = promql_rules_by_name[alert_name]
            expected_severity = (
                "warning" if alert_name == "ApacheAirflowDAGFailures" else "critical"
            )
            assert rule["labels"]["severity"] == expected_severity
            assert rule["labels"]["juju_model"] == juju.model
            assert rule["labels"]["juju_application"] == "airflow-coordinator-k8s"
            assert "target_info{" in rule["expr"]
            assert 'juju_application=~".+"' in rule["expr"]

        logql_rules_by_name = {
            rule["alert"]: rule
            for group in decompressed_rules["logql"]["groups"]
            for rule in group["rules"]
        }
        assert "HighErrorLogRate" in logql_rules_by_name
        loki_rule = logql_rules_by_name["HighErrorLogRate"]
        assert loki_rule["labels"]["severity"] == "critical"
        assert loki_rule["labels"]["juju_model"] == juju.model
        assert loki_rule["labels"]["juju_application"] == "airflow-coordinator-k8s"
        assert 'juju_application=~".+"' in loki_rule["expr"]
        assert '| detected_level="error"' in loki_rule["expr"]

        # Verify collector -> coordinator direction (received HTTP OTLP endpoint)
        coordinator_unit_info = json.loads(
            juju.cli(
                "show-unit",
                "airflow-coordinator-k8s/0",
                "--endpoint",
                "send-otlp",
                "--format",
                "json",
            )
        )
        coordinator_app_data = coordinator_unit_info["airflow-coordinator-k8s/0"]["relation-info"][
            0
        ]["application-data"]
        assert "event" not in coordinator_app_data
        endpoints = json.loads(coordinator_app_data["endpoints"])
        http_endpoints = [ep["endpoint"] for ep in endpoints if ep.get("protocol") == "http"]
        assert len(http_endpoints) == 1
        expected_otlp_endpoint = http_endpoints[0]
        assert expected_otlp_endpoint.startswith("http://")
        assert expected_otlp_endpoint.endswith(":4318")
        expected_otel_host = urllib.parse.urlparse(expected_otlp_endpoint).hostname
        assert expected_otel_host

        # Verify every core charm receives otlp_endpoint and renders its own
        # otel_service in [metrics] and [traces] of airflow.cfg.
        for component in AIRFLOW_COMPONENTS:
            app_name = f"airflow-{component}-mock"
            config = _core_charm_config(juju, component)
            assert "[metrics]" in config
            assert "[traces]" in config
            assert "otel_on = True" in config
            assert f"otel_host = {expected_otel_host}" in config
            assert "otel_port = 4318" in config
            assert f"otel_service = {app_name}" in config
            assert "otel_ssl_active = False" in config

            otlp_endpoint = juju.run(f"{app_name}/0", "get-otlp-endpoint").results["otlp-endpoint"]
            assert otlp_endpoint == expected_otlp_endpoint

        # Verify Airflow's OTel metric exporter initializes from the rendered airflow.cfg
        # and delivers metric points over HTTP OTLP to the collector.
        _assert_airflow_metric_reaches_otelcol(juju)

        logger.info("Removing send-otlp integration")
        juju.remove_relation(
            "airflow-coordinator-k8s:send-otlp",
            "otelcol:receive-otlp",
        )

        juju.wait(
            lambda status: (
                jubilant.all_active(status, "airflow-coordinator-k8s")
                and jubilant.all_agents_idle(status, "airflow-coordinator-k8s", "otelcol")
                and "send-otlp" not in status.apps["airflow-coordinator-k8s"].relations
            ),
            error=jubilant.any_error,
        )

        status = juju.status()
        assert "send-otlp" not in status.apps["airflow-coordinator-k8s"].relations

        # Verify [metrics] and [traces] are removed and otlp_endpoint is cleared on all core charms
        _wait_for_core_configs(juju, lambda c: "[metrics]" not in c and "[traces]" not in c)
        for component in AIRFLOW_COMPONENTS:
            component_config = _core_charm_config(juju, component)
            assert "[metrics]" not in component_config
            assert "[traces]" not in component_config
            otlp_endpoint = juju.run(f"airflow-{component}-mock/0", "get-otlp-endpoint").results[
                "otlp-endpoint"
            ]
            assert otlp_endpoint == ""
    except Exception:
        logger.info("Removing opentelemetry-collector-k8s after send-otlp failure")
        juju.remove_application("otelcol", force=True)
        raise


def test_grafana_dashboards_integration(juju: jubilant.Juju):
    """Verify grafana-dashboards integration, dashboard structure, removal, and re-integration."""
    # Reuse otelcol deployed in test_send_otlp_integration when running the full suite,
    # or deploy it on demand when running this test standalone.
    status = juju.status()
    if "otelcol" not in status.apps:
        logger.info("Deploying opentelemetry-collector-k8s")
        juju.deploy(
            "opentelemetry-collector-k8s",
            app="otelcol",
            channel="0.130/stable",
            trust=True,
        )

    try:
        logger.info(
            "Integrating coordinator:grafana-dashboards <-> otelcol:grafana-dashboards-consumer"
        )
        juju.integrate(
            "airflow-coordinator-k8s:grafana-dashboards",
            "otelcol:grafana-dashboards-consumer",
        )

        juju.wait(
            lambda status: (
                jubilant.all_active(
                    status,
                    "airflow-coordinator-k8s",
                    *[f"airflow-{c}-mock" for c in AIRFLOW_COMPONENTS],
                )
                and jubilant.all_agents_idle(status)
            ),
            error=jubilant.any_error,
            successes=3,
            delay=5,
        )

        status = juju.status()
        assert "grafana-dashboards" in status.apps["airflow-coordinator-k8s"].relations

        otelcol_dashboards_info = json.loads(
            juju.cli(
                "show-unit",
                "otelcol/0",
                "--endpoint",
                "grafana-dashboards-consumer",
                "--format",
                "json",
            )
        )
        otelcol_dashboards_relations = [
            rel
            for rel in otelcol_dashboards_info["otelcol/0"]["relation-info"]
            if rel.get("endpoint") == "grafana-dashboards-consumer"
            and rel.get("related-endpoint") == "grafana-dashboards"
        ]
        assert len(otelcol_dashboards_relations) == 1
        otelcol_dashboards_app_data = otelcol_dashboards_relations[0]["application-data"]
        assert "dashboards" in otelcol_dashboards_app_data
        dashboards_payload = json.loads(otelcol_dashboards_app_data["dashboards"])
        assert "file:apache-airflow-overview" in dashboards_payload["templates"]
        template_entry = dashboards_payload["templates"]["file:apache-airflow-overview"]
        assert template_entry["charm"] == "airflow-coordinator-k8s"
        decompressed_dashboard = json.loads(cosl.LZMABase64.decompress(template_entry["content"]))
        assert decompressed_dashboard["title"] == "Apache Airflow overview"
        assert decompressed_dashboard["panels"]

        logger.info("Removing grafana-dashboards integration")
        juju.remove_relation(
            "airflow-coordinator-k8s:grafana-dashboards",
            "otelcol:grafana-dashboards-consumer",
        )

        juju.wait(
            lambda status: (
                jubilant.all_active(status, "airflow-coordinator-k8s")
                and jubilant.all_agents_idle(status, "airflow-coordinator-k8s", "otelcol")
                and "grafana-dashboards" not in status.apps["airflow-coordinator-k8s"].relations
            ),
            error=jubilant.any_error,
        )

        logger.info(
            "Re-integrating coordinator:grafana-dashboards <-> otelcol:grafana-dashboards-consumer"
        )
        juju.integrate(
            "airflow-coordinator-k8s:grafana-dashboards",
            "otelcol:grafana-dashboards-consumer",
        )

        juju.wait(
            lambda status: (
                jubilant.all_active(status, "airflow-coordinator-k8s")
                and jubilant.all_agents_idle(status, "airflow-coordinator-k8s", "otelcol")
                and "grafana-dashboards" in status.apps["airflow-coordinator-k8s"].relations
            ),
            error=jubilant.any_error,
            successes=3,
            delay=5,
        )

        reintegrated_info = json.loads(
            juju.cli(
                "show-unit",
                "otelcol/0",
                "--endpoint",
                "grafana-dashboards-consumer",
                "--format",
                "json",
            )
        )
        reintegrated_relations = [
            rel
            for rel in reintegrated_info["otelcol/0"]["relation-info"]
            if rel.get("endpoint") == "grafana-dashboards-consumer"
            and rel.get("related-endpoint") == "grafana-dashboards"
        ]
        assert len(reintegrated_relations) == 1
        reintegrated_app_data = reintegrated_relations[0]["application-data"]
        assert "dashboards" in reintegrated_app_data
        assert (
            "file:apache-airflow-overview"
            in json.loads(reintegrated_app_data["dashboards"])["templates"]
        )

        juju.remove_relation(
            "airflow-coordinator-k8s:grafana-dashboards",
            "otelcol:grafana-dashboards-consumer",
        )
        juju.wait(
            lambda status: (
                jubilant.all_active(status, "airflow-coordinator-k8s")
                and jubilant.all_agents_idle(status, "airflow-coordinator-k8s", "otelcol")
                and "grafana-dashboards" not in status.apps["airflow-coordinator-k8s"].relations
            ),
            error=jubilant.any_error,
        )
    finally:
        logger.info("Removing opentelemetry-collector-k8s")
        juju.remove_application("otelcol", force=True)
        juju.wait(lambda status: "otelcol" not in status.apps)


def _query_loki_streams(
    juju: jubilant.Juju,
    logql: str,
    start_ns: int,
    loki_unit: str = "loki/0",
) -> list[dict]:
    """Query Loki's query_range API from inside the Loki unit."""
    encoded_query = urllib.parse.quote(logql, safe="")
    url = f"http://localhost:3100/loki/api/v1/query_range?query={encoded_query}&start={start_ns}&limit=500"
    raw = juju.ssh(loki_unit, f"curl -s '{url}'")
    payload = json.loads(raw)
    assert payload.get("status") == "success", f"Unexpected Loki response: {raw}"
    return payload.get("data", {}).get("result", [])


def _wait_for_loki_ready(juju: jubilant.Juju, loki_unit: str = "loki/0") -> None:
    """Wait until Loki's ingester ring is ready to accept pushes (HTTP 200)."""
    import time

    for _ in range(24):
        try:
            status_code = juju.ssh(
                loki_unit, "curl -s -o /dev/null -w '%{http_code}' http://localhost:3100/ready"
            ).strip()
        except jubilant.CLIError:
            status_code = ""
        if status_code == "200":
            return
        time.sleep(5)
    raise AssertionError("Loki did not become ready to ingest logs")


def _poll_loki_endpoints_from_core(juju: jubilant.Juju, timeout_attempts: int = 12) -> list[str]:
    """Poll airflow-api-server-mock/0's airflow-coordinator databag for loki-endpoints."""
    import time

    for _ in range(timeout_attempts):
        core_info = json.loads(
            juju.cli(
                "show-unit",
                "airflow-api-server-mock/0",
                "--endpoint",
                "airflow-coordinator",
                "--format",
                "json",
            )
        )
        rel_info = core_info["airflow-api-server-mock/0"]["relation-info"][0]
        endpoints = json.loads(rel_info["application-data"].get("loki-endpoints", "[]"))
        if endpoints:
            return endpoints
        time.sleep(5)
    return []


def test_logging_integration(juju: jubilant.Juju):
    """Verify coordinator charm logs & OWASP JSON events reach Loki and stop on removal."""
    import time

    juju.deploy("loki-k8s", app="loki", channel="3.7/stable", trust=True)
    juju.deploy("opentelemetry-collector-k8s", app="otelcol", channel="0.130/stable", trust=True)
    juju.integrate("otelcol:send-loki-logs", "loki:logging")
    juju.integrate("airflow-coordinator-k8s:logging", "otelcol:receive-loki-logs")

    try:
        juju.wait(
            lambda status: (
                jubilant.all_active(status, "airflow-coordinator-k8s", "otelcol", "loki")
                and jubilant.all_agents_idle(status, "otelcol")
                and "logging" in status.apps["airflow-coordinator-k8s"].relations
                and "send-loki-logs" in status.apps["otelcol"].relations
            ),
            error=jubilant.any_error,
            delay=5,
            successes=2,
        )

        # Wait until Loki's ingester ring is ready to accept pushes (HTTP 200).
        _wait_for_loki_ready(juju)

        # Verify loki-endpoints is propagated to the airflow-coordinator relation databag.
        assert len(_poll_loki_endpoints_from_core(juju)) == 1

        # Trigger a security-audited config change so an OWASP JSON event is emitted.
        start_ns = time.time_ns()
        juju.config("airflow-coordinator-k8s", {"enable_user_registration": "true"})
        juju.wait(
            lambda status: jubilant.all_agents_idle(status, "airflow-coordinator-k8s"),
            error=jubilant.any_error,
            delay=2,
            successes=2,
        )

        # Poll Loki for charm logs and intact OWASP JSON event structure.
        logql = (
            f'{{juju_model="{juju.model}", juju_application="airflow-coordinator-k8s", '
            'job="charm-logs"}'
        )
        owasp_found = False
        for _ in range(18):
            streams = _query_loki_streams(juju, logql, start_ns)
            for stream in streams:
                labels = stream.get("stream", {})
                assert labels.get("juju_model") == juju.model
                assert labels.get("juju_model_uuid")
                assert labels.get("juju_application") == "airflow-coordinator-k8s"
                assert labels.get("juju_charm") == "airflow-coordinator-k8s"
                assert labels.get("juju_unit") == "airflow-coordinator-k8s/0"
                assert labels.get("job") == "charm-logs"
                for _, line in stream.get("values", []):
                    if "owasp_event" in line:
                        parsed = json.loads(line[line.index("{") :])
                        assert "owasp_event" in parsed
                        assert parsed["owasp_event"]["appid"] == "airflow.coordinator"
                        owasp_found = True
            if owasp_found:
                break
            time.sleep(5)
        assert owasp_found, "Expected intact OWASP JSON event in Loki for airflow-coordinator-k8s"

        # Remove the logging relation and verify forwarding stops on subsequent hooks.
        juju.remove_relation("airflow-coordinator-k8s:logging", "otelcol:receive-loki-logs")
        juju.wait(
            lambda status: (
                jubilant.all_active(status, "airflow-coordinator-k8s")
                and jubilant.all_agents_idle(status, "airflow-coordinator-k8s", "otelcol")
                and "logging" not in status.apps["airflow-coordinator-k8s"].relations
            ),
            error=jubilant.any_error,
            delay=5,
            successes=2,
        )

        core_info_after = json.loads(
            juju.cli(
                "show-unit",
                "airflow-api-server-mock/0",
                "--endpoint",
                "airflow-coordinator",
                "--format",
                "json",
            )
        )
        rel_info_after = core_info_after["airflow-api-server-mock/0"]["relation-info"][0]
        assert json.loads(rel_info_after["application-data"].get("loki-endpoints", "[]")) == []

        after_remove_ns = time.time_ns()
        juju.config("airflow-coordinator-k8s", {"enable_user_registration": "false"})
        juju.wait(
            lambda status: jubilant.all_agents_idle(status, "airflow-coordinator-k8s"),
            error=jubilant.any_error,
            delay=2,
            successes=2,
        )
        time.sleep(15)
        assert _query_loki_streams(juju, logql, after_remove_ns) == []

        # Re-add the logging relation and verify endpoints are propagated and logs resume.
        readd_ns = time.time_ns()
        juju.integrate("airflow-coordinator-k8s:logging", "otelcol:receive-loki-logs")
        juju.wait(
            lambda status: (
                jubilant.all_active(status, "airflow-coordinator-k8s", "otelcol")
                and jubilant.all_agents_idle(status, "airflow-coordinator-k8s", "otelcol")
                and "logging" in status.apps["airflow-coordinator-k8s"].relations
            ),
            error=jubilant.any_error,
            delay=5,
            successes=2,
        )
        assert len(_poll_loki_endpoints_from_core(juju)) == 1
        juju.config("airflow-coordinator-k8s", {"enable_user_registration": "true"})
        juju.wait(
            lambda status: jubilant.all_agents_idle(status, "airflow-coordinator-k8s"),
            error=jubilant.any_error,
            delay=2,
            successes=2,
        )
        readd_found = False
        for _ in range(18):
            streams = _query_loki_streams(juju, logql, readd_ns)
            if any(stream.get("values") for stream in streams):
                readd_found = True
                break
            time.sleep(5)
        assert readd_found, "Expected charm logs to resume in Loki after logging re-integration"
    finally:
        juju.remove_application("otelcol", force=True)
        juju.remove_application("loki", force=True)
        juju.wait(lambda status: "otelcol" not in status.apps and "loki" not in status.apps)
