# Copyright 2025 Canonical Ltd.
# See LICENSE file for licensing details.

"""Tests for the OAuth integration."""

import ast
import configparser
import contextlib
import dataclasses
import sys
import types
import unittest.mock
from urllib.parse import urlsplit

import charms.airflow_coordinator_k8s.v0.airflow_coordinator as airflow_coordinator
import charms.hydra.v0.oauth as oauth
import ops
import ops.testing
import pytest
from jinja2 import Template

import constants

OAUTH_CLIENT_ID = "airflow_client_id"
OAUTH_CLIENT_SECRET = "s3cR#T"
OAUTH_PROVIDER_INFO = {
    "authorization_endpoint": "https://example.oidc.com/oauth2/auth",
    "introspection_endpoint": "https://example.oidc.com/admin/oauth2/introspect",
    "issuer_url": "https://example.oidc.com",
    "jwks_endpoint": "https://example.oidc.com/.well-known/jwks.json",
    "scope": "openid profile email phone",
    "token_endpoint": "https://example.oidc.com/oauth2/token",
    "userinfo_endpoint": "https://example.oidc.com/userinfo",
}


@pytest.fixture(scope="function")
def oauth_client_secret():
    return ops.testing.Secret(
        {
            "secret": OAUTH_CLIENT_SECRET,
        }
    )


@pytest.fixture(scope="function")
def oauth_relation(oauth_client_secret):
    return ops.testing.Relation(
        "oauth",
        remote_app_data={
            "client_id": OAUTH_CLIENT_ID,
            "client_secret_id": oauth_client_secret.id,
            **OAUTH_PROVIDER_INFO,
        },
    )


@pytest.fixture(scope="function")
def state_with_oauth(state, oauth_relation, oauth_client_secret):
    return dataclasses.replace(
        state,
        relations=[*state.relations, oauth_relation],
        secrets=[*state.secrets, oauth_client_secret],
        config={
            **state.config,
            constants.IDP_GROUPS_FOR_ADMIN_CONFIG: "group1,,group2",
            constants.IDP_GROUPS_FOR_USER_CONFIG: "group3",
        },
    )


@pytest.fixture(scope="function")
def mock_get_provider_info(oauth_relation):
    """Patch OAuthRequirer.get_provider_info to return valid provider data."""
    with unittest.mock.patch.object(
        oauth.OAuthRequirer,
        "get_provider_info",
        return_value=oauth.OauthProviderConfig.from_dict(
            {
                **oauth_relation.remote_app_data,
                "client_secret": OAUTH_CLIENT_SECRET,
            }
        ),
    ) as mock:
        yield mock


@pytest.fixture
def oauth_security_manager(context, state_with_oauth, mock_get_provider_info):
    """Execute the generated config with a lightweight FAB security manager."""
    state_out = context.run(context.on.start(), state_with_oauth)
    relation = next(iter(state_out.get_relations(constants.AIRFLOW_COORDINATOR_RELATION_NAME)))
    return _security_manager_from_template(relation.local_app_data["webserver-config-template"])


def _security_manager_from_template(template):
    class BaseSecurityManager:
        def get_oauth_user_info(self, provider, response):
            return {"provider": provider, "response": response}

    modules = {
        "flask_appbuilder.security.manager": types.SimpleNamespace(AUTH_OAUTH=1),
        "airflow.providers.fab.auth_manager.security_manager.override": types.SimpleNamespace(
            FabAirflowSecurityManagerOverride=BaseSecurityManager
        ),
    }
    namespace = {}
    with unittest.mock.patch.dict(sys.modules, modules):
        rendered = Template(template).render(webserver_config__client_secret=OAUTH_CLIENT_SECRET)
        exec(compile(rendered, "webserver_config.py", "exec"), namespace)
    manager = namespace["SECURITY_MANAGER_CLASS"]()
    manager.oauth_remotes = {"hydra": unittest.mock.Mock()}
    return manager


def _registration_settings(template):
    rendered = Template(template).render(webserver_config__client_secret=OAUTH_CLIENT_SECRET)
    module = ast.parse(rendered)
    return {
        node.targets[0].id: ast.literal_eval(node.value)
        for node in module.body
        if isinstance(node, ast.Assign)
        and isinstance(node.targets[0], ast.Name)
        and node.targets[0].id
        in ("AUTH_USER_REGISTRATION", "AUTH_USER_REGISTRATION_ROLE", "AUTH_ROLES_SYNC_AT_LOGIN")
    }


@pytest.mark.parametrize("role", [None, "Admin", "Op", "User", "Viewer", "Public"])
@pytest.mark.parametrize("registration_enabled", [False, True])
def test_default_role_published_to_core_charms(
    context, state_with_oauth, role, registration_enabled
):
    config = {
        **state_with_oauth.config,
        constants.ENABLE_USER_REGISTRATION_CONFIG: registration_enabled,
    }
    if role is not None:
        config[constants.IDP_DEFAULT_ROLE_CONFIG] = role
    state = dataclasses.replace(state_with_oauth, config=config)

    updated = context.run(context.on.config_changed(), state)

    assert updated.unit_status == ops.ActiveStatus()
    relations = updated.get_relations(constants.AIRFLOW_COORDINATOR_RELATION_NAME)
    assert relations
    for relation in relations:
        settings = _registration_settings(relation.local_app_data["webserver-config-template"])
        assert settings == {
            "AUTH_USER_REGISTRATION": registration_enabled,
            "AUTH_USER_REGISTRATION_ROLE": role or "Public",
            "AUTH_ROLES_SYNC_AT_LOGIN": True,
        }


@pytest.mark.parametrize("role", ["", "viewer", "Custom", 'User"{{ invalid }}'])
@pytest.mark.parametrize("oauth_active", [False, True])
def test_invalid_default_role_blocks_without_publishing(
    context, state, state_with_oauth, role, oauth_active
):
    initial = state_with_oauth if oauth_active else state
    initial = dataclasses.replace(
        initial, config={**initial.config, constants.IDP_DEFAULT_ROLE_CONFIG: role}
    )
    with unittest.mock.patch.object(
        airflow_coordinator.AirflowCoordinatorProvides, "set_airflow_config"
    ) as publish:
        updated = context.run(context.on.config_changed(), initial)

    assert updated.unit_status == ops.BlockedStatus(
        "Invalid value for `idp_default_role` config; choose Admin, Op, User, Viewer, or Public"
    )
    publish.assert_not_called()


def test_default_role_change_invalid_value_and_recovery(context, state_with_oauth):
    state = context.run(context.on.start(), state_with_oauth)
    for role in ["Viewer", "Invalid", "User", None, None]:
        previous_templates = {
            relation.id: relation.local_app_data["webserver-config-template"]
            for relation in state.get_relations(constants.AIRFLOW_COORDINATOR_RELATION_NAME)
        }
        config = dict(state.config)
        if role is None:
            config.pop(constants.IDP_DEFAULT_ROLE_CONFIG, None)
        else:
            config[constants.IDP_DEFAULT_ROLE_CONFIG] = role
        state = dataclasses.replace(
            state,
            config=config,
            containers=[
                dataclasses.replace(container, check_infos=()) for container in state.containers
            ],
        )
        state = context.run(context.on.config_changed(), state)

        if role == "Invalid":
            assert isinstance(state.unit_status, ops.BlockedStatus)
        else:
            assert state.unit_status == ops.ActiveStatus()
        for relation in state.get_relations(constants.AIRFLOW_COORDINATOR_RELATION_NAME):
            template = relation.local_app_data["webserver-config-template"]
            if role == "Invalid":
                assert template == previous_templates[relation.id]
            else:
                assert _registration_settings(template)["AUTH_USER_REGISTRATION_ROLE"] == (
                    role or "Public"
                )


@pytest.mark.parametrize(
    ("provider_claim", "claim_name"),
    [
        (None, "groups"),
        ("", "groups"),
        ("team_memberships", "team_memberships"),
        (
            'team"\\{{ignored}}{% ignored %}{# ignored #}',
            'team"\\{{ignored}}{% ignored %}{# ignored #}',
        ),
    ],
)
def test_hydra_userinfo_uses_provider_group_claim(
    context, state_with_oauth, oauth_relation, provider_claim, claim_name
):
    data = dict(oauth_relation.remote_app_data)
    if provider_claim is not None:
        data["groups"] = provider_claim
    relation = dataclasses.replace(oauth_relation, remote_app_data=data)
    state = dataclasses.replace(
        state_with_oauth,
        relations=[relation if r.id == relation.id else r for r in state_with_oauth.relations],
    )
    state_out = context.run(context.on.relation_changed(relation, remote_unit=0), state)
    assert state_out.unit_status == ops.ActiveStatus()
    core_relation = next(
        iter(state_out.get_relations(constants.AIRFLOW_COORDINATOR_RELATION_NAME))
    )
    template = core_relation.local_app_data["webserver-config-template"]
    rendered = Template(template).render(webserver_config__client_secret=OAUTH_CLIENT_SECRET)
    assert '"last_name": data.get("family_name") or "",\n            "role_keys":' in rendered
    manager = _security_manager_from_template(template)
    claims = {"sub": "id", "groups": ["wrong"], claim_name: ["group1"]}
    manager.oauth_remotes["hydra"].userinfo.return_value = claims
    assert manager.get_oauth_user_info("hydra", {})["role_keys"] == ["group1"]

    manager.oauth_remotes["hydra"].userinfo.return_value = {"sub": "id"}
    assert manager.get_oauth_user_info("hydra", {})["role_keys"] == []


@pytest.mark.parametrize("old_claim", [None, "old_memberships"])
def test_provider_group_claim_change_updates_published_template(
    context, state_with_oauth, oauth_relation, old_claim
):
    if old_claim:
        relation = dataclasses.replace(
            oauth_relation,
            remote_app_data={**oauth_relation.remote_app_data, "groups": old_claim},
        )
        state_with_oauth = dataclasses.replace(
            state_with_oauth,
            relations=[relation if r.id == relation.id else r for r in state_with_oauth.relations],
        )
    state = context.run(context.on.start(), state_with_oauth)
    old_core_relation = next(
        iter(state.get_relations(constants.AIRFLOW_COORDINATOR_RELATION_NAME))
    )
    old_template = old_core_relation.local_app_data["webserver-config-template"]
    old_relation = state.get_relation(oauth_relation.id)
    relation = dataclasses.replace(
        old_relation,
        remote_app_data={**old_relation.remote_app_data, "groups": "team_memberships"},
    )
    state = dataclasses.replace(
        state,
        relations=[relation if r.id == relation.id else r for r in state.relations],
        # Scenario's generated check info uses a default threshold absent from the plan.
        containers=[
            dataclasses.replace(container, check_infos=()) for container in state.containers
        ],
    )
    updated = context.run(context.on.relation_changed(relation, remote_unit=0), state)
    assert updated.unit_status == ops.ActiveStatus()
    core_relation = updated.get_relation(old_core_relation.id)
    template = core_relation.local_app_data["webserver-config-template"]
    assert template != old_template
    manager = _security_manager_from_template(template)
    manager.oauth_remotes["hydra"].userinfo.return_value = {
        "sub": "id",
        "groups": ["wrong"],
        "team_memberships": ["group1"],
    }
    assert manager.get_oauth_user_info("hydra", {})["role_keys"] == ["group1"]

    old_relation = updated.get_relation(oauth_relation.id)
    data = dict(old_relation.remote_app_data)
    del data["groups"]
    relation = dataclasses.replace(old_relation, remote_app_data=data)
    updated = dataclasses.replace(
        updated,
        relations=[relation if r.id == relation.id else r for r in updated.relations],
        containers=[
            dataclasses.replace(container, check_infos=()) for container in updated.containers
        ],
    )
    restored = context.run(context.on.relation_changed(relation, remote_unit=0), updated)
    assert restored.unit_status == ops.ActiveStatus()
    core_relation = restored.get_relation(old_core_relation.id)
    manager = _security_manager_from_template(
        core_relation.local_app_data["webserver-config-template"]
    )
    manager.oauth_remotes["hydra"].userinfo.return_value = {
        "sub": "id",
        "groups": ["group1"],
        "team_memberships": ["wrong"],
    }
    assert manager.get_oauth_user_info("hydra", {})["role_keys"] == ["group1"]


@pytest.mark.parametrize(
    ("provider_claim", "claim_name"),
    [
        (None, "groups"),
        ("", "groups"),
        ("team_memberships", "team_memberships"),
        (
            'team"\\{{ignored}}{% ignored %}{# ignored #}',
            'team"\\{{ignored}}{% ignored %}{# ignored #}',
        ),
    ],
)
def test_hydra_userinfo_uses_provider_group_claim(
    context, state_with_oauth, oauth_relation, provider_claim, claim_name
):
    data = dict(oauth_relation.remote_app_data)
    if provider_claim is not None:
        data["groups"] = provider_claim
    relation = dataclasses.replace(oauth_relation, remote_app_data=data)
    state = dataclasses.replace(
        state_with_oauth,
        relations=[relation if r.id == relation.id else r for r in state_with_oauth.relations],
    )
    state_out = context.run(context.on.relation_changed(relation, remote_unit=0), state)
    assert state_out.unit_status == ops.ActiveStatus()
    core_relation = next(
        iter(state_out.get_relations(constants.AIRFLOW_COORDINATOR_RELATION_NAME))
    )
    template = core_relation.local_app_data["webserver-config-template"]
    rendered = Template(template).render(webserver_config__client_secret=OAUTH_CLIENT_SECRET)
    assert '"last_name": data.get("family_name") or "",\n            "role_keys":' in rendered
    manager = _security_manager_from_template(template)
    claims = {"sub": "id", "groups": ["wrong"], claim_name: ["group1"]}
    manager.oauth_remotes["hydra"].userinfo.return_value = claims
    assert manager.get_oauth_user_info("hydra", {})["role_keys"] == ["group1"]

    manager.oauth_remotes["hydra"].userinfo.return_value = {"sub": "id"}
    assert manager.get_oauth_user_info("hydra", {})["role_keys"] == []


@pytest.mark.parametrize("old_claim", [None, "old_memberships"])
def test_provider_group_claim_change_updates_published_template(
    context, state_with_oauth, oauth_relation, old_claim
):
    if old_claim:
        relation = dataclasses.replace(
            oauth_relation,
            remote_app_data={**oauth_relation.remote_app_data, "groups": old_claim},
        )
        state_with_oauth = dataclasses.replace(
            state_with_oauth,
            relations=[relation if r.id == relation.id else r for r in state_with_oauth.relations],
        )
    state = context.run(context.on.start(), state_with_oauth)
    old_core_relation = next(
        iter(state.get_relations(constants.AIRFLOW_COORDINATOR_RELATION_NAME))
    )
    old_template = old_core_relation.local_app_data["webserver-config-template"]
    old_relation = state.get_relation(oauth_relation.id)
    relation = dataclasses.replace(
        old_relation,
        remote_app_data={**old_relation.remote_app_data, "groups": "team_memberships"},
    )
    state = dataclasses.replace(
        state,
        relations=[relation if r.id == relation.id else r for r in state.relations],
        # Scenario's generated check info uses a default threshold absent from the plan.
        containers=[
            dataclasses.replace(container, check_infos=()) for container in state.containers
        ],
    )
    updated = context.run(context.on.relation_changed(relation, remote_unit=0), state)
    assert updated.unit_status == ops.ActiveStatus()
    core_relation = updated.get_relation(old_core_relation.id)
    template = core_relation.local_app_data["webserver-config-template"]
    assert template != old_template
    manager = _security_manager_from_template(template)
    manager.oauth_remotes["hydra"].userinfo.return_value = {
        "sub": "id",
        "groups": ["wrong"],
        "team_memberships": ["group1"],
    }
    assert manager.get_oauth_user_info("hydra", {})["role_keys"] == ["group1"]

    old_relation = updated.get_relation(oauth_relation.id)
    data = dict(old_relation.remote_app_data)
    del data["groups"]
    relation = dataclasses.replace(old_relation, remote_app_data=data)
    updated = dataclasses.replace(
        updated,
        relations=[relation if r.id == relation.id else r for r in updated.relations],
        containers=[
            dataclasses.replace(container, check_infos=()) for container in updated.containers
        ],
    )
    restored = context.run(context.on.relation_changed(relation, remote_unit=0), updated)
    assert restored.unit_status == ops.ActiveStatus()
    core_relation = restored.get_relation(old_core_relation.id)
    manager = _security_manager_from_template(
        core_relation.local_app_data["webserver-config-template"]
    )
    manager.oauth_remotes["hydra"].userinfo.return_value = {
        "sub": "id",
        "groups": ["group1"],
        "team_memberships": ["wrong"],
    }
    assert manager.get_oauth_user_info("hydra", {})["role_keys"] == ["group1"]


@pytest.mark.parametrize(
    ("claims", "expected"),
    [
        (
            {
                "email": "user@example.com",
                "sub": "id",
                "given_name": "A",
                "family_name": "B",
                "groups": ["team"],
            },
            {
                "username": "id",
                "email": "user@example.com",
                "first_name": "A",
                "last_name": "B",
                "role_keys": ["team"],
            },
        ),
        (
            {"sub": "id"},
            {"username": "id", "email": "", "first_name": "", "last_name": "", "role_keys": []},
        ),
        (
            {"email": "", "sub": "id", "groups": None},
            {"username": "id", "email": "", "first_name": "", "last_name": "", "role_keys": []},
        ),
    ],
)
def test_hydra_userinfo_mapping(oauth_security_manager, claims, expected):
    oauth_security_manager.oauth_remotes["hydra"].userinfo.return_value = claims
    assert oauth_security_manager.get_oauth_user_info("hydra", {}) == expected
    oauth_security_manager.oauth_remotes["hydra"].userinfo.assert_called_once_with()


def test_hydra_userinfo_username_remains_stable_when_email_changes(oauth_security_manager):
    remote = oauth_security_manager.oauth_remotes["hydra"]
    remote.userinfo.return_value = {"sub": "id", "email": "first@example.com"}
    first = oauth_security_manager.get_oauth_user_info("hydra", {})
    remote.userinfo.return_value = {"sub": "id", "email": "second@example.com"}
    second = oauth_security_manager.get_oauth_user_info("hydra", {})

    assert first["username"] == second["username"] == "id"
    assert (first["email"], second["email"]) == ("first@example.com", "second@example.com")


@pytest.mark.parametrize(
    "claims", [{}, {"email": "user@example.com"}, {"sub": ""}, {"sub": None}, {"sub": 123}]
)
def test_hydra_userinfo_requires_identity_and_propagates_errors(oauth_security_manager, claims):
    remote = oauth_security_manager.oauth_remotes["hydra"]
    remote.userinfo.return_value = claims
    with pytest.raises(ValueError, match="sub"):
        oauth_security_manager.get_oauth_user_info("hydra", {})
    remote.userinfo.side_effect = RuntimeError("userinfo request failed")
    with pytest.raises(RuntimeError, match="userinfo request failed"):
        oauth_security_manager.get_oauth_user_info("hydra", {})


def test_other_oauth_provider_delegates_to_fab(oauth_security_manager):
    response = {"token": "test"}
    assert oauth_security_manager.get_oauth_user_info("other", resp=response) == {
        "provider": "other",
        "response": response,
    }
    oauth_security_manager.oauth_remotes["hydra"].userinfo.assert_not_called()


class TestOAuth:
    def test_oauth_active_adds_auth_manager_to_config_template(
        self,
        context,
        state_with_oauth,
        mock_get_provider_info,
    ):
        """When OAuth is active the config template distributed to core charms
        contains [core] auth_manager pointing to the FAB auth manager class.
        """
        state_out = context.run(context.on.start(), state_with_oauth)

        assert state_out.unit_status == ops.ActiveStatus()

        for relation in state_out.get_relations(constants.AIRFLOW_COORDINATOR_RELATION_NAME):
            config_template = relation.local_app_data.get("config-template", "")

            parsed = configparser.ConfigParser()
            parsed.read_string(config_template)

            assert parsed.get("core", "auth_manager") == constants.FAB_AUTH_MANAGER_CLASS

    def test_oauth_passes_webserver_config_template_to_set_airflow_config(
        self,
        context,
        state_with_oauth,
        mock_get_provider_info,
    ):
        """When OAuth is active, set_airflow_config receives a non-None
        webserver_config_template that contains the Jinja2 placeholder for
        the client secret but NOT the actual secret value.
        """
        with unittest.mock.patch.object(
            airflow_coordinator.AirflowCoordinatorProvides,
            "set_airflow_config",
        ) as mock_set:
            context.run(context.on.start(), state_with_oauth)

        assert mock_set.called

        webserver_template = mock_set.call_args.kwargs.get("webserver_config_template")

        assert webserver_template is not None
        assert "{{ webserver_config__client_secret }}" in webserver_template
        assert OAUTH_CLIENT_SECRET not in webserver_template

    def test_oauth_requests_exactly_the_registered_scope(
        self,
        context,
        state_with_oauth,
        oauth_relation,
        mock_get_provider_info,
    ):
        """A provider-advertised scope such as phone must not reach the Airflow config."""
        state_out = context.run(context.on.config_changed(), state_with_oauth)

        registered_scope = state_out.get_relation(oauth_relation.id).local_app_data["scope"]
        assert registered_scope == "openid email profile offline"

        core_relations = state_out.get_relations(constants.AIRFLOW_COORDINATOR_RELATION_NAME)
        assert core_relations
        for relation in core_relations:
            template = relation.local_app_data["webserver-config-template"]
            scope_lines = [
                line.strip()
                for line in template.splitlines()
                if line.lstrip().startswith('"scope":')
            ]
            assert scope_lines == [f'"scope": "{registered_scope}",']

    def test_oauth_includes_client_secret_in_sensitive_data(
        self,
        context,
        state_with_oauth,
        mock_get_provider_info,
    ):
        """When OAuth is active, the actual client_secret is present in
        sensitive_data under the key webserver_config__client_secret.
        """
        with unittest.mock.patch.object(
            airflow_coordinator.AirflowCoordinatorProvides,
            "set_airflow_config",
        ) as mock_set:
            context.run(context.on.start(), state_with_oauth)

        assert mock_set.called
        sensitive_data = mock_set.call_args.kwargs["sensitive_data"]
        assert sensitive_data.get("webserver_config__client_secret") == OAUTH_CLIENT_SECRET

    def test_oauth_absent_no_auth_manager_in_config_template(
        self,
        context,
        state,
    ):
        """Without an oauth relation auth_manager must not appear in the
        config template distributed to core charms.
        """
        state_out = context.run(context.on.start(), state)

        assert state_out.unit_status == ops.ActiveStatus()

        for relation in state_out.get_relations(constants.AIRFLOW_COORDINATOR_RELATION_NAME):
            config_template = relation.local_app_data.get("config-template", "")
            assert "auth_manager" not in config_template

    def test_oauth_absent_no_webserver_config_in_set_airflow_config(
        self,
        context,
        state,
    ):
        """Without an oauth relation webserver_config_template must be None
        and webserver_config__client_secret must not be in sensitive_data.
        """
        with unittest.mock.patch.object(
            airflow_coordinator.AirflowCoordinatorProvides,
            "set_airflow_config",
        ) as mock_set:
            context.run(context.on.start(), state)

        assert mock_set.called
        kwargs = mock_set.call_args.kwargs
        assert kwargs.get("webserver_config_template") is None
        assert "webserver_config__client_secret" not in kwargs["sensitive_data"]

    def test_oauth_group_config_forwarded_to_webserver_template(
        self,
        context,
        mock_command_executor,
        mock_get_provider_info,
        state_with_oauth,
    ):
        """IDP group config values set on the coordinator are reflected in the
        webserver_config_template passed to set_airflow_config.
        """
        state = dataclasses.replace(
            state_with_oauth,
            config={
                **state_with_oauth.config,
                constants.IDP_GROUPS_FOR_ADMIN_CONFIG: "admin-group,super-users",
                constants.IDP_GROUPS_FOR_USER_CONFIG: "staff",
            },
        )

        with unittest.mock.patch.object(
            airflow_coordinator.AirflowCoordinatorProvides,
            "set_airflow_config",
        ) as mock_set:
            context.run(context.on.config_changed(), state)

        assert mock_set.called
        webserver_template = mock_set.call_args.kwargs.get("webserver_config_template")
        assert webserver_template is not None
        assert "admin-group" in webserver_template
        assert "super-users" in webserver_template
        assert "staff" in webserver_template

    def test_oauth_redirect_uri_registered_with_auth_prefix(
        self,
        context,
        state_with_oauth,
        mock_get_provider_info,
    ):
        """The redirect_uri registered with the provider must end with the FAB
        auth manager callback route.

        Airflow 3's FAB auth manager mounts its views under ``/auth``, so the
        callback is ``/auth/oauth-authorized/hydra``. The registered redirect_uri
        must match exactly or the provider rejects the authorization request.
        """
        with (
            unittest.mock.patch.object(
                oauth.OAuthRequirer,
                "update_client_config",
            ) as mock_update,
            unittest.mock.patch.object(
                airflow_coordinator.AirflowCoordinatorProvides,
                "set_airflow_config",
            ) as mock_set,
        ):
            context.run(context.on.start(), state_with_oauth)

        assert mock_update.called
        client_config = mock_update.call_args.args[0]
        assert (
            client_config.redirect_uri == "http://test-host:test-port/auth/oauth-authorized/hydra"
        )
        webserver_template = mock_set.call_args.kwargs["webserver_config_template"]
        assert webserver_template is not None
        module = ast.parse(webserver_template)
        providers_node = next(
            node.value
            for node in module.body
            if isinstance(node, ast.Assign)
            and any(
                isinstance(target, ast.Name) and target.id == "OAUTH_PROVIDERS"
                for target in node.targets
            )
        )
        providers = ast.literal_eval(providers_node)
        assert len(providers) == 1
        assert providers[0]["remote_app"]["api_base_url"] == OAUTH_PROVIDER_INFO["issuer_url"]
        assert (
            providers[0]["remote_app"]["userinfo_endpoint"]
            == OAUTH_PROVIDER_INFO["userinfo_endpoint"]
        )
        assert urlsplit(client_config.redirect_uri).path == (
            f"/auth/oauth-authorized/{providers[0]['name']}"
        )

    @pytest.mark.parametrize(
        ("ingress_url", "expected_redirect_uri"),
        [
            (
                "https://airflow.example.com/",
                "https://airflow.example.com/auth/oauth-authorized/hydra",
            ),
            (
                "https://airflow.example.com/airflow/",
                "https://airflow.example.com/airflow/auth/oauth-authorized/hydra",
            ),
        ],
    )
    def test_oauth_redirect_uri_uses_ingress_url(
        self,
        context,
        state_with_oauth,
        mock_get_provider_info,
        airflow_api_server_requires_relation,
        ingress_url,
        expected_redirect_uri,
    ):
        ingress_relation = dataclasses.replace(
            airflow_api_server_requires_relation,
            remote_app_data={
                **airflow_api_server_requires_relation.remote_app_data,
                "ingress_url": ingress_url,
            },
        )
        state = dataclasses.replace(
            state_with_oauth,
            relations=[
                ingress_relation if relation.id == ingress_relation.id else relation
                for relation in state_with_oauth.relations
            ],
        )
        with unittest.mock.patch.object(
            oauth.OAuthRequirer,
            "update_client_config",
        ) as mock_update:
            context.run(context.on.start(), state)

        assert mock_update.called
        assert mock_update.call_args.args[0].redirect_uri == expected_redirect_uri

    @pytest.mark.parametrize("missing_userinfo", [False, True])
    def test_oauth_invalid_provider_info_blocks(
        self,
        context,
        state_with_oauth,
        oauth_relation,
        missing_userinfo,
    ):
        """Invalid provider data blocks without publishing an auth manager."""
        if missing_userinfo:
            data = dict(oauth_relation.remote_app_data)
            del data["userinfo_endpoint"]
            relation = dataclasses.replace(oauth_relation, remote_app_data=data)
            state_with_oauth = dataclasses.replace(
                state_with_oauth,
                relations=[
                    relation if r.id == relation.id else r for r in state_with_oauth.relations
                ],
            )
        mock_provider = (
            contextlib.nullcontext()
            if missing_userinfo
            else unittest.mock.patch.object(
                oauth.OAuthRequirer,
                "get_provider_info",
                side_effect=Exception("Invalid oauth provider config in relation"),
            )
        )
        with mock_provider:
            state_out = context.run(context.on.start(), state_with_oauth)

        expected = (
            "Missing OAuth provider fields: userinfo_endpoint"
            if missing_userinfo
            else constants.INVALID_OAUTH_RELATION_MESSAGE
        )
        assert state_out.unit_status == ops.BlockedStatus(expected)

        for relation in state_out.get_relations(constants.AIRFLOW_COORDINATOR_RELATION_NAME):
            config_template = relation.local_app_data.get("config-template", "")
            assert "auth_manager" not in config_template

    def test_oauth_provider_info_missing_client_id_does_not_block(
        self,
        context,
        state_with_oauth,
    ):
        """Provider info without client_id (incomplete handshake) must not
        activate OAuth — charm stays Active without auth_manager in config.
        """
        with unittest.mock.patch.object(
            oauth.OAuthRequirer,
            "get_provider_info",
            return_value=oauth.OauthProviderConfig.from_dict(
                OAUTH_PROVIDER_INFO
            ),  # missing 'client_id'
        ):
            state_out = context.run(context.on.start(), state_with_oauth)

        assert state_out.unit_status == ops.ActiveStatus()

        for relation in state_out.get_relations(constants.AIRFLOW_COORDINATOR_RELATION_NAME):
            config_template = relation.local_app_data.get("config-template", "")
            assert "auth_manager" not in config_template

    def test_oauth_provider_info_missing_scope_does_not_block(
        self,
        context,
        oauth_relation,
        state_with_oauth,
    ):
        """Provider info without scope (required info in oauth) must not
        activate OAuth — charm stays Active without auth_manager in config.
        """
        provider_info_without_scope = oauth.OauthProviderConfig.from_dict(
            oauth_relation.remote_app_data
        )
        provider_info_without_scope.scope = None

        with unittest.mock.patch.object(
            oauth.OAuthRequirer,
            "get_provider_info",
            return_value=provider_info_without_scope,
        ):
            state_out = context.run(context.on.start(), state_with_oauth)

        assert state_out.unit_status == ops.ActiveStatus()

        for relation in state_out.get_relations(constants.AIRFLOW_COORDINATOR_RELATION_NAME):
            config_template = relation.local_app_data.get("config-template", "")
            assert "auth_manager" not in config_template

    @pytest.mark.parametrize("empty_field", [None, "userinfo_endpoint", "issuer_url"])
    def test_oauth_config_changed_event_triggers_reconcile(
        self,
        context,
        state_with_oauth,
        mock_get_provider_info,
        empty_field,
    ):
        """config_changed (also bound to _reconcile) with an active oauth
        relation leaves the charm in ActiveStatus and includes webserver
        config data in the set_airflow_config call.
        """
        if empty_field:
            setattr(mock_get_provider_info.return_value, empty_field, "")
        with unittest.mock.patch.object(
            airflow_coordinator.AirflowCoordinatorProvides,
            "set_airflow_config",
        ) as mock_set:
            state_out = context.run(context.on.config_changed(), state_with_oauth)

        if empty_field:
            assert state_out.unit_status == ops.BlockedStatus(
                f"Missing OAuth provider fields: {empty_field}"
            )
            mock_set.assert_not_called()
            return

        assert state_out.unit_status == ops.ActiveStatus()

        kwargs = mock_set.call_args.kwargs
        assert kwargs.get("webserver_config_template") is not None
        assert "webserver_config__client_secret" in kwargs["sensitive_data"]

    def test_oauth_relation_removed_drops_auth_manager(
        self,
        context,
        all_required_relations,
        mock_command_executor,
        state_with_oauth,
        fernet_key_secret,
    ):
        """After the oauth relation is broken/removed auth_manager must not
        appear in the config template and webserver_config_template must be
        None in the set_airflow_config call.
        """
        state_without_oauth = dataclasses.replace(
            state_with_oauth,
            relations=all_required_relations,
            config={
                constants.FERNET_KEY_SECRET_CONFIG: fernet_key_secret.id,
            },
        )

        with unittest.mock.patch.object(
            airflow_coordinator.AirflowCoordinatorProvides,
            "set_airflow_config",
        ) as mock_set:
            state_out = context.run(context.on.start(), state_without_oauth)

        assert state_out.unit_status == ops.ActiveStatus()

        for relation in state_out.get_relations(constants.AIRFLOW_COORDINATOR_RELATION_NAME):
            config_template = relation.local_app_data.get("config-template", "")
            assert "auth_manager" not in config_template

        assert mock_set.call_args.kwargs.get("webserver_config_template") is None
