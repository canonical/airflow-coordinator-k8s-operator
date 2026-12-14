# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Webserver config generation for Airflow Coordinator OAuth integration."""

import json
import logging
import pathlib

import ops
from charms.hydra.v0.oauth import OauthProviderConfig
from jinja2 import Environment, FileSystemLoader, TemplateError

import constants

logger = logging.getLogger(__name__)

# Maps Airflow role names (as used in idp_group_config keys) to the
# display names expected by Flask App Builder AUTH_ROLES_MAPPING.
_ROLE_DISPLAY_NAMES: dict[str, str] = {
    "admin": "Admin",
    "op": "Op",
    "user": "User",
    "viewer": "Viewer",
    "public": "Public",
}
VALID_IDP_DEFAULT_ROLES = frozenset(_ROLE_DISPLAY_NAMES.values()) - {_ROLE_DISPLAY_NAMES["admin"]}


class WebserverConfigError(Exception):
    """Raised when webserver_config.py cannot be rendered."""


def _python_literal(value: str | list[str]) -> str:
    """Return a Python literal for a string or list of strings.

    Braces are escaped so the literal stays inert when core charms render the
    template a second time; every Jinja delimiter starts with ``{``.
    """
    return json.dumps(value, ensure_ascii=False).replace("{", "\\u007b").replace("}", "\\u007d")


def _build_roles_mapping(idp_group_config: dict[str, str]) -> dict[str, list[str]]:
    """Build the AUTH_ROLES_MAPPING dict from the idp_group_config.

    Args:
        idp_group_config: Mapping of lowercase Airflow role name (e.g. "admin")
            to a comma-delimited string of external IdP group names.

    Returns:
        Dict mapping each IdP group name to a single-element list containing
        the corresponding Flask-AppBuilder role display name.
    """
    mapping: dict[str, list[str]] = {}

    for role_key, raw_groups in idp_group_config.items():
        display_name = _ROLE_DISPLAY_NAMES.get(role_key.lower())

        if not display_name:
            logger.warning("Unknown Airflow role key %r in idp_group_config — skipping", role_key)
            continue

        for group in [group.strip() for group in raw_groups.split(",") if group.strip()]:
            mapping[group] = [display_name]

    return mapping


class WebserverConfigGenerator:
    """Encapsulate webserver_config.py generation logic for OAuth integration.

    Produces a Jinja2 template string (non-sensitive values baked in,
    client_secret as a placeholder) and a separate dict of sensitive values
    to be distributed as a relation secret.
    """

    def __init__(self, charm: ops.CharmBase):
        self._charm = charm

    @property
    def _provider_info(self) -> OauthProviderConfig | None:
        """Return provider info when OAuth is active, otherwise None."""
        if not self._charm._oauth_active:
            return None

        # self._charm._oauth_active ensures successful retrieval of provider info
        return self._charm._oauth_requirer.get_provider_info()

    @property
    def webserver_config_template(self) -> str | None:
        """Render the webserver config Jinja2 template with non-sensitive values baked in.

        Returns a Python source string that still contains the Jinja2 placeholder
        ``{{ webserver_config__client_secret | tojson }}`` for the OAuth client secret.
        All other values are rendered as brace-escaped literals, so only that
        placeholder is substituted when core charms render the template again.

        Returns None when OAuth is not active.
        """
        provider_info = self._provider_info
        if not provider_info:
            return None

        missing = [
            field
            for field in (
                "client_id",
                "scope",
                "issuer_url",
                "token_endpoint",
                "authorization_endpoint",
                "jwks_endpoint",
                "userinfo_endpoint",
            )
            if not getattr(provider_info, field, None)
        ]
        if missing:
            logger.warning(
                "OauthProviderConfig missing required fields: %s — cannot render webserver config",
                missing,
            )
            raise WebserverConfigError(f"Missing OAuth provider fields: {', '.join(missing)}")

        auth_roles_mapping = _build_roles_mapping(
            {
                "admin": str(self._charm.config.get(constants.IDP_GROUPS_FOR_ADMIN_CONFIG, "")),
                "op": str(self._charm.config.get(constants.IDP_GROUPS_FOR_OP_CONFIG, "")),
                "user": str(self._charm.config.get(constants.IDP_GROUPS_FOR_USER_CONFIG, "")),
                "viewer": str(self._charm.config.get(constants.IDP_GROUPS_FOR_VIEWER_CONFIG, "")),
                "public": str(self._charm.config.get(constants.IDP_GROUPS_FOR_PUBLIC_CONFIG, "")),
            }
        )

        try:
            templates_dir = pathlib.Path(__file__).parent / "templates"
            env = Environment(loader=FileSystemLoader(str(templates_dir)), autoescape=False)
            env.filters["python_literal"] = _python_literal
            template = env.get_template("webserver_config.py.j2")
            return template.render(
                client_id=provider_info.client_id,
                # Core charms render the client secret from sensitive_data as a
                # Python string literal.
                webserver_config__client_secret="{{ webserver_config__client_secret | tojson }}",
                api_base_url=provider_info.issuer_url,
                scope=constants.OAUTH_SCOPE,
                token_endpoint=provider_info.token_endpoint,
                authorization_endpoint=provider_info.authorization_endpoint,
                jwks_endpoint=provider_info.jwks_endpoint,
                userinfo_endpoint=provider_info.userinfo_endpoint,
                groups_claim=provider_info.groups or "groups",
                auth_roles_mapping=auth_roles_mapping,
                idp_default_role=self._charm.config[constants.IDP_DEFAULT_ROLE_CONFIG],
                enable_user_registration=self._charm.config[
                    constants.ENABLE_USER_REGISTRATION_CONFIG
                ],
            )
        except TemplateError as e:
            logger.exception("Failed to render webserver_config template: %s", e)
            raise WebserverConfigError("Failed to render webserver_config_template")

    @property
    def sensitive_values(self) -> dict[str, str]:
        """Return the sensitive values required to render the webserver config template.

        Keys follow the ``section__key`` convention used by other sensitive config
        values.  Returns an empty dict when OAuth is not active or the provider
        has not yet shared a client_secret.
        """
        provider_info = self._provider_info
        if not provider_info or not provider_info.client_secret:
            return {}

        return {"webserver_config__client_secret": provider_info.client_secret}
