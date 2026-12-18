# Copyright 2025 Canonical Ltd.
# See LICENSE file for licensing details.

"""Generation of the PostgreSQL database name requested by the coordinator."""

import hashlib
import re

import constants

_INVALID_IDENTIFIER_CHARS = re.compile(r"[^a-z0-9_]")
_VALID_IDENTIFIER = re.compile(r"^[a-z_][a-z0-9_]*$")


def legacy_database_name(app_name: str, model_uuid: str) -> str:
    """Return the database name requested by earlier revisions of the charm."""
    return f"{app_name}_{model_uuid}".replace("-", "_")[:63]


def is_valid_database_name(name: str) -> bool:
    """Return whether ``name`` is accepted by the PostgreSQL charms."""
    return (
        len(name) <= constants.POSTGRES_DATABASE_NAME_MAX_LENGTH
        and bool(_VALID_IDENTIFIER.match(name))
        and name not in constants.POSTGRES_RESERVED_DATABASE_NAMES
    )


def generate_database_name(app_name: str, model_uuid: str) -> str:
    """Return a deterministic, unique and valid PostgreSQL database name.

    The legacy ``<app>_<model-uuid>`` name is kept whenever it is valid, so that
    deployments with short application names keep the database they already have.
    Otherwise the name is a sanitised, truncated application-name prefix followed by
    a short hash of the application name and model UUID, which keeps it unique per
    application and model while staying within the PostgreSQL charm length limit.
    """
    legacy = legacy_database_name(app_name, model_uuid)
    if is_valid_database_name(legacy):
        return legacy

    digest = hashlib.sha256(f"{app_name}_{model_uuid}".encode()).hexdigest()
    suffix = digest[: constants.POSTGRES_DATABASE_NAME_HASH_LENGTH]
    max_prefix_length = constants.POSTGRES_DATABASE_NAME_MAX_LENGTH - len(suffix) - 1

    prefix = _INVALID_IDENTIFIER_CHARS.sub("_", app_name.lower())
    if not prefix or not (prefix[0].isalpha() or prefix[0] == "_"):
        prefix = f"_{prefix}"
    prefix = prefix[:max_prefix_length].rstrip("_") or "_"

    return f"{prefix}_{suffix}"
