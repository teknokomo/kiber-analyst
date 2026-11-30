"""Shared project-scoped authorization primitives for Broker and MCP."""

from __future__ import annotations

import re
from typing import Any

PRINCIPAL_RE = re.compile(r"[a-z0-9][a-z0-9_-]{0,39}\Z")
ROLE_LEVEL = {"reader": 1, "manager": 2, "owner": 3}


def valid_principal(value: object) -> bool:
    return isinstance(value, str) and PRINCIPAL_RE.fullmatch(value) is not None


def has_project_access(
    conn: Any,
    *,
    principal: str,
    project: str,
    minimum_role: str = "reader",
    policy: Any | None = None,
) -> bool:
    """Check a principal's current role without leaking project existence."""
    if not valid_principal(principal) or not isinstance(project, str):
        return False
    if minimum_role not in ROLE_LEVEL:
        raise ValueError("Unknown project role")
    configured_role = policy.configured_role(principal, project) if policy is not None else None
    if configured_role is not None:
        if ROLE_LEVEL[configured_role] < ROLE_LEVEL[minimum_role]:
            return False
        with conn.cursor() as cursor:
            cursor.execute("SELECT 1 FROM projects WHERE slug=%s LIMIT 1", (project,))
            return cursor.fetchone() is not None
    allowed_roles = tuple(
        role for role, level in ROLE_LEVEL.items() if level >= ROLE_LEVEL[minimum_role]
    )
    with conn.cursor() as cursor:
        cursor.execute(
            """SELECT 1
               FROM projects p
               JOIN project_access a ON a.project_id=p.id
               WHERE p.slug=%s AND a.principal=%s AND a.role=ANY(%s::text[])
               LIMIT 1""",
            (project, principal, list(allowed_roles)),
        )
        return cursor.fetchone() is not None


def accessible_project_slugs(
    conn: Any,
    *,
    principal: str,
    minimum_role: str = "reader",
    policy: Any | None = None,
) -> list[str]:
    """Return only projects that the principal may access."""
    if not valid_principal(principal):
        return []
    if minimum_role not in ROLE_LEVEL:
        raise ValueError("Unknown project role")
    allowed_roles = tuple(
        role for role, level in ROLE_LEVEL.items() if level >= ROLE_LEVEL[minimum_role]
    )
    with conn.cursor() as cursor:
        cursor.execute(
            """SELECT p.slug
               FROM projects p
               JOIN project_access a ON a.project_id=p.id
               WHERE a.principal=%s AND a.role=ANY(%s::text[])
               ORDER BY p.slug""",
            (principal, list(allowed_roles)),
        )
        accessible = {str(row[0]) for row in cursor.fetchall()}
        if policy is not None:
            configured = [
                slug
                for slug in (
                    set(policy.authorized_projects)
                    | set(policy.legacy_project_owners)
                    | set(policy.legacy_project_delegations)
                )
                if (role := policy.configured_role(principal, slug)) is not None
                and ROLE_LEVEL[role] >= ROLE_LEVEL[minimum_role]
            ]
            if configured:
                cursor.execute("SELECT slug FROM projects WHERE slug=ANY(%s::text[])", (configured,))
                accessible.update(str(row[0]) for row in cursor.fetchall())
        return sorted(accessible)
