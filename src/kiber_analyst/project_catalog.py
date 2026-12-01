"""Fixed knowledge-project catalog operations for the trusted worker."""

from __future__ import annotations

import hashlib
import json
import os
import re
import stat
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

from kiber_analyst.jobqueue import JobsError

SLUG_RE = re.compile(r"[a-z0-9][a-z0-9-]{0,62}\Z")
OWNER_RE = re.compile(r"[a-z0-9][a-z0-9_-]{0,39}\Z")
TITLE_LIMIT = 120


@dataclass(frozen=True)
class ProjectAccessPolicy:
    """Validated root-owned inputs for legacy grants and project creation."""

    version: int
    installation_owner: str
    control_principal: str
    delegated_principals: frozenset[str]
    authorized_projects: frozenset[str]
    legacy_project_owners: Mapping[str, str]
    legacy_project_delegations: Mapping[str, frozenset[str]]
    allow_project_create: bool

    def configured_role(self, principal: str, project: str) -> str | None:
        """Return the policy role for explicitly mapped legacy projects."""
        if project in self.authorized_projects and principal == self.control_principal:
            return "manager"
        owner = self.legacy_project_owners.get(project)
        if owner == principal:
            return "owner"
        if owner == self.installation_owner and principal in self.delegated_principals:
            return "manager"
        if principal in self.legacy_project_delegations.get(project, frozenset()):
            return "manager"
        return None

    def may_create_project(self, principal: str) -> bool:
        return self.allow_project_create and (
            principal == self.installation_owner or principal in self.delegated_principals
        )


def _default_project_policy() -> ProjectAccessPolicy:
    return ProjectAccessPolicy(
        version=2,
        installation_owner="client",
        control_principal="client",
        delegated_principals=frozenset(),
        authorized_projects=frozenset(),
        legacy_project_owners={},
        legacy_project_delegations={},
        allow_project_create=False,
    )


def read_project_access_policy(path: Path, *, root_uid: int = 0) -> ProjectAccessPolicy:
    """Read a root-owned policy; unknown legacy projects remain unassigned."""
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
    except FileNotFoundError:
        return _default_project_policy()
    except OSError:
        raise JobsError("Project access policy is unavailable") from None
    try:
        info = os.fstat(fd)
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != root_uid
            or info.st_nlink != 1
            # A dedicated broker/MCP group may read a 0640 policy. The
            # control-channel account must not get access through other bits.
            or info.st_mode & 0o037
            or info.st_size > 64 * 1024
        ):
            raise JobsError("Project access policy is unsafe")
        with os.fdopen(fd, "r", encoding="utf-8") as stream:
            fd = -1
            document = json.load(stream, object_pairs_hook=_unique_object)
    except (OSError, UnicodeError, ValueError):
        raise JobsError("Project access policy is invalid") from None
    finally:
        if fd >= 0:
            os.close(fd)
    if not isinstance(document, dict) or type(document.get("allow_project_create")) is not bool:
        raise JobsError("Project access policy is invalid")
    version = document.get("version")
    if type(version) is not int:
        raise JobsError("Project access policy is invalid")
    if version == 1:
        if set(document) != {"version", "authorized_projects", "allow_project_create"}:
            raise JobsError("Project access policy is invalid")
        projects = document["authorized_projects"]
        if (
            not isinstance(projects, list)
            or any(not isinstance(slug, str) or SLUG_RE.fullmatch(slug) is None for slug in projects)
            or len(projects) != len(set(projects))
        ):
            raise JobsError("Project access policy is invalid")
        # Version 1 was an explicit grant to the only fixed broker principal.
        # Keep that grant scoped to "client" while the operator adopts v2.
        return ProjectAccessPolicy(
            version=1,
            installation_owner="client",
            control_principal="client",
            delegated_principals=frozenset(),
            authorized_projects=frozenset(projects),
            legacy_project_owners={},
            legacy_project_delegations={},
            allow_project_create=document["allow_project_create"],
        )
    expected = {
        "version", "installation_owner", "control_principal", "delegated_principals",
        "authorized_projects", "legacy_project_owners", "legacy_project_delegations",
        "allow_project_create",
    }
    if version != 2 or set(document) != expected:
        raise JobsError("Project access policy is invalid")

    owner = document["installation_owner"]
    control = document["control_principal"]
    delegates = document["delegated_principals"]
    projects = document["authorized_projects"]
    owners = document["legacy_project_owners"]
    delegations = document["legacy_project_delegations"]
    if not isinstance(owner, str) or OWNER_RE.fullmatch(owner) is None:
        raise JobsError("Project access policy is invalid")
    if not isinstance(control, str) or OWNER_RE.fullmatch(control) is None:
        raise JobsError("Project access policy is invalid")
    if (
        not isinstance(delegates, list)
        or any(not isinstance(item, str) or OWNER_RE.fullmatch(item) is None for item in delegates)
        or len(delegates) != len(set(delegates))
    ):
        raise JobsError("Project access policy is invalid")
    if (
        not isinstance(projects, list)
        or any(not isinstance(slug, str) or SLUG_RE.fullmatch(slug) is None for slug in projects)
        or len(projects) != len(set(projects))
    ):
        raise JobsError("Project access policy is invalid")
    if not isinstance(owners, dict) or any(
        not isinstance(slug, str) or SLUG_RE.fullmatch(slug) is None
        or not isinstance(principal, str) or OWNER_RE.fullmatch(principal) is None
        for slug, principal in owners.items()
    ):
        raise JobsError("Project access policy is invalid")
    if not isinstance(delegations, dict):
        raise JobsError("Project access policy is invalid")
    parsed_delegations: dict[str, frozenset[str]] = {}
    for slug, principals in delegations.items():
        if (
            not isinstance(slug, str) or SLUG_RE.fullmatch(slug) is None
            or not isinstance(principals, list)
            or any(not isinstance(item, str) or OWNER_RE.fullmatch(item) is None for item in principals)
            or len(principals) != len(set(principals))
        ):
            raise JobsError("Project access policy is invalid")
        parsed_delegations[slug] = frozenset(principals)
    return ProjectAccessPolicy(
        version=2,
        installation_owner=owner,
        control_principal=control,
        delegated_principals=frozenset(delegates),
        authorized_projects=frozenset(projects),
        legacy_project_owners=dict(owners),
        legacy_project_delegations=parsed_delegations,
        allow_project_create=document["allow_project_create"],
    )


def read_project_policy(path: Path, *, root_uid: int = 0) -> tuple[set[str], bool]:
    """Compatibility adapter for callers of the original v1 policy API."""
    policy = read_project_access_policy(path, root_uid=root_uid)
    return set(policy.authorized_projects), policy.allow_project_create


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _connect():
    from kiber_analyst.load import ENV_PATH, _required_env
    from kiber_analyst.load import _connect as connect

    return connect(_required_env(ENV_PATH))


def list_projects() -> list[dict[str, str]]:
    """Return only project slugs and titles; the broker applies its grants."""
    try:
        with _connect() as conn, conn.transaction():
            conn.execute("SET TRANSACTION READ ONLY")
            conn.execute("SET LOCAL statement_timeout='10s'")
            rows = conn.execute("SELECT slug, title FROM projects ORDER BY slug").fetchall()
    except Exception as exc:  # noqa: BLE001 - never expose DSNs or driver details.
        if isinstance(exc, JobsError):
            raise
        raise JobsError("Project catalog is unavailable") from None
    return [{"slug": str(row[0]), "title": str(row[1])} for row in rows]


def project_access_allowed(
    principal: str,
    project: str,
    *,
    policy: ProjectAccessPolicy,
    minimum_role: str = "manager",
) -> bool:
    """Evaluate explicit legacy policy and current database membership."""
    from kiber_analyst.project_access import has_project_access

    try:
        with _connect() as conn, conn.transaction():
            conn.execute("SET TRANSACTION READ ONLY")
            conn.execute("SET LOCAL statement_timeout='10s'")
            return has_project_access(
                conn,
                principal=principal,
                project=project,
                minimum_role=minimum_role,
                policy=policy,
            )
    except Exception as exc:  # noqa: BLE001 - hide connection and driver details.
        if isinstance(exc, JobsError):
            raise
        raise JobsError("Project access is unavailable") from None


def create_project(
    slug: str,
    title: str,
    owner: str,
    request_key: str,
    *,
    requester: str | None = None,
    delegated_principals: tuple[str, ...] = (),
) -> dict[str, Any]:
    """Create a new project with a durable idempotency marker.

    Existing projects are never adopted. A repeated request can recover a
    project created by the same control owner and request key after a broker
    restart.
    """
    requester = requester or owner
    if (
        not isinstance(slug, str)
        or SLUG_RE.fullmatch(slug) is None
        or not isinstance(title, str)
        or not title.strip()
        or len(title.strip()) > TITLE_LIMIT
        or any(ord(char) < 32 or ord(char) == 127 for char in title)
        or not isinstance(owner, str)
        or OWNER_RE.fullmatch(owner) is None
        or not isinstance(requester, str)
        or OWNER_RE.fullmatch(requester) is None
        or not isinstance(delegated_principals, (list, tuple))
        or any(not isinstance(item, str) or OWNER_RE.fullmatch(item) is None
               for item in delegated_principals)
        or len(delegated_principals) != len(set(delegated_principals))
        or not isinstance(request_key, str)
        or re.fullmatch(r"[a-f0-9]{64}", request_key) is None
    ):
        raise JobsError("Invalid project request")
    normalized_title = title.strip()
    try:
        with _connect() as conn, conn.transaction():
            conn.execute("SET LOCAL statement_timeout='10s'")
            row = conn.execute(
                """INSERT INTO projects (slug, title, meta)
                   VALUES (%s, %s, jsonb_build_object(
                     'kiber_control_owner', %s::text,
                     'kiber_control_creator', %s::text,
                     'kiber_control_request_key', %s::text))
                   ON CONFLICT (slug) DO NOTHING
                   RETURNING slug, title""",
                (slug, normalized_title, owner, requester, request_key),
            ).fetchone()
            created = row is not None
            if row is None:
                existing = conn.execute(
                    """SELECT slug, title,
                          meta->>'kiber_control_owner',
                          meta->>'kiber_control_creator',
                          meta->>'kiber_control_request_key'
                   FROM projects WHERE slug=%s""",
                    (slug,),
                ).fetchone()
                if not (
                    existing is not None
                    and existing[1] == normalized_title
                    and existing[2] == owner
                    and existing[3] == requester
                    and existing[4] == request_key
                ):
                    raise JobsError("PROJECT_ALREADY_EXISTS")
                row = existing[:2]
            if created:
                memberships = {owner: "owner"}
                memberships.update(
                    {principal: "manager" for principal in delegated_principals if principal != owner}
                )
                if requester != owner:
                    memberships.setdefault(requester, "manager")
                for principal, role in memberships.items():
                    conn.execute(
                        """INSERT INTO project_access(project_id,principal,role,grant_source,granted_by)
                           SELECT id,%s,%s,'project_creation',%s FROM projects WHERE slug=%s
                           ON CONFLICT(project_id,principal) DO NOTHING""",
                        (principal, role, requester, slug),
                    )
            return {
                "slug": str(row[0]), "title": str(row[1]),
                "created": created, "request_key": request_key,
            }
    except Exception as exc:  # noqa: BLE001 - never expose driver text or credentials.
        if isinstance(exc, JobsError):
            raise
        raise JobsError("Project creation failed") from None
    raise JobsError("PROJECT_ALREADY_EXISTS")


def request_key(owner: str, slug: str, title: str) -> str:
    canonical = json.dumps([owner, slug, title.strip()], ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()
