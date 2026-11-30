from __future__ import annotations

import json
from contextlib import nullcontext

import pytest

from kiber_analyst import project_catalog
from kiber_analyst.jobqueue import JobsError


def _policy(path, value, *, mode=0o640):
    path.write_text(json.dumps(value), encoding="utf-8")
    path.chmod(mode)
    return path


def test_project_policy_missing_fails_closed(tmp_path):
    assert project_catalog.read_project_policy(tmp_path / "missing.json") == (set(), False)


def test_project_policy_accepts_root_owned_allowlist_shape(tmp_path):
    path = _policy(tmp_path / "policy.json", {
        "version": 1,
        "authorized_projects": ["sample-project", "another-project"],
        "allow_project_create": True,
    })
    uid = path.stat().st_uid
    assert project_catalog.read_project_policy(path, root_uid=uid) == (
        {"sample-project", "another-project"}, True,
    )
    policy = project_catalog.read_project_access_policy(path, root_uid=uid)
    assert policy.configured_role("client", "sample-project") == "manager"
    assert policy.configured_role("other", "sample-project") is None


def test_project_policy_v2_maps_known_legacy_projects_and_future_delegates(tmp_path):
    path = _policy(tmp_path / "policy.json", {
        "version": 2,
        "installation_owner": "owner-user",
        "control_principal": "control-agent",
        "delegated_principals": ["control-agent"],
        "authorized_projects": [],
        "legacy_project_owners": {"legacy-owned": "owner-user"},
        "legacy_project_delegations": {"delegated": ["control-agent"]},
        "allow_project_create": True,
    })
    policy = project_catalog.read_project_access_policy(path, root_uid=path.stat().st_uid)

    assert policy.configured_role("owner-user", "legacy-owned") == "owner"
    assert policy.configured_role("control-agent", "legacy-owned") == "manager"
    assert policy.configured_role("control-agent", "delegated") == "manager"
    assert policy.configured_role("owner-user", "unknown") is None
    assert policy.may_create_project("control-agent") is True
    assert policy.may_create_project("other") is False


class _AccessCursor:
    def __init__(self, conn):
        self.conn = conn
        self.rows = []

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return None

    def execute(self, sql, params):
        self.conn.calls.append((sql, params))
        if "FROM projects WHERE slug=%s" in sql:
            self.rows = [(1,)] if params[0] in self.conn.projects else []
        elif "SELECT p.slug" in sql and "project_access" in sql:
            self.rows = [
                (slug,) for slug, principal, role in self.conn.memberships
                if principal == params[0] and role in params[1]
            ]
        elif "FROM projects p" in sql and "project_access" in sql:
            self.rows = [
                (slug,) for slug, principal, role in self.conn.memberships
                if slug == params[0] and principal == params[1] and role in params[2]
            ]
        elif "SELECT slug FROM projects WHERE slug=ANY" in sql:
            self.rows = [(slug,) for slug in params[0] if slug in self.conn.projects]
        else:
            raise AssertionError(sql)

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return self.rows


class _AccessConnection:
    def __init__(self):
        self.projects = {"owned-old", "future", "foreign"}
        self.memberships = [
            ("future", "control-agent", "manager"),
            ("foreign", "other-agent", "owner"),
        ]
        self.calls = []

    def cursor(self):
        return _AccessCursor(self)


def test_project_access_uses_current_roles_and_fails_closed_for_unknown_projects(tmp_path):
    from kiber_analyst.project_access import accessible_project_slugs, has_project_access

    policy_file = _policy(tmp_path / "policy.json", {
        "version": 2,
        "installation_owner": "install-owner",
        "control_principal": "control-agent",
        "delegated_principals": ["control-agent"],
        "authorized_projects": [],
        "legacy_project_owners": {"owned-old": "install-owner"},
        "legacy_project_delegations": {},
        "allow_project_create": True,
    })
    policy = project_catalog.read_project_access_policy(
        policy_file, root_uid=policy_file.stat().st_uid,
    )
    conn = _AccessConnection()

    assert has_project_access(
        conn, principal="control-agent", project="owned-old", policy=policy,
        minimum_role="manager",
    ) is True
    assert has_project_access(
        conn, principal="control-agent", project="future", policy=policy,
        minimum_role="manager",
    ) is True
    assert has_project_access(
        conn, principal="control-agent", project="foreign", policy=policy,
        minimum_role="manager",
    ) is False
    assert has_project_access(
        conn, principal="control-agent", project="unknown", policy=policy,
    ) is False
    assert accessible_project_slugs(
        conn, principal="control-agent", policy=policy,
    ) == ["future", "owned-old"]


def test_project_policy_rejects_wrong_owner(tmp_path):
    path = _policy(tmp_path / "policy.json", {
        "version": 1,
        "authorized_projects": ["sample-project"],
        "allow_project_create": False,
    })
    with pytest.raises(JobsError, match="Project access policy is unsafe"):
        project_catalog.read_project_policy(path, root_uid=path.stat().st_uid + 1)


def test_project_policy_rejects_duplicate_json_keys(tmp_path):
    path = tmp_path / "policy.json"
    path.write_text(
        '{"version":1,"version":1,"authorized_projects":[],"allow_project_create":false}',
        encoding="utf-8",
    )
    path.chmod(0o640)
    with pytest.raises(JobsError, match="Project access policy is invalid"):
        project_catalog.read_project_policy(path, root_uid=path.stat().st_uid)


@pytest.mark.parametrize("value", [
    {"version": 2, "authorized_projects": [], "allow_project_create": False},
    {"version": True, "authorized_projects": [], "allow_project_create": False},
    {"version": 1, "authorized_projects": ["Bad/slug"], "allow_project_create": False},
    {"version": 1, "authorized_projects": ["ok", "ok"], "allow_project_create": False},
    {"version": 1, "authorized_projects": [], "allow_project_create": 1},
    {"version": 1, "authorized_projects": [], "allow_project_create": False, "extra": 1},
])
def test_project_policy_rejects_invalid_schema(tmp_path, value):
    path = _policy(tmp_path / "policy.json", value)
    with pytest.raises(JobsError, match="Project access policy is invalid"):
        project_catalog.read_project_policy(path, root_uid=path.stat().st_uid)


def test_project_policy_rejects_symlink_and_writable_file(tmp_path):
    real = _policy(tmp_path / "real.json", {
        "version": 1, "authorized_projects": [], "allow_project_create": False,
    })
    link = tmp_path / "link.json"
    link.symlink_to(real)
    with pytest.raises(JobsError, match="Project access policy is unavailable"):
        project_catalog.read_project_policy(link, root_uid=real.stat().st_uid)
    real.chmod(0o666)
    with pytest.raises(JobsError, match="Project access policy is unsafe"):
        project_catalog.read_project_policy(real, root_uid=real.stat().st_uid)


@pytest.mark.parametrize("mode", [0o644, 0o604, 0o601, 0o660, 0o750])
def test_project_policy_rejects_permissions_outside_owner_and_service_group(
    tmp_path, mode,
):
    path = _policy(
        tmp_path / "policy.json",
        {"version": 1, "authorized_projects": [], "allow_project_create": False},
        mode=mode,
    )
    with pytest.raises(JobsError, match="Project access policy is unsafe"):
        project_catalog.read_project_access_policy(path, root_uid=path.stat().st_uid)


class _FakeConnection:
    def __init__(self, *, insert_row=None, existing_row=None):
        self.insert_row = insert_row
        self.existing_row = existing_row
        self.calls = []

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def transaction(self):
        return nullcontext()

    def execute(self, sql, params=()):
        self.calls.append((sql, params))
        if sql.startswith("INSERT INTO projects"):
            return _Cursor(self.insert_row)
        if "SELECT slug, title," in sql:
            return _Cursor(self.existing_row)
        return _Cursor(None)


class _Cursor:
    def __init__(self, row):
        self.row = row

    def fetchone(self):
        return self.row

    def fetchall(self):
        return self.row or []


def test_project_catalog_list_is_read_only_and_returns_only_slug_title(monkeypatch):
    connection = _FakeConnection()
    connection.execute = lambda sql, params=(): (
        connection.calls.append((sql, params)) or _Cursor([("sample-project", "Sample Project")])
    )
    monkeypatch.setattr(project_catalog, "_connect", lambda: connection)
    assert project_catalog.list_projects() == [{"slug": "sample-project", "title": "Sample Project"}]
    assert any("SET TRANSACTION READ ONLY" in sql for sql, _ in connection.calls)
    assert any("SELECT slug, title FROM projects" in sql for sql, _ in connection.calls)
    assert all("password" not in sql.lower() for sql, _ in connection.calls)


def test_project_create_uses_bound_parameters_and_is_idempotent(monkeypatch):
    key = project_catalog.request_key("control-agent", "new-project", "New project")
    connection = _FakeConnection(insert_row=("new-project", "New project"))
    monkeypatch.setattr(project_catalog, "_connect", lambda: connection)
    assert project_catalog.create_project(
        "new-project", "New project", "install-owner", key,
        requester="control-agent", delegated_principals=("control-agent", "review-agent"),
    ) == {
        "slug": "new-project", "title": "New project", "created": True,
        "request_key": key,
    }
    insert_sql, params = next(call for call in connection.calls if call[0].startswith("INSERT INTO projects"))
    assert "ON CONFLICT (slug) DO NOTHING" in insert_sql
    assert "'kiber_control_owner', %s::text" in insert_sql
    assert "'kiber_control_creator', %s::text" in insert_sql
    assert "'kiber_control_request_key', %s::text" in insert_sql
    assert params == ("new-project", "New project", "install-owner", "control-agent", key)
    access_inserts = [
        params for sql, params in connection.calls if "INSERT INTO project_access" in sql
    ]
    assert len(access_inserts) == 3
    assert {(params[0], params[1]) for params in access_inserts} == {
        ("install-owner", "owner"), ("control-agent", "manager"),
        ("review-agent", "manager"),
    }
    assert "New project" not in insert_sql

    replay = _FakeConnection(
        existing_row=("new-project", "New project", "install-owner", "control-agent", key),
    )
    monkeypatch.setattr(project_catalog, "_connect", lambda: replay)
    assert project_catalog.create_project(
        "new-project", "New project", "install-owner", key,
        requester="control-agent", delegated_principals=("control-agent", "review-agent"),
    ) == {
        "slug": "new-project", "title": "New project", "created": False,
        "request_key": key,
    }
    assert not any("INSERT INTO project_access" in sql for sql, _ in replay.calls)


def test_project_create_refuses_to_adopt_an_existing_project(monkeypatch):
    key = project_catalog.request_key("operator", "existing", "Existing")
    connection = _FakeConnection(existing_row=("existing", "Existing", None, None, None))
    monkeypatch.setattr(project_catalog, "_connect", lambda: connection)
    with pytest.raises(JobsError, match="PROJECT_ALREADY_EXISTS"):
        project_catalog.create_project("existing", "Existing", "operator", key)
