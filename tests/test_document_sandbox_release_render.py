from __future__ import annotations

import grp
import importlib.util
import json
import os
import pwd
import shutil
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
RENDERER_PATH = ROOT / "scripts/render_document_sandbox_release.py"
RENDERER_SPEC = importlib.util.spec_from_file_location("kiber_sandbox_renderer", RENDERER_PATH)
assert RENDERER_SPEC is not None and RENDERER_SPEC.loader is not None
RENDERER = importlib.util.module_from_spec(RENDERER_SPEC)
sys.modules[RENDERER_SPEC.name] = RENDERER
RENDERER_SPEC.loader.exec_module(RENDERER)
RenderError = RENDERER.RenderError
render_artifacts = RENDERER.render_artifacts
verify_template_tree = RENDERER.verify_template_tree


def _installation(tmp_path: Path) -> tuple[Path, Path]:
    release_root = tmp_path / "opt" / "kiber-analyst" / "releases" / "main-deadbeef"
    site_dir = release_root / ".venv/lib/python3.12/site-packages"
    site_dir.mkdir(parents=True)
    data_root = tmp_path / "var/lib/kiber-analyst"
    data_root.mkdir(parents=True)
    return release_root, data_root


def test_renderer_binds_every_artifact_to_one_canonical_release(tmp_path: Path) -> None:
    release_root, data_root = _installation(tmp_path)
    worker_uid = os.getuid()
    worker = pwd.getpwuid(worker_uid)
    primary_group = grp.getgrgid(worker.pw_gid)

    artifacts = render_artifacts(release_root, data_root, worker_uid, 1102)

    profile = artifacts["apparmor"].decode()
    service = artifacts["service"].decode()
    config = json.loads(artifacts["config"])
    site_dir = release_root / ".venv/lib/python3.12/site-packages"
    worker_script = site_dir / "kiber_analyst/document_extract_worker.py"
    service_script = site_dir / "kiber_analyst/document_sandbox_service.py"

    assert f"@{{KIBER_ROOT}}={release_root}" in profile
    assert f"@{{KIBER_DATA}}={data_root}" in profile
    assert "/opt/kiber-analyst/.venv/" not in profile
    assert "releases/**" not in profile
    assert f"ExecStart=/usr/bin/python3.12 -I -S {service_script}" in service
    assert f"User={worker.pw_name}" in service
    assert f"Group={primary_group.gr_name}" in service
    assert "User=kiber-worker" not in service
    assert f"RequiresMountsFor={data_root}" in service
    assert f"ReadOnlyPaths={data_root}/document-uploads {data_root}/document-store" in service
    assert f"ReadWritePaths={data_root}/document-work" in service
    assert config["site_dir"] == str(site_dir)
    assert config["worker_script"] == str(worker_script)
    assert config["data_root"] == str(data_root)
    assert config["service_uid"] == config["worker_uid"] == worker_uid
    assert config["worker_socket_gid"] == 1102


def test_renderer_rejects_symlinked_release_and_data_paths(tmp_path: Path) -> None:
    release_root, data_root = _installation(tmp_path)
    release_alias = release_root.parent / "release-alias"
    release_alias.symlink_to(release_root, target_is_directory=True)
    data_alias = tmp_path / "data-alias"
    data_alias.symlink_to(data_root, target_is_directory=True)

    with pytest.raises(RenderError, match="canonical"):
        render_artifacts(release_alias, data_root, 1101, 1102)
    with pytest.raises(RenderError, match="canonical"):
        render_artifacts(release_root, data_alias, 1101, 1102)


def test_renderer_rejects_symlinked_virtualenv_path(tmp_path: Path) -> None:
    release_root = tmp_path / "opt/kiber-analyst/releases/main-deadbeef"
    actual_venv = tmp_path / "real-venv"
    site_dir = actual_venv / "lib/python3.12/site-packages"
    site_dir.mkdir(parents=True)
    release_root.mkdir(parents=True)
    (release_root / ".venv").symlink_to(actual_venv, target_is_directory=True)
    data_root = tmp_path / "var/lib/kiber-analyst"
    data_root.mkdir(parents=True)

    with pytest.raises(RenderError, match="canonical"):
        render_artifacts(release_root, data_root, 1101, 1102)


def test_renderer_requires_a_named_release_directory(tmp_path: Path) -> None:
    release_root = tmp_path / "application"
    (release_root / ".venv/lib/python3.12/site-packages").mkdir(parents=True)
    data_root = tmp_path / "data"
    data_root.mkdir()

    with pytest.raises(RenderError, match="versioned releases"):
        render_artifacts(release_root, data_root, 1101, 1102)


def test_renderer_refuses_a_worker_uid_missing_from_nss(tmp_path: Path) -> None:
    release_root, data_root = _installation(tmp_path)

    with pytest.raises(RenderError, match="not present in NSS"):
        render_artifacts(release_root, data_root, 2**31 - 1, 1102)


def _copy_templates(template_root: Path) -> None:
    for relative in (
        RENDERER.PROFILE_SOURCE,
        RENDERER.SERVICE_SOURCE,
        RENDERER.SOCKET_SOURCE,
        RENDERER.CONFIG_SOURCE,
        Path("scripts/render_document_sandbox_release.py"),
    ):
        destination = template_root / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / relative, destination)


def test_template_verifier_checks_the_exact_privileged_inputs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    template_root = tmp_path / "root-owned-source"
    template_root.mkdir()
    _copy_templates(template_root)
    monkeypatch.setattr(RENDERER, "_require_root_owned_immutable", lambda _path: None)

    verify_template_tree(template_root)


def test_template_verifier_rejects_symlinked_template(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    template_root = tmp_path / "root-owned-source"
    template_root.mkdir()
    _copy_templates(template_root)
    profile = template_root / RENDERER.PROFILE_SOURCE
    original = profile.with_suffix(".original")
    profile.rename(original)
    profile.symlink_to(original)
    monkeypatch.setattr(RENDERER, "_require_root_owned_immutable", lambda _path: None)

    with pytest.raises(RenderError, match="regular file"):
        verify_template_tree(template_root)
