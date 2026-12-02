"""Render root-owned sandbox files for one immutable Kiber-analyst release."""

from __future__ import annotations

import argparse
import grp
import json
import os
import pwd
import re
import shutil
import stat
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_RELEASE_ROOT = "/opt/kiber-analyst"
DEFAULT_DATA_ROOT = "/var/lib/kiber-analyst"
SITE_SUFFIX = Path(".venv/lib/python3.12/site-packages")
PROFILE_SOURCE = Path("deploy/apparmor/kiber-analyst-document-sandbox")
SERVICE_SOURCE = Path("deploy/systemd/kiber-analyst-document-sandbox.service")
SOCKET_SOURCE = Path("deploy/systemd/kiber-analyst-document-sandbox.socket")
CONFIG_SOURCE = Path("config/document-sandbox.example.json")
PACKAGE_FILES = (
    "kiber_analyst/document_sandbox_service.py",
    "kiber_analyst/document_extract_worker.py",
    "kiber_analyst/document_extract.py",
    "kiber_analyst/document_sandbox_protocol.py",
)
OUTPUT_NAMES = {
    "apparmor": "kiber-analyst-document-sandbox",
    "service": "kiber-analyst-document-sandbox.service",
    "socket": "kiber-analyst-document-sandbox.socket",
    "config": "document-sandbox.json",
}


class RenderError(ValueError):
    """A release path or generated sandbox configuration is unsafe."""


def _path_text(path: Path) -> str:
    value = str(path)
    if not path.is_absolute() or not value.isascii() or not re.fullmatch(
        r"/[A-Za-z0-9_./+-]*", value
    ):
        raise RenderError("paths must be absolute and use the restricted safe character set")
    if ".." in path.parts:
        raise RenderError("parent traversal is not allowed in installation paths")
    return value


def _require_real_directory(path: Path) -> None:
    _path_text(path)
    if path.resolve(strict=True) != path:
        raise RenderError("installation paths must be canonical and contain no symlinks")
    current = path
    while True:
        try:
            info = current.lstat()
        except OSError as exc:
            raise RenderError("installation path is unavailable") from exc
        if not stat.S_ISDIR(info.st_mode):
            raise RenderError("installation path components must be real directories")
        if current == Path("/"):
            return
        current = current.parent


def _require_root_owned_immutable(path: Path) -> None:
    info = path.lstat()
    if stat.S_ISLNK(info.st_mode):
        raise RenderError(f"release or template component must not be a symlink: {path}")
    if info.st_uid != 0:
        raise RenderError(f"release or template component must be root-owned: {path}")
    if stat.S_IMODE(info.st_mode) & 0o022:
        raise RenderError(f"release or template component is group/world-writable: {path}")


def verify_release_tree(release_root: Path, site_dir: Path) -> None:
    if site_dir != release_root / SITE_SUFFIX:
        raise RenderError("site directory must match the fixed virtualenv layout of this release")
    _require_real_directory(release_root)
    _require_real_directory(site_dir)
    directory = release_root
    while True:
        _require_root_owned_immutable(directory)
        if directory == Path("/"):
            break
        directory = directory.parent
    directory = site_dir
    while True:
        _require_root_owned_immutable(directory)
        if directory == release_root:
            break
        directory = directory.parent
    for directory, names, filenames in os.walk(site_dir, followlinks=False):
        directory_path = Path(directory)
        _require_root_owned_immutable(directory_path)
        for name in names:
            child = directory_path / name
            info = child.lstat()
            if not stat.S_ISDIR(info.st_mode):
                raise RenderError("release import tree must not contain symlinks or special files")
            _require_root_owned_immutable(child)
        for name in filenames:
            child = directory_path / name
            info = child.lstat()
            if not stat.S_ISREG(info.st_mode):
                raise RenderError("release import tree must contain only regular files")
            _require_root_owned_immutable(child)
    for relative in PACKAGE_FILES:
        package_file = site_dir / relative
        info = package_file.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_uid != 0 or stat.S_IMODE(info.st_mode) & 0o022:
            raise RenderError("required sandbox package files must be root-owned immutable files")


def verify_template_tree(template_root: Path) -> None:
    """Require root-owned immutable templates before a privileged render."""
    _require_real_directory(template_root)
    directory = template_root
    while True:
        _require_root_owned_immutable(directory)
        if directory == Path("/"):
            break
        directory = directory.parent

    for relative in (PROFILE_SOURCE, SERVICE_SOURCE, SOCKET_SOURCE, CONFIG_SOURCE):
        template = template_root / relative
        parent = template.parent
        while True:
            info = parent.lstat()
            if not stat.S_ISDIR(info.st_mode):
                raise RenderError("template parents must be real directories")
            _require_root_owned_immutable(parent)
            if parent == template_root:
                break
            if template_root not in parent.parents:
                raise RenderError("template path escaped the approved template root")
            parent = parent.parent
        info = template.lstat()
        if not stat.S_ISREG(info.st_mode):
            raise RenderError("sandbox templates must be regular files")
        _require_root_owned_immutable(template)


def _replace_path(template: str, old: str, new: str, *, required: bool = True) -> str:
    count = template.count(old)
    if required and count == 0:
        raise RenderError("a shipped sandbox template no longer contains its expected path")
    if not required and count:
        raise RenderError("a shipped sandbox template contains a path that must not be replaced")
    return template.replace(old, new)


def _worker_account(worker_uid: int) -> tuple[pwd.struct_passwd, grp.struct_group]:
    """Resolve the service identity from the validated worker UID."""
    try:
        account = pwd.getpwuid(worker_uid)
        primary_group = grp.getgrgid(account.pw_gid)
    except KeyError:
        raise RenderError("worker UID or its primary group is not present in NSS") from None
    if (not re.fullmatch(r"[A-Za-z0-9_.-]{1,32}", account.pw_name)
            or not re.fullmatch(r"[A-Za-z0-9_.-]{1,32}", primary_group.gr_name)):
        raise RenderError("worker account names use an unsupported systemd-safe format")
    return account, primary_group


def _replace_unit_identity(service: str, key: str, value: str) -> str:
    default = f"{key}=kiber-worker"
    if service.count(default) != 1:
        raise RenderError("a shipped sandbox unit no longer contains its expected identity")
    return service.replace(default, f"{key}={value}", 1)


def render_artifacts(
    release_root: Path,
    data_root: Path,
    worker_uid: int,
    worker_socket_gid: int,
    *,
    template_root: Path = ROOT,
) -> dict[str, bytes]:
    """Render exact service, profile and config paths for one release."""
    _path_text(release_root)
    _path_text(data_root)
    if release_root.parent.name != "releases" or not release_root.name:
        raise RenderError("release root must be a named child of a versioned releases directory")
    if (
        type(worker_uid) is not int or type(worker_socket_gid) is not int
        or worker_uid <= 0 or worker_socket_gid <= 0
    ):
        raise RenderError("worker UID and socket GID must be positive")
    site_dir = release_root / SITE_SUFFIX
    if site_dir.resolve(strict=True) != site_dir:
        raise RenderError("the configured site directory must be canonical, not a symlink")
    if data_root.resolve(strict=True) != data_root:
        raise RenderError("the configured data directory must be canonical, not a symlink")
    worker, primary_group = _worker_account(worker_uid)

    profile = (template_root / PROFILE_SOURCE).read_text(encoding="utf-8")
    profile = _replace_path(profile, DEFAULT_RELEASE_ROOT, str(release_root))
    profile = _replace_path(profile, DEFAULT_DATA_ROOT, str(data_root))

    service = (template_root / SERVICE_SOURCE).read_text(encoding="utf-8")
    service = _replace_path(service, DEFAULT_RELEASE_ROOT, str(release_root))
    service = _replace_path(service, DEFAULT_DATA_ROOT, str(data_root))
    service = _replace_unit_identity(service, "User", worker.pw_name)
    service = _replace_unit_identity(service, "Group", primary_group.gr_name)

    config = json.loads((template_root / CONFIG_SOURCE).read_text(encoding="utf-8"))
    config["service_uid"] = worker_uid
    config["worker_uid"] = worker_uid
    config["worker_socket_gid"] = worker_socket_gid
    config["site_dir"] = str(site_dir)
    config["worker_script"] = str(site_dir / "kiber_analyst/document_extract_worker.py")
    config["data_root"] = str(data_root)

    return {
        "apparmor": profile.encode("utf-8"),
        "service": service.encode("utf-8"),
        "socket": (template_root / SOCKET_SOURCE).read_bytes(),
        "config": (json.dumps(config, indent=2) + "\n").encode("utf-8"),
    }


def _verify_cli_inputs(
    release_root: Path,
    data_root: Path,
    output_dir: Path,
    template_root: Path,
    worker_uid: int,
    socket_gid: int,
) -> None:
    if os.geteuid() != 0:
        raise RenderError("rendering deployment files must run as root")
    renderer = Path(__file__)
    if renderer.resolve(strict=True) != renderer:
        raise RenderError("renderer path must be canonical")
    _require_root_owned_immutable(renderer)
    if renderer != template_root / "scripts/render_document_sandbox_release.py":
        raise RenderError("renderer must be loaded from the approved template root")
    verify_template_tree(template_root)
    _require_real_directory(release_root)
    _require_real_directory(data_root)
    site_dir = release_root / SITE_SUFFIX
    verify_release_tree(release_root, site_dir)
    release_path = _path_text(release_root)
    if not release_path.startswith("/"):
        raise RenderError("release root must be absolute")
    data_info = data_root.lstat()
    if data_info.st_uid != worker_uid or stat.S_IMODE(data_info.st_mode) != 0o700:
        raise RenderError("data root must be mode 0700 and owned by the worker UID")
    worker, _primary_group = _worker_account(worker_uid)
    try:
        group = grp.getgrgid(socket_gid)
    except KeyError:
        raise RenderError("worker socket group is not present in NSS") from None
    if socket_gid in os.getgrouplist(worker.pw_name, worker.pw_gid):
        raise RenderError("socket GID must not be an NSS group of the worker account")
    if output_dir.exists() or output_dir.is_symlink():
        raise RenderError("output directory already exists")
    _path_text(output_dir)
    parent = output_dir.parent
    _require_real_directory(parent)
    parent_info = parent.lstat()
    if parent_info.st_uid != 0 or stat.S_IMODE(parent_info.st_mode) & 0o022:
        raise RenderError("output parent must be root-owned and not writable by group or others")
    if not group.gr_name:
        raise RenderError("socket group is unavailable")


def _write_bundle(output_dir: Path, artifacts: dict[str, bytes]) -> None:
    parent = output_dir.parent
    temporary = Path(tempfile.mkdtemp(prefix=".kiber-sandbox-render-", dir=parent))
    try:
        os.chmod(temporary, 0o700)
        for key, content in artifacts.items():
            path = temporary / OUTPUT_NAMES[key]
            mode = 0o640 if key == "config" else 0o644
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC, mode)
            try:
                with os.fdopen(fd, "wb", closefd=False) as stream:
                    stream.write(content)
                    stream.flush()
                    os.fsync(fd)
            finally:
                os.close(fd)
        parent_fd = os.open(parent, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
        try:
            os.rename(temporary, output_dir)
            os.fsync(parent_fd)
        finally:
            os.close(parent_fd)
    except BaseException:
        shutil.rmtree(temporary, ignore_errors=True)
        raise


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Render sandbox AppArmor, systemd and config files for one immutable release"
    )
    parser.add_argument("--release-root", type=Path, required=True)
    parser.add_argument("--data-root", type=Path, required=True)
    parser.add_argument("--worker-uid", type=int, required=True)
    parser.add_argument("--worker-socket-gid", type=int, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--template-root", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        _verify_cli_inputs(
            args.release_root, args.data_root, args.output_dir, args.template_root,
            args.worker_uid, args.worker_socket_gid,
        )
        artifacts = render_artifacts(
            args.release_root, args.data_root, args.worker_uid, args.worker_socket_gid,
            template_root=args.template_root,
        )
        _write_bundle(args.output_dir, artifacts)
    except (OSError, RenderError, KeyError, ValueError) as exc:
        print(f"SANDBOX_RENDER_FAILED: {exc}", file=sys.stderr)
        return 2
    print("Rendered sandbox files for the canonical release path.")
    for key, name in OUTPUT_NAMES.items():
        print(f"{key}: {args.output_dir / name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
