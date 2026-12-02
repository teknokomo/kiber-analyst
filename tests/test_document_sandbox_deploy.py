from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[1]


def test_systemd_socket_and_service_scope_permission_to_one_worker_unit() -> None:
    socket_unit = (ROOT / "deploy/systemd/kiber-analyst-document-sandbox.socket").read_text()
    service_unit = (ROOT / "deploy/systemd/kiber-analyst-document-sandbox.service").read_text()
    worker_dropin = (ROOT / "deploy/systemd/kiber-analyst-worker-document-sandbox.conf").read_text()

    assert "SocketUser=root" in socket_unit
    assert "SocketGroup=kiber-document-sandbox-client" in socket_unit
    assert "SocketMode=0660" in socket_unit
    assert "User=kiber-worker" in service_unit
    assert "StandardError=journal" in service_unit
    assert "AppArmorProfile=kiber-analyst-document-sandbox" in service_unit
    assert "RestrictNamespaces=user pid net" in service_unit
    assert "RestrictAddressFamilies=AF_UNIX" in service_unit
    assert "NoNewPrivileges=true" in service_unit
    assert "CapabilityBoundingSet=CAP_SYS_ADMIN" in service_unit
    assert "RuntimeDirectoryMode=0700" in service_unit
    assert "ReadWritePaths=/var/lib/kiber-analyst/document-work /run/kiber-analyst-document-sandbox" in service_unit
    assert "SupplementaryGroups=kiber-document-sandbox-client" in worker_dropin
    assert "User=root" not in service_unit


def test_apparmor_exception_is_scoped_to_dedicated_service_profile() -> None:
    profile = (ROOT / "deploy/apparmor/kiber-analyst-document-sandbox").read_text()

    assert "profile kiber-analyst-document-sandbox" in profile
    assert "userns," in profile
    assert "/usr/bin/unshare ix" in profile
    assert "/usr/bin/python3.12 ix" in profile
    assert "kernel.apparmor_restrict_unprivileged_userns" not in profile
    assert "/usr/lib/@{multiarch}/** mr" in profile
    assert "/lib/@{multiarch}/** mr" in profile
    assert "@{KIBER_SITE}/** mr" in profile
    assert "owner /run/kiber-analyst-document-sandbox/** rwkl," in profile
    assert "ptrace (" not in profile
    assert "owner /proc/[0-9]*/cgroup r," in profile
    assert "\n  /proc/[0-9]*/cgroup r," not in profile
    assert "/etc/passwd r," in profile
    assert "/etc/group r," in profile
    assert "/etc/nsswitch.conf r," in profile
    assert "/etc/** r," not in profile
    assert "/proc/[0-9]*/exe r," not in profile
    assert "/proc/[0-9]*/stat r," not in profile
    assert "owner /proc/[0-9]*/attr/current r," in profile
    assert "\n  /proc/[0-9]*/attr/current r," not in profile
    assert "signal (receive) set=(term, kill, cont) peer=unconfined," in profile
    assert "/usr/lib/python3.12/lib-dynload/** mr," in profile
    assert "owner /proc/[0-9]*/uid_map rw," in profile
    assert "owner /proc/[0-9]*/gid_map rw," in profile
    assert "owner /proc/[0-9]*/setgroups w," in profile
    assert "owner @{KIBER_DATA}/document-work/** rwkl," in profile
    assert "unix (create, accept, receive, send, getattr, getopt, setopt) type=seqpacket," in profile
    assert "/bin/sh" not in profile and "/bin/bash" not in profile

    parser = shutil.which("apparmor_parser")
    if parser:
        result = subprocess.run(
            [parser, "-K", "-Q", str(ROOT / "deploy/apparmor/kiber-analyst-document-sandbox")],
            check=False, capture_output=True, text=True,
        )
        assert result.returncode == 0, result.stderr


def test_systemd_units_parse_when_example_python_path_exists() -> None:
    analyzer = shutil.which("systemd-analyze")
    interpreter = Path("/usr/bin/python3.12")
    if not analyzer or not interpreter.exists():
        pytest.skip("systemd unit verification requires the documented Ubuntu Python path")
    result = subprocess.run(
        [
            analyzer, "verify",
            str(ROOT / "deploy/systemd/kiber-analyst-document-sandbox.service"),
            str(ROOT / "deploy/systemd/kiber-analyst-document-sandbox.socket"),
        ],
        check=False, capture_output=True, text=True,
    )
    assert result.returncode == 0, result.stderr
