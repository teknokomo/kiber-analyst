from __future__ import annotations

import hashlib
import json
import os
import re
import shlex
import shutil
import socket
import stat
import subprocess
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[1]
SERVICE = "kiber-analyst-document-sandbox.service"
SOCKET = "kiber-analyst-document-sandbox.socket"
PROFILE = "kiber-analyst-document-sandbox"
PROFILE_PATH = Path("/etc/apparmor.d/kiber-analyst-document-sandbox")
CONFIG_PATH = Path("/etc/kiber-analyst/document-sandbox.json")
APPARMOR_PROFILES = Path("/sys/kernel/security/apparmor/profiles")

pytestmark = pytest.mark.skipif(
    os.environ.get("KIBER_DOCUMENT_SANDBOX_DISPOSABLE") != "1",
    reason="requires explicit opt-in on a disposable Ubuntu systemd/AppArmor host",
)


def _run(*args: str, timeout: int = 15) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        args, check=False, capture_output=True, text=True, timeout=timeout,
    )


def _systemd_value(unit: str, property_name: str) -> str:
    result = _run("systemctl", "show", "--property", property_name, "--value", unit)
    assert result.returncode == 0, "required systemd unit is not installed"
    return result.stdout.strip()


def _assert_root_owned_private_regular_file(path: Path) -> bytes:
    info = path.lstat()
    assert stat.S_ISREG(info.st_mode) and info.st_uid == 0
    assert stat.S_IMODE(info.st_mode) & 0o022 == 0
    return path.read_bytes()


def _assert_installed_unit_matches(unit: str, repository_unit: Path) -> str:
    fragment = Path(_systemd_value(unit, "FragmentPath"))
    installed = _assert_root_owned_private_regular_file(fragment)
    assert installed == repository_unit.read_bytes(), "installed systemd unit differs from tested source"
    assert not _systemd_value(unit, "DropInPaths"), "unit drop-ins make this acceptance test ambiguous"
    return installed.decode("utf-8")


def _assert_inactive(unit: str) -> None:
    state = _systemd_value(unit, "ActiveState")
    assert state in {"inactive", "failed"}, "acceptance test refuses to stop or replace an active service"


def _assert_code_matches(installed: Path, source: Path) -> None:
    installed_bytes = _assert_root_owned_private_regular_file(installed)
    assert hashlib.sha256(installed_bytes).digest() == hashlib.sha256(source.read_bytes()).digest(), (
        "installed sandbox code differs from tested source"
    )


def _require_disposable_enforce_host() -> dict[str, object]:
    assert os.geteuid() == 0, "enforce acceptance must run as root on the disposable host"
    assert Path("/proc/1/comm").read_text(encoding="ascii").strip() == "systemd", (
        "enforce acceptance requires systemd as PID 1"
    )
    assert APPARMOR_PROFILES.is_file(), "AppArmor securityfs profiles interface is unavailable"

    installed_profile = _assert_root_owned_private_regular_file(PROFILE_PATH)
    source_profile = (ROOT / "deploy/apparmor/kiber-analyst-document-sandbox").read_bytes()
    assert installed_profile == source_profile, "installed AppArmor profile differs from tested source"

    config_bytes = _assert_root_owned_private_regular_file(CONFIG_PATH)
    config = json.loads(config_bytes)
    assert isinstance(config, dict) and config.get("apparmor_profile") == PROFILE
    assert type(config.get("service_uid")) is int and config["service_uid"] > 0
    assert type(config.get("worker_uid")) is int and config["worker_uid"] > 0
    assert config["service_uid"] == config["worker_uid"]
    assert config.get("python_executable") == "/usr/bin/python3.12"
    assert config.get("worker_executable") == "/usr/bin/python3.12"
    assert config.get("data_root") == "/var/lib/kiber-analyst"
    site_dir = Path(str(config.get("site_dir", "")))
    expected_site = Path("/opt/kiber-analyst/.venv/lib/python3.12/site-packages")
    assert site_dir == expected_site, "installed paths do not match the shipped systemd/AppArmor policy"

    service_text = _assert_installed_unit_matches(
        SERVICE, ROOT / "deploy/systemd/kiber-analyst-document-sandbox.service",
    )
    _assert_installed_unit_matches(
        SOCKET, ROOT / "deploy/systemd/kiber-analyst-document-sandbox.socket",
    )
    _assert_inactive(SERVICE)
    _assert_inactive(SOCKET)

    command_lines = re.findall(r"^ExecStart=(.+)$", service_text, re.MULTILINE)
    assert len(command_lines) == 1
    command = shlex.split(command_lines[0])
    assert command[:3] == ["/usr/bin/python3.12", "-I", "-S"]
    service_script = Path(command[3])
    assert service_script == expected_site / "kiber_analyst/document_sandbox_service.py"
    _assert_code_matches(
        service_script, ROOT / "src/kiber_analyst/document_sandbox_service.py",
    )
    worker_script = Path(str(config.get("worker_script", "")))
    assert worker_script == expected_site / "kiber_analyst/document_extract_worker.py"
    _assert_code_matches(
        worker_script, ROOT / "src/kiber_analyst/document_extract_worker.py",
    )
    _assert_code_matches(
        expected_site / "kiber_analyst/document_extract.py",
        ROOT / "src/kiber_analyst/document_extract.py",
    )

    socket_lines = re.findall(
        r"^ListenSequentialPacket=(.+)$",
        (ROOT / "deploy/systemd/kiber-analyst-document-sandbox.socket").read_text(),
        re.MULTILINE,
    )
    assert socket_lines == ["/run/kiber-analyst-document-sandbox.sock"]
    return config


def test_installed_enforce_socket_activation_and_startup_self_test() -> None:
    config = _require_disposable_enforce_host()
    socket_started = False
    try:
        parser = shutil.which("apparmor_parser")
        assert parser is not None, "AppArmor parser is unavailable"
        loaded = _run(parser, "--replace", str(PROFILE_PATH))
        assert loaded.returncode == 0, "could not load the shipped AppArmor profile"
        profiles = APPARMOR_PROFILES.read_text(encoding="utf-8").splitlines()
        assert f"{PROFILE} (enforce)" in profiles, "profile did not load in enforce mode"

        result = _run("systemctl", "start", SOCKET)
        socket_started = True
        assert result.returncode == 0, "could not activate the shipped sandbox socket"

        endpoint = "/run/kiber-analyst-document-sandbox.sock"
        deadline = time.monotonic() + 15
        connection: socket.socket | None = None
        while time.monotonic() < deadline:
            candidate = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
            candidate.settimeout(10)
            try:
                candidate.connect(endpoint)
                connection = candidate
                break
            except (FileNotFoundError, ConnectionRefusedError):
                candidate.close()
                time.sleep(0.1)
        assert connection is not None, "socket activation did not create the service endpoint"

        with connection:
            connection.sendall(b'{"mode":"probe"}')
            response = json.loads(connection.recv(4096))
        # Root is deliberately not an accepted worker peer. Receiving this
        # response proves the service completed startup checks and reached its
        # accept loop; startup checks include isolated TXT extraction and
        # hard-link publication under the loaded enforce profile.
        assert response == {"ok": False, "code": "SANDBOX_CALLER_DENIED"}

        assert _systemd_value(SERVICE, "ActiveState") == "active"
        main_pid = int(_systemd_value(SERVICE, "MainPID"))
        assert main_pid > 1
        status = Path(f"/proc/{main_pid}/status").read_text(encoding="ascii")
        uid_line = next(line for line in status.splitlines() if line.startswith("Uid:"))
        assert int(uid_line.split()[1]) == config["service_uid"]
        label = Path(f"/proc/{main_pid}/attr/current").read_text(encoding="ascii").strip()
        assert label == f"{PROFILE} (enforce)"
    finally:
        if socket_started:
            _run("systemctl", "stop", SERVICE, timeout=25)
            _run("systemctl", "stop", SOCKET, timeout=25)
