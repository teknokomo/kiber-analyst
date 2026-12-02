from __future__ import annotations

import grp
import hashlib
import importlib.util
import json
import os
import pwd
import re
import shlex
import shutil
import socket
import stat
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest

from kiber_analyst.document_sandbox_protocol import IDENTITY_CHALLENGE

ROOT = Path(__file__).parents[1]
RENDERER_PATH = ROOT / "scripts/render_document_sandbox_release.py"
RENDERER_SPEC = importlib.util.spec_from_file_location("kiber_sandbox_renderer", RENDERER_PATH)
assert RENDERER_SPEC is not None and RENDERER_SPEC.loader is not None
RENDERER = importlib.util.module_from_spec(RENDERER_SPEC)
sys.modules[RENDERER_SPEC.name] = RENDERER
RENDERER_SPEC.loader.exec_module(RENDERER)
render_artifacts = RENDERER.render_artifacts
verify_release_tree = RENDERER.verify_release_tree
verify_template_tree = RENDERER.verify_template_tree
SERVICE = "kiber-analyst-document-sandbox.service"
SOCKET = "kiber-analyst-document-sandbox.socket"
PROFILE = "kiber-analyst-document-sandbox"
PROFILE_PATH = Path("/etc/apparmor.d/kiber-analyst-document-sandbox")
CONFIG_PATH = Path("/etc/kiber-analyst/document-sandbox.json")
APPARMOR_PROFILES = Path("/sys/kernel/security/apparmor/profiles")
ACCEPTANCE_WORKER_UNIT = "kiber-document-sandbox-acceptance-worker.service"

def _run(*args: str, timeout: int = 15) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        args, check=False, capture_output=True, text=True, timeout=timeout,
    )


def _startup_diagnostics() -> str:
    def output(*args: str) -> str:
        try:
            result = _run(*args, timeout=10)
            return result.stdout if result.returncode == 0 else (
                f"exit={result.returncode}\n{result.stdout}{result.stderr}"
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            return f"diagnostic command unavailable ({type(exc).__name__})"

    state = output(
        "systemctl", "show", SERVICE, "--property=ActiveState", "--property=SubState",
        "--property=MainPID", "--property=Result",
    )
    service_log = output(
        "journalctl", "--boot", "--no-pager", "--unit", SERVICE, "--lines", "60",
    )
    kernel_log = output(
        "journalctl", "--boot", "--no-pager", "--dmesg", "--lines", "300",
    )
    denials = [
        line for line in kernel_log.splitlines()
        if 'apparmor="DENIED"' in line and PROFILE in line
    ]
    denial_log = "\n".join(denials[-40:])
    return (
        f"service state:\n{state[-4000:]}\n"
        f"service journal:\n{service_log[-10000:]}\n"
        f"AppArmor denials:\n{denial_log}"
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


def _assert_installed_unit_matches(
    unit: str, repository_unit: Path, expected: bytes | None = None,
) -> str:
    fragment = Path(_systemd_value(unit, "FragmentPath"))
    installed = _assert_root_owned_private_regular_file(fragment)
    expected_bytes = expected if expected is not None else repository_unit.read_bytes()
    assert installed == expected_bytes, "installed systemd unit differs from rendered tested source"
    drop_ins = _systemd_value(unit, "DropInPaths")
    if unit == SERVICE:
        expected = Path(
            "/etc/systemd/system/kiber-analyst-document-sandbox.service.d/"
            "90-test-primary-group.conf"
        )
        assert drop_ins == str(expected), "unexpected sandbox-service drop-in"
        assert _assert_root_owned_private_regular_file(expected) == (
            b"[Service]\nGroup=kiber-sandbox-service\nSupplementaryGroups=kiber-worker\n"
        ), "acceptance must use a primary GID distinct from the worker"
    else:
        assert not drop_ins, "unexpected socket-unit drop-in"
    return installed.decode("utf-8")


def _assert_inactive(unit: str) -> None:
    state = _systemd_value(unit, "ActiveState")
    assert state in {"inactive", "failed"}, "acceptance test refuses to stop or replace an active service"


def _assert_code_matches(installed: Path, source: Path) -> None:
    installed_bytes = _assert_root_owned_private_regular_file(installed)
    assert hashlib.sha256(installed_bytes).digest() == hashlib.sha256(source.read_bytes()).digest(), (
        "installed sandbox code differs from tested source"
    )


def _assert_canonical_root_owned_tree(path: Path) -> None:
    assert path.is_absolute() and path.resolve(strict=True) == path, (
        "release paths must use their canonical non-symlink spelling"
    )
    current = path
    while True:
        info = current.lstat()
        assert stat.S_ISDIR(info.st_mode) and info.st_uid == 0, (
            "release directories must be real root-owned directories"
        )
        assert stat.S_IMODE(info.st_mode) & 0o022 == 0, (
            "release directories must not be writable by group or others"
        )
        if current == Path("/"):
            break
        current = current.parent


def _assert_root_owned_executable(path: Path) -> None:
    info = path.stat()
    assert path.resolve(strict=True) == path
    assert stat.S_ISREG(info.st_mode) and info.st_uid == 0
    assert stat.S_IMODE(info.st_mode) & 0o022 == 0
    assert info.st_mode & 0o111


def _require_disposable_enforce_host() -> dict[str, object]:
    assert os.geteuid() == 0, "enforce acceptance must run as root on the disposable host"
    assert Path("/proc/1/comm").read_text(encoding="ascii").strip() == "systemd", (
        "enforce acceptance requires systemd as PID 1"
    )
    assert APPARMOR_PROFILES.is_file(), "AppArmor securityfs profiles interface is unavailable"
    # Verify the actual immutable acceptance bundle and every parent path
    # before reading privileged profile, unit, or renderer templates.
    verify_template_tree(ROOT)

    config_bytes = _assert_root_owned_private_regular_file(CONFIG_PATH)
    config = json.loads(config_bytes)
    assert isinstance(config, dict) and config.get("apparmor_profile") == PROFILE
    assert type(config.get("service_uid")) is int and config["service_uid"] > 0
    assert type(config.get("worker_uid")) is int and config["worker_uid"] > 0
    assert config["service_uid"] == config["worker_uid"]
    assert config.get("python_executable") == "/usr/bin/python3.12"
    assert config.get("worker_executable") == "/usr/bin/python3.12"
    assert config.get("data_root") == "/var/lib/kiber-analyst"
    expected_socket_gid = grp.getgrnam("kiber-document-sandbox-client").gr_gid
    assert config.get("worker_socket_gid") == expected_socket_gid
    worker_account = pwd.getpwuid(int(config["worker_uid"]))
    assert expected_socket_gid not in os.getgrouplist(worker_account.pw_name, worker_account.pw_gid), (
        "socket group must not be an NSS group of the worker account"
    )
    site_dir = Path(str(config.get("site_dir", "")))
    assert len(site_dir.parents) > 3, "site_dir does not identify a versioned release"
    release_root = site_dir.parents[3]
    expected_site = release_root / ".venv/lib/python3.12/site-packages"
    assert site_dir == expected_site and release_root.parent.name == "releases", (
        "sandbox site_dir must be the canonical site-packages path inside one versioned release"
    )
    _assert_canonical_root_owned_tree(release_root)
    _assert_canonical_root_owned_tree(site_dir)
    verify_release_tree(release_root, site_dir)
    _assert_root_owned_executable(Path(str(config["python_executable"])))
    _assert_root_owned_executable(Path(str(config["worker_executable"])))

    rendered = render_artifacts(
        release_root, Path(str(config.get("data_root", ""))),
        int(config["worker_uid"]), expected_socket_gid, template_root=ROOT,
    )
    installed_profile = _assert_root_owned_private_regular_file(PROFILE_PATH)
    assert installed_profile == rendered["apparmor"], (
        "installed AppArmor profile differs from the rendered canonical release template"
    )
    assert config_bytes == rendered["config"], (
        "installed sandbox config differs from the rendered canonical release template"
    )

    service_text = _assert_installed_unit_matches(
        SERVICE, ROOT / "deploy/systemd/kiber-analyst-document-sandbox.service",
        expected=rendered["service"],
    )
    _assert_installed_unit_matches(
        SOCKET, ROOT / "deploy/systemd/kiber-analyst-document-sandbox.socket",
        expected=rendered["socket"],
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
    _assert_code_matches(
        expected_site / "kiber_analyst/document_sandbox_protocol.py",
        ROOT / "src/kiber_analyst/document_sandbox_protocol.py",
    )

    socket_lines = re.findall(
        r"^ListenSequentialPacket=(.+)$",
        (ROOT / "deploy/systemd/kiber-analyst-document-sandbox.socket").read_text(),
        re.MULTILINE,
    )
    assert socket_lines == ["/run/kiber-analyst-document-sandbox.sock"]
    return config


@pytest.mark.skipif(
    os.environ.get("KIBER_DOCUMENT_SANDBOX_DISPOSABLE") != "1",
    reason="requires explicit opt-in on a disposable Ubuntu systemd/AppArmor host",
)
def test_installed_enforce_socket_activation_and_startup_self_test() -> None:
    config = _require_disposable_enforce_host()
    socket_started = False
    acceptance_id = uuid.uuid4().hex
    data_root = Path(str(config["data_root"]))
    source = data_root / "document-uploads" / f"enforce-{acceptance_id}.txt"
    output_dir = data_root / "document-work" / f"enforce-{acceptance_id}"
    output = output_dir / "segments.jsonl"
    client_script: Path | None = None
    primary_error: BaseException | None = None
    try:
        worker_unit_state = _run(
            "systemctl", "show", "--property", "LoadState", "--value",
            ACCEPTANCE_WORKER_UNIT,
        )
        assert worker_unit_state.stdout.strip() == "not-found", (
            "acceptance worker unit name is already in use"
        )
        assert shutil.which("systemd-run") is not None, "systemd transient-unit launcher is unavailable"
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
            candidate.settimeout(300)
            try:
                candidate.connect(endpoint)
                connection = candidate
                break
            except (FileNotFoundError, ConnectionRefusedError):
                candidate.close()
                time.sleep(0.1)
        assert connection is not None, "socket activation did not create the service endpoint"

        with connection:
            def receive_startup_packet(stage: str) -> bytes:
                deadline = time.monotonic() + 300
                packet: bytes | None = None
                while packet is None:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise AssertionError(
                            f"socket-activated service did not finish {stage} within 300s\n"
                            + _startup_diagnostics()
                        )
                    connection.settimeout(min(1, remaining))
                    try:
                        packet = connection.recv(4096)
                    except TimeoutError:
                        service_state = _run(
                            "systemctl", "show", SERVICE,
                            "--property=ActiveState", "--property=NRestarts", "--value",
                        )
                        state_lines = service_state.stdout.splitlines()
                        if service_state.returncode != 0 or len(state_lines) != 2:
                            raise AssertionError(
                                "could not inspect sandbox startup state\n" + _startup_diagnostics()
                            )
                        active_state, restart_count = state_lines
                        if active_state in {"failed", "inactive"} or restart_count != "0":
                            raise AssertionError(
                                "sandbox service failed or restarted before answering the probe\n"
                                + _startup_diagnostics()
                            )
                return packet

            challenge = receive_startup_packet("identity challenge")
            if challenge == IDENTITY_CHALLENGE:
                connection.sendall(b'{"mode":"probe"}')
                response_bytes = receive_startup_packet("startup probe")
            else:
                response_bytes = challenge
            try:
                response = json.loads(response_bytes)
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise AssertionError(
                    "sandbox service returned no valid startup response\n" + _startup_diagnostics()
                ) from exc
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
        gid_line = next(line for line in status.splitlines() if line.startswith("Gid:"))
        assert int(gid_line.split()[1]) != pwd.getpwuid(int(config["worker_uid"])).pw_gid, (
            "acceptance service must reproduce the worker/service primary GID mismatch"
        )
        label = Path(f"/proc/{main_pid}/attr/current").read_text(encoding="ascii").strip()
        assert label == f"{PROFILE} (enforce)"

        worker_uid = int(config["worker_uid"])
        worker_gid = pwd.getpwuid(worker_uid).pw_gid
        source_bytes = b"AppArmor enforce acceptance extraction\n"
        source_digest = hashlib.sha256(source_bytes).hexdigest()
        source_fd = os.open(source, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC, 0o600)
        try:
            written = os.write(source_fd, source_bytes)
            assert written == len(source_bytes)
            os.fsync(source_fd)
        finally:
            os.close(source_fd)
        os.chown(source, worker_uid, worker_gid, follow_symlinks=False)
        output_dir.mkdir(mode=0o700)
        os.chown(output_dir, worker_uid, worker_gid, follow_symlinks=False)

        client_script = Path("/run/kiber-analyst-document-sandbox") / (
            f"acceptance-client-{acceptance_id}.py"
        )
        client_script.write_text(
            "import array, json, os, socket, sys\n"
            "source, output, digest, size, expected_gid, require_group = sys.argv[1:]\n"
            "expected_gid = int(expected_gid)\n"
            "has_group = expected_gid in os.getgroups()\n"
            "if has_group != (require_group == '1'): "
            "raise SystemExit('unexpected supplementary group state')\n"
            "if require_group == '0':\n"
            "  try: os.setgroups([expected_gid])\n"
            "  except PermissionError: pass\n"
            "  else: raise SystemExit('same-UID process added the unit group')\n"
            "request = {'mode': 'extract', 'source': source, 'format': '.txt', 'output': output, "
            "'expected_sha256': digest, 'expected_size_bytes': int(size), 'max_file_bytes': 1024}\n"
            "payload = json.dumps(request, separators=(',', ':')).encode()\n"
            "fd = os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)\n"
            "client = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)\n"
            "try:\n"
            "  client.settimeout(30)\n"
            "  try:\n"
            "    client.connect('/run/kiber-analyst-document-sandbox.sock')\n"
            "  except PermissionError:\n"
            "    print(json.dumps({'ok': False, 'code': 'SOCKET_ACCESS_DENIED'}))\n"
            "    raise SystemExit(0)\n"
            "  challenge = client.recv(len(b'KIBER-DOCUMENT-SANDBOX/1') + 1)\n"
            "  if challenge != b'KIBER-DOCUMENT-SANDBOX/1': "
            "raise SystemExit('sandbox identity handshake failed')\n"
            "  sent = client.sendmsg([payload], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, "
            "array.array('i', [fd]))])\n"
            "  if sent != len(payload): raise SystemExit('short request send')\n"
            "  response = client.recv(128 * 1024)\n"
            "finally:\n"
            "  client.close()\n"
            "  os.close(fd)\n"
            "print(response.decode('utf-8'))\n",
            encoding="utf-8",
        )
        os.chown(client_script, worker_uid, worker_gid, follow_symlinks=False)
        client_script.chmod(0o500)
        outsider_unit = f"kiber-document-sandbox-outsider-{acceptance_id}.service"
        outsider = _run(
            "systemd-run", "--quiet", "--collect", "--wait", "--pipe",
            f"--unit={outsider_unit.removesuffix('.service')}",
            f"--uid={worker_uid}", f"--gid={worker_gid}",
            "/usr/bin/python3.12", "-I", "-S", str(client_script),
            str(source), str(output), source_digest, str(len(source_bytes)),
            str(config["worker_socket_gid"]), "0", timeout=45,
        )
        assert outsider.returncode == 0, f"same-UID outsider probe failed: {outsider.stderr}"
        assert json.loads(outsider.stdout) == {
            "ok": False, "code": "SOCKET_ACCESS_DENIED",
        }
        assert not output.exists(), "same-UID process without the unit group reached the parser"

        launched = _run(
            "systemd-run", "--quiet", "--collect", "--wait", "--pipe",
            f"--unit={ACCEPTANCE_WORKER_UNIT.removesuffix('.service')}",
            f"--uid={worker_uid}", f"--gid={worker_gid}",
            "--property=SupplementaryGroups=kiber-document-sandbox-client",
            "/usr/bin/python3.12", "-I", "-S", str(client_script),
            str(source), str(output), source_digest, str(len(source_bytes)),
            str(config["worker_socket_gid"]), "1", timeout=45,
        )
        assert launched.returncode == 0, f"authorized worker request failed: {launched.stderr}"
        worker_response = json.loads(launched.stdout)
        assert worker_response.get("ok") is True, (
            f"authorized worker request failed: {worker_response}\n{_startup_diagnostics()}"
        )
        report = worker_response.get("report")
        assert isinstance(report, dict)
        artifact = output.read_bytes()
        rows = [json.loads(line) for line in artifact.splitlines()]
        artifact_info = output.lstat()
        assert stat.S_ISREG(artifact_info.st_mode) and artifact_info.st_uid == worker_uid
        assert artifact_info.st_nlink == 1 and stat.S_IMODE(artifact_info.st_mode) == 0o600
        assert report.get("status") == "complete"
        assert report.get("segment_count") == 1
        assert report.get("source_size_bytes") == len(source_bytes)
        assert report.get("source_sha256") == source_digest
        assert report.get("artifact_size_bytes") == len(artifact)
        assert report.get("artifact_sha256") == hashlib.sha256(artifact).hexdigest()
        assert len(rows) == 1 and rows[0].get("text") == source_bytes.decode()
        assert rows[0].get("content_hash") == hashlib.sha256(source_bytes).hexdigest()
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        if client_script is not None:
            client_script.unlink(missing_ok=True)
        output.unlink(missing_ok=True)
        try:
            output_dir.rmdir()
        except FileNotFoundError:
            pass
        source.unlink(missing_ok=True)
        if socket_started:
            cleanup_errors: list[str] = []
            try:
                socket_stop = _run("systemctl", "stop", SOCKET, timeout=25)
                if socket_stop.returncode != 0:
                    cleanup_errors.append("systemd could not stop the sandbox socket")
            except (OSError, subprocess.TimeoutExpired) as exc:
                cleanup_errors.append(f"systemd socket stop failed ({type(exc).__name__})")
            try:
                service_stop = _run("systemctl", "stop", SERVICE, timeout=25)
                if service_stop.returncode != 0:
                    cleanup_errors.append("systemd could not stop the confined sandbox service")
            except (OSError, subprocess.TimeoutExpired) as exc:
                cleanup_errors.append(f"systemd service stop failed ({type(exc).__name__})")
            stop_deadline = time.monotonic() + 10
            while time.monotonic() < stop_deadline:
                try:
                    stopped = (_systemd_value(SERVICE, "MainPID") == "0"
                               and _systemd_value(SOCKET, "ActiveState") == "inactive")
                except AssertionError:
                    stopped = False
                if stopped:
                    break
                time.sleep(0.1)
            else:
                cleanup_errors.append(
                    "sandbox service/socket remained after stop: " + _startup_diagnostics()
                )
            if cleanup_errors:
                message = "; ".join(cleanup_errors)
                if primary_error is None:
                    raise AssertionError(message)
                primary_error.add_note(message)
