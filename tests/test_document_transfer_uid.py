from __future__ import annotations

import hashlib
import json
import os
import pwd
import subprocess
import sys
import threading
from pathlib import Path

import pytest

from kiber_analyst import document_transfer


def _drop_to(uid: int, gid: int) -> None:
    os.setgroups([])
    os.setgid(gid)
    os.setuid(uid)


@pytest.mark.skipif(os.geteuid() != 0, reason="separate UID check runs in a disposable root container")
def test_document_upload_crosses_distinct_exporter_and_importer_uids(tmp_path: Path):
    exporter = pwd.getpwnam("nobody")
    importer_uid = os.geteuid()
    assert exporter.pw_uid != importer_uid
    for directory in (tmp_path.parent.parent, tmp_path.parent, tmp_path):
        directory.chmod(0o755)

    runtime = tmp_path / "runtime"
    runtime.mkdir(mode=0o755)
    runtime.chmod(0o755)
    data = tmp_path / "importer-data"
    data.mkdir(mode=0o700)
    socket_path = runtime / "document.sock"
    authorized: list[tuple[str, str]] = []

    def authorize(project: str, source_id: str) -> bool:
        authorized.append((project, source_id))
        return project == "project-a" and source_id == "document:guide"

    server = document_transfer._Server(
        str(socket_path),
        {
            "version": 1, "socket_path": str(socket_path), "data_root": str(data),
            "broker_socket": str(runtime / "broker.sock"),
            "allowed_uids": [exporter.pw_uid], "socket_gid": exporter.pw_gid,
            "storage_limit_bytes": 8 * 1024 * 1024, "min_free_bytes": 0,
        },
        authorize,
    )
    os.chown(socket_path, importer_uid, exporter.pw_gid)
    os.chmod(socket_path, 0o660)

    home = tmp_path / "exporter-home"
    config_dir = home / ".config" / "kiber-analyst"
    config_dir.mkdir(mode=0o700, parents=True)
    config = config_dir / "document-transfer-client.json"
    config.write_text(json.dumps({"version": 1, "socket_path": str(socket_path)}), encoding="utf-8")
    config.chmod(0o600)
    for directory in (home, home / ".config", config_dir):
        os.chown(directory, exporter.pw_uid, exporter.pw_gid)
        directory.chmod(0o700)
    os.chown(config, exporter.pw_uid, exporter.pw_gid)

    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    payload = b"cross uid document upload fixture"
    digest = hashlib.sha256(payload).hexdigest()
    script = r'''
import os, pwd, sys
from types import SimpleNamespace
from kiber_analyst.document_control import main
pwd.getpwuid = lambda _uid: SimpleNamespace(pw_dir=sys.argv[1])
os.environ["SSH_ORIGINAL_COMMAND"] = sys.argv[2]
sys.exit(main())
'''
    env = dict(os.environ)
    env["PYTHONPATH"] = str(Path(__file__).parents[1] / "src")
    env["HOME"] = str(home)
    command = f"upload project-a document:guide Guide txt {len(payload)} {digest}"
    try:
        result = subprocess.run(
            [sys.executable, "-c", script, str(home), command],
            input=payload,
            capture_output=True,
            env=env,
            preexec_fn=lambda: _drop_to(exporter.pw_uid, exporter.pw_gid),
            check=False,
        )
        assert result.returncode == 0, result.stderr.decode("utf-8", "replace")
        response = json.loads(result.stdout)
        assert response["ok"] is True
        assert response["result"]["size_bytes"] == len(payload)
        assert response["result"]["sha256"] == digest
        assert authorized == [("project-a", "document:guide")]
        manifest = document_transfer.inspect_upload(
            response["result"]["upload_id"], data_root=data,
        )
        staged = document_transfer.upload_path(manifest, data_root=data)
        assert staged.read_bytes() == payload
        assert staged.stat().st_uid == importer_uid

        denied = subprocess.run(
            [sys.executable, "-c", script, str(home),
             f"upload project-b document:guide Guide txt {len(payload)} {digest}"],
            input=payload,
            capture_output=True,
            env=env,
            preexec_fn=lambda: _drop_to(exporter.pw_uid, exporter.pw_gid),
            check=False,
        )
        assert denied.returncode == 1
        assert json.loads(denied.stdout) == {"ok": False, "error_code": "PROJECT_NOT_ALLOWED"}
        assert authorized[-1] == ("project-b", "document:guide")
        assert len(list((data / "document-uploads").glob("*.json"))) == 1
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)
        socket_path.unlink(missing_ok=True)
