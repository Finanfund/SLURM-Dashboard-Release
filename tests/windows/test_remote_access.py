from __future__ import annotations

import json
import socket
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from slurm_dashboard.windows_host.access import AccessPolicy, AccessSurface
from slurm_dashboard.windows_host.app import create_app
from slurm_dashboard.windows_host.config import RuntimeConfig, RuntimePaths
from slurm_dashboard.windows_host.credentials import RemoteCredentialRepository
from slurm_dashboard.windows_host.listener_server import create_listener_sockets


def make_config(tmp_path: Path, *, session_secret: str) -> RuntimeConfig:
    asset_root = Path(__file__).parents[2] / "src" / "slurm_dashboard" / "windows_host" / "web"
    return RuntimeConfig(
        paths=RuntimePaths.for_data_root(tmp_path / "runtime", asset_root),
        session_secret=session_secret,
    )


def test_remote_credentials_hash_password_and_rotate_generation(tmp_path: Path) -> None:
    tmp_path.mkdir(exist_ok=True)
    repository = RemoteCredentialRepository(tmp_path / "remote-credentials.json")

    first = repository.load_or_create("simple-password")
    assert first.auth_generation == 1
    assert repository.verify_password("simple-password")
    assert not repository.verify_password("wrong-password")
    document = json.loads((tmp_path / "remote-credentials.json").read_text(encoding="utf-8"))
    assert "simple-password" not in json.dumps(document)

    rotated = repository.set_password("replacement-password")
    assert rotated.auth_generation == 2
    assert not repository.verify_password("simple-password")
    assert repository.verify_password("replacement-password")


def test_dual_listener_authentication_and_rotation(tmp_path: Path) -> None:
    credential_path = tmp_path / "remote-credentials.json"
    repository = RemoteCredentialRepository(credential_path)
    credentials = repository.load_or_create("simple-password")
    policy = AccessPolicy.dual_listener(
        trusted_local_port=18_121,
        remote_authenticated_port=18_122,
        verify_remote_password=repository.verify_password,
        remote_auth_generation=repository.auth_generation,
        rotate_remote_password=lambda password: repository.set_password(
            password
        ).auth_generation,
    )
    app = create_app(
        make_config(tmp_path, session_secret=credentials.session_secret),
        access_policy=policy,
    )

    with TestClient(app, base_url="http://127.0.0.1:18121") as local:
        assert policy.surface({"server": ("127.0.0.1", 18_121)}) is AccessSurface.TRUSTED_LOCAL
        assert local.get("/").status_code == 200
        assert 'id="remotePasswordModal"' in local.get("/").text
        assert local.get("/login", follow_redirects=False).status_code == 303
        assert (
            local.post("/api/system/remote-password", json={"password": "short"}).status_code
            == 422
        )
        with local.websocket_connect("ws://127.0.0.1:18121/ws"):
            pass

    with TestClient(app, base_url="http://127.0.0.1:18122") as remote:
        assert remote.get("/", follow_redirects=False).status_code == 303
        assert remote.get("/api/health").status_code == 401
        with (
            pytest.raises(WebSocketDisconnect) as unauthenticated,
            remote.websocket_connect("ws://127.0.0.1:18122/ws"),
        ):
            pass
        assert unauthenticated.value.code == 4001
        assert remote.post("/login", data={"password": "wrong-password"}).status_code == 401
        assert (
            remote.post(
                "/login",
                data={"password": "simple-password"},
                follow_redirects=False,
            ).status_code
            == 303
        )
        assert remote.get("/").status_code == 200
        dashboard = remote.get("/").text
        assert 'id="clusterBackendModal"' in dashboard
        assert 'id="remotePasswordModal"' not in dashboard
        assert remote.get("/api/system/connection").status_code == 200
        assert 'id="btnPause"' not in dashboard
        assert remote.post("/api/server/pause").status_code == 403
        assert remote.post("/api/server/resume").status_code == 403
        assert remote.post("/api/server/stop").status_code == 403
        assert (
            remote.post(
                "/api/system/remote-password",
                json={"password": "replacement-password"},
            ).status_code
            == 403
        )
        with remote.websocket_connect("ws://127.0.0.1:18122/ws"):
            pass
        old_cookies = remote.cookies

    with TestClient(app, base_url="http://127.0.0.1:18121") as local:
        rotated = local.post(
            "/api/system/remote-password",
            json={"password": "replacement-password"},
        )
        assert rotated.status_code == 200
        assert rotated.json()["auth_generation"] == 2
        assert repository.verify_password("replacement-password")
    with TestClient(app, base_url="http://127.0.0.1:18122", cookies=old_cookies) as stale:
        assert stale.get("/", follow_redirects=False).status_code == 303

    with TestClient(app, base_url="http://127.0.0.1:18123") as invalid:
        assert invalid.get("/api/health").status_code == 421


def test_listener_socket_creation_is_atomic() -> None:
    probes = [socket.socket(socket.AF_INET, socket.SOCK_STREAM) for _index in range(2)]
    try:
        for probe in probes:
            probe.bind(("127.0.0.1", 0))
        ports = [int(probe.getsockname()[1]) for probe in probes]
    finally:
        for probe in probes:
            probe.close()

    listeners = create_listener_sockets(
        (("127.0.0.1", ports[0]), ("127.0.0.1", ports[1]))
    )
    try:
        assert [listener.getsockname()[1] for listener in listeners] == ports
    finally:
        for listener in listeners:
            listener.close()
