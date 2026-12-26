"""Smoke-test the frozen Windows onedir executable without a cluster."""

from __future__ import annotations

import argparse
import json
import os
import secrets
import subprocess
import tempfile
import time
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--exe", type=Path, required=True)
    parser.add_argument("--port", type=int, default=18766)
    return parser.parse_args()


def get_bytes(url: str) -> bytes:
    with urlopen(url, timeout=2) as response:
        if response.status != 200:
            raise RuntimeError(f"{url} returned HTTP {response.status}")
        return bytes(response.read())


def main() -> None:
    args = parse_args()
    executable = args.exe.resolve(strict=True)
    base_url = f"http://127.0.0.1:{args.port}"
    with tempfile.TemporaryDirectory(prefix="slurm-dashboard-release-smoke-") as temp_dir:
        environment = os.environ.copy()
        environment.update(
            {
                "DASHBOARD_AGENT_ENABLED": "0",
                "DASHBOARD_REMOTE_ACCESS_ENABLED": "0",
                "DASHBOARD_CLUSTER_LIFECYCLE_ENABLED": "0",
                "DASHBOARD_DATA_DIR": temp_dir,
                "DASHBOARD_PASSWORD": secrets.token_urlsafe(24),
                "DASHBOARD_SUPERVISOR_ENABLED": "0",
                "DASHBOARD_SYNC_ENABLED": "0",
            }
        )
        process = subprocess.Popen(
            [
                str(executable),
                "--host",
                "127.0.0.1",
                "--port",
                str(args.port),
            ],
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            env=environment,
            stderr=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
        )
        try:
            login = None
            for _attempt in range(80):
                if process.poll() is not None:
                    raise RuntimeError(
                        f"frozen host exited during startup with code {process.returncode}"
                    )
                try:
                    login = get_bytes(f"{base_url}/login")
                    break
                except URLError:
                    time.sleep(0.25)
            if login is None:
                raise RuntimeError("frozen host did not become ready")
            if "访问验证".encode() not in login:
                raise RuntimeError("frozen login template is missing expected content")
            stylesheet = get_bytes(f"{base_url}/static/css/style.css?v=53")
            if len(stylesheet) < 1_000:
                raise RuntimeError("frozen stylesheet is missing or truncated")
            history_script = get_bytes(f"{base_url}/static/js/chart_history.js?v=1")
            if b"root.ChartHistory" not in history_script:
                raise RuntimeError("frozen chart history module is missing")
            print(
                json.dumps(
                    {
                        "exe": str(executable),
                        "login_bytes": len(login),
                        "status": "ok",
                        "stylesheet_bytes": len(stylesheet),
                        "chart_history_bytes": len(history_script),
                    },
                    ensure_ascii=False,
                    sort_keys=True,
                )
            )
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


if __name__ == "__main__":
    main()
