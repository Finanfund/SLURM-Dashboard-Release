from __future__ import annotations

import hashlib
import io
import json
import subprocess
import sys
import tarfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CREATE = ROOT / "scripts" / "cluster" / "create_bundle_manifest.py"
VERIFY = ROOT / "scripts" / "cluster" / "verify_bundle_manifest.py"
ASSEMBLE = ROOT / "scripts" / "cluster" / "assemble_offline_bundle.py"
PACKAGE = ROOT / "scripts" / "cluster" / "package_bundle_archive.py"
BUILD_POWERSHELL = ROOT / "scripts" / "build_cluster_bundle.ps1"
LAUNCHER = ROOT / "packaging" / "cluster" / "slurm-dashboard-agent"
VERIFIER = ROOT / "scripts" / "cluster" / "verify_bundle_manifest.py"


def make_bundle(root: Path) -> None:
    (root / "app").mkdir(parents=True)
    (root / "vendor").mkdir()
    (root / "runtime" / "bin").mkdir(parents=True)
    (root / "bin").mkdir()
    (root / "app" / "package.py").write_text("value = 1\n", encoding="utf-8")
    (root / "runtime" / "bin" / "python3").write_bytes(b"embedded-python")
    (root / "bin" / "slurm-dashboard-agent").write_text("#!/bin/sh\n", encoding="utf-8")
    (root / "bin" / "verify-bundle.py").write_text("# verifier\n", encoding="utf-8")
    (root / "RELEASE.json").write_text('{"release_id":"test"}\n', encoding="utf-8")


def test_bundle_manifest_detects_tampering_and_requires_no_conda(tmp_path: Path) -> None:
    bundle = tmp_path / "bundle"
    make_bundle(bundle)

    created = subprocess.run(
        [sys.executable, str(CREATE), "--root", str(bundle)],
        capture_output=True,
        text=True,
        check=False,
    )
    verified = subprocess.run(
        [sys.executable, str(VERIFY), "--root", str(bundle)],
        capture_output=True,
        text=True,
        check=False,
    )

    assert created.returncode == 0, created.stderr
    assert verified.returncode == 0, verified.stdout + verified.stderr
    assert "conda" not in (bundle / "manifest.json").read_text(encoding="utf-8").lower()

    (bundle / "app" / "package.py").write_text("value = 2\n", encoding="utf-8")
    tampered = subprocess.run(
        [sys.executable, str(VERIFY), "--root", str(bundle)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert tampered.returncode == 1
    assert "sha256 mismatch: app/package.py" in tampered.stdout


def test_assembler_accepts_verified_style_runtime_tar_and_publishes_atomically(
    tmp_path: Path,
) -> None:
    app = tmp_path / "app-input"
    vendor = tmp_path / "vendor-input"
    runtime_tree = tmp_path / "runtime-input" / "python" / "bin"
    app.mkdir()
    vendor.mkdir()
    runtime_tree.mkdir(parents=True)
    (app / "package.py").write_text("value = 1\n", encoding="utf-8")
    (vendor / "dependency.py").write_text("value = 2\n", encoding="utf-8")
    (runtime_tree / "python3").write_bytes(b"embedded-python")
    archive = tmp_path / "cpython.tar.gz"
    with tarfile.open(archive, "w:gz") as handle:
        handle.add(runtime_tree.parent, arcname="python")
    output = tmp_path / "bundle"

    result = subprocess.run(
        [
            sys.executable,
            str(ASSEMBLE),
            "--app",
            str(app),
            "--vendor",
            str(vendor),
            "--python-runtime",
            str(archive),
            "--launcher",
            str(LAUNCHER),
            "--verifier",
            str(VERIFIER),
            "--release-id",
            "release-test",
            "--output",
            str(output),
        ],
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert (output / "runtime" / "bin" / "python3").read_bytes() == b"embedded-python"
    release = json.loads((output / "RELEASE.json").read_text(encoding="utf-8"))
    assert release["python_runtime_input"] == {
        "kind": "tar-archive",
        "sha256": hashlib.sha256(archive.read_bytes()).hexdigest(),
    }
    assert not list(tmp_path.glob(".bundle.partial-*"))


def test_packaged_bundle_restores_required_posix_execute_modes(tmp_path: Path) -> None:
    bundle = tmp_path / "bundle"
    make_bundle(bundle)
    archive = tmp_path / "bundle.tar.gz"

    result = subprocess.run(
        [
            sys.executable,
            str(PACKAGE),
            "--root",
            str(bundle),
            "--output",
            str(archive),
        ],
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    with tarfile.open(archive, "r:gz") as handle:
        assert handle.getmember("runtime/bin/python3").mode == 0o755
        assert handle.getmember("bin/slurm-dashboard-agent").mode == 0o755
        assert handle.getmember("bin/verify-bundle.py").mode == 0o755
        assert handle.getmember("app/package.py").mode == 0o644


def test_assembler_rejects_runtime_archive_traversal(tmp_path: Path) -> None:
    app = tmp_path / "app"
    vendor = tmp_path / "vendor"
    app.mkdir()
    vendor.mkdir()
    archive = tmp_path / "malicious.tar"
    with tarfile.open(archive, "w") as handle:
        member = tarfile.TarInfo("../../outside")
        payload = b"escape"
        member.size = len(payload)
        handle.addfile(member, io.BytesIO(payload))

    result = subprocess.run(
        [
            sys.executable,
            str(ASSEMBLE),
            "--app",
            str(app),
            "--vendor",
            str(vendor),
            "--python-runtime",
            str(archive),
            "--launcher",
            str(LAUNCHER),
            "--verifier",
            str(VERIFIER),
            "--release-id",
            "release-test",
            "--output",
            str(tmp_path / "bundle"),
        ],
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode != 0
    assert "unsafe python runtime archive path" in result.stderr
    assert not (tmp_path / "outside").exists()
    assert not (tmp_path / "bundle").exists()


def test_launcher_uses_posix_uid_lookup_and_bundled_python() -> None:
    launcher = LAUNCHER.read_text(encoding="utf-8")

    assert "PROCESS_UID=$(id -u)" in launcher
    assert "${UID" not in launcher
    assert "BUNDLE_DIR/runtime/bin/python3" in launcher
    assert "unset PYTHONHOME PYTHONPATH CONDA_PREFIX" in launcher
    assert 'exec "$PYTHON" -B -m slurm_dashboard.cluster_agent.cli' in launcher


def test_powershell_build_keeps_sources_and_requires_the_agent_entrypoint() -> None:
    build_script = BUILD_POWERSHELL.read_text(encoding="utf-8")

    assert "-Include '*.pyc', '*.pyo'" not in build_script
    assert "$_.Extension -in @('.pyc', '.pyo')" in build_script
    assert "Prepared Agent entrypoint is missing" in build_script
    assert "Bundled Agent entrypoint is missing" in build_script
