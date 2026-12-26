# -*- mode: python ; coding: utf-8 -*-

import json
from pathlib import Path

from PyInstaller.utils.hooks import collect_all


repo_root = Path(SPECPATH).parents[1]
src_root = repo_root / "src"
web_root = src_root / "slurm_dashboard" / "windows_host" / "web"
browser_root = repo_root / "runtime" / "playwright-browsers"
entry = repo_root / "packaging" / "windows" / "entry.py"
runtime_hook = repo_root / "packaging" / "windows" / "runtime_hook.py"

playwright_datas, playwright_binaries, playwright_hiddenimports = collect_all("playwright")
datas = list(playwright_datas)
datas.append((str(web_root), "slurm_dashboard/windows_host/web"))
datas.append((
    str(repo_root / "packaging" / "cluster" / "deferred-renewal.py"),
    "slurm_dashboard/windows_host",
))
deployment_candidates = list((repo_root / "dist" / "cluster").glob("*.deployment.json"))
if not deployment_candidates:
    raise SystemExit("Build the cluster Agent bundle before the Windows release")
deployment_metadata = max(deployment_candidates, key=lambda path: path.stat().st_mtime)
deployment_document = json.loads(deployment_metadata.read_text(encoding="utf-8-sig"))
configured_archive = Path(str(deployment_document["archive"]))
deployment_archive = (
    configured_archive
    if configured_archive.is_file()
    else deployment_metadata.parent / configured_archive.name
)
if not deployment_archive.is_file():
    raise SystemExit(f"Cluster Agent archive is missing: {deployment_archive}")
datas.extend(
    (
        (str(deployment_metadata), "cluster-agent"),
        (str(deployment_archive), "cluster-agent"),
    )
)
if browser_root.exists():
    for browser_entry in browser_root.iterdir():
        if browser_entry.name.startswith("chromium-"):
            # The local UI opens in the user's browser. Playwright is bundled
            # only for headless Markdown/PDF rendering.
            continue
        datas.append(
            (
                str(browser_entry),
                f"runtime/playwright-browsers/{browser_entry.name}",
            )
        )

analysis = Analysis(
    [str(entry)],
    pathex=[str(src_root)],
    binaries=playwright_binaries,
    datas=datas,
    hiddenimports=playwright_hiddenimports,
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[str(runtime_hook)],
    excludes=["tkinter", "matplotlib", "numpy"],
    noarchive=False,
    optimize=1,
)
pyz = PYZ(analysis.pure)

exe = EXE(
    pyz,
    analysis.scripts,
    [],
    exclude_binaries=True,
    name="SLURM-Dashboard-Local",
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=False,
    console=True,
    disable_windowed_traceback=False,
)

coll = COLLECT(
    exe,
    analysis.binaries,
    analysis.datas,
    strip=False,
    upx=False,
    upx_exclude=[],
    name="SLURM-Dashboard-Local",
)
