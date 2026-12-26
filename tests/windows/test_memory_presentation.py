"""Executable behavior checks for the job-memory presentation module."""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path
from textwrap import dedent

import pytest

ROOT = Path(__file__).parents[2]
MEMORY_JS = json.dumps(
    str(ROOT / "src/slurm_dashboard/windows_host/web/static/js/memory_presentation.js")
)


def run_node(script: str) -> None:
    node = shutil.which("node") or shutil.which("node.exe")
    if not node:
        pytest.skip("Node.js is required for executable JavaScript behavior tests")
    result = subprocess.run(
        [node, "--input-type=commonjs", "-"],
        cwd=ROOT,
        input=script,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=15,
        check=False,
    )
    if result.returncode:
        pytest.fail(
            "Node behavior harness failed:\n"
            f"stdout:\n{result.stdout}\n"
            f"stderr:\n{result.stderr}"
        )


def test_memory_presentation_ignores_legacy_numa_fields_and_preserves_memory_modes() -> None:
    run_node(
        dedent(
            f"""
            const assert = require("node:assert/strict");
            const fs = require("node:fs");
            const vm = require("node:vm");

            const context = {{}};
            context.window = context;
            vm.createContext(context);
            vm.runInContext(fs.readFileSync({MEMORY_JS}, "utf8"), context);
            const api = context.MemoryPresentation;
            const plain = (value) => JSON.parse(JSON.stringify(value));

            const points = [
              {{t: 1700000000, mem_rss_gb: 0.25, mem_file_cache_gb: 0.10,
                numa_local_gb: 0.15, numa_remote_gb: 0.10, numa_sampled_at: 100}},
              {{t: 1700000001, mem_rss_gb: 0.40, mem_file_cache_gb: 0.20,
                numa_local_gb: 0.10, numa_remote_gb: 0.30, numa_sampled_at: 101}}
            ];
            const rss = api.build(
              points, {{showCache: false, showNuma: false, numaAvailable: true}});
            const stacked = api.build(
              points, {{showCache: true, showNuma: true, numaAvailable: true}});

            assert.equal(rss.mode, api.MODES.RSS_ONLY);
            assert.deepEqual(plain(rss.series.map((item) => item.role)), ["rss"]);
            assert.equal(rss.unit.name, "MB");
            assert.deepEqual(plain(rss.series[0].data), [256, 409.6]);
            assert.equal(Object.prototype.hasOwnProperty.call(rss.points[0], "numaLocalGb"), false);
            assert.equal("numaRemoteGb" in rss.points[0], false);
            assert.equal(Object.prototype.hasOwnProperty.call(rss.controls, "numa"), false);

            assert.equal(stacked.mode, api.MODES.RSS_CACHE);
            assert.deepEqual(plain(stacked.series.map((item) => item.role)), ["rss", "file-cache"]);
            assert.deepEqual(plain(stacked.series[1].data), [0.1, 0.2]);

            const fallback = api.build(
              [{{mem_rss_gb: 0.75, mem_file_cache_gb: null}}],
              {{showCache: true}}
            );
            assert.equal(fallback.mode, api.MODES.RSS_CACHE);
            assert.equal(fallback.fallback, false);
            assert.match(fallback.unavailableReason, /文件缓存/);

            const legacy = api.build([{{mem: 0.25}}], {{showCache: false}});
            assert.equal(legacy.mode, api.MODES.LEGACY_TOTAL);
            assert.equal(legacy.labels.title, "内存总占用\uff08旧数据\uff09");
            assert.deepEqual(plain(legacy.series[0].data), [256]);

            assert.equal(rss.layout.legend.type, "scroll");
            assert.equal(rss.layout.bands.header.owner, "dom");
            assert.equal(rss.layout.bands.legend.owner, "chart");
            assert.equal(rss.layout.containLabel, true);
            assert.ok(rss.layout.gridTop >= rss.layout.legendTop + rss.layout.legendHeight + 10);
            """
        )
    )
