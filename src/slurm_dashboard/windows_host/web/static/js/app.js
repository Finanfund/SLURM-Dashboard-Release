/* SLURM Dashboard - Frontend Application v11 */
"use strict";

var S = {
    ws: null, data: null,
    activeTab: "cluster",
    nodePanels: {},
    jobSortCol: "job_id", jobSortAsc: true, jobFilter: "all",
    historySortCol: "job_id", historySortAsc: false,
    loginSortCol: "cpu_pct", loginSortAsc: false,
    loginProcessSort: "cpu_pct", loginProcessLimit: 50,
    loginDetailedCommands: false,
    loginExcludeRoot: true,
    loginNodeAutoMonitorEnabled: false,
    loginNodeAutoMonitorIntervalSec: 30,
    loginNodeAutoTimer: null,
    _loginNodePollInFlight: false,
    _loginNodeManualRefreshInFlight: false,
    _loginProgressTimer: null,
    _loginProgressFinishTimer: null,
    _loginProgressHideTimer: null,
    historyJobsLimit: 100,
    loginProcessSearch: "",
    loginMonitorTargets: [],
    loginMonitorTargetMap: {},
    _loginProcs: [],
    _loginSnapshotsByTarget: {},
    _loginHasVisibleSnapshot: false,
    fileTarget: "mgmt",
    fileTargets: [],
    fileTargetMap: {},
    filePath: "", fileSortCol: "name", fileSortAsc: true,
    editingFile: null, editingTarget: null, editingCanEdit: false, editorMode: null, editorUsesCodeEditor: false, editDirty: false, uploadFiles: [],
    fileBrowserRoot: "",
    fileLayoutMode: "list",
    fileTreeRootMode: "root",
    fileAllowWrite: true,
    showHiddenFiles: true,
    fileDoubleClickOpen: true,
    fileShowCheckboxes: true,
    fileVisibleActions: ["download", "delete", "run", "copy", "move", "favorite"],
    fileVisibleToolbarItems: [
        "parent", "back", "forward", "home", "refresh", "folderSizes",
        "bookmarks", "copy", "move", "favorite", "download", "run", "delete",
        "sidebar", "filter"
    ],
    fileColumnAutoWidth: false,
    fileColumns: {name: true, size: true, mtime: true, owner: true, perm: true, ext: true, actions: true},
    fileColumnWidths: {select: 42, name: 420, size: 110, mtime: 180, owner: 120, perm: 130, ext: 110, actions: 220},
    historyDuration: 3600,
    refreshInterval: 10,
    memoryBufferTimeoutSec: 300,
    backendRunLocation: "mgmt",
    loginNodeMonitorTarget: "mgmt",
    charts: {},
    currentJobId: null,
    pollTimer: null, wsConnected: false, wsPushEnabled: false,
    showFolderSizes: false,
    directorySizeTimeoutSec: 30,
    _directorySizeScanActive: false,
    _directorySizeCacheUnavailable: new Set(),
    fileViewMode: "full",
    filePreviewExpandVertical: false,
    filePreviewExpandHorizontal: false,
    filePreviewSplitRatio: 0.4,
    _filePreviewExpandOrigin: null,
    previewKind: null,
    previewZoom: 1,
    previewZoomStep: 10,
    expandedPartitions: {},
    showJobCurves: false,
    maxCacheMB: 1000,
    cacheRetainDate: "",
    bookmarks: [],
    bookmarkViewActive: false,
    historyTrackUsers: "",
    clusterUsername: "",
    _activeLogType: "stdout",
    _logRequestSeq: 0,
    _logChunkStart: null,
    _logChunkEnd: null,
    _logHasMoreBefore: false,
    _logHasMoreAfter: false,
    _logLoadingOlder: false,
    _historyJobs: [],
    _clusterRendered: false,
    _lastPartKey: "",
    _settingsSaveTimer: null,
    _jobChartLoading: false,
    _lastChartRefresh: 0,
    _jobModalChartData: null,
    _jobModalNumCpus: 1,
    _jobIsFinished: false,
    _jobCanStop: false,
    _jobCanForceStop: false,
    _jobName: "",
    _jobStopInFlight: {},
    _jobFullHistory: false,
    _logAutoFollow: true,
    jobMemoryShowCache: false,
    jobAutoCollapseThreshold: 5,
    jobAutoCollapseExemptUsers: [],
    jobGroupExpanded: new Map(),
    gpuMonitorEnabled: true,
    nodeProcessMonitorEnabled: true,
    nodeProcessLimit: 100,
    _numaAnalysisLoading: false,
    _jobMemModeKey: "",
    _nodeVisibility: {},     // 节点显示/记录设置
    _splitterDragging: false,
    _fileTreeDragging: false,
    _fileColumnResize: null,
    _suppressFileSortUntil: 0,
    _fileAutoFitSignature: "",
    _fileRenderedEntries: [],
    _fileRenderedCount: 0,
    _fileRenderToken: 0,
    _fileRowsByPath: {},
    _hasCopied: false,       // 是否有复制内容
    filesFilterText: "",     // 文件浏览筛选关键词（绑定当前目录）
    _filesFilterByPath: {},   // path -> filter text
    _fileTreeChildren: {},
    _fileTreeExpanded: {"/": true},
    _fileTreeLoading: {},
    _fileTreeTruncated: {},
    _fileTreeReadable: {"/": true},
    _fileTreeClickTimer: null,
    _fileTreeWidth: 280,
    _fileNavBack: [],
    _fileNavForward: [],
    _fileNavSuppress: false,
    _fileNavPending: false,
    _fileMouseNavigation: null,
    _fileScrollByLocation: {},
    _fileRenderedLocation: null,
    _fileScrollRestoreFrame: null,
    _fileHighlightedPath: "",
    _fileContextItem: null,
    _bookmarkTypeCache: {},
    _bookmarkTypePending: {},
    _filesFilterTimer: null,
    _filePreviewSeq: 0,
    _filePreviewSplitCleanup: null,
    _editorRefresh: null,
    _pendingMarkdownAnchor: "",
    _editingMarkdownAnchor: "",
    markdownOutlineOpen: false,
    markdownOutlineSide: "right",
    _markdownOutlinePrefsLoaded: false,
    _markdownOutlineCount: 0,
    _markdownOutlineCleanup: null,
    _markdownExporting: false,
    _previewToastTimer: null,
    _previewGesture: null,
    _previewWheelTimer: null,
    _retainDateListenerBound: false,
    _jobsLastRenderAt: 0,
    _jobsLastSig: "",
    _requests: {},
    _requestGenerations: {},
    _initialSnapshotTimer: null,
    _chartResizeTimer: null,
    _chartResizeBound: false,
    _jobSearchTimer: null,
    _historySearchTimer: null,
    _loginSearchTimer: null,
    _jobHistoryHideTimer: null,
    _jobHistoryHideFinishTimer: null,
    _jobHistoryShowTimer: null,
    _backlogDecision: null,
    _backlogFetchInFlight: false,
    _backlogModalShownFor: "",
    _activeFileOperation: null,
    _fileOperationPollTimer: null,
    clusterConnection: null,
    _clusterBackendModalOpen: false,
    _clusterBackendPollTimer: null,
    _clusterBackendRequestInFlight: false,
    _clusterBackendStatusError: "",
    _clusterBackendStatusReceivedAt: null,
    _clusterBackendConfigDirty: false
};

var SEARCH = window.DashboardSearch;
if (!SEARCH) throw new Error("DashboardSearch failed to load");
var DashboardMarkdown = window.DashboardMarkdown;
if (!DashboardMarkdown) throw new Error("DashboardMarkdown failed to load");
var DashboardCodeHighlight = window.DashboardCodeHighlight;
if (!DashboardCodeHighlight) throw new Error("DashboardCodeHighlight failed to load");
var DashboardCodeEditor = window.DashboardCodeEditor;
if (!DashboardCodeEditor) throw new Error("DashboardCodeEditor failed to load");
var DashboardFileManager = window.DashboardFileManager;
if (!DashboardFileManager) throw new Error("DashboardFileManager failed to load");
var MemoryPresentation = window.MemoryPresentation;
if (!MemoryPresentation) throw new Error("MemoryPresentation failed to load");

var jobSearchDocument = SEARCH.createDocumentFactory(function(j) {
    return {
        id: j.job_id,
        name: j.name,
        user: j.user,
        state: j.state,
        partition: j.partition,
        node: j.nodes,
        cpu: [j.num_cpus, j.cpu_percent],
        memory: [j.mem_used_gb, j.mem_limit_gb],
        gpu: [j.gpu_count, j.gpu_allocated_count, j.gpu_util_percent,
            j.gpu_mem_used_gb, j.gpu_mem_observed_total_gb, j.allocated_tres],
        time: [j.time_used, j.time_limit],
        submit: j.submit_time,
        start: j.start_time,
        end: j.end_time,
        workdir: j.work_dir,
        command: j.command
    };
}, {
    job: "id", jobid: "id", job_id: "id", "任务": "id",
    username: "user", "用户": "user",
    status: "state", "状态": "state",
    queue: "partition", part: "partition", "分区": "partition",
    nodes: "node", host: "node", "节点": "node",
    cpus: "cpu", ram: "memory", mem: "memory",
    runtime: "time", elapsed: "time", "时间": "time",
    cwd: "workdir", path: "workdir", work_dir: "workdir",
    cmd: "command", "命令": "command"
});

var fileSearchDocument = SEARCH.createDocumentFactory(function(entry) {
    return {
        name: entry.name,
        owner: entry.owner,
        permission: entry.perm,
        extension: entry.ext,
        type: fileEntryTypeLabel(entry)
    };
}, {
    file: "name", filename: "name", "文件": "name", "名称": "name",
    user: "owner", "用户": "owner",
    perm: "permission", mode: "permission", "权限": "permission",
    ext: "extension", suffix: "extension", "扩展名": "extension",
    kind: "type", "类型": "type"
});

var processSearchDocument = SEARCH.createDocumentFactory(function(process) {
    return {
        node: [process.node_label, process.node, process.hostname, process.partition],
        user: process.user,
        pid: process.pid,
        state: process.state,
        cpu: process.cpu_pct,
        memory: [process.mem_pct, process.rss_kb],
        time: [process.elapsed, process.elapsed_seconds],
        command: [process.cmd, process.command]
    };
}, {
    host: "node", "节点": "node",
    username: "user", "用户": "user",
    status: "state", "状态": "state",
    mem: "memory", ram: "memory", rss: "memory",
    elapsed: "time", runtime: "time", "时间": "time",
    cmd: "command", "命令": "command"
});

/* ── Init ── */
document.addEventListener("DOMContentLoaded", function() {
    S.fileBrowserRoot = window.FILE_BROWSER_ROOT || S.fileBrowserRoot || "/";
    loadFileBrowserUiPrefs();
    installInitialFileTargets();
    document.getElementById("fileTreeRootBtn").addEventListener("show.bs.dropdown", loadFileTargets);
    document.getElementById("refreshFileTargets").addEventListener("click", function(event) {
        event.stopPropagation();
        loadFileTargets();
    });
    loadFileTargets();
    loadLoginMonitorTargets();
    loadSettingsFromServer();
    connectWS();
    scheduleInitialSnapshotFallback();
    startPolling();
    loadClusterBackendStatus();
    bindClusterBackendManager();
    bindChartResize();
    document.querySelectorAll("#mainTabs .nav-link").forEach(function(el) {
        el.addEventListener("shown.bs.tab", function(e) {
            S.activeTab = e.target.dataset.tab;
            if (S.activeTab === "files") {
                if (!S.filePath) {
                    browsePath(
                        currentFileTargetInfo().default_path
                        || currentFileHomePath()
                    );
                }
                loadDiskInfo();
                scheduleDirectorySizes(true);
            } else stopDirectorySizes();
            if (S.activeTab === "jobs") renderJobs(true);
            if (S.activeTab === "cluster") renderCluster();
            if (S.activeTab === "history") loadHistoryJobs();
            if (S.activeTab === "usage") DashboardUsage.activate();
            if (S.activeTab === "loginnode") activateLoginNodeTab();
            syncLoginNodeAutoTimer();
        });
    });
    var dz = document.getElementById("dropZone");
    if (dz) {
        dz.addEventListener("dragover", function(e) { e.preventDefault(); dz.classList.add("border-primary"); });
        dz.addEventListener("dragleave", function() { dz.classList.remove("border-primary"); });
        dz.addEventListener("drop", function(e) { e.preventDefault(); dz.classList.remove("border-primary"); handleFileSelect(e.dataTransfer.files); });
        dz.addEventListener("click", function() { document.getElementById("uploadFileInput").click(); });
    }
    var filesFilterInput = document.getElementById("filesFilterInput");
    if (filesFilterInput) {
        filesFilterInput.addEventListener("input", function(e) { setFilesFilter(e.target.value); });
    }
    var loginProcessSearch = document.getElementById("loginProcessSearch");
    if (loginProcessSearch) {
        loginProcessSearch.addEventListener("input", function(e) { setLoginProcessSearch(e.target.value); });
    }
    syncFilesFilterUi();
    renderFileTableHeader();
    syncFileLayoutModeUi();
    syncHiddenFilesUi();
    syncFolderSizeControls();
    updateFileNavButtons();
    syncFileWriteControls();
    syncFileBrowserPreferencesUi();
    syncFileManagerUi();
    updateLoginNodeControls();
    bindFileActionDelegation();
    bindFileCommandControls();
    bindFileIncrementalScroll();
    bindFileBrowserInteractions();
    bindJobLogInfiniteScroll();
    document.addEventListener("click", function(e) {
        ["fileColumnMenu", "fileContextMenu"].forEach(function(id) {
            var menu = document.getElementById(id);
            if (menu && !menu.classList.contains("d-none") && !menu.contains(e.target)) menu.classList.add("d-none");
        });
    });
    document.addEventListener("keydown", function(e) {
        if (handleFileBrowserShortcut(e)) return;
        if (handleTaskMonitorShortcut(e)) return;
    });
    // Preview/editor descendants may consume bubbling key events.
    document.addEventListener("keydown", handleFileEscape, true);
    document.addEventListener("keydown", function(e) {
        if ((e.ctrlKey || e.metaKey) && e.key === "s" && S.editingFile &&
                (S.editorMode === "text" || S.editorMode === "markdown")) {
            e.preventDefault();
            editorSave();
        }
    });
    // Fix job charts: draw after modal fully visible
    var jobModal = document.getElementById("jobModal");
    if (jobModal) {
        jobModal.addEventListener("shown.bs.modal", function() {
            if (S._pendingJobChartData) {
                drawJobCharts(S._pendingJobChartData.data, S._pendingJobChartData.numCpus, false);
                S._pendingJobChartData = null;
            }
        });
        jobModal.addEventListener("hidden.bs.modal", function() {
            abortLatestRequest("jobHistory");
            disposeCharts("job");
            S._pendingJobChartData = null;
            S._jobModalChartData = null;
            S._jobHistoryManifest = null;
            S._logRequestSeq += 1;
            S._logChunkStart = null;
            S._logChunkEnd = null;
            S._logHasMoreBefore = false;
            S._logHasMoreAfter = false;
            S._logLoadingOlder = false;
            S.currentJobId = null;
        });
    }
});

/* 页面可见性变化时立即刷新 UI */
document.addEventListener("visibilitychange", function() {
    syncLoginNodeAutoTimer();
    if (document.hidden) stopDirectorySizes();
    else scheduleDirectorySizes(true);
    if (!document.hidden && S.data) {
        S._chartHistoryNeedsRefresh = true;
        fetchSnapshot();
    }
});

window.onerror = function(msg, url, line) { console.error("[Err]", msg, url, line); };

/* ── Settings ── */
function loadSettingsFromServer() {
    fetch("/api/settings").then(function(r) { return r.json(); }).then(function(s) {
        if (s.historyDurationMin) {
            S.historyDuration = s.historyDurationMin * 60;
            var el = document.getElementById("inputHistoryMin");
            if (el) el.value = s.historyDurationMin;
        }
        if (s.refreshIntervalSec) {
            S.refreshInterval = s.refreshIntervalSec;
            var el2 = document.getElementById("inputRefreshSec");
            if (el2) el2.value = s.refreshIntervalSec;
        }
        if (s.memoryBufferTimeoutSec) S.memoryBufferTimeoutSec = s.memoryBufferTimeoutSec;
        if (s.backendRunLocation === "mgmt" || s.backendRunLocation === "servicelow") S.backendRunLocation = s.backendRunLocation;
        if (isValidLoginMonitorTarget(s.loginNodeMonitorTarget)) S.loginNodeMonitorTarget = s.loginNodeMonitorTarget;
        if (s.showJobCurves) S.showJobCurves = true;
        if (typeof s.showFolderSizes === "boolean" && s.showFolderSizes !== S.showFolderSizes) {
            S.showFolderSizes = s.showFolderSizes;
            stopDirectorySizes();
        }
        if (typeof s.directorySizeTimeoutSec === "number") {
            S.directorySizeTimeoutSec = clampDirectorySizeTimeout(s.directorySizeTimeoutSec);
        }
        if (typeof s.maxCacheMB === "number") S.maxCacheMB = s.maxCacheMB;
        if (s.cacheRetainDate) S.cacheRetainDate = s.cacheRetainDate;
        if (Array.isArray(s.bookmarks)) S.bookmarks = s.bookmarks.map(normalizeBookmark).filter(Boolean);
        if (s.historyTrackUsers) S.historyTrackUsers = s.historyTrackUsers;
        if (s.clusterUsername) S.clusterUsername = s.clusterUsername;
        S.jobAutoCollapseThreshold = normalizeJobCollapseThreshold(s.jobAutoCollapseThreshold);
        S.jobAutoCollapseExemptUsers = normalizeJobExemptUsers(s.jobAutoCollapseExemptUsers);
        refreshJobGroups();
        if (typeof s.jobMemoryShowCache === "boolean") {
            S.jobMemoryShowCache = s.jobMemoryShowCache;
        }
        if (typeof s.gpuMonitorEnabled === "boolean") S.gpuMonitorEnabled = s.gpuMonitorEnabled;
        if (typeof s.nodeProcessMonitorEnabled === "boolean") S.nodeProcessMonitorEnabled = s.nodeProcessMonitorEnabled;
        if (typeof s.nodeProcessLimit === "number") S.nodeProcessLimit = clampNodeProcessLimit(s.nodeProcessLimit);
        if (typeof s.historyJobDisplayLimit === "number" || s.historyJobDisplayLimit === "all") {
            S.historyJobsLimit = normalizeHistoryJobsLimit(s.historyJobDisplayLimit);
        }
        if (typeof s.loginNodeAutoMonitorEnabled === "boolean") S.loginNodeAutoMonitorEnabled = s.loginNodeAutoMonitorEnabled;
        if (typeof s.loginNodeAutoMonitorIntervalSec === "number") S.loginNodeAutoMonitorIntervalSec = clampLoginNodeSampleInterval(s.loginNodeAutoMonitorIntervalSec);
        if (typeof s.loginNodeDetailedCommands === "boolean") S.loginDetailedCommands = s.loginNodeDetailedCommands;
        if (typeof s.loginNodeExcludeRoot === "boolean") S.loginExcludeRoot = s.loginNodeExcludeRoot;
        if (typeof s.loginNodeProcessSort === "string") {
            S.loginProcessSort = normalizeLoginProcessSort(s.loginNodeProcessSort);
            S.loginSortCol = S.loginProcessSort;
            S.loginSortAsc = false;
        }
        if (typeof s.loginNodeProcessLimit === "number") {
            S.loginProcessLimit = normalizeLoginProcessLimit(s.loginNodeProcessLimit);
        }
        if (typeof s.filePreviewZoomStep === "number") S.previewZoomStep = clampPreviewZoomStep(s.filePreviewZoomStep);
        if (typeof s.fileBrowserDoubleClickOpen === "boolean") S.fileDoubleClickOpen = s.fileBrowserDoubleClickOpen;
        if (typeof s.fileBrowserShowCheckboxes === "boolean") S.fileShowCheckboxes = s.fileBrowserShowCheckboxes;
        S.fileVisibleActions = normalizeFileSettingList(s.fileBrowserVisibleActions, FILE_ACTION_KEYS, S.fileVisibleActions);
        S.fileVisibleToolbarItems = normalizeFileToolbarSettingList(s.fileBrowserVisibleToolbarItems, S.fileVisibleToolbarItems);
        if (s.nodeVisibility && typeof s.nodeVisibility === "object") S._nodeVisibility = s.nodeVisibility;
        updateLoginNodeControls();
        updateHistoryLimitControls();
        syncFolderSizeControls();
        syncFileBrowserPreferencesUi();
        if (S._lastFileEntries) renderFiles(S._lastFileEntries, {preserveScroll:true});
        syncLoginNodeAutoTimer();
        if (S.activeTab === "loginnode") activateLoginNodeTab();
    }).catch(function() {});
}

/* 加载缓存统计信息 */
function loadCacheStats() {
    fetch("/api/cache/stats").then(function(r) { return r.json(); }).then(function(d) {
        var el = document.getElementById("cacheStatsText");
        if (el) {
            var history = d.history || {};
            var files = d.file_metadata || {};
            var diskMb = Number.isFinite(Number(d.disk_size_mb)) ? Number(d.disk_size_mb) :
                Number(history.database_bytes || 0) / 1048576;
            var chunks = Number.isFinite(Number(d.batch_files)) ? Number(d.batch_files) :
                Number(history.chunk_count || 0);
            var points = Number.isFinite(Number(d.total_points)) ? Number(d.total_points) :
                Number(history.node_points || 0) + Number(history.job_points || 0);
            var pending = Number.isFinite(Number(d.pending_points)) ? Number(d.pending_points) :
                Number(history.hot_points || 0);
            var firstTimestamp = Number(d.first_timestamp || history.first_timestamp || 0);
            var parts = [];
            parts.push("本地历史:" + diskMb.toFixed(1) + "MB");
            parts.push("压缩块:" + chunks.toLocaleString());
            parts.push("数据点:" + points.toLocaleString());
            parts.push("待持久化:" + pending.toLocaleString());
            parts.push("文件元数据:" + Number(files.entries || 0).toLocaleString());
            if (firstTimestamp > 0) {
                parts.push("起始:" + new Date(firstTimestamp * 1000).toLocaleDateString());
            }
            el.textContent = parts.join(" | ");
        }
    }).catch(function() {
        var el = document.getElementById("cacheStatsText");
        if (el) el.textContent = "缓存统计暂不可用";
    });
}

/* 只清除可重建的运行时缓存，不删除本地历史权威数据。 */
function clearAllCache() {
    if (!confirm("确定清除运行时响应缓存和文件元数据缓存？\n本地历史记录不会被删除。")) return;
    fetch("/api/cache/clear", {method: "POST"})
        .then(function(r) { return r.json(); })
        .then(function(d) {
            // 同时清除客户端缓存
            reloadNodeCharts();
            S._jobModalChartData = null;
            showToast(d.message || "缓存已清除");
            loadCacheStats();
        })
        .catch(function(e) { alert("清除缓存失败: " + e); });
}

function saveSettingsToServer(settings) {
    fetch("/api/settings", {
        method: "POST",
        headers: {"Content-Type": "application/json"},
        body: JSON.stringify(settings)
    }).catch(function() {});
}

function onHistoryDurationChange(val) {
    var mins = parseInt(val) || 60;
    if (mins < 1) mins = 1;
    if (mins > 1440) mins = 1440;
    S.historyDuration = mins * 60;
    saveSettingsToServer({historyDurationMin: mins});
    // Immediately reload charts with smooth transition
    refreshOpenChartHistory();
}

function onRefreshIntervalChange(val) {
    var secs = parseInt(val) || 10;
    if (secs < 2) secs = 2;
    if (secs > 300) secs = 300;
    S.refreshInterval = secs;
    setRefresh(secs);
    saveSettingsToServer({refreshIntervalSec: secs});
}

function clampPreviewZoomStep(val) {
    var step = parseInt(val) || 10;
    if (step < 1) step = 1;
    if (step > 50) step = 50;
    return step;
}

function clampDirectorySizeTimeout(val) {
    var timeout = parseInt(val, 10);
    if (!isFinite(timeout)) timeout = 30;
    if (timeout < 1) timeout = 1;
    if (timeout > 600) timeout = 600;
    return timeout;
}

function clampNodeProcessLimit(val) {
    var limit = parseInt(val, 10) || 100;
    if (limit < 10) limit = 10;
    if (limit > 500) limit = 500;
    return limit;
}

function setCheckedValues(containerId, values) {
    var selected = Object.create(null);
    (values || []).forEach(function(value) { selected[value] = true; });
    var container = document.getElementById(containerId);
    if (!container) return;
    container.querySelectorAll('input[type="checkbox"][value]').forEach(function(input) {
        input.checked = !!selected[input.value];
    });
}

function checkedValues(containerId, allowed) {
    var container = document.getElementById(containerId);
    if (!container) return [];
    var selected = [];
    container.querySelectorAll('input[type="checkbox"][value]:checked').forEach(function(input) {
        if (allowed.indexOf(input.value) >= 0) selected.push(input.value);
    });
    return normalizeFileSettingList(selected, allowed, []);
}

function normalizeHistoryJobsLimit(val) {
    if (String(val).toLowerCase() === "all" || String(val) === "0") return "all";
    var limit = parseInt(val, 10);
    if (!limit || limit < 1) limit = 100;
    if (limit > 1000000) limit = 1000000;
    return limit;
}

function historyJobsLimitQueryValue() {
    return S.historyJobsLimit === "all" ? 0 : normalizeHistoryJobsLimit(S.historyJobsLimit);
}

function formatJobPartition(j) {
    if (!j) return "";
    var partitions = Array.isArray(j.partitions) ? j.partitions.filter(Boolean) : [];
    return partitions.length > 0 ? partitions.join(", ") : String(j.partition || "");
}

function formatGpuSummary(j) {
    if (!j || !(j.gpu_count > 0 || j.gpu_mem_total_gb > 0 || j.gpu_mem_used_gb > 0 || Number(j.gpu_allocated_count) > 0)) return "无 GPU 数据";
    var parts = [];
    var allocatedCount = Number(j.gpu_allocated_count);
    var observedCount = Number(j.gpu_count || 0);
    if (allocatedCount > 0) parts.push("Slurm 分配 " + allocatedCount + "卡");
    if (observedCount > 0) parts.push("观测 " + observedCount + "卡");
    if (j.gpu_util_percent > 0) parts.push("利用率 " + j.gpu_util_percent.toFixed(1) + "%");
    var observedTotal = Number(j.gpu_mem_observed_total_gb || j.gpu_mem_total_gb || 0);
    if (observedTotal > 0 || Number(j.gpu_mem_used_gb || 0) > 0) {
        parts.push("显存使用 " + Number(j.gpu_mem_used_gb || 0).toFixed(1) + "/" + observedTotal.toFixed(1) + " GiB(观测设备)");
    }
    if (observedCount > 0 && allocatedCount === 0) {
        parts.push("Slurm 未报告 GPU 分配");
    }
    return parts.join(" | ") || "无 GPU 数据";
}

function openSettings() {
    document.getElementById("settJobAutoCollapseThreshold").value = S.jobAutoCollapseThreshold;
    document.getElementById("settJobAutoCollapseExemptUsers").value = S.jobAutoCollapseExemptUsers.join(", ");
    var el1 = document.getElementById("settHistoryMin");
    var el2 = document.getElementById("settRefreshSec");
    var el3 = document.getElementById("settShowJobCurves");
    var el4 = document.getElementById("settShowFolderSizes");
    var el5 = document.getElementById("settMaxCacheMB");
    var el6 = document.getElementById("settRetainDate");
    var elBuffer = document.getElementById("settMemoryBufferTimeoutSec");
    var elDirectorySizeTimeout = document.getElementById("settDirectorySizeTimeoutSec");
    var elLocation = document.getElementById("settBackendRunLocation");
    if (el1) el1.value = Math.round(S.historyDuration / 60);
    if (el2) el2.value = S.refreshInterval;
    if (el3) el3.checked = S.showJobCurves;
    if (el4) el4.checked = S.showFolderSizes;
    if (el5) el5.value = S.maxCacheMB;
    if (el6) el6.value = S.cacheRetainDate || "";
    if (elBuffer) elBuffer.value = S.memoryBufferTimeoutSec || 300;
    if (elDirectorySizeTimeout) elDirectorySizeTimeout.value = clampDirectorySizeTimeout(S.directorySizeTimeoutSec);
    if (elLocation) elLocation.value = S.backendRunLocation || "mgmt";
    var el7 = document.getElementById("settHistoryTrackUsers");
    if (el7) el7.value = S.historyTrackUsers || "";
    var el8 = document.getElementById("settClusterUsername");
    if (el8) el8.value = S.clusterUsername || "";
    var elGpu = document.getElementById("settGpuMonitorEnabled");
    if (elGpu) elGpu.checked = S.gpuMonitorEnabled;
    var elNodeProc = document.getElementById("settNodeProcessMonitorEnabled");
    if (elNodeProc) elNodeProc.checked = S.nodeProcessMonitorEnabled;
    var elNodeProcLimit = document.getElementById("settNodeProcessLimit");
    if (elNodeProcLimit) elNodeProcLimit.value = clampNodeProcessLimit(S.nodeProcessLimit);
    document.getElementById("settLoginNodeAutoMonitorEnabled").checked = S.loginNodeAutoMonitorEnabled;
    var el12 = document.getElementById("settPreviewZoomStep");
    if (el12) el12.value = clampPreviewZoomStep(S.previewZoomStep);
    var elFileDoubleClick = document.getElementById("settFileDoubleClickOpen");
    if (elFileDoubleClick) elFileDoubleClick.checked = S.fileDoubleClickOpen;
    var elFileCheckboxes = document.getElementById("settFileShowCheckboxes");
    if (elFileCheckboxes) elFileCheckboxes.checked = S.fileShowCheckboxes;
    setCheckedValues("settFileVisibleActions", S.fileVisibleActions);
    setCheckedValues("settFileVisibleToolbarItems", S.fileVisibleToolbarItems);
    // 加载节点可见性表格
    loadNodeVisibilityTable();
    // 加载缓存统计
    loadCacheStats();
    new bootstrap.Modal(document.getElementById("settingsModal")).show();
}

function saveSettings() {
    var foldThreshold = normalizeJobCollapseThreshold(document.getElementById("settJobAutoCollapseThreshold").value);
    var foldExemptUsers = normalizeJobExemptUsers(document.getElementById("settJobAutoCollapseExemptUsers").value);
    if (foldThreshold !== S.jobAutoCollapseThreshold || JSON.stringify(foldExemptUsers) !== JSON.stringify(S.jobAutoCollapseExemptUsers)) {
        S.jobGroupExpanded.clear();
    }
    S.jobAutoCollapseThreshold = foldThreshold;
    S.jobAutoCollapseExemptUsers = foldExemptUsers;
    var mins = parseInt(document.getElementById("settHistoryMin").value) || 60;
    var secs = parseInt(document.getElementById("settRefreshSec").value) || 10;
    if (mins < 1) mins = 1;
    if (mins > 1440) mins = 1440;
    if (secs < 2) secs = 2;
    if (secs > 300) secs = 300;
    var jcurves = document.getElementById("settShowJobCurves").checked;
    var fsizes = document.getElementById("settShowFolderSizes").checked;
    var maxMB = parseInt(document.getElementById("settMaxCacheMB").value) || 0;
    var bufferTimeout = parseInt(document.getElementById("settMemoryBufferTimeoutSec").value) || 300;
    if (bufferTimeout < 10) bufferTimeout = 10;
    if (bufferTimeout > 86400) bufferTimeout = 86400;
    var directorySizeTimeout = clampDirectorySizeTimeout(
        document.getElementById("settDirectorySizeTimeoutSec").value
    );
    var backendRunLocation = document.getElementById("settBackendRunLocation").value || "mgmt";
    if (backendRunLocation !== "mgmt" && backendRunLocation !== "servicelow") backendRunLocation = "mgmt";
    var trackUsers = (document.getElementById("settHistoryTrackUsers").value || "").trim();
    var clusterUser = (document.getElementById("settClusterUsername").value || "").trim();
    var gpuMonitor = document.getElementById("settGpuMonitorEnabled").checked;
    var nodeProcMonitor = document.getElementById("settNodeProcessMonitorEnabled").checked;
    var nodeProcLimit = clampNodeProcessLimit(parseInt(document.getElementById("settNodeProcessLimit").value) || 100);
    var loginAutoMonitor = document.getElementById("settLoginNodeAutoMonitorEnabled").checked;
    var zoomStep = clampPreviewZoomStep(parseInt(document.getElementById("settPreviewZoomStep").value) || 10);
    var fileDoubleClickOpen = document.getElementById("settFileDoubleClickOpen").checked;
    var fileShowCheckboxes = document.getElementById("settFileShowCheckboxes").checked;
    var fileVisibleActions = checkedValues("settFileVisibleActions", FILE_ACTION_KEYS);
    var fileVisibleToolbarItems = checkedValues("settFileVisibleToolbarItems", FILE_TOOLBAR_KEYS);

    var folderSizeChanged = S.showFolderSizes !== fsizes;
    S.historyDuration = mins * 60;
    S.refreshInterval = secs;
    S.showJobCurves = jcurves;
    S.showFolderSizes = fsizes;
    S.maxCacheMB = maxMB;
    S.cacheRetainDate = "";
    S.memoryBufferTimeoutSec = bufferTimeout;
    S.directorySizeTimeoutSec = directorySizeTimeout;
    S.backendRunLocation = backendRunLocation;
    S.historyTrackUsers = trackUsers;
    S.clusterUsername = clusterUser;
    S.gpuMonitorEnabled = gpuMonitor;
    S.nodeProcessMonitorEnabled = nodeProcMonitor;
    S.nodeProcessLimit = nodeProcLimit;
    S.previewZoomStep = zoomStep;
    S.fileDoubleClickOpen = fileDoubleClickOpen;
    S.fileShowCheckboxes = fileShowCheckboxes;
    S.fileVisibleActions = fileVisibleActions;
    S.fileVisibleToolbarItems = fileVisibleToolbarItems;

    // 收集节点可见性设置（表格未加载时保留已有设置）
    var nv = collectNodeVisibility();
    if (Object.keys(nv).length === 0 && Object.keys(S._nodeVisibility || {}).length > 0) {
        nv = S._nodeVisibility;
    }
    S._nodeVisibility = nv;

    // 强制集群视图重建（节点可见性可能变了）
    S._clusterRendered = false;
    S._lastPartKey = "";

    // Update navbar inputs
    document.getElementById("inputHistoryMin").value = mins;
    document.getElementById("inputRefreshSec").value = secs;

    setRefresh(secs);
    if (folderSizeChanged) stopDirectorySizes();
    syncFolderSizeControls();
    syncFileBrowserPreferencesUi();
    renderFiles(S._lastFileEntries || [], {preserveScroll:true, forceAutoFit:true});
    saveSettingsToServer({
        historyDurationMin: mins,
        jobAutoCollapseThreshold: foldThreshold,
        jobAutoCollapseExemptUsers: foldExemptUsers,
        refreshIntervalSec: secs,
        showJobCurves: jcurves,
        showFolderSizes: fsizes,
        directorySizeTimeoutSec: directorySizeTimeout,
        maxCacheMB: maxMB,
        memoryBufferTimeoutSec: bufferTimeout,
        backendRunLocation: backendRunLocation,
        historyTrackUsers: trackUsers,
        clusterUsername: clusterUser,
        gpuMonitorEnabled: gpuMonitor,
        nodeProcessMonitorEnabled: nodeProcMonitor,
        nodeProcessLimit: nodeProcLimit,
        loginNodeAutoMonitorEnabled: loginAutoMonitor,
        filePreviewZoomStep: zoomStep,
        fileBrowserDoubleClickOpen: fileDoubleClickOpen,
        fileBrowserShowCheckboxes: fileShowCheckboxes,
        fileBrowserVisibleActions: fileVisibleActions,
        fileBrowserVisibleToolbarItems: fileVisibleToolbarItems,
        nodeVisibility: nv
    });

    // Reload chart with new durations
    reloadNodeCharts();
    refreshJobGroups();
    if (loginAutoMonitor !== S.loginNodeAutoMonitorEnabled) applyLoginAutoMonitor(loginAutoMonitor);

    bootstrap.Modal.getInstance(document.getElementById("settingsModal")).hide();

    // Brief visual feedback
    showToast("设置已保存");
}

function openRemotePasswordModal() {
    var settingsElement = document.getElementById("settingsModal");
    var passwordElement = document.getElementById("remotePasswordModal");
    var form = document.getElementById("remotePasswordForm");
    var error = document.getElementById("remotePasswordError");
    if (!passwordElement || !form) return;
    form.reset();
    if (error) {
        error.textContent = "";
        error.classList.add("d-none");
    }
    var showPasswordModal = function() {
        passwordElement.addEventListener("hidden.bs.modal", function returnToSettings() {
            passwordElement.removeEventListener("hidden.bs.modal", returnToSettings);
            if (settingsElement) bootstrap.Modal.getOrCreateInstance(settingsElement).show();
        });
        bootstrap.Modal.getOrCreateInstance(passwordElement).show();
        passwordElement.addEventListener("shown.bs.modal", function focusPassword() {
            passwordElement.removeEventListener("shown.bs.modal", focusPassword);
            var input = document.getElementById("remotePasswordNew");
            if (input) input.focus();
        });
    };
    if (settingsElement && settingsElement.classList.contains("show")) {
        settingsElement.addEventListener("hidden.bs.modal", function openChild() {
            settingsElement.removeEventListener("hidden.bs.modal", openChild);
            showPasswordModal();
        });
        bootstrap.Modal.getOrCreateInstance(settingsElement).hide();
    } else {
        showPasswordModal();
    }
}

function changeRemotePassword(event) {
    event.preventDefault();
    var password = document.getElementById("remotePasswordNew").value;
    var confirmation = document.getElementById("remotePasswordConfirm").value;
    var error = document.getElementById("remotePasswordError");
    var submit = document.getElementById("remotePasswordSubmit");
    var showError = function(message) {
        if (!error) return;
        error.textContent = message;
        error.classList.remove("d-none");
    };
    if (password.length < 8) {
        showError("密码至少需要 8 个字符");
        return;
    }
    if (password !== confirmation) {
        showError("两次输入的密码不一致");
        return;
    }
    if (error) error.classList.add("d-none");
    if (submit) submit.disabled = true;
    fetch("/api/system/remote-password", {
        method: "POST",
        headers: {"Content-Type": "application/json"},
        body: JSON.stringify({password: password})
    }).then(function(response) {
        return response.json().catch(function() { return {}; }).then(function(payload) {
            if (!response.ok) throw new Error(payload.error || payload.detail || "密码更新失败");
            return payload;
        });
    }).then(function() {
        document.getElementById("remotePasswordForm").reset();
        bootstrap.Modal.getOrCreateInstance(document.getElementById("remotePasswordModal")).hide();
        showToast("远程访问密码已更新");
    }).catch(function(fetchError) {
        showError(fetchError.message || "密码更新失败");
    }).finally(function() {
        if (submit) submit.disabled = false;
    });
}

/* 节点可见性表格 */
function loadNodeVisibilityTable() {
    var tbody = document.getElementById("nodeVisibilityBody");
    if (!tbody) return;
    // 始终从 snapshot 获取完整（未过滤）的分区节点列表
    fetch("/api/snapshot").then(function(r) { return r.json(); }).then(function(d) {
        if (d && d.all_partitions) {
            _buildNodeVisTable(d.all_partitions, [], tbody);
        } else if (d && d.partitions) {
            _buildNodeVisTable(d.partitions, d.nodes || [], tbody);
        }
    }).catch(function() {});
}

function _buildNodeVisTable(partitions, nodes, tbody) {
    // 构建节点->分区映射（从 sinfo 数据，而非过滤后的数据）
    var allNodes = {};
    partitions.forEach(function(p) {
        (p.node_list || []).forEach(function(n) {
            if (!allNodes[n]) allNodes[n] = [];
            allNodes[n].push(p.name);
        });
    });
    // 也从 nodes 列表补充
    nodes.forEach(function(n) {
        if (!allNodes[n.name]) allNodes[n.name] = [n.partitions || ""];
    });
    var sortedNames = Object.keys(allNodes).sort();
    if (sortedNames.length === 0) {
        tbody.innerHTML = '<tr><td colspan="4" class="text-muted text-center">暂无节点数据</td></tr>';
        return;
    }
    var nv = S._nodeVisibility || {};
    var html = "";
    sortedNames.forEach(function(name) {
        var vis = nv[name] || {};
        var show = vis.show !== false;
        var record = vis.record !== false;
        var parts = allNodes[name].join(",");
        html += '<tr>';
        html += '<td class="small">' + esc(name) + '</td>';
        html += '<td class="small text-muted">' + esc(parts) + '</td>';
        html += '<td><input type="checkbox" class="form-check-input nv-show" data-node="' + esc(name) + '"' + (show ? ' checked' : '') + '></td>';
        html += '<td><input type="checkbox" class="form-check-input nv-record" data-node="' + esc(name) + '"' + (record ? ' checked' : '') + '></td>';
        html += '</tr>';
    });
    tbody.innerHTML = html;
}

function collectNodeVisibility() {
    var nv = {};
    var rows = document.querySelectorAll("#nodeVisibilityBody tr");
    rows.forEach(function(row) {
        var showCb = row.querySelector(".nv-show");
        var recCb = row.querySelector(".nv-record");
        if (showCb && recCb) {
            var name = showCb.dataset.node;
            nv[name] = { show: showCb.checked, record: recCb.checked };
        }
    });
    return nv;
}

function showToast(msg, durationMs) {
    var t = document.createElement("div");
    t.className = "position-fixed bottom-0 end-0 p-3";
    t.style.zIndex = "9999";
    var toast = document.createElement("div");
    toast.className = "toast show align-items-center text-bg-success border-0";
    toast.setAttribute("role", "alert");
    var flex = document.createElement("div"); flex.className = "d-flex";
    var body = document.createElement("div"); body.className = "toast-body";
    body.textContent = String(msg || "");
    flex.appendChild(body); toast.appendChild(flex); t.appendChild(toast);
    document.body.appendChild(t);
    setTimeout(function() { t.style.transition = "opacity 0.5s"; t.style.opacity = "0"; setTimeout(function() { t.remove(); }, 500); }, durationMs || 1500);
}

function clearDom(el) { while (el && el.firstChild) el.removeChild(el.firstChild); }
function domCell(row, text, className) {
    var cell = document.createElement("td");
    if (className) cell.className = className;
    cell.textContent = text === undefined || text === null ? "" : String(text);
    row.appendChild(cell);
    return cell;
}
function domIcon(className) { var icon = document.createElement("i"); icon.className = "bi " + className; return icon; }
function domActionButton(className, title, iconClass, handler, label) {
    var button = document.createElement("button");
    button.type = "button"; button.className = className; button.title = title;
    button.appendChild(domIcon(iconClass));
    if (label) {
        var text = document.createElement("span");
        text.className = "ms-1";
        text.textContent = label;
        button.appendChild(text);
    }
    button.addEventListener("click", function(event) { event.stopPropagation(); handler(); });
    return button;
}
function jobStopMode(jid) {
    return S._jobStopInFlight && S._jobStopInFlight[String(jid)] || "";
}
function refreshJobStopControls() {
    renderJobs(true);
    var mode = S.currentJobId ? jobStopMode(S.currentJobId) : "";
    var normal = document.getElementById("btnCancelJob");
    var force = document.getElementById("btnForceCancelJob");
    [normal, force].forEach(function(button) {
        if (button) button.disabled = Boolean(mode);
    });
    if (normal) normal.textContent = mode === "normal" ? "停止提交中..." : "停止";
    if (force) force.textContent = mode === "force" ? "强制停止提交中..." : "强制停止";
}
function domDelegatedActionButton(className, title, iconClass, action, path) {
    var button = document.createElement("button");
    button.type = "button"; button.className = className; button.title = title;
    button.dataset.action = action; button.dataset.path = String(path || "");
    button.appendChild(domIcon(iconClass));
    return button;
}
function setButtonIcon(button, iconClass) { if (button) { clearDom(button); button.appendChild(domIcon(iconClass)); } }
function appendJobDetailRow(table, label, value, className) {
    var row = document.createElement("tr"); domCell(row, label); domCell(row, value, className); table.appendChild(row);
}
function renderJobDetailInfo(job) {
    var left = document.getElementById("jobDetailInfo"), right = document.getElementById("jobDetailInfo2");
    if (!left || !right) return;
    clearDom(left); clearDom(right);
    var leftTable = document.createElement("table"); leftTable.className = "table table-sm"; var leftBody = document.createElement("tbody"); leftTable.appendChild(leftBody);
    appendJobDetailRow(leftBody, "用户", job.user);
    var stateRow = document.createElement("tr"); domCell(stateRow, "状态"); var stateCell = domCell(stateRow, "");
    var state = document.createElement("span"); var finished = ["COMPLETED", "TIMEOUT", "CANCELLED", "FAILED", "PREEMPTED"];
    var labels = {COMPLETED: "已结束", TIMEOUT: "超时终止", CANCELLED: "已取消", FAILED: "已失败", PREEMPTED: "被抢占"};
    var colors = {COMPLETED: "info", TIMEOUT: "warning", CANCELLED: "danger", FAILED: "danger", PREEMPTED: "secondary"};
    if (finished.indexOf(job.state) >= 0 && job.end_time) { state.className = "badge bg-" + (colors[job.state] || "info"); state.textContent = (labels[job.state] || job.state) + "@" + job.end_time; stateCell.appendChild(state); }
    else stateCell.textContent = job.state || "";
    leftBody.appendChild(stateRow); appendJobDetailRow(leftBody, "分区", formatJobPartition(job)); appendJobDetailRow(leftBody, "节点", job.nodes);
    appendJobDetailRow(leftBody, "CPU(申请)", String(job.num_cpus || "") + "核");
    appendJobDetailRow(leftBody, "内存(申请)", job.mem_limit_gb > 0 ? job.mem_limit_gb + " GB" : "未提供");
    appendJobDetailRow(leftBody, "实时采样", hasLiveMetrics(job) ? "可用" : "不可用，未记录占用率");
    appendJobDetailRow(leftBody, "GPU", formatGpuSummary(job));
    appendJobDetailRow(leftBody, "Slurm TRES", job.allocated_tres || "无");
    appendJobDetailRow(leftBody, "运行时间", job.time_used); left.appendChild(leftTable);
    var rightTable = document.createElement("table"); rightTable.className = "table table-sm"; var rightBody = document.createElement("tbody"); rightTable.appendChild(rightBody);
    appendJobDetailRow(rightBody, "时间限制", job.time_limit); appendJobDetailRow(rightBody, "提交时间", job.submit_time); appendJobDetailRow(rightBody, "开始时间", job.start_time); appendJobDetailRow(rightBody, "工作目录", job.work_dir, "text-break small"); right.appendChild(rightTable);
}

/* ── Requests and charts ── */
function beginLatestRequest(key) {
    var previous = S._requests[key];
    if (previous && previous.controller) previous.controller.abort();
    var generation = (S._requestGenerations[key] || 0) + 1;
    S._requestGenerations[key] = generation;
    var controller = typeof AbortController !== "undefined" ? new AbortController() : null;
    var request = {
        generation: generation,
        controller: controller,
        signal: controller ? controller.signal : undefined
    };
    S._requests[key] = request;
    return request;
}

function isLatestRequest(key, request) {
    return S._requests[key] === request && S._requestGenerations[key] === request.generation;
}

function formatHistoryBytes(value) {
    var bytes = Math.max(0, Number(value) || 0);
    if (bytes < 1024) return bytes + "B";
    if (bytes < 1048576) return (bytes / 1024).toFixed(1) + "KB";
    return (bytes / 1048576).toFixed(1) + "MB";
}

function showJobHistoryProgress(root) {
    if (S._jobHistoryShowTimer) clearTimeout(S._jobHistoryShowTimer);
    if (S._jobHistoryHideTimer) clearTimeout(S._jobHistoryHideTimer);
    if (S._jobHistoryHideFinishTimer) clearTimeout(S._jobHistoryHideFinishTimer);
    S._jobHistoryShowTimer = null;
    S._jobHistoryHideTimer = null;
    S._jobHistoryHideFinishTimer = null;
    root.classList.remove("d-none", "is-hiding");
    root.removeAttribute("aria-hidden");
}

function beginJobHistoryProgress() {
    var root = document.getElementById("jobHistoryLoad");
    if (!root) return;
    if (S._jobHistoryShowTimer) clearTimeout(S._jobHistoryShowTimer);
    if (S._jobHistoryHideTimer) clearTimeout(S._jobHistoryHideTimer);
    if (S._jobHistoryHideFinishTimer) clearTimeout(S._jobHistoryHideFinishTimer);
    S._jobHistoryHideTimer = null;
    S._jobHistoryHideFinishTimer = null;
    root.classList.add("d-none");
    root.classList.remove("is-hiding");
    root.setAttribute("aria-hidden", "true");
    S._jobHistoryShowTimer = setTimeout(function() {
        S._jobHistoryShowTimer = null;
        showJobHistoryProgress(root);
    }, 1000);
}

function hideCompletedJobHistoryProgress(root) {
    if (S._jobHistoryShowTimer) {
        clearTimeout(S._jobHistoryShowTimer);
        S._jobHistoryShowTimer = null;
    }
    if (root.classList.contains("d-none")) return;
    if (S._jobHistoryHideTimer) clearTimeout(S._jobHistoryHideTimer);
    if (S._jobHistoryHideFinishTimer) clearTimeout(S._jobHistoryHideFinishTimer);
    S._jobHistoryHideTimer = setTimeout(function() {
        S._jobHistoryHideTimer = null;
        root.classList.add("is-hiding");
        var reducedMotion = window.matchMedia &&
            window.matchMedia("(prefers-reduced-motion: reduce)").matches;
        S._jobHistoryHideFinishTimer = setTimeout(function() {
            S._jobHistoryHideFinishTimer = null;
            root.classList.add("d-none");
            root.classList.remove("is-hiding");
            root.setAttribute("aria-hidden", "true");
        }, reducedMotion ? 0 : 320);
    }, 900);
}

function setJobHistoryProgress(phase, receivedBytes, totalBytes, pointCount) {
    var root = document.getElementById("jobHistoryLoad");
    var label = document.getElementById("jobHistoryLoadLabel");
    var count = document.getElementById("jobHistoryLoadCount");
    var bar = document.getElementById("jobHistoryLoadBar");
    if (!root || !label || !count || !bar) return;
    bar.className = "progress-bar";
    var received = Math.max(0, Number(receivedBytes) || 0);
    var total = Math.max(0, Number(totalBytes) || 0);
    var points = Math.max(0, Number(pointCount) || 0);
    var percent = total > 0 ? Math.min(100, received / total * 100) : 0;
    if (phase === "index") {
        label.textContent = "正在读取本地历史索引…";
        count.textContent = "";
        bar.classList.add("progress-bar-striped", "progress-bar-animated", "bg-info");
        bar.style.width = "100%";
        bar.setAttribute("aria-valuenow", "0");
    } else if (phase === "transfer") {
        label.textContent = total > 0 ? "正在传输历史数据" : "正在传输历史数据（响应大小未知）";
        count.textContent = (total > 0 ?
            formatHistoryBytes(received) + " / " + formatHistoryBytes(total) :
            formatHistoryBytes(received)) + " · " + points.toLocaleString() + " 个索引数据点";
        if (total > 0) {
            bar.classList.add("bg-info");
            bar.style.width = percent.toFixed(2) + "%";
            bar.setAttribute("aria-valuenow", String(Math.round(percent)));
        } else {
            bar.classList.add("progress-bar-striped", "progress-bar-animated", "bg-info");
            bar.style.width = "100%";
            bar.setAttribute("aria-valuenow", "0");
        }
    } else if (phase === "complete") {
        label.textContent = "历史数据加载完成";
        count.textContent = points.toLocaleString() + " / " + points.toLocaleString() + " 个数据点";
        bar.classList.add("bg-success");
        bar.style.width = "100%";
        bar.setAttribute("aria-valuenow", "100");
    } else if (phase === "empty") {
        label.textContent = "本地历史索引读取完成";
        count.textContent = "0 个可恢复性能数据点";
        bar.classList.add("bg-secondary");
        bar.style.width = "100%";
        bar.setAttribute("aria-valuenow", "100");
    } else if (phase === "error") {
        showJobHistoryProgress(root);
        label.textContent = "历史数据加载失败";
        count.textContent = "";
        bar.classList.add("bg-danger");
        bar.style.width = "100%";
        bar.setAttribute("aria-valuenow", "100");
    }
    if (phase === "complete" || phase === "empty") {
        hideCompletedJobHistoryProgress(root);
    }
}

function renderJobHistoryAvailability(manifest) {
    var el = document.getElementById("jobHistoryAvailability");
    if (!el) return;
    if (!manifest || Number(manifest.total_points || 0) > 0) {
        el.classList.add("d-none");
        el.textContent = "";
        return;
    }
    var coverage = Number(manifest.history_coverage_start || 0);
    var message;
    if (manifest.unavailable_reason === "before_metric_coverage" && coverage > 0) {
        message = "该任务结束于本次可恢复性能时序开始之前；本地可恢复时序始于 " +
            new Date(coverage * 1000).toLocaleString() + "。";
    } else {
        message = "本地历史索引没有记录到该任务的性能样本（短任务可能在两次采样之间完成）。";
    }
    message += " 任务元数据以及仍存在的 stdout/stderr 会继续从归档路径读取；系统不会生成伪造曲线。";
    el.textContent = message;
    el.classList.remove("d-none");
}

function renderEmptyJobCharts() {
    disposeCharts("job");
    [
        ["jobCpuChart", "无可恢复 CPU 性能时序"],
        ["jobMemChart", "无可恢复内存性能时序"]
    ].forEach(function(item) {
        var el = document.getElementById(item[0]);
        if (!el) return;
        el.classList.add("job-chart-empty");
        el.textContent = item[1];
    });
    var gpuRow = document.getElementById("jobGpuChartsRow");
    if (gpuRow) gpuRow.classList.add("d-none");
}

function fetchJsonWithByteProgress(url, request, pointCount) {
    return fetch(url, {signal: request.signal}).then(function(response) {
        if (response.status === 413) return response.json().then(function(body) {
            var error = new Error(body.error || "历史数据量较大，请缩短时间范围后重试。");
            error.historyLimit = true;
            throw error;
        });
        if (!response.ok) throw new Error("HTTP " + response.status);
        var total = Number(response.headers.get("Content-Length") || 0);
        if (!response.body || typeof response.body.getReader !== "function") {
            return response.json().then(function(payload) {
                setJobHistoryProgress("complete", total, total, (payload.data || []).length);
                return payload;
            });
        }
        var reader = response.body.getReader();
        var chunks = [];
        var received = 0;
        setJobHistoryProgress("transfer", 0, total, pointCount);
        function pump(result) {
            if (result.done) {
                var bytes = new Uint8Array(received);
                var offset = 0;
                chunks.forEach(function(chunk) {
                    bytes.set(chunk, offset);
                    offset += chunk.byteLength;
                });
                return JSON.parse(new TextDecoder("utf-8").decode(bytes));
            }
            chunks.push(result.value);
            received += result.value.byteLength;
            setJobHistoryProgress("transfer", received, total, pointCount);
            return reader.read().then(pump);
        }
        return reader.read().then(pump);
    });
}

function requestJobHistory(jid, since, numCpus, request) {
    S._jobHistoryLoading = true;
    S._jobChartUpdatedAt = Date.now();
    beginJobHistoryProgress();
    setJobHistoryProgress("index", 0, 0, 0);
    renderJobHistoryAvailability(null);
    var manifestUrl = "/api/history/job/" + encodeURIComponent(jid) +
        "/manifest?since=" + encodeURIComponent(since);
    return fetch(manifestUrl, {signal: request.signal}).then(function(response) {
        if (!response.ok) throw new Error("历史索引 HTTP " + response.status);
        return response.json();
    }).then(function(manifest) {
        if (!isLatestRequest("jobHistory", request) ||
                String(S.currentJobId) !== String(jid)) return null;
        S._jobHistoryManifest = manifest;
        renderJobHistoryAvailability(manifest);
        var totalPoints = Number(manifest.total_points || 0);
        if (totalPoints === 0) {
            S._jobModalChartData = ChartHistory.merge(S._jobModalChartData, [],
                S._jobFullHistory ? 0 : Date.now()/1000 - S.historyDuration);
            if (S._jobModalChartData.length) drawJobCharts(S._jobModalChartData, numCpus, false);
            else renderEmptyJobCharts();
            setJobHistoryProgress(S._jobModalChartData.length ? "complete" : "empty", 0, 0, S._jobModalChartData.length);
            return {data: S._jobModalChartData, manifest: manifest};
        }
        var dataUrl = "/api/history/job/" + encodeURIComponent(jid) +
            "?since=" + encodeURIComponent(since);
        return fetchJsonWithByteProgress(dataUrl, request, totalPoints).then(function(payload) {
            if (!isLatestRequest("jobHistory", request) ||
                    String(S.currentJobId) !== String(jid)) return null;
            var histData = payload.data || [];
            var cutoff = S._jobFullHistory ? 0 : Date.now()/1000 - S.historyDuration;
            histData = ChartHistory.merge(S._jobModalChartData, histData, cutoff);
            S._jobModalChartData = histData;
            setJobHistoryProgress("complete", 0, 0, histData.length);
            var modalEl = document.getElementById("jobModal");
            if (modalEl && modalEl.classList.contains("show")) {
                drawJobCharts(histData, numCpus, false);
            } else {
                S._pendingJobChartData = {data: histData, numCpus: numCpus};
            }
            return {data: histData, manifest: manifest};
        });
    }).catch(function(error) {
        if (isLatestRequest("jobHistory", request) &&
                !(error && error.name === "AbortError")) {
            setJobHistoryProgress("error", 0, 0, 0);
            if (error && error.historyLimit) setText("jobHistoryLoadCount", error.message);
        }
        throw error;
    }).finally(function() {
        if (isLatestRequest("jobHistory", request)) S._jobHistoryLoading = false;
    });
}

function abortLatestRequest(key) {
    var request = S._requests[key];
    if (request && request.controller) request.controller.abort();
    delete S._requests[key];
}

function getOrCreateChart(key, el) {
    if (!el || !window.echarts) return null;
    var chart = S.charts[key];
    if (chart && chart.getDom() !== el) {
        disposeChart(key);
        chart = null;
    }
    if (!chart) {
        chart = echarts.init(el, "dark");
        S.charts[key] = chart;
    }
    return chart;
}

function disposeChart(key) {
    var chart = S.charts[key];
    if (chart) {
        try {
            if (!chart.isDisposed || !chart.isDisposed()) chart.dispose();
        } catch(e) {}
    }
    delete S.charts[key];
}

function disposeCharts(prefix) {
    Object.keys(S.charts).forEach(function(key) {
        if (!prefix || key.indexOf(prefix) === 0) disposeChart(key);
    });
}

function bindChartResize() {
    if (S._chartResizeBound) return;
    S._chartResizeBound = true;
    window.addEventListener("resize", function() {
        if (S._chartResizeTimer) clearTimeout(S._chartResizeTimer);
        S._chartResizeTimer = setTimeout(function() {
            Object.keys(S.charts).forEach(function(key) {
                var chart = S.charts[key];
                try {
                    if (chart && (!chart.isDisposed || !chart.isDisposed())) chart.resize();
                } catch(e) {}
            });
            syncEditorExpansionOriginFromLayout();
            scheduleDirectorySizes(true);
        }, 120);
    });
}

/* ── Polling ── */
function scheduleInitialSnapshotFallback() {
    if (S._initialSnapshotTimer) clearTimeout(S._initialSnapshotTimer);
    S._initialSnapshotTimer = setTimeout(function() {
        S._initialSnapshotTimer = null;
        if (!S.data) fetchSnapshot();
    }, 1200);
}

function fetchSnapshot() {
    var request = beginLatestRequest("snapshot");
    fetch("/api/snapshot", {signal: request.signal}).then(function(r) {
        if (!r.ok) throw new Error("HTTP " + r.status);
        return r.json();
    }).then(function(d) {
        if (!isLatestRequest("snapshot", request)) return;
        updateConnectionBadge(d);
        if (d && !d.error) { S.data = d; updateUI(); }
    }).catch(function(e) {
        if (!isLatestRequest("snapshot", request) || (e && e.name === "AbortError")) return;
        console.warn("[Poll]", e);
    });
}
function startPolling() {
    if (S.pollTimer) clearInterval(S.pollTimer);
    S.pollTimer = setInterval(function() { if (!S.wsConnected || !S.wsPushEnabled) fetchSnapshot(); }, S.refreshInterval * 1000);
}

/* ── WebSocket ── */
function connectWS() {
    try {
        var proto = location.protocol === "https:" ? "wss:" : "ws:";
        S.ws = new WebSocket(proto + "//" + location.host + "/ws");
        S.ws.onopen = function() {
            S.wsConnected = true;
            S._chartHistoryNeedsRefresh = true;
            // 连接后立即同步用户设置的刷新间隔到后端
            if (S.refreshInterval) {
                S.ws.send(JSON.stringify({type:"set_interval", value: S.refreshInterval}));
            }
        };
        S.ws.onclose = function() {
            S.wsConnected = false;
            S.wsPushEnabled = false;
            fetchSnapshot();
            setTimeout(connectWS, 5000);
        };
        S.ws.onerror = function() { S.wsConnected = false; };
        S.ws.onmessage = function(e) {
            try {
                abortLatestRequest("snapshot");
                S.data = JSON.parse(e.data);
                if (S._initialSnapshotTimer) {
                    clearTimeout(S._initialSnapshotTimer);
                    S._initialSnapshotTimer = null;
                }
                // 页面不可见时跳过 UI 更新，节省 CPU
                updateConnectionBadge(S.data);
                if (!document.hidden) updateUI();
            } catch(err) { console.error("[WS updateUI]", err); }
        };
    } catch(e) { S.wsConnected = false; }
}
function updateConnectionBadge(data) {
    if (S._clusterBackendStatusError) {
        setStatusBadge("warning", "bi-question-circle", "状态待确认");
        return;
    }
    var connection = data && data._host_connection;
    if (connection && typeof connection.event_source === "boolean") {
        S.wsPushEnabled = connection.event_source;
    }
    var state = connection && connection.sync_state ? String(connection.sync_state) : "offline";
    var streamingStates = ["online", "ready", "caught_up"];
    if (S._historySyncState && streamingStates.indexOf(S._historySyncState) < 0 &&
            streamingStates.indexOf(state) >= 0) {
        S._chartHistoryNeedsRefresh = true;
    }
    S._historySyncState = state;
    var lifecycleState = S.clusterConnection && String(S.clusterConnection.state || "");
    var syncOverrideStates = ["backpressure", "pending_decision", "degraded",
        "replaying", "discarding", "connecting"];
    if (lifecycleState) {
        if (lifecycleState === "provisioning" && S.clusterConnection.job_state === "PENDING") {
            setStatusBadge("warning", "bi-hourglass-split", "排队中");
            return;
        }
        if (lifecycleState !== "online" || syncOverrideStates.indexOf(state) < 0) {
            setClusterBackendBadge(lifecycleState);
            return;
        }
    }
    if (state === "online" || state === "ready" || state === "caught_up") {
        setStatusBadge("success", "bi-wifi", "在线");
    } else if (state === "connecting") {
        setStatusBadge("warning", "bi-arrow-repeat", "连接中");
    } else if (state === "pending_decision") {
        setStatusBadge("warning", "bi-clock-history", "积压待确认");
        loadBacklogDecision(true);
    } else if (state === "replaying") {
        setStatusBadge("info", "bi-arrow-repeat", "历史回写中");
    } else if (state === "discarding") {
        setStatusBadge("warning", "bi-scissors", "记录缺口中");
    } else if (state === "backpressure") {
        setStatusBadge("danger", "bi-device-ssd", "持久化阻塞");
        loadBacklogDecision(true);
    } else if (state === "degraded") {
        setStatusBadge("danger", "bi-exclamation-triangle", "降级");
    } else {
        setStatusBadge("secondary", "bi-wifi-off", "离线");
    }
}
function setStatusBadge(cls, icon, text) {
    var el = document.getElementById("wsStatus");
    if (!el) return;
    el.className = "btn btn-sm cluster-status-button badge bg-" + cls +
        (cls === "warning" ? " text-dark" : "");
    el.innerHTML = '<i class="bi ' + icon + '"></i> ' + text;
}

function setClusterBackendBadge(state) {
    if (state === "online") setStatusBadge("success", "bi-wifi", "在线");
    else if (state === "querying") setStatusBadge("warning", "bi-search", "查询中");
    else if (state === "provisioning") setStatusBadge("warning", "bi-cloud-arrow-up", "启动中");
    else if (state === "connecting") setStatusBadge("warning", "bi-arrow-repeat", "连接中");
    else if (state === "switching") setStatusBadge("warning", "bi-arrow-left-right", "切换中");
    else if (state === "degraded") setStatusBadge("danger", "bi-exclamation-triangle", "降级");
    else if (state === "failed") setStatusBadge("danger", "bi-x-octagon", "失败");
    else if (state === "unconfigured") setStatusBadge("secondary", "bi-box-seam", "未配置");
    else setStatusBadge("secondary", "bi-wifi-off", "离线");
}

function bindClusterBackendManager() {
    var modal = document.getElementById("clusterBackendModal");
    if (!modal || modal.dataset.bound) return;
    modal.dataset.bound = "1";
    var partition = document.getElementById("clusterBackendPartitionInput");
    if (partition) partition.addEventListener("change", function() {
        S._clusterBackendConfigDirty = true;
        updateClusterBackendDependentOptions(S.clusterConnection && S.clusterConnection.launch_options);
        updateClusterBackendSwitchAction();
    });
    ["clusterBackendNodeInput", "clusterBackendWalltimeInput", "clusterBackendAutoRenew"]
        .forEach(function(id) {
            var control = document.getElementById(id);
            if (control) control.addEventListener("change", function() {
                S._clusterBackendConfigDirty = true;
                updateClusterBackendSwitchAction();
            });
        });
    modal.addEventListener("shown.bs.modal", function() {
        S._clusterBackendModalOpen = true;
        S._clusterBackendConfigDirty = false;
        if (S.clusterConnection) renderClusterBackendManager(S.clusterConnection);
        loadClusterBackendStatus();
    });
    modal.addEventListener("hidden.bs.modal", function() {
        S._clusterBackendModalOpen = false;
        S._clusterBackendConfigDirty = false;
        scheduleClusterBackendPoll(clusterBackendPollDelay());
    });
}

function openClusterBackendManager() {
    var modal = document.getElementById("clusterBackendModal");
    if (!modal) return;
    bootstrap.Modal.getOrCreateInstance(modal).show();
}

function scheduleClusterBackendPoll(delay) {
    if (S._clusterBackendPollTimer) clearTimeout(S._clusterBackendPollTimer);
    S._clusterBackendPollTimer = setTimeout(loadClusterBackendStatus, delay);
}

function clusterBackendPollDelay() {
    var status = S.clusterConnection || {};
    var active = status.operation || status.job_state === "PENDING" ||
        ["querying", "provisioning", "connecting", "switching"].indexOf(status.state) >= 0;
    if (S._clusterBackendStatusError) return 5000;
    return active ? 1000 : (S._clusterBackendModalOpen ? 5000 : 30000);
}

function loadClusterBackendStatus() {
    if (S._clusterBackendRequestInFlight) return;
    S._clusterBackendRequestInFlight = true;
    fetch("/api/system/connection", {cache: "no-store"})
        .then(function(response) {
            return response.json().then(function(payload) {
                if (!response.ok) throw new Error(payload.error || "无法读取集群后端状态");
                return payload;
            });
        })
        .then(function(status) {
            S._clusterBackendStatusError = "";
            S._clusterBackendStatusReceivedAt = Date.now() / 1000;
            S.clusterConnection = status;
            renderClusterBackendManager(status);
            updateConnectionBadge(S.data || {});
        })
        .catch(function(error) {
            S._clusterBackendStatusError = error.message || String(error);
            setClusterBackendManagerError(S._clusterBackendStatusError);
        })
        .finally(function() {
            S._clusterBackendRequestInFlight = false;
            if (S._clusterBackendStatusError) {
                setClusterBackendManagerError(S._clusterBackendStatusError);
            } else if (S.clusterConnection) renderClusterBackendManager(S.clusterConnection);
            scheduleClusterBackendPoll(clusterBackendPollDelay());
        });
}

function renderClusterBackendManager(status) {
    if (!status) return;
    if (S._clusterBackendStatusError) {
        setClusterBackendManagerError(S._clusterBackendStatusError);
        return;
    }
    var state = String(status.state || "offline");
    var jobState = String(status.job_state || "");
    var displayState = status.job_blocked || state === "failed" ? "failed" :
        (jobState === "PENDING" ? "pending" : state);
    var labels = {
        unconfigured: "未配置", offline: "离线", querying: "正在确认作业",
        provisioning: "正在启动后端", connecting: "正在连接", switching: "正在切换后端",
        online: "在线",
        degraded: "连接降级", failed: "启动失败", pending: "后端作业排队中"
    };
    var pendingReason = displayState === "pending" ?
        clusterBackendPendingReason(status.job_reason) : "";
    var preparing = jobState === "RUNNING" &&
        ["provisioning", "connecting"].indexOf(state) >= 0;
    setText("clusterBackendState", status.job_blocked ? "后端作业被挂起 / 无法启动" :
        (preparing ? (state === "provisioning" ? "已获得节点 · 正在部署 Agent" :
            "Agent 已部署 · 正在连接") : (labels[displayState] || displayState)));
    var reason = preparing ? (state === "provisioning" ?
        "正在传输、校验和启动 Agent 发布包，请等待完成" : "正在建立隧道并验证 Agent 身份") :
        (pendingReason || status.health_reason || clusterBackendDefaultReason(state, status.job_id));
    setText("clusterBackendReason", reason);
    var checkedAt = status.scheduler_checked_at || S._clusterBackendStatusReceivedAt;
    setText("clusterBackendFreshness", checkedAt ?
        (status.scheduler_checked_at ? "Slurm 确认 " : "界面更新 ") +
            new Date(checkedAt * 1000).toLocaleTimeString("zh-CN", {hour12: false}) :
        "正在读取最新状态");
    var diagnostics = status.diagnostics || {};
    setText("clusterBackendCheckResult", diagnostics.state === "checking" ? "正在检测…" :
        (diagnostics.checked_at ? "上次检测 " + formatClusterBackendDateTime(diagnostics.checked_at) +
            " · " + ({healthy: "正常", blocked: "作业被挂起", queued: "尚未运行",
                missing: "后端不存在", unreachable: "服务不可达", unhealthy: "采样异常",
                unknown: "无法确认", stopped: "已结束"}[diagnostics.state] || "待确认") : "尚未主动检测"));
    setText("clusterBackendNode", status.compute_node || "-");
    setText("clusterBackendJob", status.job_id || "-");
    setText("clusterBackendRuntime", jobState !== "PENDING" && status.backend_runtime_seconds > 0 ?
        formatClusterBackendDuration(status.backend_runtime_seconds) : "-");
    setText("clusterBackendRemaining", jobState === "PENDING" || status.remaining_walltime_seconds == null ? "-" :
        formatClusterBackendDuration(status.remaining_walltime_seconds));
    setText("clusterBackendRenewal", status.auto_renew ? "已启用" : "未启用");
    setText("clusterBackendRelease", status.release_id || "-");

    var band = document.getElementById("clusterBackendStatusBand");
    if (band) band.dataset.state = displayState;
    var statusIcon = document.getElementById("clusterBackendStatusIcon");
    if (statusIcon) statusIcon.innerHTML = '<i class="bi ' + clusterBackendStateIcon(displayState) + '"></i>';

    var operation = status.operation;
    var operationBox = document.getElementById("clusterBackendOperation");
    if (operationBox) operationBox.classList.toggle("d-none", !operation);
    if (operation) {
        var progress = Math.max(0, Math.min(100, Number(operation.progress) || 0));
        setText("clusterBackendOperationText", operation.message || "正在处理");
        setText("clusterBackendOperationPercent", progress + "%");
        var bar = document.getElementById("clusterBackendOperationBar");
        if (bar) {
            bar.style.width = progress + "%";
            bar.parentElement.setAttribute("aria-valuenow", String(progress));
        }
    }

    var preferences = operation && operation.kind === "switch" && status.switch_target ?
        status.switch_target : (status.preferences || {});
    if (!S._clusterBackendConfigDirty) renderClusterBackendLaunchOptions(status, preferences);
    var autoRenew = document.getElementById("clusterBackendAutoRenew");
    if (autoRenew && !S._clusterBackendConfigDirty) {
        autoRenew.checked = preferences.auto_renew !== false;
    }

    var editable = !operation && status.configured &&
        (!status.job_id || (status.allowed_commands || []).indexOf("switch") >= 0);
    document.querySelectorAll("#clusterBackendConfig input, #clusterBackendConfig select")
        .forEach(function(control) {
            control.disabled = !editable;
        });
    var allowed = Array.isArray(status.allowed_commands) ? status.allowed_commands : [];
    renderClusterBackendHandoff(status, allowed, operation);
    setText("clusterBackendConfigLegend",
        allowed.indexOf("switch") >= 0 ? "切换目标" : "启动配置");
    var checkButton = document.getElementById("clusterBackendCheckBtn");
    if (checkButton) checkButton.disabled = allowed.indexOf("check") < 0 || S._clusterBackendRequestInFlight;
    setClusterBackendAction("clusterBackendConnectBtn", allowed.indexOf("connect") >= 0);
    setClusterBackendAction("clusterBackendDisconnectBtn", allowed.indexOf("disconnect") >= 0);
    setClusterBackendAction("clusterBackendReconnectBtn", allowed.indexOf("reconnect") >= 0);
    setClusterBackendAction("clusterBackendStopBtn", allowed.indexOf("stop") >= 0 &&
        allowed.indexOf("force-stop") < 0);
    setClusterBackendAction("clusterBackendForceStopBtn", allowed.indexOf("force-stop") >= 0);
    setClusterBackendAction("clusterBackendSwitchBtn", allowed.indexOf("switch") >= 0);
    setClusterBackendAction("clusterBackendCancelBtn", allowed.indexOf("cancel") >= 0);
    updateClusterBackendSwitchAction();
    var connectLabel = document.querySelector("#clusterBackendConnectBtn span");
    if (connectLabel) connectLabel.textContent = status.job_id ? "连接后端" : "启动后端";
}

function renderClusterBackendHandoff(status, allowed, operation) {
    var handoff = status.handoff || {};
    var state = String(handoff.state || "unavailable");
    var currentJob = handoff.current_job_id || status.job_id;
    var successorJob = handoff.successor_job_id || status.successor_job_id;
    var completed = state === "completed";
    var displayCurrentJob = completed ? handoff.previous_job_id : currentJob;
    var displaySuccessorJob = completed ? currentJob : successorJob;
    var stateLabels = {
        unavailable: "等待后端", disabled: "续接未启用", ready: "可安排续接",
        scheduled: "续接已安排", uncertain: "操作待确认", canceled: "续接已取消",
        completed: "交接已完成", blocked: "当前后端异常", unverified: "续接待核实"
    };
    var stateIcons = {
        unavailable: "bi-clock-history", disabled: "bi-pause-circle", ready: "bi-check-circle",
        scheduled: "bi-hourglass-split", uncertain: "bi-exclamation-triangle",
        canceled: "bi-x-circle",
        completed: "bi-check-circle-fill", blocked: "bi-exclamation-triangle",
        unverified: "bi-question-circle"
    };
    var stateNode = document.getElementById("clusterBackendHandoffState");
    if (stateNode) {
        stateNode.innerHTML = '<i class="bi ' + (stateIcons[state] || "bi-clock-history") +
            ' me-1"></i>' + (stateLabels[state] || state);
        stateNode.dataset.state = state;
    }
    setText("clusterBackendHandoffCurrentLabel", completed ? "上一后端" : "当前后端");
    setText("clusterBackendHandoffSuccessorLabel", completed ? "当前后端" : "续接后端");
    setText("clusterBackendHandoffCurrentJob", displayCurrentJob ? "Job " + displayCurrentJob : "-");
    setText("clusterBackendHandoffSuccessorJob", displaySuccessorJob ?
        "Job " + displaySuccessorJob : (state === "uncertain" ? "等待 Slurm 确认" : "尚未提交"));

    var currentMeta = handoff.current_node || status.compute_node || "-";
    if (!completed && status.backend_runtime_seconds > 0) {
        currentMeta += " · 已运行 " + formatClusterBackendDuration(status.backend_runtime_seconds);
    }
    setText("clusterBackendHandoffCurrentMeta", currentMeta);
    var successorMeta = handoff.successor_node || status.compute_node || "-";
    if (handoff.successor_walltime_seconds > 0) {
        successorMeta += " · 时限 " + formatClusterBackendDuration(handoff.successor_walltime_seconds);
    }
    setText("clusterBackendHandoffSuccessorMeta", successorMeta);

    var expected = "尚未安排";
    if (state === "scheduled" && handoff.expected_at) {
        expected = "预计 " + formatClusterBackendDateTime(handoff.expected_at);
    } else if (state === "uncertain") {
        expected = "正在确认";
    } else if (completed && handoff.last_handoff_at) {
        expected = "已于 " + formatClusterBackendDateTime(handoff.last_handoff_at);
    } else if (state === "disabled") {
        expected = "未启用";
    } else if (state === "ready") {
        expected = "等待提交";
    } else if (state === "canceled") {
        expected = "已人工取消";
    } else if (state === "blocked" || state === "unverified") {
        expected = "时间不可确认";
    }
    setText("clusterBackendHandoffExpected", expected);
    setText("clusterBackendHandoffDependency", handoff.dependency ||
        (currentJob ? "afterany:" + currentJob : "-"));

    var detail = handoff.detail || "";
    if (state === "blocked") detail = "当前后端无法运行，原续接时间已失效。检测后可强制结束并重新启动。";
    else if (state === "unverified") detail = "尚未确认续接任务的当前状态，请检测后端。";
    if (!detail && state === "scheduled") detail = "当前 Job 结束后，续接后端将自动接管";
    else if (!detail && state === "canceled") detail = "本 Job 的自动续接已暂停，可手动重新提交";
    else if (!detail && state === "completed") detail = "运行 Job 与计时已切换到续接后端";
    else if (!detail && state === "disabled") detail = "当前后端未启用自动续接";
    else if (!detail && state === "ready" && handoff.manual_submission_supported) {
        detail = "可立即创建依赖当前 Job 的 afterany 续接任务";
    } else if (!detail && state === "ready") {
        detail = "当前 Agent 版本不支持立即提交，自动续接仍按既定阈值运行";
    } else if (!detail) detail = "启动并连接后端后可安排续接任务";
    setText("clusterBackendHandoffDetail", detail);

    var cancelButton = document.getElementById("clusterBackendCancelSuccessorBtn");
    var canCancel = allowed.indexOf("cancel_successor") >= 0 && !operation &&
        !S._clusterBackendRequestInFlight;
    if (cancelButton) {
        cancelButton.classList.toggle("d-none", !canCancel);
        cancelButton.disabled = !canCancel;
    }
    var button = document.getElementById("clusterBackendSuccessorBtn");
    if (!button) return;
    var canSubmit = allowed.indexOf("successor") >= 0 && !operation &&
        !S._clusterBackendRequestInFlight;
    button.disabled = !canSubmit;
    var buttonLabel = button.querySelector("span");
    if (buttonLabel) {
        if (state === "scheduled") buttonLabel.textContent = "续接任务已提交";
        else if (state === "uncertain") buttonLabel.textContent = "等待提交确认";
        else if (completed) buttonLabel.textContent = "立即提交下一续接任务";
        else buttonLabel.textContent = "立即提交续接任务";
    }
}

function updateClusterBackendSwitchAction() {
    var button = document.getElementById("clusterBackendSwitchBtn");
    if (!button || button.classList.contains("d-none")) return;
    var status = S.clusterConnection || {};
    var node = document.getElementById("clusterBackendNodeInput");
    var differentNode = node && node.value && node.value !== "auto" &&
        node.value !== String(status.compute_node || "");
    button.disabled = !differentNode || Boolean(status.operation) || S._clusterBackendRequestInFlight;
}

function renderClusterBackendLaunchOptions(status, preferences) {
    var catalog = Array.isArray(status.launch_options) ? status.launch_options : [];
    if (!catalog.length) return;
    var partition = document.getElementById("clusterBackendPartitionInput");
    replaceClusterBackendSelectOptions(
        partition,
        catalog.map(function(entry) {
            return {value: entry.partition, label: clusterBackendPartitionLabel(entry)};
        }),
        preferences.partition || "servicelow",
        "first"
    );
    updateClusterBackendDependentOptions(catalog, preferences.node, preferences.walltime);
}

function updateClusterBackendDependentOptions(catalog, preferredNode, preferredWalltime) {
    if (!Array.isArray(catalog) || !catalog.length) return;
    var partition = document.getElementById("clusterBackendPartitionInput");
    var selectedPartition = partition ? partition.value : "";
    var entry = catalog.find(function(item) { return item.partition === selectedPartition; });
    if (!entry) return;
    replaceClusterBackendSelectOptions(
        document.getElementById("clusterBackendNodeInput"),
        (entry.nodes || []).map(function(node) {
            return {value: node, label: node === "auto" ? "由 Slurm 自动选择" : node};
        }),
        preferredNode,
        "first"
    );
    var walltimes = Array.isArray(entry.walltimes) ? entry.walltimes : [];
    replaceClusterBackendSelectOptions(
        document.getElementById("clusterBackendWalltimeInput"),
        walltimes.map(function(walltime, index) {
            var label = formatClusterBackendWalltime(walltime);
            if (index === walltimes.length - 1) label += " · 推荐";
            return {value: walltime, label: label};
        }),
        preferredWalltime,
        "last"
    );
}

function replaceClusterBackendSelectOptions(select, options, preferred, fallback) {
    if (!select || !options.length) return;
    var values = options.map(function(option) { return option.value; });
    var selected = values.indexOf(preferred) >= 0 ? preferred :
        (fallback === "last" ? values[values.length - 1] : values[0]);
    select.replaceChildren();
    options.forEach(function(option) {
        var element = document.createElement("option");
        element.value = option.value;
        element.textContent = option.label;
        select.appendChild(element);
    });
    select.value = selected;
}

function clusterBackendPartitionLabel(entry) {
    var nodes = (Array.isArray(entry.nodes) ? entry.nodes : []).filter(function(node) {
        return node !== "auto";
    });
    var nodeLabel = nodes.length > 3 ? nodes[0] + "-" + nodes[nodes.length - 1] : nodes.join(", ");
    return entry.partition + " · " + nodeLabel + " · 最长" +
        formatClusterBackendWalltime(entry.max_walltime);
}

function formatClusterBackendWalltime(value) {
    var match = /^(\d+)-(\d{2}):(\d{2}):(\d{2})$/.exec(String(value || ""));
    if (!match) return String(value || "");
    var days = Number(match[1]);
    var hours = Number(match[2]);
    var minutes = Number(match[3]);
    var parts = [];
    if (days) parts.push(days + "天");
    if (hours) parts.push(hours + "小时");
    if (minutes) parts.push(minutes + "分");
    return parts.join("") || "不足1分钟";
}

function setClusterBackendAction(id, visible) {
    var button = document.getElementById(id);
    if (!button) return;
    button.classList.toggle("d-none", !visible);
    button.disabled = S._clusterBackendRequestInFlight;
}

function setClusterBackendManagerError(message) {
    setStatusBadge("warning", "bi-question-circle", "状态待确认");
    setText("clusterBackendState", "最新状态暂未确认");
    setText("clusterBackendReason", "刷新失败，作业可能仍在启动；下方为上次成功结果。" +
        (message || "无法读取集群后端状态"));
    var band = document.getElementById("clusterBackendStatusBand");
    if (band) band.dataset.state = "failed";
    var operationBox = document.getElementById("clusterBackendOperation");
    if (operationBox) operationBox.classList.add("d-none");
    document.querySelectorAll("#clusterBackendModal button:not(.btn-close)").forEach(function(button) {
        button.disabled = true;
    });
    var checkButton = document.getElementById("clusterBackendCheckBtn");
    if (checkButton) checkButton.disabled = S._clusterBackendRequestInFlight;
}

function clusterBackendPendingReason(reason) {
    var explanations = {
        Priority: "等待调度优先级",
        Resources: "等待满足调度资源条件",
        Dependency: "等待前序任务结束"
    };
    var text = String(reason || "等待 Slurm 调度");
    return "作业已提交，正在排队：" + (explanations[text] || text) +
        (explanations[text] ? "（" + text + "）" : "") + "。系统会继续等待并自动连接。";
}

function clusterBackendDefaultReason(state, jobId) {
    if (state === "offline") return jobId ? "已断开本地连接，后端状态待检测" : "尚未启动后端";
    if (state === "online") return "Agent 数据面已连接";
    if (state === "unconfigured") return "当前安装中没有可用的 Agent 发布包";
    return "正在更新集群后端状态";
}

function clusterBackendStateIcon(state) {
    if (state === "online") return "bi-check-circle-fill";
    if (state === "pending") return "bi-hourglass-split";
    if (["querying", "provisioning", "connecting", "switching"].indexOf(state) >= 0) {
        return "bi-arrow-repeat";
    }
    if (state === "degraded") return "bi-exclamation-triangle-fill";
    if (state === "failed") return "bi-x-octagon-fill";
    return "bi-wifi-off";
}

function formatClusterBackendDuration(value) {
    var seconds = Math.max(0, Math.floor(Number(value) || 0));
    var days = Math.floor(seconds / 86400);
    var hours = Math.floor((seconds % 86400) / 3600);
    var minutes = Math.floor((seconds % 3600) / 60);
    var parts = [];
    if (days) parts.push(days + "天");
    if (hours || days) parts.push(hours + "小时");
    parts.push(minutes + "分");
    return parts.join(" ");
}

function formatClusterBackendDateTime(value) {
    var timestamp = Number(value);
    if (!Number.isFinite(timestamp) || timestamp <= 0) return "-";
    return new Date(timestamp * 1000).toLocaleString("zh-CN", {
        month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit",
        hour12: false
    });
}

function runClusterBackendCommand(command) {
    if (S._clusterBackendRequestInFlight) return;
    var url = command === "cancel_successor" ?
        "/api/system/connection/successor/cancel" : "/api/system/connection/" + command;
    var body = null;
    if (command === "connect" || command === "switch") {
        body = {
            node: document.getElementById("clusterBackendNodeInput").value.trim(),
            partition: document.getElementById("clusterBackendPartitionInput").value.trim(),
            walltime: document.getElementById("clusterBackendWalltimeInput").value.trim(),
            auto_renew: document.getElementById("clusterBackendAutoRenew").checked
        };
        if (!body.node || !body.partition || !/^\d+-\d{2}:\d{2}:\d{2}$/.test(body.walltime)) {
            showToast("请选择计算节点、Slurm 分区和运行时限");
            return;
        }
        if (command === "switch") {
            var switchingJobId = S.clusterConnection && S.clusterConnection.job_id;
            var oldNode = S.clusterConnection && S.clusterConnection.compute_node;
            if (!switchingJobId || body.node === "auto" || body.node === oldNode) {
                showToast("请选择不同的明确计算节点作为切换目标");
                return;
            }
            if (!confirm(
                "确认将 Agent Job " + switchingJobId + " 从 " + oldNode + " 切换到 " +
                body.partition + "/" + body.node + "（" +
                formatClusterBackendWalltime(body.walltime) +
                "）？系统会先等待新 Job 获得资源，再暂停旧后端并完成历史落盘。"
            )) return;
            body.expected_job_id = String(switchingJobId);
        } else {
            S._clusterBackendConfigDirty = false;
        }
    } else if (command === "force-stop") {
        var forceJobId = S.clusterConnection && S.clusterConnection.job_id;
        var forceSuccessor = S.clusterConnection && S.clusterConnection.successor_job_id;
        if (!forceJobId || !confirm(
            "确认强制结束后端 Job " + forceJobId +
            (forceSuccessor ? " 及已记录的续接任务 " + forceSuccessor : "") + "？\n\n" +
            "系统会通过 Slurm 结束这些作业，确认结束后可重新选择节点启动。" +
            "本地已保存的历史不会删除，尚未同步的数据可能缺失。"
        )) return;
        body = {confirm_job_id: String(forceJobId)};
    } else if (command === "stop") {
        var jobId = S.clusterConnection && S.clusterConnection.job_id;
        if (!jobId || !confirm("确认停止集群后端并取消 Agent Job " + jobId + "？")) return;
        body = {confirm_job_id: String(jobId)};
    } else if (command === "successor") {
        var currentJobId = S.clusterConnection && S.clusterConnection.job_id;
        if (!currentJobId || !confirm(
            "确认立即提交依赖 Agent Job " + currentJobId + " 的续接任务？"
        )) return;
        body = {expected_job_id: String(currentJobId)};
    } else if (command === "cancel_successor") {
        var currentId = S.clusterConnection && S.clusterConnection.job_id;
        var successorId = S.clusterConnection && S.clusterConnection.successor_job_id;
        if (!currentId || !successorId || !confirm(
            "确认取消 Agent Job " + currentId + " 的续接任务 " + successorId + "？" +
            "当前后端会继续运行，自动续接将暂停，直到你再次手动提交。"
        )) return;
        body = {
            expected_job_id: String(currentId),
            expected_successor_job_id: String(successorId)
        };
    }
    S._clusterBackendRequestInFlight = true;
    document.querySelectorAll("#clusterBackendModal button:not(.btn-close)").forEach(function(button) {
        button.disabled = true;
    });
    var options = {method: "POST", headers: {"Content-Type": "application/json"}};
    if (body) options.body = JSON.stringify(body);
    fetch(url, options)
        .then(function(response) {
            return response.json().then(function(payload) {
                if (!response.ok) throw new Error(payload.error || "集群后端操作失败");
                return payload;
            });
        })
        .then(function(status) {
            S._clusterBackendStatusError = "";
            S._clusterBackendStatusReceivedAt = Date.now() / 1000;
            S.clusterConnection = status;
            renderClusterBackendManager(status);
            updateConnectionBadge(S.data || {});
        })
        .catch(function(error) { showToast(error.message || String(error)); })
        .finally(function() {
            S._clusterBackendRequestInFlight = false;
            loadClusterBackendStatus();
        });
}

function formatBacklogBytes(value) {
    var bytes = Number(value) || 0;
    if (bytes >= 1073741824) return (bytes / 1073741824).toFixed(2) + " GiB";
    if (bytes >= 1048576) return (bytes / 1048576).toFixed(2) + " MiB";
    if (bytes >= 1024) return (bytes / 1024).toFixed(1) + " KiB";
    return bytes + " B";
}

function formatBacklogTime(value) {
    var nanoseconds = Number(value);
    if (!isFinite(nanoseconds) || nanoseconds <= 0) return "-";
    return new Date(nanoseconds / 1000000).toLocaleString();
}

function loadBacklogDecision(showModal) {
    if (S._backlogFetchInFlight) return;
    S._backlogFetchInFlight = true;
    fetch("/api/sync/backlog")
        .then(function(response) { return response.json().then(function(body) {
            return {ok: response.ok, body: body};
        }); })
        .then(function(result) {
            if (!result.ok) throw new Error(result.body.error || "无法读取积压状态");
            if (!result.body.pending) {
                S._backlogDecision = null;
                return;
            }
            S._backlogDecision = result.body;
            document.getElementById("backlogCounts").textContent =
                result.body.pending_records + " / " + result.body.pending_batches;
            document.getElementById("backlogBytes").textContent =
                formatBacklogBytes(result.body.pending_bytes);
            document.getElementById("backlogRange").textContent =
                result.body.first_sequence + " – " + result.body.last_sequence;
            document.getElementById("backlogTimes").textContent =
                formatBacklogTime(result.body.first_occurred_at_ns) + " – " +
                formatBacklogTime(result.body.last_occurred_at_ns);
            document.getElementById("backlogProtection").textContent =
                (result.body.node_local_protected ? "受保护" : "未完全保护") +
                " · 可用 " + formatBacklogBytes(result.body.node_local_free_bytes);
            document.getElementById("backlogEstimate").textContent =
                "约 " + Number(result.body.estimated_replay_seconds || 0).toFixed(1) + " 秒";
            var rollbackRecovery = result.body.recovery &&
                result.body.recovery.kind === "local_rollback";
            var recoveryNotice = document.getElementById("backlogRecoveryNotice");
            if (recoveryNotice) {
                recoveryNotice.textContent = rollbackRecovery
                    ? "提示：本地较早历史（Sequence " +
                        result.body.recovery.first_missing_sequence + " – " +
                        result.body.recovery.last_missing_sequence +
                        "）已缺失；本次将保留并恢复 Agent 当前仍保留的全部积压数据。"
                    : "";
                recoveryNotice.classList.toggle("d-none", !rollbackRecovery);
            }
            var replayButton = document.getElementById("btnBacklogReplay");
            if (replayButton) {
                replayButton.innerHTML = rollbackRecovery
                    ? '<i class="bi bi-arrow-repeat me-1"></i>保留现有数据并恢复'
                    : '<i class="bi bi-arrow-repeat me-1"></i>顺序回写';
            }
            var discardButton = document.getElementById("btnBacklogDiscard");
            if (discardButton) {
                discardButton.style.display = rollbackRecovery ? "none" : "";
            }
            document.getElementById("backlogActionError").classList.add("d-none");
            if (showModal && S._backlogModalShownFor !== result.body.decision_id) {
                S._backlogModalShownFor = result.body.decision_id;
                bootstrap.Modal.getOrCreateInstance(
                    document.getElementById("backlogDecisionModal")
                ).show();
            }
        })
        .catch(function(error) {
            console.error("[backlog]", error);
        })
        .finally(function() {
            S._backlogFetchInFlight = false;
        });
}

function setBacklogButtonsDisabled(disabled) {
    ["btnBacklogReplay", "btnBacklogDiscard"].forEach(function(id) {
        var button = document.getElementById(id);
        if (button) button.disabled = disabled;
    });
}

function runBacklogAction(path, body) {
    var errorElement = document.getElementById("backlogActionError");
    setBacklogButtonsDisabled(true);
    errorElement.classList.add("d-none");
    return fetch(path, {
        method: "POST",
        headers: {"Content-Type": "application/json"},
        body: JSON.stringify(body)
    })
    .then(function(response) {
        return response.json().then(function(payload) {
            if (!response.ok) throw new Error(payload.error || "操作失败");
            return payload;
        });
    })
    .then(function(payload) {
        bootstrap.Modal.getOrCreateInstance(
            document.getElementById("backlogDecisionModal")
        ).hide();
        S._backlogDecision = null;
        showToast(payload.status === "discarded" ? "缺口已持久化" : "正在顺序回写历史");
        return payload;
    })
    .catch(function(error) {
        errorElement.textContent = error.message;
        errorElement.classList.remove("d-none");
        loadBacklogDecision(false);
    })
    .finally(function() {
        setBacklogButtonsDisabled(false);
    });
}

function replayBacklog() {
    if (!S._backlogDecision) return;
    var recovery = S._backlogDecision.recovery;
    var rollbackRecovery = recovery && recovery.kind === "local_rollback";
    if (rollbackRecovery && !confirm(
        "本地较早历史已缺失。确认保留当前全部积压并继续恢复吗？"
    )) return;
    var body = {decision_id: S._backlogDecision.decision_id};
    if (rollbackRecovery) body.confirm_missing = true;
    runBacklogAction("/api/sync/backlog/replay", body);
}

function discardBacklog() {
    if (!S._backlogDecision) return;
    if (!confirm("确认丢弃这段离线历史并永久记录缺口？该段数据之后不可恢复。")) return;
    runBacklogAction("/api/sync/backlog/discard", {
        decision_id: S._backlogDecision.decision_id,
        confirm: true
    });
}
function setRefresh(v) {
    var val = parseInt(v);
    if (S.ws && S.ws.readyState === 1) S.ws.send(JSON.stringify({type:"set_interval", value:val}));
    if (S.pollTimer) clearInterval(S.pollTimer);
    S.pollTimer = setInterval(function() { if (!S.wsConnected || !S.wsPushEnabled) fetchSnapshot(); }, val * 1000);
}
function manualRefresh() {
    if (S.activeTab === "usage") {
        DashboardUsage.refresh();
        return;
    }
    if (S.activeTab === "loginnode") {
        manualRefreshLoginNode();
        return;
    }
    fetchSnapshot();
}

/* ── 低功耗模式切换 ── */
function togglePowerMode() {
    var isLow = document.body.classList.toggle("low-power");
    var btn = document.getElementById("btnPowerMode");
    if (btn) {
        btn.title = isLow ? "当前：低功耗模式（点击切换回高性能）" : "切换低功耗模式（减少GPU占用）";
    }
    try { localStorage.setItem("powerMode", isLow ? "low" : "high"); } catch(e) {}
}
/* 启动时恢复低功耗模式设置 */
(function() {
    try {
        if (localStorage.getItem("powerMode") === "low") {
            document.body.classList.add("low-power");
            var btn = document.getElementById("btnPowerMode");
            if (btn) btn.title = "当前：低功耗模式（点击切换回高性能）";
        }
    } catch(e) {}
})();

/* ── Server Controls ── */
function togglePause() {
    var isPaused = S.data && S.data._server_paused;
    fetch("/api/server/" + (isPaused ? "resume" : "pause"), {method:"POST"}).then(function(r) { return r.json(); }).then(function(d) {
        var btn = document.getElementById("btnPause");
        if (d.status === "paused") { btn.innerHTML = '<i class="bi bi-play-fill"></i>'; btn.className = "btn btn-warning btn-sm"; }
        else { btn.innerHTML = '<i class="bi bi-pause-fill"></i>'; btn.className = "btn btn-outline-warning btn-sm"; }
    });
}
function stopServer() {
    if (!confirm("确定停止服务器？")) return;
    fetch("/api/server/stop", {method:"POST"});
}

/* ── UI Update ── */
function updateUI() {
    if (!S.data) return;
    try { updateSummary(); } catch(e) { console.error("[updateSummary]", e); }
    if (S.data._server_paused) {
        var btn = document.getElementById("btnPause");
        if (btn) { btn.innerHTML = '<i class="bi bi-play-fill"></i>'; btn.className = "btn btn-warning btn-sm"; }
    }
    try {
        if (S.activeTab === "cluster") renderCluster();
        else if (S.activeTab === "jobs") renderJobs(false);
    } catch(e) { console.error("[renderTab]", e); }
    // 自动刷新打开的图表（节点详情/任务详情）—— 独立 try-catch 确保始终执行
    try { autoRefreshCharts(); } catch(e) { console.error("[autoRefreshCharts]", e); }
}
function updateSummary() {
    var s = S.data.summary; if (!s) return;
    var cpuPct = s.total_cpus > 0 ? Math.round(s.alloc_cpus / s.total_cpus * 100) : 0;
    var memPct = s.total_mem_gb > 0 ? Math.round(s.used_mem_gb / s.total_mem_gb * 100) : 0;
    setBar("sCpuBar", cpuPct, s.alloc_cpus + "/" + s.total_cpus + " (" + cpuPct + "%)");
    setBar("sMemBar", memPct, s.used_mem_gb.toFixed(0) + "/" + s.total_mem_gb.toFixed(0) + "G (" + memPct + "%)");
    var collectEl = document.getElementById("sCollect");
    var collectMs = Number(S.data._collect_time_ms);
    if (collectEl) {
        collectEl.textContent = Number.isFinite(collectMs) ? Math.round(collectMs) + "ms" : "-";
        collectEl.title = Number.isFinite(collectMs) ?
            "Agent 最近一次 Slurm 与节点探针真实采集耗时" :
            "等待 Agent 上报采集耗时";
    }
    /* 更新任务过滤按钮上的计数 */
    var jobs = S.data.jobs || [];
    var nRun = 0, nPend = 0, nFin = 0;
    var finStates = ["COMPLETED","TIMEOUT","CANCELLED","FAILED","PREEMPTED"];
    jobs.forEach(function(j) {
        if (j.state === "RUNNING") nRun++;
        else if (j.state === "PENDING") nPend++;
        else if (finStates.indexOf(j.state) >= 0) nFin++;
    });
    setText("cntAll", jobs.length);
    setText("cntRunning", nRun);
    setText("cntPending", nPend);
    setText("cntFinished", nFin || "");
}
function setText(id, v) { var el = document.getElementById(id); if (el) el.textContent = v; }
function hasLiveMetrics(item) { return item && item.metrics_available !== false && item.stale !== true; }
function nodeCpuLabel(n) {
    return n.cpus_alloc + "/" + n.cpus_total + (hasLiveMetrics(n) ? " (实际" + n.cpu_percent.toFixed(1) + "%)" : " (占用率不可用)");
}
function nodeMemoryLabel(n, digits) {
    return (hasLiveMetrics(n) ? n.mem_used_gb.toFixed(digits) : "--") + "/" + n.mem_total_gb.toFixed(digits);
}
function setBar(id, pct, label) {
    var el = document.getElementById(id); if (!el) return;
    el.style.width = pct + "%"; el.textContent = label;
}

/* ── 自动刷新打开的图表（无闪烁，增量追加） ── */
function autoRefreshCharts() {
    if (S._chartHistoryNeedsRefresh) {
        S._chartHistoryNeedsRefresh = false;
        refreshOpenChartHistory();
    }
    // 增量追加新数据点到节点图表（节点详情面板打开时）
    if (S.activeTab === "cluster") {
        Object.keys(S.nodePanels).forEach(function(part) {
            var panel = S.nodePanels[part];
            if (!panel.loading && ChartHistory.needsReload(panel.updatedAt, Date.now(), S.refreshInterval || 10)) {
                loadNodeChart(panel.name, part);
            }
            if (panel.data) appendNodeChartPoint(part);
            else if (!panel.loading) loadNodeChart(panel.name, part);
        });
    }
    // 增量追加新数据点到任务图表（任务模态框打开时）
    var jobModal = document.getElementById("jobModal");
    // 自动刷新日志输出（运行中任务，模态框打开时，限制频率：每5秒一次）
    if (S.currentJobId && jobModal && jobModal.classList.contains("show") && !S._jobIsFinished) {
        var now = Date.now();
        if (!S._lastLogRefresh || now - S._lastLogRefresh > 5000) {
            S._lastLogRefresh = now;
            try { loadJobLog(null, true); } catch(e) { console.error("[autoRefreshLog]", e); }
        }
    }
    if (S.currentJobId && jobModal && jobModal.classList.contains("show") && !S._jobIsFinished) {
        if (!S._jobHistoryLoading && ChartHistory.needsReload(S._jobChartUpdatedAt, Date.now(), S.refreshInterval || 10)) reloadJobChartHistory();
        // 如果 _jobModalChartData 为 null（初始加载中），尝试从 WS 数据直接初始化
        if (!S._jobModalChartData) {
            S._jobModalChartData = [];
        }
        try { appendJobChartPoint(); } catch(e) { console.error("[appendJobChartPoint]", e); }
    }
}

function reloadJobChartHistory() {
    if (!S.currentJobId) return;
    var request = beginLatestRequest("jobHistory");
    var since = S._jobFullHistory ? 0 : Date.now()/1000 - S.historyDuration;
    S._jobHistoryLoading = true;
    S._jobChartUpdatedAt = Date.now();
    requestJobHistory(S.currentJobId, since, S._jobModalNumCpus, request).catch(function(error) {
        if (!(error && error.name === "AbortError")) console.warn("job history refresh:", error);
    }).finally(function() {
        if (isLatestRequest("jobHistory", request)) S._jobHistoryLoading = false;
    });
}

function refreshOpenChartHistory() {
    if (S.activeTab === "cluster") reloadNodeCharts();
    var modal = document.getElementById("jobModal");
    if (S.currentJobId && modal && modal.classList.contains("show")) reloadJobChartHistory();
}

/* 从 WebSocket 推送的数据中提取最新点，追加到节点图表缓存 */
function appendNodeChartPoint(part) {
    var panel = S.nodePanels[part];
    if (!panel || !S.data || !panel.data) return;
    var node = null;
    for (var i = 0; i < S.data.nodes.length; i++) {
        if (S.data.nodes[i].name === panel.name) { node = S.data.nodes[i]; break; }
    }
    if (!node) return;
    var since = Date.now()/1000 - S.historyDuration;
    var t = hasLiveMetrics(node) && node.sampled_at > 0 ? node.sampled_at : S.data.timestamp;
    // 追加节点数据点
    panel.data = ChartHistory.merge(panel.data, [{
        t: t, cpu: node.cpu_percent,
        mem_used: node.mem_used_gb, mem_total: node.mem_total_gb, _gap: !hasLiveMetrics(node)
    }], since);
    // 追加任务数据点（显示任务曲线时）
    if (S.showJobCurves && node.jobs && S.data.jobs) {
        node.jobs.forEach(function(jid) {
            var job = null;
            for (var k = 0; k < S.data.jobs.length; k++) {
                if (S.data.jobs[k].job_id === jid) { job = S.data.jobs[k]; break; }
            }
            if (job && job.state === "RUNNING" && (job.num_nodes || 1) <= 1) {
                if (!panel.jobs[jid]) panel.jobs[jid] = [];
                panel.jobs[jid] = ChartHistory.merge(panel.jobs[jid], [{
                    t: hasLiveMetrics(job) && job.sampled_at > 0 ? job.sampled_at : S.data.timestamp,
                    cpu: job.cpu_percent, mem: job.mem_used_gb, num_cpus: job.num_cpus, _gap: !hasLiveMetrics(job)
                }], since);
            }
        });
    }
    // 裁剪超出时间窗口的旧数据
    for (var jid in panel.jobs) {
        panel.jobs[jid] = ChartHistory.merge(panel.jobs[jid], [], since);
        if (!panel.jobs[jid].length) delete panel.jobs[jid];
    }
    // 组装任务历史格式
    var jobHistories = [];
    if (S.showJobCurves) {
        for (var jid2 in panel.jobs) {
            if (panel.jobs[jid2].length > 0) {
                jobHistories.push({jid: jid2, data: panel.jobs[jid2]});
            }
        }
    }
    drawNodeChart(panel.data, jobHistories, true, part);
}

/* 从 WebSocket 推送的数据中提取最新点，追加到任务图表缓存 */
function appendJobChartPoint() {
    if (!S.currentJobId || !S.data) return;
    if (!S._jobModalChartData) S._jobModalChartData = [];
    var j = null;
    if (S.data.jobs) {
        for (var i = 0; i < S.data.jobs.length; i++) {
            if (String(S.data.jobs[i].job_id) === String(S.currentJobId)) { j = S.data.jobs[i]; break; }
        }
    }
    if (!j) return;
    if (["COMPLETED", "TIMEOUT", "CANCELLED", "FAILED", "PREEMPTED"].indexOf(j.state) >= 0 ||
            j.control_reason === "terminal_state") {
        S._jobIsFinished = true;
        S._jobFullHistory = true;
        var fullHistoryButton = document.getElementById("btnFullHistory");
        if (fullHistoryButton) fullHistoryButton.classList.add("active");
        renderJobDetailInfo(j);
        refreshJobStopControls();
        reloadJobChartHistory();
        return;
    }
    var t = hasLiveMetrics(j) && j.sampled_at > 0 ? j.sampled_at : S.data.timestamp;
    if (!t) return;
    var since = S._jobFullHistory ? 0 : Date.now()/1000 - S.historyDuration;
    S._jobModalChartData = ChartHistory.merge(S._jobModalChartData, [{
        t: t, cpu: j.cpu_percent, mem: j.mem_used_gb, _gap: !hasLiveMetrics(j),
        mem_rss: j.mem_rss_gb, mem_file_cache: j.mem_file_cache_gb,
        num_cpus: j.num_cpus,
        gpu: j.gpu_util_percent || 0,
        gpu_mem: j.gpu_mem_used_gb || 0,
        gpu_mem_total: j.gpu_mem_total_gb || 0,
        gpu_count: j.gpu_count || 0
    }], since);
    drawJobCharts(S._jobModalChartData, S._jobModalNumCpus, true);
    // 同时更新任务信息文本
    var info1 = document.getElementById("jobDetailInfo");
    if (info1) {
        info1.innerHTML =
            '<table class="table table-sm"><tbody>' +
            '<tr><td>用户</td><td>' + j.user + '</td></tr>' +
            '<tr><td>状态</td><td>' + j.state + '</td></tr>' +
            '<tr><td>分区</td><td>' + formatJobPartition(j) + '</td></tr>' +
            '<tr><td>节点</td><td>' + j.nodes + '</td></tr>' +
            '<tr><td>CPU(申请)</td><td>' + j.num_cpus + '核</td></tr>' +
            '<tr><td>内存(申请)</td><td>' + (j.mem_limit_gb > 0 ? j.mem_limit_gb + ' GB' : '未提供') + '</td></tr>' +
            '<tr><td>实时采样</td><td>' + (hasLiveMetrics(j) ? '可用' : '不可用，未记录占用率') + '</td></tr>' +
            '<tr><td>GPU</td><td>' + formatGpuSummary(j) + '</td></tr>' +
            '<tr><td>运行时间</td><td>' + j.time_used + '</td></tr>' +
            '</tbody></table>';
    }
}

/* ===== CLUSTER VIEW ===== */
function partitionFamily(name) {
    return String(name || "").replace(/(?:high|low)$/i, "");
}

function groupPartitions(parts, nodeMap) {
    var groups = {};
    parts.forEach(function(p) {
        var family = partitionFamily(p.name);
        if (!groups[family]) groups[family] = {name: family, node_list: [], limits: []};
        var group = groups[family];
        (p.node_list || []).forEach(function(name) {
            if (nodeMap[name] && group.node_list.indexOf(name) < 0) group.node_list.push(name);
        });
        group.limits.push(p.name + ": " + p.timelimit);
    });
    return Object.values(groups).sort(function(a, b) {
        return a.name.localeCompare(b.name);
    }).map(function(group) {
        group.cpus_total = 0; group.cpus_alloc = 0; group.nodes_alloc = 0;
        group.nodes_total = group.node_list.length;
        group.node_list.forEach(function(name) {
            var n = nodeMap[name];
            group.cpus_total += n.cpus_total || 0;
            group.cpus_alloc += n.cpus_alloc || 0;
            if (n.cpus_alloc > 0) group.nodes_alloc++;
        });
        return group;
    });
}

// Measure every host before resizing any chart, avoiding read/write layout thrash.
// A drawer can also change a sibling's width when its scrollbar appears.
function resizeChangedCharts() {
    var changed = [];
    Object.values(S.charts).forEach(function(chart) {
        if (!chart || chart.isDisposed()) return;
        var host = chart.getDom();
        if (!host || !host.clientWidth || !host.clientHeight) return;
        var style = window.getComputedStyle(host);
        var width = host.clientWidth - (parseFloat(style.paddingLeft) || 0) - (parseFloat(style.paddingRight) || 0);
        var height = host.clientHeight - (parseFloat(style.paddingTop) || 0) - (parseFloat(style.paddingBottom) || 0);
        if (Math.round(chart.getWidth()) !== Math.round(width) || Math.round(chart.getHeight()) !== Math.round(height)) changed.push(chart);
    });
    changed.forEach(function(chart) { chart.resize(); });
}

// Animate actual layout height; reversal starts at the current painted height.
function setDrawerOpen(el, open, immediate, done) {
    if (!el) return;
    var height = el.getBoundingClientRect().height;
    if (el._drawerAnimation) el._drawerAnimation.cancel();
    el.dataset.open = String(open);
    el.inert = !open;
    el.style.height = "auto";
    var target = open ? el.scrollHeight : 0;
    var finish = function() {
        el.style.height = open ? "auto" : "0px";
        el._drawerAnimation = null;
        if (done) done();
        resizeChangedCharts();
    };
    if (immediate || window.matchMedia("(prefers-reduced-motion: reduce)").matches) {
        finish(); return;
    }
    el.style.height = height + "px";
    var animation = el.animate([{height: height + "px"}, {height: target + "px"}], {
        duration: 320, easing: "cubic-bezier(.22,.7,.2,1)", fill: "both"
    });
    el._drawerAnimation = animation;
    animation.onfinish = function() { animation.cancel(); finish(); };
}

function renderCluster() {
    var d = S.data; if (!d) return;
    var parts = d.partitions || [];
    var nodeMap = {}; (d.nodes || []).forEach(function(n) { nodeMap[n.name] = n; });
    var jobMap = {}; (d.jobs || []).forEach(function(j) { jobMap[j.job_id] = j; });
    // 前端节点可见性过滤（确保 show=false 的节点不显示）
    var nv = S._nodeVisibility || {};
    if (Object.keys(nv).length > 0) {
        var filteredNodeMap = {};
        Object.keys(nodeMap).forEach(function(name) {
            if (nv[name] && nv[name].show === false) return;
            filteredNodeMap[name] = nodeMap[name];
        });
        nodeMap = filteredNodeMap;
        parts = parts.map(function(p) {
            return Object.assign({}, p, {
                node_list: (p.node_list || []).filter(function(n) {
                    return !(nv[n] && nv[n].show === false);
                })
            });
        }).filter(function(p) { return (p.node_list || []).length > 0; });
    }
    parts = groupPartitions(parts, nodeMap);
    S._clusterFamilies = parts;
    var key = parts.map(function(p) { return p.name + ":" + (p.node_list||[]).join(","); }).join("|");
    if (!S._clusterRendered || key !== S._lastPartKey) {
        buildClusterDOM(parts, nodeMap, jobMap);
        S._clusterRendered = true;
        S._lastPartKey = key;
    } else {
        updateClusterDOM(parts, nodeMap, jobMap);
    }
}

function buildClusterDOM(parts, nodeMap, jobMap) {
    var html = "";
    parts.forEach(function(p) {
        var cpuPct = p.cpus_total > 0 ? (p.cpus_alloc / p.cpus_total * 100) : 0;
        var nodeRatio = p.nodes_total > 0 ? (p.nodes_alloc / p.nodes_total * 100) : 0;
        var isExpanded = S.expandedPartitions[p.name] !== false;
        html += '<div class="card mb-2 partition-card" data-part="' + p.name + '">';
        html += '<div class="card-header py-1 d-flex justify-content-between align-items-center" style="cursor:pointer" onclick="togglePartition(\'' + p.name + '\')">';
        html += '<div><i class="bi ' + (isExpanded ? 'bi-chevron-down' : 'bi-chevron-right') + ' me-1" id="icon_part_' + p.name + '"></i><strong>' + p.name + '</strong>';
        html += ' <small class="text-muted ms-2" title="' + esc(p.limits.join(" / ")) + '">high / low</small>';
        html += ' <small class="part-node-count text-muted ms-2">' + p.nodes_alloc + '/' + p.nodes_total + ' nodes</small></div>';
        html += '<div class="d-flex gap-2 align-items-center">';
        html += '<small class="part-cpu-count text-muted">CPU ' + p.cpus_alloc + '/' + p.cpus_total + '</small>';
        html += '<div class="part-bar-outer">';
        html += '<div class="part-bar-blue" style="width:' + nodeRatio.toFixed(1) + '%"></div>';
        html += '<div class="part-bar-red" style="width:' + cpuPct.toFixed(1) + '%"></div>';
        html += '<span class="part-bar-label">' + nodeRatio.toFixed(0) + '%N / ' + cpuPct.toFixed(0) + '%C</span>';
        html += '</div></div></div>';
        html += '<div class="cluster-drawer" data-open="' + isExpanded + '" style="height:' + (isExpanded ? 'auto' : '0px') + '" id="part_' + p.name + '"' + (isExpanded ? '' : ' inert') + '>';
        html += '<div class="card-body p-2">';
        html += '<div class="node-grid">';
        var pnodes = p.node_list || []; var seen = {};
        pnodes.forEach(function(nname) {
            var n = nodeMap[nname]; if (!n || seen[nname]) return; seen[nname] = true;
            html += buildNodeCard(n, jobMap, p.name);
        });
        html += '</div>';
        html += '<div class="node-detail-inline cluster-drawer" data-open="false" style="height:0px" id="nodeDetail_' + p.name + '"></div>';
        html += '</div></div></div>';
    });
    // 保留 summaryRow，只替换分区内容
    var clusterDiv = document.getElementById("clusterView");
    var summaryEl = document.getElementById("summaryRow");
    // 移除旧的分区卡片（保留 summaryRow）
    Object.keys(S.nodePanels).forEach(function(part) { disposeChart("nodeChart_" + part); });
    var oldCards = clusterDiv.querySelectorAll(".partition-card");
    oldCards.forEach(function(el) { el.remove(); });
    var oldDetails = clusterDiv.querySelectorAll(".node-detail-inline");
    oldDetails.forEach(function(el) { el.remove(); });
    // 添加新的分区卡片
    var temp = document.createElement("div");
    temp.innerHTML = html;
    while (temp.firstChild) {
        clusterDiv.appendChild(temp.firstChild);
    }
    Object.keys(S.nodePanels).forEach(function(part) {
        var panel = S.nodePanels[part];
        var family = parts.find(function(p) { return p.name === part; });
        if (family && family.node_list.indexOf(panel.name) >= 0) showNodeDetailInline(nodeMap[panel.name], part, true);
        else closeNodeDetail(part, true);
    });
}

function buildNodeCard(n, jobMap, part) {
    var stCls = "secondary";
    if (n.state.indexOf("idle") >= 0) stCls = "success";
    else if (n.state.indexOf("mix") >= 0) stCls = "warning";
    else if (n.state.indexOf("alloc") >= 0) stCls = "primary";
    else if (n.state.indexOf("down") >= 0) stCls = "danger";
    var cpuAlloc = n.cpus_total > 0 ? (n.cpus_alloc / n.cpus_total * 100) : 0;
    var cpuReal = hasLiveMetrics(n) ? Math.min(n.cpu_percent, 100) : 0;
    var memUse = hasLiveMetrics(n) && n.mem_total_gb > 0 ? (n.mem_used_gb / n.mem_total_gb * 100) : 0;
    var sel = S.nodePanels[part] && S.nodePanels[part].name === n.name ? " node-card-selected" : "";
    var h = '<div class="node-card' + sel + ' border-' + stCls + '" data-node="' + n.name + '" onclick="selectNode(\'' + n.name + '\',\'' + part + '\')">';
    h += '<div class="nc-name">' + n.name + '</div>';
    h += '<div class="nc-bar" title="CPU: alloc=' + cpuAlloc.toFixed(0) + '% real=' + cpuReal.toFixed(0) + '%">';
    h += '<div class="nc-bar-fill nc-blue" style="width:' + cpuAlloc.toFixed(1) + '%"></div>';
    h += '<div class="nc-bar-fill nc-red" style="width:' + cpuReal.toFixed(1) + '%"></div>';
    h += '<span class="nc-bar-text">C ' + n.cpus_alloc + '/' + n.cpus_total + '</span>';
    h += '</div>';
    h += '<div class="nc-bar" title="RAM: ' + memUse.toFixed(0) + '%">';
    h += '<div class="nc-bar-fill nc-cyan" style="width:' + memUse.toFixed(1) + '%"></div>';
    h += '<span class="nc-bar-text">M ' + nodeMemoryLabel(n, 0) + 'G</span>';
    h += '</div>';
    var jobTxt = '';
    if (n.jobs && n.jobs.length > 0 && jobMap) {
        var names = n.jobs.map(function(jid) { var j = jobMap[jid]; return j ? j.name.slice(0, 12) : jid; });
        jobTxt = '<div class="nc-jobs">' + esc(names.join(", ")) + '</div>';
    }
    /* 显示最近在该节点上结束的任务（灰色标注） */
    var finishedTxt = '';
    if (jobMap) {
        var finishedNames = [];
        Object.keys(jobMap).forEach(function(jid) {
            var fj = jobMap[jid];
            if (fj.state !== "RUNNING" && fj.state !== "PENDING" && fj.nodes && fj.nodes.indexOf(n.name) >= 0) {
                finishedNames.push(fj.name.slice(0, 12));
            }
        });
        if (finishedNames.length > 0) {
            finishedTxt = '<div class="nc-jobs text-muted" style="opacity:0.6;font-style:italic" title="最近结束的任务">' + esc(finishedNames.join(", ")) + ' ✓</div>';
        }
    }
    h += jobTxt + finishedTxt;
    h += '<span class="badge bg-' + stCls + ' nc-state">' + n.state + '</span>';
    h += '</div>';
    return h;
}

function updateClusterDOM(parts, nodeMap, jobMap) {
    var cv = document.getElementById("clusterView");
    parts.forEach(function(p) {
        var pcard = cv.querySelector('[data-part="' + p.name + '"]');
        if (!pcard) return;
        var cpuPct = p.cpus_total > 0 ? (p.cpus_alloc / p.cpus_total * 100) : 0;
        var nodeRatio = p.nodes_total > 0 ? (p.nodes_alloc / p.nodes_total * 100) : 0;
        var nc = pcard.querySelector(".part-node-count");
        if (nc) nc.textContent = p.nodes_alloc + "/" + p.nodes_total + " nodes";
        var cc = pcard.querySelector(".part-cpu-count");
        if (cc) cc.textContent = "CPU " + p.cpus_alloc + "/" + p.cpus_total;
        var bb = pcard.querySelector(".part-bar-blue");
        if (bb) bb.style.width = nodeRatio.toFixed(1) + "%";
        var rb = pcard.querySelector(".part-bar-red");
        if (rb) rb.style.width = cpuPct.toFixed(1) + "%";
        var lb = pcard.querySelector(".part-bar-label");
        if (lb) lb.textContent = nodeRatio.toFixed(0) + "%N / " + cpuPct.toFixed(0) + "%C";
        (p.node_list || []).forEach(function(nname) {
            var n = nodeMap[nname]; if (!n) return;
            var card = pcard.querySelector('[data-node="' + nname + '"]');
            if (!card) return;
            var stCls = "secondary";
            if (n.state.indexOf("idle") >= 0) stCls = "success";
            else if (n.state.indexOf("mix") >= 0) stCls = "warning";
            else if (n.state.indexOf("alloc") >= 0) stCls = "primary";
            else if (n.state.indexOf("down") >= 0) stCls = "danger";
            var badge = card.querySelector(".nc-state");
            if (badge) { badge.className = "badge bg-" + stCls + " nc-state"; badge.textContent = n.state; }
            card.className = card.className.replace(/border-\w+/g, "border-" + stCls);
            var cpuAlloc = n.cpus_total > 0 ? (n.cpus_alloc / n.cpus_total * 100) : 0;
            var cpuReal = hasLiveMetrics(n) ? Math.min(n.cpu_percent, 100) : 0;
            var memUse = hasLiveMetrics(n) && n.mem_total_gb > 0 ? (n.mem_used_gb / n.mem_total_gb * 100) : 0;
            var bars = card.querySelectorAll(".nc-bar");
            if (bars[0]) {
                var b1 = bars[0].querySelector(".nc-blue"); if (b1) b1.style.width = cpuAlloc.toFixed(1) + "%";
                var b2 = bars[0].querySelector(".nc-red"); if (b2) b2.style.width = cpuReal.toFixed(1) + "%";
                var t1 = bars[0].querySelector(".nc-bar-text"); if (t1) t1.textContent = "C " + n.cpus_alloc + "/" + n.cpus_total;
                bars[0].title = "CPU: alloc=" + cpuAlloc.toFixed(0) + "% real=" + cpuReal.toFixed(0) + "%";
            }
            if (bars[1]) {
                var b3 = bars[1].querySelector(".nc-cyan"); if (b3) b3.style.width = memUse.toFixed(1) + "%";
                var t2 = bars[1].querySelector(".nc-bar-text"); if (t2) t2.textContent = "M " + nodeMemoryLabel(n, 0) + "G";
                bars[1].title = "RAM: " + memUse.toFixed(0) + "%";
            }
            var jobsEl = card.querySelector(".nc-jobs");
            if (n.jobs && n.jobs.length > 0 && jobMap) {
                var names = n.jobs.map(function(jid) { var j = jobMap[jid]; return j ? j.name.slice(0, 12) : jid; });
                var txt = names.join(", ");
                if (jobsEl) { jobsEl.textContent = txt; }
                else {
                    var jd = document.createElement("div"); jd.className = "nc-jobs"; jd.textContent = txt;
                    var badgeEl = card.querySelector(".nc-state"); if (badgeEl) card.insertBefore(jd, badgeEl);
                }
            } else if (jobsEl) { jobsEl.textContent = ""; }
        });
    });
    Object.keys(S.nodePanels).forEach(function(part) {
        var node = nodeMap[S.nodePanels[part].name];
        if (node) updateNodeDetailInfo(node, jobMap, part);
    });
}

function normalizeJobCollapseThreshold(value) {
    var number = Number(value);
    return Number.isFinite(number) && number >= 1 ? Math.min(10000, Math.floor(number)) : 5;
}

function normalizeJobExemptUsers(value) {
    if (value === undefined || value === null) return [];
    var users = Array.isArray(value) ? value : String(value).split(/[,，\s]+/);
    return Array.from(new Set(users.map(function(user) { return String(user).trim(); }).filter(Boolean))).slice(0, 200);
}

// Bundle only large user sets, preserving sorted positions for ordinary rows.
function groupedJobEntries(jobs, scope) {
    var users = new Map(), emitted = new Set();
    jobs.forEach(function(job) {
        var user = String(job.user || "未知用户");
        if (!users.has(user)) users.set(user, []);
        users.get(user).push(job);
    });
    var entries = [], threshold = normalizeJobCollapseThreshold(S.jobAutoCollapseThreshold);
    var exempt = new Set(normalizeJobExemptUsers(S.jobAutoCollapseExemptUsers));
    jobs.forEach(function(job) {
        var user = String(job.user || "未知用户"), group = users.get(user);
        if (group.length <= threshold || exempt.has(user)) { entries.push({job: job}); return; }
        if (emitted.has(user)) return;
        emitted.add(user);
        var key = JSON.stringify([scope, user]);
        entries.push({user: user, jobs: group, scope: scope,
            expanded: Boolean(S.jobGroupExpanded && S.jobGroupExpanded.get(key))});
    });
    return entries;
}

function jobGroupSummary(group) {
    var running = 0, pending = 0;
    group.jobs.forEach(function(job) {
        if (job.state === "RUNNING") running++;
        else if (job.state === "PENDING") pending++;
    });
    var other = group.jobs.length - running - pending;
    var content = '<span class="job-group-identity"><i aria-hidden="true" class="bi bi-chevron-' + (group.expanded ? 'down' : 'right') + '"></i>' +
        '<strong>' + esc(group.user) + '</strong><span class="job-group-count">' + group.jobs.length + ' 个任务</span></span>' +
        '<span class="job-group-states">' + (running ? '<span class="job-group-running">运行 ' + running + '</span>' : '') +
        (pending ? '<span class="job-group-pending">排队 ' + pending + '</span>' : '') +
        (other ? '<span class="job-group-other">其他 ' + other + '</span>' : '') + '</span>' +
        '<span class="job-group-action">' + (group.expanded ? '收起' : '展开') + '</span>';
    return '<button type="button" class="job-group-summary" data-job-group-scope="' + esc(group.scope) + '" data-job-group-user="' + esc(group.user) +
        '" aria-expanded="' + group.expanded + '" onclick="toggleJobGroup(this)">' + content + '</button>';
}

function toggleJobGroup(button) {
    var scope = button.dataset.jobGroupScope, user = button.dataset.jobGroupUser;
    var scrollArea = scope === "jobs" ? button.closest(".tab-scroll-area") : null;
    var scrollTop = scrollArea ? scrollArea.scrollTop : 0;
    var scrollLeft = scrollArea ? scrollArea.scrollLeft : 0;
    var buttonTop = scrollArea ? button.getBoundingClientRect().top : 0;
    var key = JSON.stringify([scope, user]);
    S.jobGroupExpanded.set(key, button.getAttribute("aria-expanded") !== "true");
    refreshJobGroups();
    // Repainting rows must not lose keyboard focus to the document body.
    document.querySelectorAll("[data-job-group-scope]").forEach(function(next) {
        if (next.dataset.jobGroupScope !== scope || next.dataset.jobGroupUser !== user) return;
        if (scrollArea) {
            // Replacing the rows may clamp/reset the scroll offset. Keep the
            // disclosure at its original viewport position, within the new limits.
            scrollArea.scrollTop = scrollTop;
            scrollArea.scrollTop += next.getBoundingClientRect().top - buttonTop;
            scrollArea.scrollLeft = scrollLeft;
        }
        next.focus({preventScroll: true});
    });
}

function refreshJobGroups() {
    if (!S.data) return;
    renderJobs(true);
    var jobs = {}, nodes = {};
    (S.data.jobs || []).forEach(function(job) { jobs[job.job_id] = job; });
    (S.data.nodes || []).forEach(function(node) { nodes[node.name] = node; });
    Object.keys(S.nodePanels).forEach(function(part) {
        var node = nodes[S.nodePanels[part].name];
        if (node) updateNodeDetailInfo(node, jobs, part);
    });
}

function nodeJobRows(n, jobMap) {
    var groups = {high: [], low: [], other: []};
    (n.jobs || []).forEach(function(jid) {
        var job = jobMap[jid];
        var partitions = job ? formatJobPartition(job).split(/[,\s]+/) : [];
        var tier = partitions.some(function(p) { return /high$/i.test(p); }) ? "high" :
            (partitions.some(function(p) { return /low$/i.test(p); }) ? "low" : "other");
        groups[tier].push(Object.assign({}, job || {}, {job_id: String(jid)}));
    });
    return ["high", "low", "other"].filter(function(tier) { return tier !== "other" || groups.other.length; }).map(function(tier) {
        var content = groupedJobEntries(groups[tier], "node:" + n.name + ":" + tier).map(function(entry) {
            if (entry.job) return nodeJobLink(entry.job);
            return '<div class="node-job-group">' + jobGroupSummary(entry) +
                (entry.expanded ? '<div class="node-job-group-items">' + entry.jobs.map(nodeJobLink).join("") + '</div>' : '') + '</div>';
        }).join("");
        return '<tr class="node-job-row"><td>任务' + (tier === "other" ? "" : "-" + tier) + '</td><td>' + (content || "无") + '</td></tr>';
    }).join("");
}

function nodeJobLink(job) {
    return '<a class="node-job-link" href="#" data-job-id="' + esc(job.job_id) + '" onclick="openJobDetail(this.dataset.jobId);return false">' +
        esc(job.job_id) + ' <small class="text-muted">(' + esc(job.name) + ' — ' + esc(job.user) + ')</small></a>';
}

function updateNodeDetailInfo(n, jobMap, part) {
    var detail = document.getElementById("nodeDetail_" + part);
    if (!detail) return;
    var rows = detail.querySelectorAll("table tr");
    if (rows.length < 5) return;
    var cells = [];
    for (var i = 0; i < rows.length; i++) { cells.push(rows[i].querySelector("td:last-child")); }
    if (cells[0]) cells[0].textContent = n.state;
    if (cells[2]) cells[2].textContent = nodeCpuLabel(n);
    if (cells[3]) cells[3].textContent = nodeMemoryLabel(n, 1) + " GB";
    detail.querySelectorAll(".node-job-row").forEach(function(row) { row.remove(); });
    detail.querySelector("tbody").insertAdjacentHTML("beforeend", nodeJobRows(n, jobMap));
}

function togglePartition(partName) {
    var id = "part_" + partName;
    var el = document.getElementById(id);
    var icon = document.getElementById("icon_" + id);
    if (!el) return;
    var open = el.dataset.open !== "true";
    S.expandedPartitions[partName] = open;
    setDrawerOpen(el, open);
    if (icon) icon.className = "bi " + (open ? "bi-chevron-down" : "bi-chevron-right") + " me-1";
}
function expandAll() {
    (S._clusterFamilies || []).forEach(function(p) {
        var el = document.getElementById("part_" + p.name);
        if (el && el.dataset.open !== "true") togglePartition(p.name);
    });
}
function collapseAll() {
    (S._clusterFamilies || []).forEach(function(p) {
        var el = document.getElementById("part_" + p.name);
        if (el && el.dataset.open === "true") togglePartition(p.name);
    });
}

function selectNode(name, part) {
    if (S.nodePanels[part] && S.nodePanels[part].name === name) { closeNodeDetail(part); return; }
    var n = null;
    if (S.data && S.data.nodes) {
        for (var i = 0; i < S.data.nodes.length; i++) {
            if (S.data.nodes[i].name === name) { n = S.data.nodes[i]; break; }
        }
    }
    if (!n) return;
    showNodeDetailInline(n, part);
}

function showNodeDetailInline(n, partName, immediate) {
    var detailEl = document.getElementById("nodeDetail_" + partName);
    if (!detailEl) return;
    var height = detailEl.getBoundingClientRect().height;
    if (detailEl._drawerAnimation) detailEl._drawerAnimation.cancel();
    detailEl.style.height = height + "px";
    abortLatestRequest("nodeHistory_" + partName);
    disposeChart("nodeChart_" + partName);
    S.nodePanels[partName] = {name: n.name, data: null, jobs: {}, seriesCount: 0, loading: false};
    detailEl.closest(".partition-card").querySelectorAll(".node-card").forEach(function(el) {
        el.classList.toggle("node-card-selected", el.dataset.node === n.name);
    });
    var jobMap = {};
    (S.data.jobs || []).forEach(function(j) { jobMap[j.job_id] = j; });
    detailEl.innerHTML =
        '<div class="node-detail-surface mt-2 border-info">' +
        '<div class="card-header py-1 d-flex justify-content-between">' +
        '<span><i class="bi bi-pc-display me-1"></i>节点: <strong>' + n.name + '</strong></span>' +
        '<button class="btn-close btn-close-white btn-sm" title="收起节点" onclick="closeNodeDetail(\'' + partName + '\')"></button></div>' +
        '<div class="card-body p-2"><div class="row">' +
        '<div class="col-md-4"><table class="table table-sm mb-0"><tbody>' +
        '<tr><td>状态</td><td>' + n.state + '</td></tr>' +
        '<tr><td>分区</td><td>' + n.partitions + '</td></tr>' +
        '<tr><td>CPU</td><td>' + nodeCpuLabel(n) + '</td></tr>' +
        '<tr><td>内存</td><td>' + nodeMemoryLabel(n, 1) + ' GB</td></tr>' +
        nodeJobRows(n, jobMap) +
        '</tbody></table></div>' +
        '<div class="col-md-8"><div id="nodeChart_' + partName + '" style="height:280px"></div>' +
        '<div class="mt-1 text-end"><label class="form-check form-check-inline form-switch mb-0"><input type="checkbox" class="form-check-input node-job-curves" ' + (S.showJobCurves ? 'checked' : '') + ' onchange="toggleJobCurves()"><span class="form-check-label small">显示任务曲线 🌈</span></label></div></div>' +
        '</div></div></div>';
    setDrawerOpen(detailEl, true, immediate);
    loadNodeChart(n.name, partName);
}

function closeNodeDetail(part, immediate) {
    abortLatestRequest("nodeHistory_" + part);
    delete S.nodePanels[part];
    var el = document.getElementById("nodeDetail_" + part);
    if (!el) { disposeChart("nodeChart_" + part); return; }
    el.closest(".partition-card").querySelectorAll(".node-card").forEach(function(card) { card.classList.remove("node-card-selected"); });
    setDrawerOpen(el, false, immediate, function() {
        disposeChart("nodeChart_" + part);
        el.innerHTML = "";
    });
}

function reloadNodeCharts() {
    Object.keys(S.nodePanels).forEach(function(part) { loadNodeChart(S.nodePanels[part].name, part); });
}

function loadNodeChart(name, part) {
    var panel = S.nodePanels[part];
    if (!panel || panel.name !== name) return;
    S._lastChartRefresh = Date.now();
    panel.data = panel.data || [];
    panel.loading = true;
    panel.updatedAt = Date.now();
    var since = S.historyDuration > 0 ? (Date.now()/1000 - S.historyDuration) : 0;
    var node = null;
    if (S.data && S.data.nodes) {
        for (var i = 0; i < S.data.nodes.length; i++) {
            if (S.data.nodes[i].name === name) { node = S.data.nodes[i]; break; }
        }
    }
    var singleNodeJobs = [];
    if (S.showJobCurves && node && node.jobs) {
        singleNodeJobs = node.jobs.filter(function(jid) {
            if (!S.data || !S.data.jobs) return true;
            for (var k = 0; k < S.data.jobs.length; k++) {
                if (String(S.data.jobs[k].job_id) === String(jid)) return (S.data.jobs[k].num_nodes || 1) <= 1;
            }
            return true;
        }).slice(0, 200).map(String);
    }
    var requestKey = "nodeHistory_" + part;
    var request = beginLatestRequest(requestKey);
    fetch("/api/history/batch", {
        method: "POST",
        headers: {"Content-Type": "application/json"},
        body: JSON.stringify({node: String(name), job_ids: singleNodeJobs, points: 0, since: since}),
        signal: request.signal
    }).then(function(r) {
        if (r.status === 413) return r.json().then(function(body) {
            var error = new Error(body.error || "历史数据量较大，请缩短图表时长后重试。");
            error.historyLimit = true;
            throw error;
        });
        if (!r.ok) throw new Error("HTTP " + r.status);
        return r.json();
    }).then(function(d) {
        if (!isLatestRequest(requestKey, request) || S.nodePanels[part] !== panel) return;
        panel.loading = false;
        var nodeData = d.node && d.node.data ? d.node.data : [];
        (d.jobs || []).forEach(function(item) {
            var jid = String(item.job_id || "");
            panel.jobs[jid] = ChartHistory.merge(panel.jobs[jid], item.data, Date.now()/1000 - S.historyDuration);
        });
        panel.data = ChartHistory.merge(panel.data, nodeData, Date.now()/1000 - S.historyDuration);
        var jobHistories = Object.keys(panel.jobs).map(function(jid) { return {jid: jid, data: panel.jobs[jid]}; });
        drawNodeChart(panel.data, jobHistories, false, part);
    }).catch(function(e) {
        if (!isLatestRequest(requestKey, request) || (e && e.name === "AbortError")) return;
        panel.loading = false;
        if (e && e.historyLimit) showToast(e.message, 6000);
        console.warn("nodeChart err:", e);
        var jobs = Object.keys(panel.jobs).map(function(jid) { return {jid: jid, data: panel.jobs[jid]}; });
        try { drawNodeChart(panel.data || [], jobs, false, part); } catch(e2) {}
    });
}

function drawNodeChart(data, jobHistories, incremental, part) {
    var panel = S.nodePanels[part];
    if (!panel) return;
    var key = "nodeChart_" + part;
    var el = document.getElementById(key);
    if (!el || !window.echarts) return;
    var oldChart = S.charts[key];
    var chart = getOrCreateChart(key, el);
    if (!chart) return;
    if (chart !== oldChart) incremental = false;
    data = ChartHistory.gaps(ChartHistory.merge(data, [], Date.now()/1000 - S.historyDuration), Math.max(30, (S.refreshInterval || 10) * 3));
    var timeAxis = ChartHistory.axis(Date.now()/1000, S.historyDuration, false, data, false);
    var nodeCpus = 1;
    if (S.data && S.data.nodes) {
        for (var ni = 0; ni < S.data.nodes.length; ni++) {
            if (S.data.nodes[ni].name === panel.name) { nodeCpus = S.data.nodes[ni].cpus_total || 1; break; }
        }
    }
    var legend = [];
    var series = [];
    // 按 job_id 排序，确保堆叠顺序在刷新间保持一致
    if (jobHistories && jobHistories.length > 1) {
        jobHistories.sort(function(a, b) { return String(a.jid).localeCompare(String(b.jid), undefined, {numeric: true}); });
    }
    if (jobHistories && jobHistories.length > 0) {
        for (var ji = 0; ji < jobHistories.length; ji++) {
            var jh = jobHistories[ji];
            var jcolor = jobIdToColor(jh.jid); // 根据 job_id 生成固定颜色
            var jname = jh.jid;
            if (S.data && S.data.jobs) {
                for (var k = 0; k < S.data.jobs.length; k++) {
                    if (S.data.jobs[k].job_id === jh.jid) {
                        jname = S.data.jobs[k].name.slice(0, 15) + " (" + jh.jid + ")";
                        break;
                    }
                }
            }
            var tsMap = {};
            jh.data.forEach(function(p) { tsMap[Math.round(p.t)] = p; });
            var cpuArr = [];
            for (var ti = 0; ti < data.length; ti++) {
                var nt = Math.round(data[ti].t);
                var found = null;
                for (var dd = 0; dd <= 2; dd++) {
                    if (tsMap[nt + dd]) { found = tsMap[nt + dd]; break; }
                    if (dd > 0 && tsMap[nt - dd]) { found = tsMap[nt - dd]; break; }
                }
                cpuArr.push(data[ti]._gap || !found || found._gap ? null : +(found.cpu / nodeCpus).toFixed(2));
            }
            legend.push(jname);
            series.push({
                id: "job:" + jh.jid, name: jname, type: "line", stack: "jobCpu",
                areaStyle: {opacity: 0.7, color: jcolor},
                lineStyle: {width: 0.5, color: jcolor},
                itemStyle: {color: jcolor},
                data: ChartHistory.series(data, cpuArr), smooth: false, symbol: "none", connectNulls: false,
                emphasis: {focus: "series"}
            });
        }
    }
    legend.unshift("总 CPU%");
    series.push({
        id: "node:cpu", name: "总 CPU%", type: "line",
        data: ChartHistory.series(data, data.map(function(p) { return p._gap ? null : p.cpu; })),
        smooth: false, symbol: "none", connectNulls: false,
        lineStyle: {width: 2.5, color: "#fff", type: "solid"},
        itemStyle: {color: "#fff"},
        z: 10
    });
    legend.push("内存%");
    series.push({
        id: "node:mem", name: "内存%", type: "line",
        data: ChartHistory.series(data, data.map(function(p) {
            if (p._gap) return null;
            return p.mem_total > 0 ? +(p.mem_used / p.mem_total * 100).toFixed(1) : 0;
        })),
        yAxisIndex: 1, smooth: false, symbol: "none", connectNulls: false,
        lineStyle: {width: 2, color: "#0dcaf0", type: "dashed"},
        itemStyle: {color: "#0dcaf0"},
        z: 10
    });
    var hasJobs = jobHistories && jobHistories.length > 0;

        chart.setOption({
            animation: false,
            animationDuration: 0,
            animationDurationUpdate: 300,
            animationEasingUpdate: "cubicInOut",
            tooltip: {trigger: "axis", confine: true, axisPointer: {type: "cross"}},
            legend: {data: legend, type: "scroll", textStyle: {fontSize: 10}, top: 0},
            grid: {left: 55, right: 55, top: hasJobs ? 55 : 35, bottom: 25},
            xAxis: timeAxis,
            yAxis: [
                {type: "value", name: "CPU% (节点)", min: 0, max: function(v) { return Math.max(100, Math.ceil(v.max / 10) * 10); }, axisLabel: {formatter: "{value}%"}},
                {type: "value", name: "内存% (节点)", min: 0, max: 100, axisLabel: {formatter: "{value}%"}}
            ],
            series: series
        }, {replaceMerge: ["series"]});
}

function generateRainbow(n) {
    var colors = [];
    for (var i = 0; i < n; i++) {
        colors.push("hsl(" + Math.round(i * 300 / Math.max(n, 1)) + ",75%,55%)");
    }
    return colors;
}

/* 根据 job_id 生成固定颜色（同一 job 始终同色）
 * 使用黄金比例角（~137.5°）分散色相，确保相邻任务颜色差异最大化
 * 全局缓存 _jobColorMap 保持同一 job 始终同色 */
var _jobColorMap = {};
var _jobColorIndex = 0;
var _GOLDEN_ANGLE = 137.508;  /* 黄金角度，最大化色相分散 */
function jobIdToColor(jid) {
    var key = String(jid);
    if (_jobColorMap[key]) return _jobColorMap[key];
    /* 用黄金角度乘以递增索引，保证每个新 job 的色相与已有颜色最大化距离 */
    var hue = (_jobColorIndex * _GOLDEN_ANGLE) % 360;
    _jobColorIndex++;
    var color = "hsl(" + Math.round(hue) + ",75%,55%)";
    _jobColorMap[key] = color;
    return color;
}

function toggleJobCurves() {
    S.showJobCurves = !S.showJobCurves;
    document.querySelectorAll(".node-job-curves").forEach(function(el) { el.checked = S.showJobCurves; });
    reloadNodeCharts();
}

/* ===== JOBS ===== */
function setJobFilter(f, btn) {
    S.jobFilter = f;
    document.querySelectorAll("#tabJobs .filter-btns .btn").forEach(function(b) { b.classList.remove("active"); });
    if (btn) btn.classList.add("active");
    renderJobs(true);
}
function onJobSearch() {
    if (S._jobSearchTimer) clearTimeout(S._jobSearchTimer);
    S._jobSearchTimer = setTimeout(function() {
        S._jobSearchTimer = null;
        renderJobs(true);
    }, 120);
}
function sortJobs(col) {
    if (S.jobSortCol === col) S.jobSortAsc = !S.jobSortAsc;
    else { S.jobSortCol = col; S.jobSortAsc = true; }
    renderJobs(true);
}
function renderJobQueryStatus() {
    var el = document.getElementById("jobQueryStatus");
    if (!el) return;
    var status = S.data && S.data._slurm_query_status && S.data._slurm_query_status.jobs;
    var skipped = status ? Number(status.rows_skipped || 0) : 0;
    var failed = status && status.state === "failed";
    if (!status || (!skipped && !failed)) {
        el.classList.add("d-none");
        el.textContent = "";
        return;
    }
    el.classList.remove("d-none");
    el.textContent = failed
        ? "任务查询异常，当前列表保留上一份有效数据：" + String(status.error || "未知错误")
        : "任务列表有 " + skipped + " 条记录解析失败（非任务运行异常），其余记录正常显示";
    el.title = (status.parse_warnings || []).join("\n");
}
function renderJobs(force) {
    if (!S.data || !S.data.jobs) return;
    renderJobQueryStatus();
    var now = Date.now();
    var qInput = document.getElementById("jobSearch");
    var q = qInput ? qInput.value : "";
    var jobsRaw = S.data.jobs || [];
    // 轻量签名：数据未变化时跳过重复重绘，减少主线程抖动
    var head = jobsRaw[0] || {};
    var tail = jobsRaw[jobsRaw.length - 1] || {};
    var sig = [
        jobsRaw.length,
        S.jobFilter,
        S.jobSortCol,
        S.jobSortAsc ? 1 : 0,
        q,
        S.data.timestamp || 0,
        head.job_id || "", head.state || "", head.time_used || "",
        tail.job_id || "", tail.state || "", tail.time_used || ""
    ].join("|");
    if (!force) {
        if (sig === S._jobsLastSig) return;
        if (now - S._jobsLastRenderAt < 350) return;
    }
    S._jobsLastSig = sig;
    S._jobsLastRenderAt = now;
    var jobs = S.data.jobs.slice();
    if (q.trim()) {
        var jobMatcher = SEARCH.compile(q);
        jobs = jobs.filter(function(j) { return jobMatcher(jobSearchDocument(j)); });
    }
    if (S.jobFilter !== "all") jobs = jobs.filter(function(j) { return j.state === S.jobFilter; });
    var col = S.jobSortCol, asc = S.jobSortAsc;
    jobs.sort(function(a, b) {
        var va = a[col], vb = b[col];
        if (typeof va === "number") return asc ? va - vb : vb - va;
        return asc ? String(va||"").localeCompare(String(vb||"")) : String(vb||"").localeCompare(String(va||""));
    });
    var body = document.getElementById("jobsBody");
    if (!body) return;
    clearDom(body);
    var visibleJobs = [];
    groupedJobEntries(jobs, "jobs").forEach(function(entry) {
        if (entry.job) { visibleJobs.push(entry); return; }
        visibleJobs.push({group: entry});
        if (entry.expanded) entry.jobs.forEach(function(job) { visibleJobs.push({job: job, grouped: true}); });
    });
    visibleJobs.forEach(function(entry) {
        if (entry.group) {
            var groupRow = document.createElement("tr");
            groupRow.className = "job-group-row";
            var groupCell = document.createElement("td");
            groupCell.colSpan = 11;
            groupCell.innerHTML = jobGroupSummary(entry.group);
            groupRow.appendChild(groupCell);
            body.appendChild(groupRow);
            return;
        }
        var j = entry.job;
        var stCls = j.state === "RUNNING" ? "success" : j.state === "PENDING" ? "warning" : j.state === "COMPLETED" ? "info" : j.state === "TIMEOUT" ? "warning" : j.state === "CANCELLED" || j.state === "FAILED" ? "danger" : "secondary";
        var stLabel = j.state;
        /* 已结束任务：显示状态@HH:MM:SS徽章 */
        var _fJobStates = ["COMPLETED", "TIMEOUT", "CANCELLED", "FAILED", "PREEMPTED"];
        if (_fJobStates.indexOf(j.state) >= 0 && j.end_time) {
            var _sMap = {"COMPLETED": "结束", "TIMEOUT": "超时", "CANCELLED": "取消", "FAILED": "失败", "PREEMPTED": "抢占"};
            stLabel = (_sMap[j.state] || j.state) + "@" + j.end_time;
        }
        var cpuNorm = hasLiveMetrics(j) ? (j.num_cpus > 0 ? (j.cpu_percent / j.num_cpus).toFixed(1) : j.cpu_percent.toFixed(1)) : "--";
        var nameShort = j.name.length > 25 ? j.name.slice(0, 25) + "..." : j.name;
        var row = document.createElement("tr"); row.style.cursor = "pointer";
        if (entry.grouped) row.className = "job-group-child";
        if (j.state !== "RUNNING" && j.state !== "PENDING") row.style.opacity = "0.65";
        row.dataset.jobId = String(j.job_id || "");
        row.addEventListener("click", function() { openJobDetail(row.dataset.jobId); });
        domCell(row, j.job_id); var nameCell = domCell(row, nameShort); nameCell.title = String(j.name || "");
        domCell(row, j.user); var stateCell = domCell(row, ""); var badge = document.createElement("span");
        badge.className = "badge bg-" + stCls; badge.textContent = stLabel; stateCell.appendChild(badge);
        domCell(row, formatJobPartition(j)); domCell(row, j.nodes || "-"); domCell(row, j.num_cpus); domCell(row, cpuNorm + "%");
        domCell(row, hasLiveMetrics(j) ? Number(j.mem_used_gb || 0).toFixed(1) + "G" : "--"); domCell(row, j.time_used);
        var actionCell = domCell(row, "");
        var legacyStaleOwned = canControlLegacyStaleOwnedJob(j);
        var canCancel = j.can_cancel === true || legacyStaleOwned;
        var canForceCancel = j.can_force_cancel === true || legacyStaleOwned;
        if (canCancel || canForceCancel) {
            var stopMode = jobStopMode(j.job_id);
            if (canCancel) {
                var stopButton = domActionButton("btn btn-sm btn-outline-danger py-0", stopMode === "normal" ? "停止提交中" : "停止任务", "bi-x-lg", function() { cancelJobDirect(j.job_id); });
                stopButton.disabled = Boolean(stopMode);
                actionCell.appendChild(stopButton);
            }
            if (canForceCancel) {
                var forceButton = domActionButton("btn btn-sm btn-danger py-0 ms-1", stopMode === "force" ? "强制停止提交中" : "强制停止任务", "bi-exclamation-octagon", function() { forceCancelJobDirect(j.job_id, j.name); });
                forceButton.disabled = Boolean(stopMode);
                actionCell.appendChild(forceButton);
            }
        } else if (j.control_reason === "grouped_array_pending") {
            actionCell.textContent = "数组汇总";
            actionCell.className = "text-muted small";
        } else if (j.control_reason === "terminal_state" || (j.state !== "RUNNING" && j.state !== "PENDING")) {
            var ended = document.createElement("span"); ended.className = "text-muted small"; ended.textContent = "已结束"; actionCell.appendChild(ended);
        } else {
            var denied = document.createElement("span");
            denied.className = "text-muted small";
            denied.textContent = "无控制权限";
            denied.title = String(j.control_reason || "control unavailable");
            actionCell.appendChild(denied);
        }
        body.appendChild(row);
    });
    if (typeof DashboardMobile !== "undefined") DashboardMobile.decorateRows(body);
}

function canControlLegacyStaleOwnedJob(job) {
    var activeStates = ["RUNNING", "PENDING", "CONFIGURING", "COMPLETING", "SUSPENDED"];
    return job && job.control_reason === "stale_snapshot" &&
        job.user === S.clusterUsername && activeStates.indexOf(job.state) >= 0;
}

/* ── Job Detail Modal ── */
function openJobDetail(jid) {
    disposeCharts("job");
    ["jobCpuChart", "jobMemChart"].forEach(function(id) {
        var chartEl = document.getElementById(id);
        if (!chartEl) return;
        chartEl.classList.remove("job-chart-empty");
        chartEl.textContent = "";
    });
    S.currentJobId = jid;
    S._pendingJobChartData = null;
    S._jobModalChartData = null; // 清空缓存，等待新数据加载
    S._jobIsFinished = false;
    S._jobCanStop = false;
    S._jobCanForceStop = false;
    S._jobName = "";
    S._jobFullHistory = false;
    // S._logAutoFollow 不重置，保留用户上次选择的锁定/跟随状态
    S._numaAnalysisLoading = false;
    S._jobMemModeKey = "";
    var memCacheToggle = document.getElementById("jobMemCacheToggle");
    if (memCacheToggle) memCacheToggle.checked = S.jobMemoryShowCache;
    var btnFH = document.getElementById("btnFullHistory");
    if (btnFH) btnFH.classList.remove("active");
    /* 日志跟随按钮：恢复为上次的状态 */
    var btnFollow = document.getElementById("btnLogFollow");
    if (btnFollow) {
        if (S._logAutoFollow) {
            setButtonIcon(btnFollow, "bi-unlock-fill");
            btnFollow.classList.remove("active");
        } else {
            setButtonIcon(btnFollow, "bi-lock-fill");
            btnFollow.classList.add("active");
        }
    }
    /* 隐藏 NUMA 分析结果 */
    var numaResult = document.getElementById("numaAnalysisResult");
    if (numaResult) { numaResult.style.display = "none"; clearDom(numaResult); }
    /* 重置 NUMA 按钮 */
    var btnNuma = document.getElementById("btnNumaAnalysis");
    if (btnNuma) { btnNuma.disabled = false; btnNuma.textContent = "NUMA"; btnNuma.insertBefore(domIcon("bi-cpu me-1"), btnNuma.firstChild); }
    var gpuRow = document.getElementById("jobGpuChartsRow");
    if (gpuRow) gpuRow.classList.add("d-none");
    var j = null;
    if (S.data && S.data.jobs) {
        for (var i = 0; i < S.data.jobs.length; i++) { if (S.data.jobs[i].job_id === jid) { j = S.data.jobs[i]; break; } }
    }
    /* 从历史任务列表查找（归档任务可能不在当前快照中） */
    if (!j && S._historyJobs) {
        for (var i = 0; i < S._historyJobs.length; i++) { if (S._historyJobs[i].job_id === jid) { j = S._historyJobs[i]; break; } }
    }
    var _finishedStates = ["COMPLETED", "TIMEOUT", "CANCELLED", "FAILED", "PREEMPTED"];
    if (j && (_finishedStates.indexOf(j.state) >= 0 || j.control_reason === "terminal_state")) S._jobIsFinished = true;
    var legacyStaleOwned = canControlLegacyStaleOwnedJob(j);
    S._jobCanStop = Boolean(j && (j.can_cancel === true || legacyStaleOwned));
    S._jobCanForceStop = Boolean(j && (j.can_force_cancel === true || legacyStaleOwned));
    S._jobName = j ? String(j.name || "") : "";
    /* 已结束任务默认开启全程历史 */
    if (S._jobIsFinished) {
        S._jobFullHistory = true;
        var btnFH = document.getElementById("btnFullHistory");
        if (btnFH) btnFH.classList.add("active");
    }
    document.getElementById("jobModalTitle").textContent = "任务 " + jid + (j ? " — " + j.name : "");
    if (j) {
        renderJobDetailInfo(j);
    }

    // Fetch job history（已结束任务直接获取全程历史）
    var since = S._jobIsFinished ? 0 :
        (S.historyDuration > 0 ? (Date.now()/1000 - S.historyDuration) : 0);
    var numCpus = j ? j.num_cpus : 1;
    S._jobModalNumCpus = numCpus;
    S._jobModalChartData = null; // 初始加载中
    var request = beginLatestRequest("jobHistory");
    requestJobHistory(jid, since, numCpus, request).catch(function(err) {
        if (!isLatestRequest("jobHistory", request) || (err && err.name === "AbortError")) return;
        console.warn("Job history fetch error:", err);
        if (!S._jobModalChartData) S._jobModalChartData = [];
    });

    S._jobLogPaths = {stdout: j && j.stdout_path || "", stderr: j && j.stderr_path || ""};
    document.getElementById("jobLogContent").textContent = "正在加载 stdout...";
    loadJobLog("stdout");  /* 自动加载 stdout 日志 */
    /* 仅在后端明确授予能力时显示控制按钮。 */
    var cancelBtn = document.getElementById("btnCancelJob");
    if (cancelBtn) cancelBtn.style.display = S._jobIsFinished || !S._jobCanStop ? "none" : "";
    var forceCancelBtn = document.getElementById("btnForceCancelJob");
    if (forceCancelBtn) forceCancelBtn.style.display = S._jobIsFinished || !S._jobCanForceStop ? "none" : "";
    refreshJobStopControls();

    /* 智能缓冲区提示：通过 scontrol 检查作业环境变量 */
    updateBufferTip(jid);

    var modal = bootstrap.Modal.getOrCreateInstance(document.getElementById("jobModal"));
    modal.show();
}

function toggleJobMemCache(checked) {
    S.jobMemoryShowCache = checked === true;
    saveSettingsToServer({jobMemoryShowCache: S.jobMemoryShowCache});
    S._jobMemModeKey = "";
    if (S._jobModalChartData && S._jobModalChartData.length > 0) {
        drawJobCharts(S._jobModalChartData, S._jobModalNumCpus, false);
    }
}

function drawJobCharts(data, numCpus, incremental) {
    numCpus = numCpus || 1;
    if (!window.echarts || !data) return;
    var cutoff = S._jobFullHistory ? 0 : Date.now()/1000 - S.historyDuration;
    data = ChartHistory.gaps(ChartHistory.merge(data, [], cutoff), Math.max(30, (S.refreshInterval || 10) * 3));
    S._jobChartRenderedData = data;
    ["jobCpuChart", "jobMemChart"].forEach(function(id) {
        var chartEl = document.getElementById(id);
        if (chartEl && chartEl.classList.contains("job-chart-empty")) {
            chartEl.classList.remove("job-chart-empty");
            chartEl.textContent = "";
        }
    });
    var timeAxis = ChartHistory.axis(Date.now()/1000, S.historyDuration, S._jobFullHistory, data, S._jobIsFinished);

    // ── CPU Chart ──
    var cpuEl = document.getElementById("jobCpuChart");
    if (cpuEl && cpuEl.offsetWidth > 0 && cpuEl.offsetHeight > 0) {
        var oldCpuChart = S.charts.jobCpu;
        S.charts.jobCpu = getOrCreateChart("jobCpu", cpuEl);
        if (S.charts.jobCpu !== oldCpuChart) incremental = false;

        // Compute raw and clamped CPU values
        var cpuRaw = [];
        var cpuClamped = [];
        for (var ci = 0; ci < data.length; ci++) {
            if (data[ci]._gap) {
                cpuRaw.push(null);
                cpuClamped.push(null);
                continue;
            }
            var nc = data[ci].num_cpus || numCpus;
            var raw = nc > 0 ? data[ci].cpu / nc : 0;
            cpuRaw.push(raw);
            cpuClamped.push(raw);
        }
        // 保存到状态，供 tooltip formatter 引用（避免闭包过时）
        S._jobCpuRaw = cpuRaw;

        // Build series data: mark overload (>110% raw) in red
        var cpuSeriesData = [];
        for (var ci2 = 0; ci2 < cpuClamped.length; ci2++) {
            if (cpuRaw[ci2] == null) {
                cpuSeriesData.push(null);
            } else if (cpuRaw[ci2] > 110) {
                cpuSeriesData.push({value: +cpuClamped[ci2].toFixed(1), itemStyle:{color:"#f55"}});
            } else {
                cpuSeriesData.push(+cpuClamped[ci2].toFixed(1));
            }
        }
        cpuSeriesData = ChartHistory.series(data, cpuSeriesData);

        if (incremental) {
            // 增量更新：更新数据 + tooltip（保持格式化函数引用最新 cpuRaw）
            S.charts.jobCpu.setOption({
                xAxis: timeAxis,
                tooltip: {trigger: "axis", formatter: function(params) {
                    if (!params || !params[0]) return "";
                    var idx = params[0].dataIndex;
                    var r = S._jobCpuRaw && S._jobCpuRaw[idx];
                    var txt = ChartHistory.label(params[0].axisValue) + "<br/>CPU: " + (r == null ? "--" : r.toFixed(1) + "%");
                    if (r > 110) txt += " <span style='color:#f55'>\u26a0 OVERLOAD</span>";
                    return txt;
                }},
                series: [{data: cpuSeriesData}]
            });
        } else {
            // 完整绘制
            S.charts.jobCpu.setOption({
                animation: false,
                title: {text: "CPU (" + numCpus + "\u6838=100%)", textStyle:{fontSize:12}, left:"center"},
                tooltip: {trigger: "axis", formatter: function(params) {
                    if (!params || !params[0]) return "";
                    var idx = params[0].dataIndex;
                    var r = S._jobCpuRaw && S._jobCpuRaw[idx];
                    var txt = ChartHistory.label(params[0].axisValue) + "<br/>CPU: " + (r == null ? "--" : r.toFixed(1) + "%");
                    if (r > 110) txt += " <span style='color:#f55'>\u26a0 OVERLOAD</span>";
                    return txt;
                }},
                grid: {left:55, right:15, top:42, bottom:25},
                xAxis: timeAxis,
                yAxis: {type:"value", name:"%", min:0, max:function(v) { return Math.max(100, Math.ceil(v.max / 10) * 10); }},
                series: [{
                    type: "line", data: cpuSeriesData, smooth: false, symbol: "none", connectNulls: false,
                    areaStyle: {opacity:0.3}, lineStyle: {color:"#4e8cff"}, itemStyle: {color:"#4e8cff"}
                }]
            }, true);
        }
    }

    // One pure presenter owns RSS, file-cache, and legacy fallback semantics.
    var memEl = document.getElementById("jobMemChart");
    if (memEl && memEl.offsetWidth > 0 && memEl.offsetHeight > 0) {
        var oldMemChart = S.charts.jobMem;
        S.charts.jobMem = getOrCreateChart("jobMem", memEl);
        if (S.charts.jobMem !== oldMemChart) incremental = false;
        var memoryModel = MemoryPresentation.build(data, {
            showCache: S.jobMemoryShowCache
        });
        memoryModel.option.xAxis = timeAxis;
        memoryModel.option.series.forEach(function(series) {
            series.data = ChartHistory.series(data, series.data);
            series.smooth = false;
        });
        var memoryTitle = document.getElementById("jobMemChartTitle");
        if (memoryTitle) memoryTitle.textContent = memoryModel.labels.title;
        var memoryUnit = document.getElementById("jobMemChartUnit");
        if (memoryUnit) memoryUnit.textContent = memoryModel.unit.name;
        var memoryMessage = document.getElementById("jobMemModeMessage");
        if (memoryMessage) {
            memoryMessage.textContent = memoryModel.unavailableReason || "";
            memoryMessage.hidden = !memoryModel.unavailableReason;
        }
        var modeKey = memoryModel.mode + "|" + memoryModel.unit.name + "|" +
            memoryModel.labels.legend.join("|");
        if (S._jobMemModeKey !== modeKey) {
            S._jobMemModeKey = modeKey;
            incremental = false;
        }
        var memoryTooltip = function(params) {
            if (!params || params.length === 0) return "";
            var text = ChartHistory.label(params[0].axisValue) + "<br/>";
            var total = 0;
            var visible = 0;
            for (var pi = 0; pi < params.length; pi++) {
                var raw = ChartHistory.value(params[pi]);
                if (raw == null || raw === "-") continue;
                var value = Number(raw);
                if (!isFinite(value)) continue;
                text += params[pi].marker + params[pi].seriesName + ": " +
                    value.toFixed(memoryModel.unit.precision) + " " +
                    memoryModel.unit.name + "<br/>";
                total += value;
                visible++;
            }
            if (visible > 1) {
                text += "显示合计: " + total.toFixed(memoryModel.unit.precision) +
                    " " + memoryModel.unit.name;
            }
            return text;
        };
        var memoryOption = memoryModel.option;
        memoryOption.animation = false;
        memoryOption.animationDuration = 0;
        memoryOption.animationDurationUpdate = 300;
        memoryOption.animationEasingUpdate = "cubicInOut";
        memoryOption.tooltip = {trigger:"axis", formatter:memoryTooltip};
        if (incremental) S.charts.jobMem.setOption(memoryOption);
        else S.charts.jobMem.setOption(memoryOption, true);
    }
    drawJobGpuCharts(data, timeAxis, incremental);
}

function hasGpuHistory(data) {
    for (var i = 0; i < data.length; i++) {
        var p = data[i] || {};
        if ((p.gpu_count || 0) > 0 || (p.gpu_mem_total || 0) > 0 || (p.gpu_mem || 0) > 0 || (p.gpu || 0) > 0) return true;
    }
    return false;
}

function hideJobGpuCharts() {
    var row = document.getElementById("jobGpuChartsRow");
    if (row) row.classList.add("d-none");
    disposeChart("jobGpu");
    disposeChart("jobGpuMem");
}

function showJobGpuCharts() {
    var row = document.getElementById("jobGpuChartsRow");
    if (row) row.classList.remove("d-none");
}

function drawJobGpuCharts(data, timeAxis, incremental) {
    var hasGpu = hasGpuHistory(data);
    var gpuEl = document.getElementById("jobGpuChart");
    var gpuMemEl = document.getElementById("jobGpuMemChart");
    if (!hasGpu) {
        hideJobGpuCharts();
        return;
    }
    showJobGpuCharts();

    var gpuData = ChartHistory.series(data, data.map(function(p) { return p._gap ? null : +(p.gpu || 0).toFixed(1); }));
    if (gpuEl && gpuEl.offsetWidth > 0 && gpuEl.offsetHeight > 0) {
        var oldGpuChart = S.charts.jobGpu;
        S.charts.jobGpu = getOrCreateChart("jobGpu", gpuEl);
        if (S.charts.jobGpu !== oldGpuChart) incremental = false;
        if (incremental) {
            S.charts.jobGpu.setOption({xAxis:timeAxis, series:[{data:gpuData}]});
        } else {
            S.charts.jobGpu.setOption({
                animation: false,
                title: {text: "GPU 利用率", textStyle:{fontSize:12}, left:"center"},
                tooltip: {trigger:"axis", formatter: function(params) {
                    if (!params || !params[0]) return "";
                    var idx = params[0].dataIndex;
                    var p = (S._jobChartRenderedData || [])[idx] || {};
                    var txt = ChartHistory.label(params[0].axisValue) + "<br/>GPU: " + (p._gap ? "--" : (p.gpu || 0).toFixed(1) + "%");
                    if (p.gpu_count) txt += "<br/>GPU 数: " + p.gpu_count;
                    return txt;
                }},
                grid: {left:55, right:15, top:42, bottom:25},
                xAxis: timeAxis,
                yAxis: {type:"value", name:"%", min:0, max:100},
                series: [{
                    type:"line", data:gpuData, smooth:false, symbol:"none", connectNulls:false,
                    areaStyle:{opacity:0.28}, lineStyle:{color:"#f6c85f"}, itemStyle:{color:"#f6c85f"}
                }]
            }, true);
        }
    }

    var unit = "GiB";
    var sourceUnit = "GiB";
    for (var i = 0; i < data.length; i++) {
        if (data[i] && data[i].gpu_mem_unit) { sourceUnit = String(data[i].gpu_mem_unit); break; }
    }
    var scale = sourceUnit === "MiB" || sourceUnit === "MB" ? 1024 : 1;
    var gpuMemUsed = ChartHistory.series(data, data.map(function(p) { return p._gap ? null : +((p.gpu_mem || 0) * scale).toFixed(scale === 1 ? 3 : 1); }));
    var gpuMemTotal = ChartHistory.series(data, data.map(function(p) { return p._gap ? null : +((p.gpu_mem_total || 0) * scale).toFixed(scale === 1 ? 3 : 1); }));
    if (gpuMemEl && gpuMemEl.offsetWidth > 0 && gpuMemEl.offsetHeight > 0) {
        var oldGpuMemChart = S.charts.jobGpuMem;
        S.charts.jobGpuMem = getOrCreateChart("jobGpuMem", gpuMemEl);
        if (S.charts.jobGpuMem !== oldGpuMemChart) incremental = false;
        if (incremental) {
            S.charts.jobGpuMem.setOption({xAxis:timeAxis, series:[{data:gpuMemUsed}, {data:gpuMemTotal}]});
        } else {
            S.charts.jobGpuMem.setOption({
                animation: false,
                title: {text: "GPU 显存", textStyle:{fontSize:12}, left:"center"},
                tooltip: {trigger:"axis"},
                legend: {data:["已用显存","显存上限"], right:10, top:0, textStyle:{fontSize:10}},
                grid: {left:55, right:15, top:42, bottom:25},
                xAxis: timeAxis,
                yAxis: {type:"value", name:unit},
                series: [
                    {
                        name:"已用显存", type:"line", data:gpuMemUsed, smooth:false, symbol:"none", connectNulls:false,
                        areaStyle:{opacity:0.32}, lineStyle:{color:"#7bd389"}, itemStyle:{color:"#7bd389"}
                    },
                    {
                        name:"显存上限", type:"line", data:gpuMemTotal, smooth:false, symbol:"none", connectNulls:false,
                        lineStyle:{color:"#9aa4b2", type:"dashed"}, itemStyle:{color:"#9aa4b2"}
                    }
                ]
            }, true);
        }
    }
}

function applyJobLogPath() {
    var input = document.getElementById("jobLogPath");
    var path = input ? input.value.trim() : "";
    if (path && path.charAt(0) !== "/") { showToast("请输入集群文件的绝对路径"); return; }
    S._jobLogPaths = S._jobLogPaths || {};
    S._jobLogPaths[S._activeLogType || "stdout"] = path;
    loadJobLog(S._activeLogType || "stdout");
}

function gotoJobLogFile() {
    var input = document.getElementById("jobLogPath");
    var path = input ? input.value.trim() : "";
    if (!path || path.charAt(0) !== "/") { showToast("请输入集群文件的绝对路径"); return Promise.resolve(false); }
    var modal = bootstrap.Modal.getInstance(document.getElementById("jobModal"));
    if (modal) modal.hide();
    var tab = document.querySelector('[data-tab="files"]');
    if (tab) bootstrap.Tab.getOrCreateInstance(tab).show();
    // Job logs are cluster paths, even when the browser was on a local drive.
    var ready = S.fileTarget === "mgmt" ? Promise.resolve(true) : switchFileTarget("mgmt", fileParentPath(path));
    return ready.then(function(ok) { return ok && navigateToFilePath(path, {target: "mgmt"}); });
}

function parseJobLogResponse(response) {
    return response.json().catch(function() { return {}; }).then(function(data) {
        if (!response.ok || data.error) throw new Error(data.error || "HTTP " + response.status);
        return data;
    });
}

function loadJobLog(logType, silent) {
    if (!S.currentJobId) return;
    var reset = !!logType || S._logChunkStart === null || S._logChunkEnd === null;
    S._activeLogType = logType || S._activeLogType || "stdout";
    var logPath = (S._jobLogPaths || {})[S._activeLogType] || "";
    if (reset) {
        document.getElementById("jobLogPath").value = logPath;
        document.getElementById("jobLogPathLabel").textContent = S._activeLogType + " 路径";
    }
    var el = document.getElementById("jobLogContent");
    if (reset) {
        S._logRequestSeq += 1;
        S._logChunkStart = null;
        S._logChunkEnd = null;
        S._logHasMoreBefore = false;
        S._logHasMoreAfter = false;
        S._logLoadingOlder = false;
        setJobLogOlderStatus("");
        if (!silent && el) el.textContent = "正在加载 " + S._activeLogType + "...";
    } else if (S._logLoadingOlder) {
        return;
    }
    var requestSeq = S._logRequestSeq;
    var jobId = S.currentJobId;
    var logTypeAtRequest = S._activeLogType;
    var url = "/api/log/" + encodeURIComponent(jobId) +
        "?log_type=" + encodeURIComponent(logTypeAtRequest) + "&chunk_bytes=131072";
    var direction = "initial";
    if (logPath) url += "&path=" + encodeURIComponent(logPath);
    if (!reset && Number.isFinite(Number(S._logChunkEnd))) {
        direction = "newer";
        url += "&after=" + encodeURIComponent(S._logChunkEnd);
    }
    fetch(url).then(parseJobLogResponse).then(function(d) {
        if (requestSeq !== S._logRequestSeq || String(jobId) !== String(S.currentJobId) ||
                logTypeAtRequest !== S._activeLogType) return;
        if (d.error) throw new Error(d.error);
        if (d.path) {
            S._jobLogPaths = S._jobLogPaths || {};
            S._jobLogPaths[logTypeAtRequest] = d.path;
            if (document.getElementById("jobLogPath").value === logPath)
                document.getElementById("jobLogPath").value = d.path;
        }
        if (direction === "newer" && d.truncated) {
            S._logChunkStart = null;
            S._logChunkEnd = null;
            loadJobLog(null, true);
            return;
        }
        var content = String(d.content || "");
        if (!el) return;
        if (direction === "initial") {
            el.textContent = content || "无内容";
            S._logChunkStart = Number.isFinite(Number(d.start)) ? Number(d.start) : 0;
            S._logHasMoreBefore = d.has_more_before === true;
        } else if (content) {
            if (el.textContent === "无内容") el.textContent = "";
            var previousTop = el.scrollTop;
            el.textContent += content;
            if (!S._logAutoFollow) el.scrollTop = previousTop;
        }
        S._logChunkEnd = Number.isFinite(Number(d.end)) ? Number(d.end) : S._logChunkEnd;
        S._logHasMoreAfter = d.has_more_after === true;
        if (direction === "initial" || S._logAutoFollow) el.scrollTop = el.scrollHeight;
    }).catch(function(e) {
        if (!silent && el && requestSeq === S._logRequestSeq) el.textContent = "加载失败: " + e;
    });
}

function setJobLogOlderStatus(text) {
    var status = document.getElementById("jobLogOlderStatus");
    if (!status) return;
    status.textContent = text || "";
    status.classList.toggle("d-none", !text);
}

function loadOlderJobLog() {
    if (!S.currentJobId || S._logLoadingOlder || !S._logHasMoreBefore ||
            !Number.isFinite(Number(S._logChunkStart))) return;
    var el = document.getElementById("jobLogContent");
    if (!el) return;
    S._logLoadingOlder = true;
    S._logAutoFollow = false;
    syncLogFollowButton();
    setJobLogOlderStatus("正在加载更早日志…");
    var requestSeq = S._logRequestSeq;
    var jobId = S.currentJobId;
    var logTypeAtRequest = S._activeLogType;
    var before = S._logChunkStart;
    var previousHeight = el.scrollHeight;
    var url = "/api/log/" + encodeURIComponent(jobId) +
        "?log_type=" + encodeURIComponent(logTypeAtRequest) +
        "&chunk_bytes=131072&before=" + encodeURIComponent(before);
    var logPath = (S._jobLogPaths || {})[logTypeAtRequest] || "";
    if (logPath) url += "&path=" + encodeURIComponent(logPath);
    fetch(url).then(parseJobLogResponse).then(function(d) {
        if (requestSeq !== S._logRequestSeq || String(jobId) !== String(S.currentJobId) ||
                logTypeAtRequest !== S._activeLogType) return;
        if (d.error) throw new Error(d.error);
        var content = String(d.content || "");
        if (content) {
            el.textContent = content + (el.textContent === "无内容" ? "" : el.textContent);
            el.scrollTop = Math.max(0, el.scrollHeight - previousHeight);
        }
        S._logChunkStart = Number.isFinite(Number(d.start)) ? Number(d.start) : before;
        S._logHasMoreBefore = d.has_more_before === true;
        setJobLogOlderStatus(S._logHasMoreBefore ? "" : "已到日志开头");
        if (!S._logHasMoreBefore) setTimeout(function() {
            if (!S._logHasMoreBefore) setJobLogOlderStatus("");
        }, 1200);
    }).catch(function(error) {
        if (requestSeq === S._logRequestSeq) {
            setJobLogOlderStatus("更早日志加载失败，向上滚动可重试");
            showToast("加载更早日志失败: " + error);
        }
    }).finally(function() {
        if (requestSeq === S._logRequestSeq) S._logLoadingOlder = false;
    });
}

function bindJobLogInfiniteScroll() {
    var el = document.getElementById("jobLogContent");
    if (!el || el.dataset.infiniteScrollBound === "1") return;
    el.dataset.infiniteScrollBound = "1";
    el.addEventListener("scroll", function() {
        if (el.scrollTop <= 4) loadOlderJobLog();
    }, {passive: true});
}

/* 切换任务全程历史模式（toggle按钮，类似文件浏览器"大小"按钮） */
function loadFullJobHistory() {
    if (!S.currentJobId) return;
    S._jobFullHistory = !S._jobFullHistory;
    var btn = document.getElementById("btnFullHistory");
    if (btn) btn.classList.toggle("active", S._jobFullHistory);
    var numCpus = S._jobModalNumCpus || 1;
    var jid = S.currentJobId;
    var requestedFullHistory = S._jobFullHistory;
    var since = requestedFullHistory ? 0 : (S.historyDuration > 0 ? (Date.now()/1000 - S.historyDuration) : 0);
    var request = beginLatestRequest("jobHistory");
    requestJobHistory(jid, since, numCpus, request).then(function(result) {
        if (!result || !isLatestRequest("jobHistory", request) ||
                String(S.currentJobId) !== String(jid) ||
                S._jobFullHistory !== requestedFullHistory) return;
        showToast(requestedFullHistory ?
            "全程历史已开启 (" + result.data.length + " 个数据点)" :
            "已恢复正常历史窗口");
    }).catch(function(e) {
        if (!isLatestRequest("jobHistory", request) || (e && e.name === "AbortError")) return;
        S._jobFullHistory = !requestedFullHistory;
        if (btn) btn.classList.toggle("active", S._jobFullHistory);
        showToast(requestedFullHistory ? "加载全程历史失败: " + e : "恢复历史失败: " + e);
    });
}

/* 跳转到当前任务的工作目录 */
function gotoJobWorkDir() {
    if (!S.currentJobId) return;
    var workDir = "";
    /* 先从当前任务列表查找 */
    if (S.data && S.data.jobs) {
        for (var i = 0; i < S.data.jobs.length; i++) {
            if (S.data.jobs[i].job_id === S.currentJobId) { workDir = S.data.jobs[i].work_dir; break; }
        }
    }
    /* 再从历史任务列表查找 */
    if (!workDir && S._historyJobs) {
        for (var i = 0; i < S._historyJobs.length; i++) {
            if (S._historyJobs[i].job_id === S.currentJobId) { workDir = S._historyJobs[i].work_dir; break; }
        }
    }
    if (!workDir) { showToast("未找到工作目录"); return; }
    /* 关闭任务详情模态框 */
    var modal = bootstrap.Modal.getInstance(document.getElementById("jobModal"));
    if (modal) modal.hide();
    /* 切换到文件浏览标签页并导航到工作目录 */
    browseToDir(workDir);
}

/* ── 日志跟随/锁定模式切换 ── */
function syncLogFollowButton() {
    var btn = document.getElementById("btnLogFollow");
    if (!btn) return;
    if (S._logAutoFollow) {
        btn.innerHTML = '<i class="bi bi-unlock-fill"></i>';
        btn.title = "跟随模式：自动滚动到底部（类似终端）\n点击切换为锁定模式";
        btn.classList.remove("active");
    } else {
        btn.innerHTML = '<i class="bi bi-lock-fill"></i>';
        btn.title = "锁定模式：保持当前阅读位置\n点击切换为跟随模式";
        btn.classList.add("active");
    }
}

function toggleLogFollow() {
    S._logAutoFollow = !S._logAutoFollow;
    syncLogFollowButton();
    if (S._logAutoFollow) {
        var el = document.getElementById("jobLogContent");
        if (el) el.scrollTop = el.scrollHeight;
    }
}

/* ── NUMA 按需分析 ── */
function analyzeJobNuma() {
    if (!S.currentJobId || S._numaAnalysisLoading) return;
    S._numaAnalysisLoading = true;
    var btn = document.getElementById("btnNumaAnalysis");
    if (btn) { btn.disabled = true; btn.innerHTML = '<i class="bi bi-hourglass-split me-1"></i>分析中...'; }
    var resultDiv = document.getElementById("numaAnalysisResult");
    if (resultDiv) { resultDiv.style.display = "block"; resultDiv.innerHTML = '<div class="text-muted small"><i class="bi bi-hourglass-split me-1"></i>正在通过 SSH 采集 NUMA 内存分布...</div>'; }

    fetch("/api/job/" + S.currentJobId + "/numa").then(function(r) { return r.json(); }).then(function(d) {
        S._numaAnalysisLoading = false;
        if (btn) { btn.disabled = false; btn.innerHTML = '<i class="bi bi-cpu me-1"></i>NUMA'; }
        if (d.error) {
            if (resultDiv) resultDiv.innerHTML = '<div class="alert alert-warning py-1 small"><i class="bi bi-exclamation-triangle me-1"></i>' + esc(d.error) + '</div>';
            return;
        }
        renderNumaAnalysis(d, resultDiv);
    }).catch(function(e) {
        S._numaAnalysisLoading = false;
        if (btn) { btn.disabled = false; btn.innerHTML = '<i class="bi bi-cpu me-1"></i>NUMA'; }
        if (resultDiv) resultDiv.innerHTML = '<div class="alert alert-danger py-1 small">NUMA 分析失败: ' + esc(String(e)) + '</div>';
    });
}

function renderNumaAnalysis(data, container) {
    var html = '<div class="card bg-dark border-secondary"><div class="card-body py-2">';
    html += '<h6 class="card-title mb-2"><i class="bi bi-cpu me-1"></i>NUMA 内存分布 — 节点 ' + esc(data.node || "?") + '</h6>';

    /* NUMA 拓扑信息 */
    if (data.numa_nodes && data.numa_nodes.length > 0) {
        var totalLocal = 0, totalRemote = 0;
        var localNodes = data.local_numa_nodes || [];

        html += '<table class="table table-sm table-dark mb-2" style="font-size:11px">';
        html += '<thead><tr><th>NUMA 节点</th><th>内存 (MB)</th><th>类型</th><th>占比</th></tr></thead><tbody>';
        var totalMem = 0;
        for (var i = 0; i < data.numa_nodes.length; i++) totalMem += data.numa_nodes[i].total_mb;

        for (var i = 0; i < data.numa_nodes.length; i++) {
            var nn = data.numa_nodes[i];
            var isLocal = localNodes.indexOf(nn.node_id) >= 0;
            var pct = totalMem > 0 ? (nn.total_mb / totalMem * 100).toFixed(1) : "0.0";
            var typeLabel = isLocal ? '<span class="badge bg-success">本地</span>' : '<span class="badge bg-warning text-dark">远程</span>';
            if (isLocal) totalLocal += nn.total_mb; else totalRemote += nn.total_mb;
            html += '<tr><td>Node ' + nn.node_id + ' (CPUs ' + esc(nn.cpus || "?") + ')</td>';
            html += '<td>' + nn.total_mb.toFixed(1) + '</td><td>' + typeLabel + '</td><td>' + pct + '%</td></tr>';
        }
        html += '</tbody></table>';

        /* 汇总条 */
        var totalAll = totalLocal + totalRemote;
        var localPct = totalAll > 0 ? (totalLocal / totalAll * 100).toFixed(1) : "0.0";
        var remotePct = totalAll > 0 ? (totalRemote / totalAll * 100).toFixed(1) : "0.0";
        html += '<div class="d-flex gap-3 small">';
        html += '<span><i class="bi bi-circle-fill text-success me-1"></i>本地内存: ' + (totalLocal / 1024).toFixed(2) + ' GB (' + localPct + '%)</span>';
        html += '<span><i class="bi bi-circle-fill text-warning me-1"></i>远程内存: ' + (totalRemote / 1024).toFixed(2) + ' GB (' + remotePct + '%)</span>';
        html += '<span>总计: ' + (totalAll / 1024).toFixed(2) + ' GB</span>';
        html += '</div>';

        if (parseFloat(remotePct) > 30) {
            html += '<div class="alert alert-warning py-1 mt-2 small mb-0"><i class="bi bi-exclamation-triangle me-1"></i>远程内存占比较高 (' + remotePct + '%)，可能影响性能。建议使用 <code>numactl --cpunodebind=N --membind=N</code> 绑定 CPU 和内存到同一 NUMA 节点。</div>';
        }
    }

    if (data.cpuset) {
        html += '<div class="text-muted small mt-1">作业 CPU 分配: ' + esc(data.cpuset) + '</div>';
    }
    if (data.cgroup_usage_mb) {
        html += '<div class="text-muted small">cgroup 总内存: ' + (data.cgroup_usage_mb / 1024).toFixed(2) + ' GB（含内核/缓存开销）</div>';
    }
    html += '</div></div>';
    container.innerHTML = html;
}

function cancelJob() {
    if (!S.currentJobId || !confirm("停止任务 " + S.currentJobId + "？")) return;
    submitJobStop(S.currentJobId, "normal");
}
function cancelJobDirect(jid) {
    if (!confirm("停止任务 " + jid + "？")) return;
    submitJobStop(jid, "normal");
}
function forceCancelJob() {
    if (!S.currentJobId) return;
    forceCancelJobDirect(S.currentJobId, S._jobName);
}
function forceCancelJobDirect(jid, name) {
    if (!name) {
        alert("无法确认任务名称，未发送强制停止");
        return;
    }
    if (!confirm("强制停止任务 " + jid + " — " + name + "？\n这会发送 SIGKILL，任务无法清理或保存现场。")) return;
    var confirmation = String(jid) + " " + String(name);
    var typed = prompt("第二次确认：请输入\n" + confirmation);
    if (typed !== confirmation) {
        alert("任务编号或名称不匹配，未发送强制停止");
        return;
    }
    submitJobStop(jid, "force", name);
}
function submitJobStop(jid, mode, name) {
    var key = String(jid);
    if (S._jobStopInFlight[key]) return;
    S._jobStopInFlight[key] = mode;
    refreshJobStopControls();
    var force = mode === "force";
    var url = "/api/job/" + encodeURIComponent(jid) + (force ? "/force-cancel" : "/cancel");
    var options = {method:"POST"};
    if (force) {
        options.headers = {"Content-Type":"application/json"};
        options.body = JSON.stringify({
            confirm_job_id:String(jid),
            confirm_name:String(name || "")
        });
    }
    fetch(url, options).then(function(r) {
        return r.json().catch(function() { return {}; }).then(function(body) {
            if (!r.ok) throw new Error(body.error || ("HTTP " + r.status));
            return body;
        });
    }).then(function(d) {
        alert(d.message || (force ? "已提交强制停止" : "已提交停止"));
    }).catch(function(error) {
        alert((force ? "强制停止失败：" : "停止失败：") + error.message);
    }).finally(function() {
        delete S._jobStopInFlight[key];
        refreshJobStopControls();
    });
}

/* ── 智能缓冲区提示 ── */
function updateBufferTip(jid) {
    var tipEl = document.getElementById("jobBufferTip");
    if (!tipEl) return;
    /* 已结束任务不需要提示 */
    if (S._jobIsFinished) { tipEl.style.display = "none"; return; }
    /* 默认显示通用提示 */
    tipEl.style.display = "";
    tipEl.innerHTML = '<i class="bi bi-info-circle me-1"></i>提示：若输出更新不及时，请在 sbatch 脚本中添加 <code>export PYTHONUNBUFFERED=1</code>（Python）或使用 <code>stdbuf -oL command</code>（通用）禁用输出缓冲';
    /* 异步检查作业环境变量 */
    fetch("/api/job/" + jid).then(function(r) { return r.json(); }).then(function(d) {
        if (!d || d.error) return;
        var env = (d.Environment || d.Command || "").toLowerCase();
        var hasUnbuf = false;
        /* 检查 PYTHONUNBUFFERED 在 scontrol 输出中 */
        if (d.PYTHONUNBUFFERED || (d.Environment && d.Environment.indexOf("PYTHONUNBUFFERED=1") >= 0)) {
            hasUnbuf = true;
        }
        /* 检查 submit_command 中是否包含 --export=ALL,PYTHONUNBUFFERED */
        if (d.SubmitLine && d.SubmitLine.indexOf("PYTHONUNBUFFERED") >= 0) {
            hasUnbuf = true;
        }
        /* 检查命令行中是否有 stdbuf */
        var hasStdbuf = d.Command && d.Command.indexOf("stdbuf") >= 0;

        if (hasUnbuf) {
            tipEl.innerHTML = '<i class="bi bi-check-circle text-success me-1"></i>已启用 <code>PYTHONUNBUFFERED=1</code>，Python 输出将实时写入磁盘，日志更新及时。';
        } else if (hasStdbuf) {
            tipEl.innerHTML = '<i class="bi bi-check-circle text-success me-1"></i>已使用 <code>stdbuf</code> 禁用输出缓冲，日志更新及时。';
        }
    }).catch(function() {});
}

/* ===== HISTORY JOBS ===== */
function updateHistoryLimitControls() {
    S.historyJobsLimit = normalizeHistoryJobsLimit(S.historyJobsLimit);
    setText("historyLimitLabel", S.historyJobsLimit === "all" ? "全部" : "前 " + S.historyJobsLimit);
    var custom = document.getElementById("historyCustomLimit");
    if (custom && S.historyJobsLimit !== "all") custom.value = S.historyJobsLimit;
}

function setHistoryJobsLimit(limit) {
    S.historyJobsLimit = normalizeHistoryJobsLimit(limit);
    updateHistoryLimitControls();
    saveSettingsToServer({historyJobDisplayLimit: S.historyJobsLimit});
    loadHistoryJobs();
}

function applyHistoryCustomLimit() {
    var input = document.getElementById("historyCustomLimit");
    setHistoryJobsLimit(input ? input.value : 100);
}

function loadHistoryJobs() {
    updateHistoryLimitControls();
    var limit = historyJobsLimitQueryValue();
    var request = beginLatestRequest("historyJobs");
    fetch("/api/history-jobs?limit=" + encodeURIComponent(limit), {signal: request.signal}).then(function(r) {
        if (!r.ok) throw new Error("HTTP " + r.status);
        return r.json();
    }).then(function(d) {
        if (!isLatestRequest("historyJobs", request)) return;
        S._historyJobs = d.jobs || [];
        S._historyJobsTotal = Number(d.total || S._historyJobs.length || 0);
        S.historyJobsLimit = normalizeHistoryJobsLimit(Number(d.limit || limit));
        updateHistoryLimitControls();
        renderHistoryJobs();
    }).catch(function(e) {
        if (!isLatestRequest("historyJobs", request) || (e && e.name === "AbortError")) return;
        console.error("Failed to load history jobs:", e);
    });
}
function sortHistoryJobs(col) {
    if (S.historySortCol === col) S.historySortAsc = !S.historySortAsc;
    else { S.historySortCol = col; S.historySortAsc = true; }
    renderHistoryJobs();
}
function onHistorySearch() {
    if (S._historySearchTimer) clearTimeout(S._historySearchTimer);
    S._historySearchTimer = setTimeout(renderHistoryJobs, 120);
}
function renderHistoryJobs() {
    var jobs = (S._historyJobs || []).slice();
    var q = document.getElementById("historySearch") ? document.getElementById("historySearch").value : "";
    if (q.trim()) {
        var historyMatcher = SEARCH.compile(q);
        jobs = jobs.filter(function(j) { return historyMatcher(jobSearchDocument(j)); });
    }
    /* 排序 */
    var col = S.historySortCol, asc = S.historySortAsc;
    var _stateOrder = {"RUNNING":0,"PENDING":1,"COMPLETING":2,"COMPLETED":3,"TIMEOUT":4,"CANCELLED":5,"FAILED":6};
    jobs.sort(function(a, b) {
        var va = a[col], vb = b[col];
        if (col === "job_id" || col === "num_cpus") {
            va = parseInt(va) || 0; vb = parseInt(vb) || 0;
            return asc ? va - vb : vb - va;
        }
        if (col === "state") {
            va = _stateOrder[va] !== undefined ? _stateOrder[va] : 9;
            vb = _stateOrder[vb] !== undefined ? _stateOrder[vb] : 9;
            return asc ? va - vb : vb - va;
        }
        return asc ? String(va||"").localeCompare(String(vb||"")) : String(vb||"").localeCompare(String(va||""));
    });
    var countEl = document.getElementById("historyCount");
    if (countEl) {
        var loadedCount = (S._historyJobs || []).length;
        var totalCount = Number(S._historyJobsTotal || loadedCount || 0);
        if (q.trim()) countEl.textContent = "匹配 " + jobs.length + " / 已加载 " + loadedCount + " / 共 " + totalCount + " 条";
        else countEl.textContent = "显示 " + jobs.length + " / 共 " + totalCount + " 条";
    }
    var body = document.getElementById("historyBody");
    if (!body) return;
    clearDom(body);
    jobs.forEach(function(j) {
        var stCls = j.state === "RUNNING" ? "success" : j.state === "COMPLETED" ? "info" : j.state === "TIMEOUT" ? "warning" : j.state === "CANCELLED" ? "danger" : j.state === "FAILED" ? "danger" : "secondary";
        var stLabel = j.state === "COMPLETED" ? "已结束" : j.state === "RUNNING" ? "运行中" : j.state === "TIMEOUT" ? "超时终止" : j.state === "CANCELLED" ? "已取消" : j.state === "FAILED" ? "已失败" : j.state;
        var endText = (j.state === "RUNNING" || j.state === "PENDING") ? "-" : (j.end_time || "-");
        var nameShort = j.name.length > 25 ? j.name.slice(0, 25) + "..." : j.name;
        var row = document.createElement("tr"); row.style.cursor = "pointer"; row.dataset.jobId = String(j.job_id || "");
        row.addEventListener("click", function() { openJobDetail(row.dataset.jobId); });
        domCell(row, j.job_id); var nameCell = domCell(row, nameShort); nameCell.title = String(j.name || "");
        domCell(row, j.user); var stateCell = domCell(row, ""); var badge = document.createElement("span");
        badge.className = "badge bg-" + stCls; badge.textContent = stLabel; stateCell.appendChild(badge);
        domCell(row, formatJobPartition(j)); domCell(row, j.nodes || "-"); domCell(row, j.num_cpus); domCell(row, j.time_used); domCell(row, endText);
        var actionCell = domCell(row, "");
        actionCell.appendChild(domActionButton("btn btn-sm btn-outline-info py-0 me-1", "查看详情", "bi-eye", function() { openJobDetail(j.job_id); }));
        if (j.work_dir) {
            actionCell.appendChild(domActionButton("btn btn-sm btn-outline-warning py-0", "打开工作目录", "bi-folder2-open", function() { browseToDir(j.work_dir); }));
        }
        body.appendChild(row);
    });
    if (typeof DashboardMobile !== "undefined") DashboardMobile.decorateRows(body);
}
/* 跳转到指定目录（从历史任务中调用） */
function browseToDir(dir) {
    var filesTab = document.querySelector('[data-tab="files"]');
    if (filesTab) {
        var bsTab = bootstrap.Tab.getOrCreateInstance(filesTab);
        bsTab.show();
    }
    browsePath(dir);
}

/* ===== FILE BROWSER ===== */
var FILE_ACTION_KEYS = ["download", "delete", "run", "copy", "move", "favorite"];
var FILE_TOOLBAR_ACTION_KEYS = [
    "bookmarks", "copy", "move", "favorite", "download", "run", "delete"
];
var FILE_TOOLBAR_KEYS = [
    "parent", "back", "forward", "home", "refresh", "upload", "newFolder", "folderSizes"
].concat(FILE_TOOLBAR_ACTION_KEYS, ["sidebar", "showHidden", "filter"]);
var FILE_COLUMN_DEFS = [
    {key: "select", label: "", sortable: false, minWidth: 42, configurable: false},
    {key: "name", label: "名称", sortable: true, minWidth: 180},
    {key: "size", label: "大小", sortable: true, minWidth: 80},
    {key: "mtime", label: "修改时间", sortable: true, minWidth: 140},
    {key: "owner", label: "所有者", sortable: true, minWidth: 90},
    {key: "perm", label: "权限", sortable: true, minWidth: 110},
    {key: "ext", label: "类型", sortable: true, minWidth: 90},
    {key: "actions", label: "操作", sortable: false, minWidth: 72, configurable: false}
];
var FILE_INITIAL_RENDER_LIMIT = 200;
var FILE_RENDER_CHUNK = 200;
var FILE_SCROLL_CACHE_LIMIT = 100;
var FILE_AUTOFIT_SAMPLE_LIMIT = 80;
var MARKDOWN_PREVIEW_SOFT_LIMIT = 2 * 1024 * 1024;
var FILE_PREVIEW_LAYOUT_SESSION_KEY = "slurmFilePreviewLayoutV1";
var MARKDOWN_OUTLINE_SESSION_KEY = "slurmMarkdownOutlineV1";
var MARKDOWN_ZOOM_STORAGE_KEY = "slurmMarkdownPreviewZoomV1";
var FILE_PREVIEW_DEFAULT_SPLIT_RATIO = 0.4;
var FILE_PREVIEW_MIN_ZOOM = 0.5;
var FILE_PREVIEW_MAX_ZOOM = 3;
var CODE_EDITOR_EXTENSIONS = [
    "sh", "bash", "zsh", "sbatch", "slurm",
    "py", "pyw", "pyx", "pxd", "pxi",
    "json", "jsonl", "geojson", "js", "mjs", "cjs", "jsx",
    "css", "html", "htm", "xhtml", "xml", "md", "markdown", "yml", "yaml"
];
var FILE_MANAGER = DashboardFileManager.createState(function() {
    syncFileManagerUi();
});

function normalizeFileSettingList(value, allowed, fallback) {
    if (!Array.isArray(value)) return fallback.slice();
    var seen = Object.create(null);
    value.forEach(function(key) {
        if (allowed.indexOf(key) >= 0) seen[key] = true;
    });
    return allowed.filter(function(key) { return !!seen[key]; });
}

function normalizeFileToolbarSettingList(value, fallback) {
    if (!Array.isArray(value)) return fallback.slice();
    var migrated = value.slice();
    if (migrated.indexOf("operations") >= 0) {
        migrated = migrated.filter(function(key) { return key !== "operations"; });
        migrated = migrated.concat(FILE_TOOLBAR_ACTION_KEYS);
    }
    return normalizeFileSettingList(migrated, FILE_TOOLBAR_KEYS, fallback);
}

function fileEntryItem(entry, path, target) {
    return {
        target: target || S.fileTarget,
        path: path || (entry && entry.path) || fileChildPath(entry && entry.name || ""),
        name: String(entry && entry.name || ""),
        type: entry && entry.type === "dir" ? "dir" : "file",
        can_read: !entry || entry.can_read !== false,
        can_edit: !!(entry && entry.can_edit),
        can_mutate: !!(entry && entry.can_mutate)
    };
}

function eventTargetAcceptsText(target) {
    return !!(target && target.closest && target.closest("input, textarea, select, [contenteditable='true']"));
}

function handleTaskMonitorShortcut(event) {
    if (S.activeTab !== "loginnode" || event.defaultPrevented || event.repeat) return false;
    if (event.ctrlKey || event.metaKey || event.altKey || eventTargetAcceptsText(event.target)) return false;
    if (document.querySelector(".modal.show") || String(event.key || "").toLowerCase() !== "r") return false;
    event.preventDefault();
    manualRefreshLoginNode();
    return true;
}

function normalizeAddressPath(value) {
    var path = String(value || "").trim();
    if ((path.charAt(0) === '"' && path.charAt(path.length - 1) === '"') ||
            (path.charAt(0) === "'" && path.charAt(path.length - 1) === "'")) {
        path = path.slice(1, -1).trim();
    }
    if (/^file:\/\//i.test(path)) {
        try { path = decodeURIComponent(new URL(path).pathname); } catch(e) {}
    }
    if (path === "~") path = currentFileHomePath();
    else if (path.indexOf("~/") === 0) path = currentFileHomePath() + path.slice(1);
    return path.replace(/[\r\n]+/g, "").trim();
}

function fileParentPath(path) {
    var normalized = normalizeFilePathKey(path);
    var root = filePathRoot(normalized);
    if (normalized === root) return root;
    var slash = normalized.lastIndexOf("/");
    return slash < root.length ? root : normalized.slice(0, slash);
}

function openFilePreviewForNavigation(info, target, opts) {
    opts = opts || {};
    var path = info.path;
    var ext = (String(path || "").split(".").pop() || "").toLowerCase();
    var opening;
    if (isUnsupportedPreviewPath(path)) {
        showUnavailableFilePreview(path, target, "此文件暂不支持预览");
        opening = Promise.resolve(true);
    } else if (isMarkdownPath(path)) {
        opening = viewFile(path, {
            previewMarkdown: opts.mode !== "source",
            markdownAnchor: opts.anchor || "",
            target: target
        });
    } else if (isPreviewable(path)) {
        previewFile(path, target);
        opening = Promise.resolve(true);
    } else {
        opening = viewFile(path, {target:target});
    }
    return opening.then(function(opened) {
        if (!opened) return false;
        return restoreFilePreviewViewport(opts);
    });
}

function restoreFilePreviewViewport(state) {
    state = state || {};
    if (Number.isFinite(Number(state.zoom))) {
        S.previewZoom = Math.max(FILE_PREVIEW_MIN_ZOOM, Math.min(FILE_PREVIEW_MAX_ZOOM, Number(state.zoom)));
        applyPreviewZoom();
    }
    if (!Number.isFinite(Number(state.scrollTop)) && !Number.isFinite(Number(state.scrollLeft))) {
        return Promise.resolve(true);
    }
    return new Promise(function(resolve) {
        setTimeout(function() {
            requestAnimationFrame(function() {
                if (state.mode === "source" && S.editorUsesCodeEditor) {
                    DashboardCodeEditor.setScrollPosition({
                        top: Math.max(0, Number(state.scrollTop) || 0),
                        left: Math.max(0, Number(state.scrollLeft) || 0)
                    });
                } else {
                    var viewport = state.mode === "source" ?
                        document.getElementById("editorTextarea") : currentFilePreviewViewport();
                    if (viewport) {
                        viewport.scrollTop = Math.max(0, Number(state.scrollTop) || 0);
                        viewport.scrollLeft = Math.max(0, Number(state.scrollLeft) || 0);
                    }
                }
                resolve(true);
            });
        }, 0);
    });
}

function navigateToResolvedFile(info, target, opts) {
    opts = opts || {};
    target = target || S.fileTarget;
    var fromLocation = opts.fromLocation || fileNavLocation();
    if (!info || !info.path || (info.type !== "file" && info.type !== "dir")) {
        showToast("链接目标不存在或类型不受支持", 1800);
        return Promise.resolve(false);
    }
    if (target !== S.fileTarget) {
        showToast("链接目标不在当前文件节点", 1800);
        return Promise.resolve(false);
    }
    if (info.type === "file" && info.can_read === false) {
        showToast("当前文件不可读取", 1600);
        return Promise.resolve(false);
    }
    if (S._fileNavPending) return Promise.resolve(false);
    return confirmUnsavedEditorChange().then(function(ok) {
        if (!ok || (typeof opts.isCurrent === "function" && !opts.isCurrent())) return false;
        var destination = info.type === "dir" ? info.path : fileParentPath(info.path);
        var rendered = normalizeFileNavLocation(S._fileRenderedLocation);
        var directoryAlreadyVisible = info.type === "file" && !S.bookmarkViewActive && rendered &&
            rendered.type === "path" && rendered.target === target && rendered.path === normalizeFilePathKey(destination);
        var directoryReady = directoryAlreadyVisible ? Promise.resolve(true) : browsePath(destination, {
            skipHistory: true,
            closeEditorOnSuccess: info.type === "dir"
        });
        return directoryReady.then(function(opened) {
            if (!opened || (typeof opts.isCurrent === "function" && !opts.isCurrent())) return false;
            if (info.type === "dir") {
                if (S.editingFile) closeEditorNow();
                if (!opts.skipHistory) pushFileNavTransition(fromLocation, fileNavLocation());
                return true;
            }
            return openFilePreviewForNavigation(info, target, opts).then(function(fileOpened) {
                if (!fileOpened || (typeof opts.isCurrent === "function" && !opts.isCurrent())) {
                    if (typeof opts.isCurrent === "function" && !opts.isCurrent()) return false;
                    return applyFileNavLocation(fromLocation).then(function() { return false; });
                }
                if (!opts.skipHistory) pushFileNavTransition(fromLocation, fileNavLocation());
                return true;
            });
        });
    });
}

function navigateToFilePath(path, opts) {
    opts = opts || {};
    var request = beginLatestRequest("fileNavigation");
    var target = opts.target || S.fileTarget;
    var fromLocation = opts.fromLocation || fileNavLocation();
    return fetch(fileApiUrl("/api/file-info", {path:path}, target), {signal:request.signal})
        .then(function(response) {
            return response.json().then(function(info) {
                info._status = response.status;
                return info;
            });
        })
        .then(function(info) {
            if (!isLatestRequest("fileNavigation", request)) return false;
            if (info.error) {
                showToast(info._status === 404 ? "链接目标不存在" : info.error, 1800);
                return false;
            }
            var navigationOptions = {
                anchor: opts.anchor || "",
                mode: opts.mode,
                fromLocation: fromLocation,
                skipHistory: !!opts.skipHistory,
                isCurrent: function() { return isLatestRequest("fileNavigation", request); }
            };
            if (target === S.fileTarget) {
                return navigateToResolvedFile(info, target, navigationOptions);
            }
            var destination = info.type === "dir" ? info.path : fileParentPath(info.path);
            return switchFileTarget(target, destination, {preserveHistory:true}).then(function(switched) {
                if (!switched || !isLatestRequest("fileNavigation", request)) return false;
                return navigateToResolvedFile(info, target, navigationOptions);
            });
        })
        .catch(function(error) {
            if (!error || error.name !== "AbortError") showToast("链接目标访问失败，请重试", 1800);
            return false;
        });
}

function submitFileAddress(rawValue) {
    var path = normalizeAddressPath(rawValue);
    var input = document.getElementById("pathInput");
    var windowsTarget = currentFileTargetInfo().path_style === "windows";
    var absolutePath = windowsTarget
        ? /^[A-Za-z]:[\\/]/.test(path)
        : path.charAt(0) === "/";
    if (!path || !absolutePath) {
        showToast("请输入绝对文件路径", 1600);
        return Promise.resolve(false);
    }
    if (input) input.value = path;
    var request = beginLatestRequest("fileAddress");
    var requestTarget = S.fileTarget;
    return fetch(fileApiUrl("/api/file-info", {path:path}, requestTarget), {signal:request.signal})
        .then(function(response) {
            return response.json().then(function(data) {
                data._status = response.status;
                return data;
            });
        })
        .then(function(info) {
            if (!isLatestRequest("fileAddress", request) || requestTarget !== S.fileTarget) return false;
            if (info.error) {
                showToast(info._status === 404 ? "路径不存在" : info.error, 1800);
                return false;
            }
            return navigateToResolvedFile(info, requestTarget, {
                fromLocation: fileNavLocation(),
                isCurrent: function() {
                    return isLatestRequest("fileAddress", request) && requestTarget === S.fileTarget;
                }
            });
        })
        .catch(function(error) {
            if (!error || error.name !== "AbortError") showToast("路径访问失败，请重试", 1800);
            return false;
        });
}

function selectFileAddress(input) {
    if (!input) return;
    try { input.setSelectionRange(0, input.value.length); } catch(e) { input.select(); }
}

function setEditorPath(path) {
    var input = document.getElementById("editorPath");
    if (!input) return;
    input.value = String(path || "选择文件");
}

function bindEditorPathSelection() {
    var input = document.getElementById("editorPath");
    if (!input || input.dataset.selectionBound === "1") return;
    input.dataset.selectionBound = "1";
    input.addEventListener("focus", function() { selectFileAddress(input); });
    input.addEventListener("click", function() { selectFileAddress(input); });
}

function bindFileBrowserInteractions() {
    var input = document.getElementById("pathInput");
    if (input && input.dataset.interactionsBound !== "1") {
        input.dataset.interactionsBound = "1";
        input.addEventListener("focus", function() { selectFileAddress(input); });
        input.addEventListener("click", function() { selectFileAddress(input); });
        input.addEventListener("keydown", function(event) {
            if (event.key === "Enter") {
                event.preventDefault();
                submitFileAddress(input.value);
            } else if (event.key === "Escape") {
                event.preventDefault();
                event.stopPropagation();
                input.value = S.filePath || "";
                selectFileAddress(input);
            }
        });
        input.addEventListener("paste", function(event) {
            var clipboard = event.clipboardData;
            if (!clipboard) return;
            var text = clipboard.getData("text/plain");
            if (!text) return;
            event.preventDefault();
            input.value = normalizeAddressPath(text);
            submitFileAddress(input.value);
        });
    }
    bindEditorPathSelection();
    bindFileHistoryMouseNavigation();
}

function fileHistoryDirectionForMouseButton(button) {
    if (button === 3) return -1;
    if (button === 4) return 1;
    return 0;
}

function consumeFileHistoryMouseEvent(event) {
    var direction = fileHistoryDirectionForMouseButton(event.button);
    if (!direction || S.activeTab !== "files") return false;
    if (event.cancelable) event.preventDefault();
    event.stopPropagation();

    var now = Date.now();
    var state = S._fileMouseNavigation;
    var isDown = event.type === "pointerdown" || event.type === "mousedown";
    if (isDown) {
        if (!state || state.button !== event.button || !state.pressed || now - state.downAt >= 2000) {
            navigateFileHistory(direction);
            S._fileMouseNavigation = {button:event.button, pressed:true, downAt:now, releasedAt:0};
        }
        return true;
    }

    if (state && state.button === event.button && state.pressed) {
        state.pressed = false;
        state.releasedAt = now;
        return true;
    }
    if (state && state.button === event.button && now - state.releasedAt < 250) return true;

    // Some browser/driver combinations expose only mouseup or auxclick.
    navigateFileHistory(direction);
    S._fileMouseNavigation = {button:event.button, pressed:false, downAt:now, releasedAt:now};
    return true;
}

function bindFileHistoryMouseNavigation() {
    if (document.documentElement.dataset.fileMouseNavigationBound === "1") return;
    document.documentElement.dataset.fileMouseNavigationBound = "1";
    ["pointerdown", "mousedown", "pointerup", "mouseup", "auxclick"].forEach(function(type) {
        window.addEventListener(type, consumeFileHistoryMouseEvent, {capture:true, passive:false});
    });
}

function handleFileBrowserShortcut(event) {
    if (S.activeTab !== "files") return false;
    if ((event.ctrlKey || event.metaKey) && !event.altKey && !event.shiftKey &&
            event.code === "KeyB") {
        event.preventDefault();
        toggleFileSidebar();
        return true;
    }
    var altOnly = event.altKey && !event.shiftKey && !event.ctrlKey && !event.metaKey;
    if (altOnly && event.code === "KeyM" && isMarkdownEditorFile()) {
        event.preventDefault();
        toggleMarkdownPreview();
        return true;
    }
    var zoomDirection = previewZoomShortcutDirection(event);
    if (zoomDirection && previewZoomAvailable()) {
        event.preventDefault();
        zoomPreview(zoomDirection);
        return true;
    }
    if (eventTargetAcceptsText(event.target)) return false;
    if (altOnly && (event.code === "KeyA" || event.code === "KeyS")) {
        if (!S.editingFile) return false;
        event.preventDefault();
        toggleEditorExpansion(event.code === "KeyA" ? "vertical" : "horizontal");
        return true;
    }
    var altNavigation = event.altKey && !event.shiftKey && !event.ctrlKey && !event.metaKey &&
        (event.key === "ArrowLeft" || event.key === "ArrowRight");
    var macNavigation = event.metaKey && !event.altKey && !event.shiftKey && !event.ctrlKey &&
        (event.code === "BracketLeft" || event.code === "BracketRight");
    if (!altNavigation && !macNavigation) return false;
    event.preventDefault();
    navigateFileHistory(event.key === "ArrowLeft" || event.code === "BracketLeft" ? -1 : 1);
    return true;
}

function handleFileEscape(event) {
    if (event.key !== "Escape" || event.defaultPrevented || event.repeat || event.isComposing ||
            event.ctrlKey || event.metaKey || event.altKey || S.activeTab !== "files") return false;
    if (document.querySelector(".modal.show, .offcanvas.show, .dropdown-menu.show")) return false;
    if (eventTargetAcceptsText(event.target) && !filePreviewOwnsTextTarget(event.target)) return false;
    var visibleMenu = ["fileContextMenu", "fileColumnMenu"].map(function(id) {
        return document.getElementById(id);
    }).find(function(menu) { return menu && !menu.classList.contains("d-none"); });
    if (visibleMenu) {
        event.preventDefault();
        event.stopPropagation();
        visibleMenu.classList.add("d-none");
        return true;
    }
    return handleFilePreviewEscape(event) || handleFileParentEscape(event);
}

function filePreviewOwnsTextTarget(target) {
    // The editor's find/replace inputs retain their own Escape-to-dismiss behavior.
    if (target && target.closest && target.closest(".ace_search")) return false;
    return !!(target && (target.id === "editorTextarea" || target.id === "editorPath" ||
        (window.DashboardCodeEditor && DashboardCodeEditor.contains(target))));
}

function handleFilePreviewEscape(event) {
    if (event.key !== "Escape" || event.defaultPrevented || event.repeat || event.isComposing ||
            S.activeTab !== "files" || !S.editingFile) {
        return false;
    }
    if (document.querySelector(".modal.show, .offcanvas.show, .dropdown-menu.show")) return false;

    var target = event.target;
    if (eventTargetAcceptsText(target) && !filePreviewOwnsTextTarget(target)) return false;

    event.preventDefault();
    event.stopPropagation();
    closeEditor();
    return true;
}

function handleFileParentEscape(event) {
    if (event.key !== "Escape" || event.defaultPrevented || event.repeat ||
            S.activeTab !== "files" || S.editingFile || eventTargetAcceptsText(event.target)) return false;
    if (document.querySelector(".modal.show, .offcanvas.show, .dropdown-menu.show")) return false;
    event.preventDefault();
    event.stopPropagation();
    browseParent();
    return true;
}

function fileApiUrl(endpoint, params, targetOverride) {
    var query = [];
    var values = params || {};
    Object.keys(values).forEach(function(key) {
        var value = values[key];
        if (value === undefined || value === null || value === "") return;
        if (Array.isArray(value)) {
            value.forEach(function(item) { query.push(encodeURIComponent(key) + "=" + encodeURIComponent(item)); });
        } else {
            query.push(encodeURIComponent(key) + "=" + encodeURIComponent(value));
        }
    });
    query.push("target=" + encodeURIComponent(targetOverride || S.fileTarget || "mgmt"));
    return endpoint + (endpoint.indexOf("?") >= 0 ? "&" : "?") + query.join("&");
}

function currentFileTargetInfo() {
    return S.fileTargetMap[S.fileTarget] || {
        target: S.fileTarget || "mgmt",
        label: S.fileTarget || "mgmt",
        default_path: S.fileTarget && S.fileTarget.indexOf("node:") === 0 ? "/" : (S.fileBrowserRoot || "/"),
        home_path: S.fileBrowserRoot || "/"
    };
}

function currentFileHomePath() {
    return normalizeFilePathKey(currentFileTargetInfo().home_path || S.fileBrowserRoot || "/");
}

function fileLocationKey(path, target) {
    return String(target || S.fileTarget || "mgmt") + "\u0000" + normalizeFilePathKey(path || "/");
}

function renderFileTargetMenu() {
    var holder = document.getElementById("fileTargetItems");
    if (!holder) return;
    var fragment = document.createDocumentFragment();
    (S.fileTargets || []).forEach(function(info) {
        if (info.target === "backend") return;
        var item = document.createElement("button");
        item.type = "button";
        item.className = "dropdown-item file-target-item" + (info.target === S.fileTarget ? " active" : "");
        var icon = info.kind === "node" ? "bi-pc-display-horizontal" :
            (info.kind === "windows" ? "bi-device-ssd" : "bi-hdd-network");
        var state = info.state ? " · " + info.state : "";
        item.innerHTML = '<i class="bi ' + icon + ' me-2"></i><span>' + esc(info.label || info.host || info.target) + '</span><small class="text-muted ms-2">' + esc(state) + '</small>';
        item.addEventListener("click", function() { switchFileTarget(info.target); });
        fragment.appendChild(item);
    });
    holder.replaceChildren(fragment);
}

function syncFileTargetControls() {
    var info = currentFileTargetInfo();
    var modeLabel = normalizeFileTreeRootMode(S.fileTreeRootMode) === "home" ? "家目录" : "根目录";
    setText("fileTreeRootLabel", (info.host || info.label || S.fileTarget) + " · " + modeLabel);
    renderFileTargetMenu();
}

function applyFileTargets(targets, defaultTarget) {
    if (!Array.isArray(targets) || !targets.length) throw new Error("目标列表无效");
    var detached = S.fileTargetMap[S.fileTarget];
    S.fileTargets = targets;
    S.fileTargetMap = {};
    targets.forEach(function(item) { S.fileTargetMap[item.target] = item; });
    // A detached drive must never redirect the open editor or path to mgmt.
    if (!S.fileTargetMap[S.fileTarget]) {
        if (detached && detached.kind === "windows") {
            S.fileTargetMap[S.fileTarget] = Object.assign({}, detached, {host:S.fileTarget + " 已移除"});
        } else {
            S.fileTarget = defaultTarget || "mgmt";
        }
    }
    syncFileTargetControls();
    return targets;
}

function installInitialFileTargets() {
    var targets = Array.isArray(window.INITIAL_FILE_TARGETS) ? window.INITIAL_FILE_TARGETS : [];
    if (!targets.length) {
        targets = [{target:"mgmt",kind:"login",host:"mgmt",label:"mgmt 登录节点",default_path:S.fileBrowserRoot||"/",home_path:S.fileBrowserRoot||"/"}];
    }
    return applyFileTargets(targets, "mgmt");
}

function loadFileTargets() {
    var request = beginLatestRequest("fileTargets");
    var button = document.getElementById("refreshFileTargets");
    var caption = button.querySelector("span");
    button.disabled = true;
    caption.textContent = "刷新中…";
    return fetch("/api/file-targets", {cache:"no-store", signal:request.signal})
        .then(function(r) { return r.json(); })
        .then(function(data) {
            if (!isLatestRequest("fileTargets", request)) return S.fileTargets;
            if (!Array.isArray(data.targets)) throw new Error(data.error || "目标列表无效");
            var targets = applyFileTargets(data.targets, data.default_target || "mgmt");
            caption.textContent = "刷新";
            return targets;
        })
        .catch(function(error) {
            if (!isLatestRequest("fileTargets", request)) return S.fileTargets;
            caption.textContent = "刷新失败，重试";
            console.warn("file targets unavailable:", error);
            if (!S.fileTargets.length) installInitialFileTargets();
            return S.fileTargets;
        })
        .finally(function() {
            if (isLatestRequest("fileTargets", request)) button.disabled = false;
        });
}

function resetFileTree() {
    abortLatestRequest("fileTree");
    S._fileTreeChildren = {};
    S._fileTreeLoading = {};
    S._fileTreeTruncated = {};
    S._fileTreeReadable = {};
    resetFileTreeExpandedToRoot();
    renderFileTree();
}

function showFileTargetLoading(info) {
    var label = String((info && (info.label || info.host || info.target)) || S.fileTarget || "节点");
    S._fileRenderedLocation = null;
    S._fileHighlightedPath = "";
    S.fileAllowWrite = false;
    syncFileWriteControls();
    var body = document.getElementById("filesBody");
    if (body) {
        clearDom(body);
        var row = document.createElement("tr");
        var cell = document.createElement("td");
        cell.colSpan = visibleFileColspan();
        cell.className = "text-center text-muted py-4";
        var spinner = document.createElement("span");
        spinner.className = "spinner-border spinner-border-sm me-2";
        spinner.setAttribute("aria-hidden", "true");
        cell.appendChild(spinner);
        cell.appendChild(document.createTextNode("正在加载 " + label + "…"));
        row.appendChild(cell);
        body.appendChild(row);
    }
    var tree = document.getElementById("fileTreeBody");
    if (tree) {
        clearDom(tree);
        var treeStatus = document.createElement("div");
        treeStatus.className = "text-muted small p-2";
        treeStatus.textContent = "正在加载 " + label + "…";
        tree.appendChild(treeStatus);
    }
    setText("diskInfoText", "正在加载…");
    var diskInfo = document.getElementById("diskInfoText");
    if (diskInfo) diskInfo.title = "目标: " + info.target;
}

function showFileTargetError(message) {
    var text = message || "节点访问失败";
    var body = document.getElementById("filesBody");
    if (body) {
        clearDom(body);
        var row = document.createElement("tr");
        var cell = document.createElement("td");
        cell.colSpan = visibleFileColspan();
        cell.className = "text-center text-danger py-4";
        cell.textContent = text;
        row.appendChild(cell);
        body.appendChild(row);
    }
    var tree = document.getElementById("fileTreeBody");
    if (tree) {
        clearDom(tree);
        var treeStatus = document.createElement("div");
        treeStatus.className = "text-danger small p-2";
        treeStatus.textContent = text;
        tree.appendChild(treeStatus);
    }
    setText("diskInfoText", "访问失败");
    var diskInfo = document.getElementById("diskInfoText");
    if (diskInfo) diskInfo.title = "目标: " + (S.fileTarget || "-") + "\n访问失败";
}

function switchFileTarget(target, path, opts) {
    opts = opts || {};
    var request = beginLatestRequest("fileTargetSwitch");
    var info = S.fileTargetMap[target];
    if (!info || !target) return Promise.resolve(false);
    return confirmUnsavedEditorChange().then(function(ok) {
        if (!ok || !isLatestRequest("fileTargetSwitch", request)) return false;
        rememberRenderedFileScroll();
        abortLatestRequest("fileBrowse");
        abortLatestRequest("fileTree");
        abortLatestRequest("fileDisk");
        rememberFilesFilterForPath(S.filePath, S.filesFilterText);
        FILE_MANAGER.clearSelection(true);
        S.fileTarget = target;
        S.fileTreeRootMode = normalizeFileTreeRootMode(opts.rootMode);
        S.filePath = normalizeFilePathKey(path || info.default_path || (info.kind === "node" ? "/" : currentFileHomePath()));
        S.bookmarkViewActive = false;
        if (!opts.preserveHistory) {
            S._fileNavBack = [];
            S._fileNavForward = [];
        }
        S._lastFileEntries = [];
        closeEditorNow();
        resetFileTree();
        syncFileTargetControls();
        showFileTargetLoading(info);
        saveFileBrowserUiPrefs();
        applyFilesFilterForPath(S.filePath);
        var browsing = browsePath(S.filePath, {skipHistory:true, targetSwitch:true, force:true});
        loadDiskInfo();
        return browsing;
    });
}

function loadFileBrowserUiPrefs() {
    try {
        var raw = localStorage.getItem("slurmFileBrowserUiV1");
        if (!raw) return;
        var prefs = JSON.parse(raw);
        if (Object.prototype.hasOwnProperty.call(prefs, "filePreviewFullscreenDefault")) {
            delete prefs.filePreviewFullscreenDefault;
            localStorage.setItem("slurmFileBrowserUiV1", JSON.stringify(prefs));
        }
        if (prefs.fileLayoutMode === "tree" || prefs.fileLayoutMode === "list") S.fileLayoutMode = prefs.fileLayoutMode;
        if (prefs.fileTreeRootMode === "root" || prefs.fileTreeRootMode === "home") S.fileTreeRootMode = prefs.fileTreeRootMode;
        if (/^(mgmt|backend|node:[A-Za-z0-9_.-]+|local:[A-Za-z])$/.test(String(prefs.fileTarget || ""))) {
            S.fileTarget = prefs.fileTarget;
        }
        if (typeof prefs.showHiddenFiles === "boolean") S.showHiddenFiles = prefs.showHiddenFiles;
        if (typeof prefs.fileColumnAutoWidth === "boolean") S.fileColumnAutoWidth = prefs.fileColumnAutoWidth;
        if (prefs.fileColumns) {
            FILE_COLUMN_DEFS.forEach(function(def) {
                if (typeof prefs.fileColumns[def.key] === "boolean") S.fileColumns[def.key] = prefs.fileColumns[def.key];
            });
            S.fileColumns.name = true;
        }
        if (prefs.fileColumnWidths) {
            FILE_COLUMN_DEFS.forEach(function(def) {
                var w = Number(prefs.fileColumnWidths[def.key]);
                if (w >= def.minWidth) S.fileColumnWidths[def.key] = w;
            });
        }
        if (Number(prefs.fileTreeWidth) >= 180) S._fileTreeWidth = Number(prefs.fileTreeWidth);
    } catch(e) {}
}

function saveFileBrowserUiPrefs() {
    try {
        localStorage.setItem("slurmFileBrowserUiV1", JSON.stringify({
            fileLayoutMode: S.fileLayoutMode,
            fileTreeRootMode: S.fileTreeRootMode,
            fileTarget: S.fileTarget,
            showHiddenFiles: S.showHiddenFiles,
            fileColumnAutoWidth: S.fileColumnAutoWidth,
            fileColumns: S.fileColumns,
            fileColumnWidths: S.fileColumnWidths,
            fileTreeWidth: S._fileTreeWidth
        }));
    } catch(e) {}
}

function syncBookmarkButton() {
    var btn = document.getElementById("btnFileBookmarks");
    if (!btn) return;
    btn.classList.toggle("active", !!S.bookmarkViewActive);
    btn.title = S.bookmarkViewActive ? "返回目录" : "收藏夹";
    btn.setAttribute("aria-label", btn.title);
    btn.setAttribute("aria-pressed", S.bookmarkViewActive ? "true" : "false");
    setButtonIcon(btn, S.bookmarkViewActive ? "bi-star-fill" : "bi-star");
}

function fileNavLocation() {
    if (S.bookmarkViewActive) return {type: "bookmarks", target: S.fileTarget};
    if (!S.filePath) return null;
    var location = {type: "path", target: S.fileTarget, path: normalizeFilePathKey(S.filePath)};
    var editingTarget = S.editingTarget || S.fileTarget;
    if (S.editingFile && editingTarget === S.fileTarget &&
            fileParentPath(S.editingFile) === location.path) {
        var mode = S.previewKind === "text" ? "source" : "preview";
        var viewport = mode === "source" && !S.editorUsesCodeEditor ?
            document.getElementById("editorTextarea") : currentFilePreviewViewport();
        var sourceScroll = mode === "source" && S.editorUsesCodeEditor ?
            DashboardCodeEditor.getScrollPosition() : null;
        location.file = {
            path: normalizeFilePathKey(S.editingFile),
            mode: mode,
            anchor: isMarkdownEditorFile() ? String(S._editingMarkdownAnchor || "") : "",
            scrollTop: sourceScroll ? sourceScroll.top : (viewport ? Math.max(0, viewport.scrollTop || 0) : 0),
            scrollLeft: sourceScroll ? sourceScroll.left : (viewport ? Math.max(0, viewport.scrollLeft || 0) : 0),
            zoom: S.previewZoom
        };
    }
    return location;
}

function normalizeFileNavLocation(loc) {
    if (!loc || !loc.type) return null;
    if (loc.type === "bookmarks") return {type: "bookmarks", target: loc.target || S.fileTarget};
    if (loc.type === "path" && loc.path) {
        var normalized = {type: "path", target: loc.target || S.fileTarget, path: normalizeFilePathKey(loc.path)};
        if (loc.file && loc.file.path) {
            var filePath = normalizeFilePathKey(loc.file.path);
            if (fileParentPath(filePath) === normalized.path) {
                normalized.file = {
                    path: filePath,
                    mode: loc.file.mode === "source" ? "source" : "preview",
                    anchor: String(loc.file.anchor || ""),
                    scrollTop: Math.max(0, Number(loc.file.scrollTop) || 0),
                    scrollLeft: Math.max(0, Number(loc.file.scrollLeft) || 0),
                    zoom: Math.max(FILE_PREVIEW_MIN_ZOOM, Math.min(FILE_PREVIEW_MAX_ZOOM, Number(loc.file.zoom) || 1))
                };
            }
        }
        return normalized;
    }
    return null;
}

function sameFileNavLocation(a, b) {
    a = normalizeFileNavLocation(a);
    b = normalizeFileNavLocation(b);
    if (!a || !b || a.type !== b.type) return false;
    if (a.target !== b.target) return false;
    if (a.type === "bookmarks") return true;
    if (a.path !== b.path) return false;
    var aFile = a.file || null;
    var bFile = b.file || null;
    if (!aFile || !bFile) return aFile === bFile;
    return aFile.path === bFile.path && aFile.mode === bFile.mode && aFile.anchor === bFile.anchor;
}

function captureFileScrollSnapshot(browser) {
    if (!browser) return null;
    var snapshot = {
        top: Math.max(0, browser.scrollTop || 0),
        left: Math.max(0, browser.scrollLeft || 0),
        anchorPath: "",
        anchorOffset: 0
    };
    var browserRect = browser.getBoundingClientRect();
    var rows = browser.querySelectorAll("#filesBody tr.file-row[data-path]");
    var low = 0;
    var high = rows.length - 1;
    var anchorIndex = -1;
    while (low <= high) {
        var mid = Math.floor((low + high) / 2);
        if (rows[mid].getBoundingClientRect().bottom > browserRect.top + 1) {
            anchorIndex = mid;
            high = mid - 1;
        } else {
            low = mid + 1;
        }
    }
    if (anchorIndex >= 0) {
        var anchorRect = rows[anchorIndex].getBoundingClientRect();
        snapshot.anchorPath = rows[anchorIndex].dataset.path || "";
        snapshot.anchorOffset = anchorRect.top - browserRect.top;
    }
    return snapshot;
}

function rememberRenderedFileScroll() {
    var location = normalizeFileNavLocation(S._fileRenderedLocation);
    if (!location || location.type !== "path") return;
    var snapshot = captureFileScrollSnapshot(document.getElementById("fileBrowserCol"));
    if (!snapshot) return;
    var key = fileLocationKey(location.path, location.target);
    if (!Object.prototype.hasOwnProperty.call(S._fileScrollByLocation, key)) {
        var keys = Object.keys(S._fileScrollByLocation);
        if (keys.length >= FILE_SCROLL_CACHE_LIMIT) delete S._fileScrollByLocation[keys[0]];
    }
    S._fileScrollByLocation[key] = snapshot;
}

function savedFileScroll(path, target) {
    return S._fileScrollByLocation[fileLocationKey(path, target)] || null;
}

function returnedDirectoryPath(fromLocation, target, parentPath) {
    var from = normalizeFileNavLocation(fromLocation);
    if (!from || from.type !== "path" || from.target !== target) return "";
    var child = normalizeFilePathKey(from.path);
    var parent = normalizeFilePathKey(parentPath);
    if (child === parent || fileTreeParentPath(child) !== parent) return "";
    return child;
}

function pushFileNavTransition(from, to, opts) {
    from = normalizeFileNavLocation(from);
    to = normalizeFileNavLocation(to);
    var scrollChanged = opts && opts.includeScroll && from && to && from.file && to.file &&
        (Math.abs(from.file.scrollTop - to.file.scrollTop) > 1 ||
         Math.abs(from.file.scrollLeft - to.file.scrollLeft) > 1);
    if (!from || !to || (sameFileNavLocation(from, to) && !scrollChanged)) {
        updateFileNavButtons();
        return;
    }
    S._fileNavBack.push(from);
    if (S._fileNavBack.length > 100) S._fileNavBack.shift();
    S._fileNavForward = [];
    updateFileNavButtons();
}

function updateFileNavButtons() {
    var backBtn = document.getElementById("btnFileBack");
    var forwardBtn = document.getElementById("btnFileForward");
    if (backBtn) backBtn.disabled = S._fileNavPending || S._fileNavBack.length === 0;
    if (forwardBtn) forwardBtn.disabled = S._fileNavPending || S._fileNavForward.length === 0;
}

function applyFileNavLocation(loc) {
    loc = normalizeFileNavLocation(loc);
    if (!loc) return Promise.resolve(false);
    // Equation/heading history within the open document needs no file or directory request.
    if (loc.type === "path" && loc.target === S.fileTarget && loc.file &&
            loc.file.mode === "preview" && S.previewKind === "markdown" &&
            (S.editingTarget || S.fileTarget) === loc.target &&
            normalizeFilePathKey(S.editingFile) === loc.file.path &&
            normalizeFilePathKey(S.filePath) === loc.path) {
        S._editingMarkdownAnchor = loc.file.anchor;
        return restoreFilePreviewViewport(loc.file);
    }
    rememberRenderedFileScroll();
    S._fileNavSuppress = true;
    var finish = function(result) {
        S._fileNavSuppress = false;
        updateFileNavButtons();
        return result;
    };
    if (loc.target && loc.target !== S.fileTarget) {
        return switchFileTarget(loc.target, loc.type === "path" ? loc.path : undefined, {preserveHistory:true}).then(function(opened) {
            if (!opened) return finish(false);
            if (loc.type === "bookmarks") {
                S.bookmarkViewActive = true;
                renderBookmarkList();
                return finish(true);
            }
            if (!loc.file) return finish(true);
            return openFilePreviewForNavigation({type:"file", path:loc.file.path, can_read:true}, loc.target, loc.file)
                .then(finish).catch(function() { return finish(false); });
        }).catch(function() { return finish(false); });
    }
    if (loc.type === "bookmarks") {
        S.bookmarkViewActive = true;
        syncBookmarkButton();
        renderBookmarkList();
        if (S.editingFile) closeEditorNow();
        return Promise.resolve(finish(true));
    }
    S.bookmarkViewActive = false;
    syncBookmarkButton();
    return browsePath(loc.path, {skipHistory: true}).then(function(opened) {
        if (!opened) return finish(false);
        if (!loc.file) {
            if (S.editingFile) closeEditorNow();
            return finish(true);
        }
        return openFilePreviewForNavigation({type:"file", path:loc.file.path, can_read:true}, loc.target, loc.file)
            .then(finish).catch(function() { return finish(false); });
    }).catch(function() { return finish(false); });
}

function stepFileNavHistory(direction) {
    if (S._fileNavPending) return Promise.resolve(false);
    var source = direction < 0 ? S._fileNavBack : S._fileNavForward;
    var destination = direction < 0 ? S._fileNavForward : S._fileNavBack;
    var target = source[source.length - 1];
    if (!target) { updateFileNavButtons(); return Promise.resolve(false); }
    return confirmUnsavedEditorChange().then(function(ok) {
        if (!ok) return false;
        var current = fileNavLocation();
        source.pop();
        if (current) {
            destination.push(current);
            if (destination.length > 100) destination.shift();
        }
        S._fileNavPending = true;
        updateFileNavButtons();
        return applyFileNavLocation(target).then(function(applied) {
            if (!applied) {
                var restoring = current ? applyFileNavLocation(current) : Promise.resolve(false);
                return restoring.then(function() {
                    if (current) destination.pop();
                    source.push(target);
                    S._fileNavPending = false;
                    updateFileNavButtons();
                    return false;
                });
            }
            S._fileNavPending = false;
            updateFileNavButtons();
            return applied;
        }).catch(function() {
            if (current) destination.pop();
            source.push(target);
            S._fileNavPending = false;
            updateFileNavButtons();
            return false;
        });
    });
}

function goFileBack() { return stepFileNavHistory(-1); }

function goFileForward() {
    return stepFileNavHistory(1);
}

function navigateFileHistory(direction) {
    if (direction < 0) goFileBack();
    else if (direction > 0) goFileForward();
}

function browsePath(p, opts) {
    opts = opts || {};
    rememberRenderedFileScroll();
    stopDirectorySizes();
    var request = beginLatestRequest("fileBrowse");
    S._directorySizeBrowseRequest = request;
    var requestTarget = S.fileTarget;
    var prevPath = S.filePath;
    var fromLocation = opts.fromLocation || fileNavLocation();
    rememberFilesFilterForPath(prevPath, S.filesFilterText);
    S.filePath = p;
    var pi = document.getElementById("pathInput"); if (pi) pi.value = p;
    var url = fileApiUrl("/api/files", {path:p, force:opts.force ? 1 : 0}, requestTarget);
    return fetch(url, {signal:request.signal}).then(function(r) {
        return r.json().then(function(d) {
            d._status = r.status;
            return d;
        });
    }).then(function(d) {
        if (!isLatestRequest("fileBrowse", request) || requestTarget !== S.fileTarget) return false;
        if (d.error) {
            showToast(d._status === 403 || d.error === "Access denied" ? "无权限访问" : d.error, 1000);
            if (opts.targetSwitch) showFileTargetError(d._status === 403 ? "无权限访问该节点目录" : "节点访问失败：" + d.error);
            // 访问拒绝防呆：回到上一个位置
            if (prevPath && prevPath !== p) {
                S.filePath = prevPath;
                if (pi) pi.value = prevPath;
                applyFilesFilterForPath(prevPath);
            }
            updateFileNavButtons();
            return;
        }
        var shouldCloseEditor = !!opts.closeEditorOnSuccess &&
            normalizeFilePathKey(d.path) !== normalizeFilePathKey(prevPath);
        var commitBrowse = function() {
            if (requestTarget !== S.fileTarget ||
                    normalizeFilePathKey(d.path) !== normalizeFilePathKey(prevPath)) {
                FILE_MANAGER.clearSelection(true);
            }
            S.filePath = d.path; if (pi) pi.value = d.path;
            S.bookmarkViewActive = false;
            syncBookmarkButton();
            S.fileAllowWrite = d.allow_write === true && d.restored !== true;
            syncFileWriteControls();
            applyFilesFilterForPath(d.path);
            if (S.fileLayoutMode === "tree") expandFileTreeToPath(d.path);
            if (!S._fileNavSuppress && !opts.skipHistory) {
                pushFileNavTransition(fromLocation, {type: "path", target: requestTarget, path: d.path});
            }
            var entries = d.entries || [];
            S._directorySizeForce = !!opts.force && !opts.targetSwitch;
            S._directorySizeNeedsSort = false;
            var scrollSnapshot = savedFileScroll(d.path, requestTarget);
            var highlightPath = returnedDirectoryPath(fromLocation, requestTarget, d.path);
            renderFiles(entries, {
                resetScroll: !scrollSnapshot,
                restoreScrollSnapshot: scrollSnapshot,
                renderedLocation: {type:"path", target:requestTarget, path:d.path},
                highlightPath: highlightPath
            });
            if (shouldCloseEditor) closeEditorNow();
            updateFileNavButtons();
        };
        if (shouldCloseEditor && hasUnsavedTextEdit()) {
            return confirmUnsavedEditorChange().then(function(ok) {
                if (!ok) {
                    if (prevPath) {
                        S.filePath = prevPath;
                        if (pi) pi.value = prevPath;
                        applyFilesFilterForPath(prevPath);
                    }
                    updateFileNavButtons();
                    return false;
                }
                commitBrowse();
                return true;
            });
        }
        commitBrowse();
        return true;
    }).catch(function(e) {
        if ((e && e.name === "AbortError") || !isLatestRequest("fileBrowse", request)) return false;
        console.warn("browse err:", e);
        if (opts.targetSwitch) showFileTargetError("节点访问失败，请重试");
        if (prevPath && prevPath !== p) {
            S.filePath = prevPath;
            if (pi) pi.value = prevPath;
            applyFilesFilterForPath(prevPath);
        }
        updateFileNavButtons();
    }).finally(function() {
        if (S._directorySizeBrowseRequest !== request) return;
        S._directorySizeBrowseRequest = null;
        scheduleDirectorySizes(true);
    });
}
function browseParent() {
    if (!S.filePath) return;
    browsePath(fileParentPath(S.filePath));
}
function browseHome() {
    browsePath(currentFileHomePath());
}
function refreshFiles() {
    browsePath(S.filePath || currentFileTargetInfo().default_path || currentFileHomePath(), {skipHistory: true, force: true});
    loadDiskInfo();
}
function normalizeFilePathKey(path) {
    var key = String(path || "").replace(/\\/g, "/");
    if (/^[A-Za-z]:/.test(key)) {
        key = key.charAt(0).toUpperCase() + key.slice(1);
        var drive = key.slice(0, 2);
        var rest = key.slice(2).replace(/^\/+/, "").replace(/\/+/g, "/").replace(/\/+$/, "");
        return drive + "/" + rest;
    }
    key = key.replace(/\/+$/, "");
    return key || "/";
}

function filePathRoot(path) {
    var key = normalizeFilePathKey(path);
    return /^[A-Za-z]:\//.test(key) ? key.slice(0, 3) : "/";
}

function filePathSegments(path) {
    var key = normalizeFilePathKey(path);
    var root = filePathRoot(key);
    return key.slice(root.length).split("/").filter(Boolean);
}

function joinFilePath(base, name) {
    var key = normalizeFilePathKey(base);
    var child = String(name || "").replace(/^[/\\]+/, "");
    return normalizeFilePathKey(key + (key.slice(-1) === "/" ? "" : "/") + child);
}

function fileBaseName(path) {
    var key = normalizeFilePathKey(path);
    if (key === filePathRoot(key)) return key;
    return key.slice(key.lastIndexOf("/") + 1);
}
function rememberFilesFilterForPath(path, text) {
    if (!path) return;
    var key = fileLocationKey(path);
    var val = String(text || "");
    if (val.trim()) S._filesFilterByPath[key] = val;
    else delete S._filesFilterByPath[key];
    S.filesFilterText = val;
}
function getFilesFilterForPath(path) {
    var key = fileLocationKey(path || S.filePath);
    return S._filesFilterByPath[key] || "";
}
function applyFilesFilterForPath(path) {
    S.filesFilterText = getFilesFilterForPath(path);
    syncFilesFilterUi();
}
function setFilesFilter(text) {
    rememberFilesFilterForPath(S.filePath, text);
    syncFilesFilterUi();
    if (S._filesFilterTimer) clearTimeout(S._filesFilterTimer);
    S._filesFilterTimer = setTimeout(function() {
        S._filesFilterTimer = null;
        renderFiles(S._lastFileEntries || []);
    }, 120);
}
function clearFilesFilter() {
    rememberFilesFilterForPath(S.filePath, "");
    syncFilesFilterUi();
    renderFiles(S._lastFileEntries || []);
}
function syncFilesFilterUi() {
    var input = document.getElementById("filesFilterInput");
    if (input && input.value !== S.filesFilterText) input.value = S.filesFilterText;
    var clearBtn = document.getElementById("btnClearFilesFilter");
    if (clearBtn) clearBtn.disabled = !S.filesFilterText.trim();
}

function isHiddenFileName(name) {
    return String(name || "").charAt(0) === ".";
}

function syncHiddenFilesUi() {
    var btn = document.getElementById("btnShowHiddenFiles");
    if (!btn) return;
    btn.classList.toggle("active", !!S.showHiddenFiles);
    btn.title = S.showHiddenFiles ? "隐藏隐藏文件" : "显示隐藏文件";
    btn.innerHTML = S.showHiddenFiles ? '<i class="bi bi-eye"></i>' : '<i class="bi bi-eye-slash"></i>';
}

function fileToolbarItemVisible(key) {
    return S.fileVisibleToolbarItems.indexOf(key) >= 0;
}

function syncFileToolbarVisibility() {
    document.querySelectorAll("[data-file-toolbar-item]").forEach(function(element) {
        element.classList.toggle("file-toolbar-setting-hidden", !fileToolbarItemVisible(element.dataset.fileToolbarItem));
    });
}

function syncFileBrowserPreferencesUi() {
    S.fileVisibleActions = normalizeFileSettingList(S.fileVisibleActions, FILE_ACTION_KEYS, FILE_ACTION_KEYS);
    S.fileVisibleToolbarItems = normalizeFileToolbarSettingList(
        S.fileVisibleToolbarItems,
        [
            "parent", "back", "forward", "home", "refresh", "folderSizes",
            "bookmarks", "copy", "move", "favorite", "download", "run", "delete",
            "sidebar", "filter"
        ]
    );
    syncFileToolbarVisibility();
    syncHiddenFilesUi();
    syncFileWriteControls();
    renderFileTableHeader();
    syncFileManagerUi();
}

function toggleHiddenFiles() {
    S.showHiddenFiles = !S.showHiddenFiles;
    syncHiddenFilesUi();
    renderFiles(S._lastFileEntries || []);
    if (S.fileLayoutMode === "tree") renderFileTree();
    saveFileBrowserUiPrefs();
}

function syncFileWriteControls() {
    ["btnUploadFile", "btnCreateFolder"].forEach(function(id) {
        var btn = document.getElementById(id);
        if (!btn) return;
        btn.disabled = !S.fileAllowWrite;
        btn.classList.toggle("d-none", !S.fileAllowWrite);
        if (!S.fileAllowWrite) btn.title = "当前目录仅允许读取";
        else if (id === "btnUploadFile") btn.title = "上传";
        else btn.title = "新建文件夹";
    });
    syncFileToolbarVisibility();
    syncFileManagerUi();
}

function getVisibleFileColumns() {
    return FILE_COLUMN_DEFS.filter(function(def) {
        if (def.key === "select") return S.fileShowCheckboxes;
        if (def.key === "actions") return S.fileVisibleActions.length > 0;
        return S.fileColumns[def.key] !== false;
    });
}

function getFileColumnDef(key) {
    for (var i = 0; i < FILE_COLUMN_DEFS.length; i++) {
        if (FILE_COLUMN_DEFS[i].key === key) return FILE_COLUMN_DEFS[i];
    }
    return null;
}

function visibleFileColspan() {
    return Math.max(1, getVisibleFileColumns().length);
}

function fileColumnDisplayText(def, e) {
    if (!def) return "";
    if (!e) return def.label || "";
    if (def.key === "select") return "";
    if (def.key === "name") return String(e.name || "");
    if (def.key === "size") {
        if (e.type === "dir") {
            if (!S.showFolderSizes) return "-";
            if (typeof e._directorySize === "number") {
                return (e._directorySizeState === "partial" ? "≥ " : "") + formatSize(e._directorySize);
            }
            if (e._directorySizeState === "busy") return "繁忙";
            return e._directorySizeState === "timeout" ? "超时" : e._directorySizeState === "error" ? "失败" : "…";
        }
        return formatSize(e.size || 0);
    }
    if (def.key === "mtime") return e.mtime ? new Date(e.mtime * 1000).toLocaleString() : "-";
    if (def.key === "owner") return e.owner || "-";
    if (def.key === "perm") return e.perm || "-";
    if (def.key === "ext") return fileEntryTypeLabel(e);
    if (def.key === "actions") return S.fileVisibleActions.join(" ");
    return "";
}

function fileAutoFitSignature(entries) {
    var cols = getVisibleFileColumns().map(function(def) { return def.key; }).join(",");
    var sample = sampleFileEntries(entries || [], FILE_AUTOFIT_SAMPLE_LIMIT);
    var entrySig = sample.map(function(e) {
        return [
            e.name || "",
            e.type || "",
            e.size || 0,
            typeof e._directorySize === "number" ? e._directorySize : "",
            e._directorySizeState || "",
            e.mtime || 0,
            e.owner || "",
            e.perm || "",
            e.ext || ""
        ].join("\u0001");
    }).sort().join("\u0002");
    return [
        normalizeFilePathKey(S.bookmarkViewActive ? "bookmarks" : S.filePath),
        cols,
        S.fileVisibleActions.join(","),
        S.filesFilterText || "",
        S.showHiddenFiles ? "1" : "0",
        String((entries || []).length),
        entrySig
    ].join("\u0003");
}

function sampleFileEntries(entries, limit) {
    if (!entries || entries.length <= limit) return (entries || []).slice();
    var selected = entries.slice(0, Math.max(1, limit - 6));
    ["name", "owner", "perm", "ext"].forEach(function(key) {
        var longest = entries.reduce(function(best, entry) {
            return String(entry[key] || "").length > String(best[key] || "").length ? entry : best;
        }, entries[0]);
        if (selected.indexOf(longest) < 0) selected.push(longest);
    });
    return selected.slice(0, limit);
}

function ensureFileColumnMeasurer() {
    var measurer = document.getElementById("fileColumnTextMeasurer");
    if (!measurer) {
        measurer = document.createElement("table");
        measurer.id = "fileColumnTextMeasurer";
        document.body.appendChild(measurer);
    }
    measurer.className = "table table-sm file-column-text-measurer";
    return measurer;
}

function measureFileColumnCellWidth(def, e) {
    var measurer = ensureFileColumnMeasurer();
    if (def.key === "actions") {
        measurer.replaceChildren();
        var body = document.createElement("tbody");
        var row = document.createElement("tr");
        var cell = document.createElement("td");
        cell.className = "file-cell";
        row.appendChild(cell);
        body.appendChild(row);
        measurer.appendChild(body);
        appendFileEntryActions(cell, {
            path: "/__dashboard_action_measure__.sh",
            name: "__dashboard_action_measure__.sh",
            type: "file",
            can_read: true,
            can_edit: true,
            can_mutate: true
        }, "/__dashboard_action_measure__.sh", S.fileTarget);
        var measured = Math.ceil(Math.max(cell.getBoundingClientRect().width, cell.scrollWidth));
        measurer.replaceChildren();
        return measured;
    }
    measurer.innerHTML = '<tbody><tr>' + fileEntryCellHtml(def, e || {}, "") + '</tr></tbody>';
    var cell = measurer.querySelector("td");
    var width = cell ? Math.ceil(cell.getBoundingClientRect().width) : 0;
    measurer.innerHTML = "";
    return width;
}

function measureFileColumnHeaderWidth(def) {
    var measurer = ensureFileColumnMeasurer();
    measurer.innerHTML = '<thead><tr><th class="file-th file-col-' + def.key + '">' +
        esc(def.label || "") + (def.sortable ? fileSortIcon(def.key) : "") + '</th></tr></thead>';
    var th = measurer.querySelector("th");
    var width = th ? Math.ceil(th.getBoundingClientRect().width) : 0;
    measurer.innerHTML = "";
    return width;
}

function updateFileTableWidth() {
    var table = document.getElementById("fileTable");
    if (!table) return;
    var total = 0;
    getVisibleFileColumns().forEach(function(def) {
        total += Math.max(def.minWidth, Math.ceil(Number(S.fileColumnWidths[def.key] || def.minWidth)));
    });
    table.style.width = total + "px";
}

function autoFitFileColumnWidths(entries, force) {
    if (!S.fileColumnAutoWidth) return;
    var sig = fileAutoFitSignature(entries);
    if (!force && sig === S._fileAutoFitSignature) return;
    S._fileAutoFitSignature = sig;
    var cols = getVisibleFileColumns();
    var sample = sampleFileEntries(entries || [], FILE_AUTOFIT_SAMPLE_LIMIT);
    cols.forEach(function(def) {
        var maxW = measureFileColumnHeaderWidth(def);
        if (def.key === "actions") {
            maxW = Math.max(maxW, measureFileColumnCellWidth(def));
        } else {
            sample.forEach(function(e) {
                maxW = Math.max(maxW, measureFileColumnCellWidth(def, e));
            });
        }
        var buffer = def.key === "name" ? 6 : def.key === "actions" ? 4 : 8;
        var cap = def.key === "name" ? 3200 : def.key === "mtime" ? 230 : def.key === "actions" ? 480 : 260;
        var w = Math.max(def.minWidth, Math.min(cap, maxW + buffer));
        S.fileColumnWidths[def.key] = w;
    });
}

function fileSortIcon(key) {
    if (S.fileSortCol !== key) return '<i class="bi bi-chevron-expand ms-1"></i>';
    return S.fileSortAsc ? '<i class="bi bi-chevron-up ms-1"></i>' : '<i class="bi bi-chevron-down ms-1"></i>';
}

function renderFileTableHeader() {
    var thead = document.getElementById("fileTableHead");
    var table = document.getElementById("fileTable");
    if (!thead || !table) return;
    var cols = getVisibleFileColumns();
    var colgroup = "<colgroup>";
    var totalWidth = 0;
    cols.forEach(function(def) {
        var w = Number(S.fileColumnWidths[def.key] || def.minWidth);
        w = Math.max(def.minWidth, w);
        totalWidth += w;
        colgroup += '<col data-file-col="' + def.key + '" style="width:' + w + 'px">';
    });
    colgroup += "</colgroup>";
    var oldColgroup = table.querySelector("colgroup");
    if (oldColgroup) oldColgroup.remove();
    table.insertAdjacentHTML("afterbegin", colgroup);
    var html = '<tr oncontextmenu="showFileColumnMenu(event)">';
    cols.forEach(function(def) {
        var w = Math.max(def.minWidth, Number(S.fileColumnWidths[def.key] || def.minWidth));
        var sortAttrs = def.sortable ? ' onclick="sortFiles(event,\'' + def.key + '\')"' : '';
        var sortClass = def.sortable ? " sortable" : "";
        html += '<th class="file-th file-col-' + def.key + sortClass + '" data-file-col="' + def.key + '" style="width:' + w + 'px"' + sortAttrs + '>';
        if (def.key === "select") {
            html += '<input class="form-check-input file-select-checkbox" id="fileSelectAll" type="checkbox" aria-label="选择当前目录全部文件">';
        } else {
            html += '<span class="file-th-label">' + def.label + (def.sortable ? fileSortIcon(def.key) : '') + '</span>';
            html += '<span class="file-col-resizer" onclick="event.preventDefault();event.stopPropagation()" onmousedown="startFileColumnResize(event,\'' + def.key + '\')"></span>';
        }
        html += '</th>';
    });
    html += '</tr>';
    thead.innerHTML = html;
    table.style.width = totalWidth + "px";
}

function showFileColumnMenu(event) {
    if (event) {
        event.preventDefault();
        event.stopPropagation();
    }
    var menu = document.getElementById("fileColumnMenu");
    if (!menu) return false;
    var autoChecked = S.fileColumnAutoWidth ? " checked" : "";
    var html = '<div class="file-column-menu-title">显示栏目</div>';
    html += '<label class="file-column-menu-item">';
    html += '<input class="form-check-input me-2" type="checkbox"' + autoChecked + ' onchange="setFileColumnAutoWidth(this.checked)">';
    html += '<span>宽度自适应</span></label>';
    html += '<div class="file-column-menu-sep"></div>';
    FILE_COLUMN_DEFS.forEach(function(def) {
        if (def.configurable === false) return;
        var checked = S.fileColumns[def.key] !== false ? " checked" : "";
        var disabled = def.key === "name" ? " disabled" : "";
        html += '<label class="file-column-menu-item">';
        html += '<input class="form-check-input me-2" type="checkbox"' + checked + disabled + ' onchange="setFileColumnVisible(\'' + def.key + '\',this.checked)">';
        html += '<span>' + def.label + '</span></label>';
    });
    menu.innerHTML = html;
    var x = event ? event.clientX : 0;
    var y = event ? event.clientY : 0;
    menu.style.left = Math.min(x, window.innerWidth - 190) + "px";
    menu.style.top = Math.min(y, window.innerHeight - 260) + "px";
    menu.classList.remove("d-none");
    return false;
}

function setFileColumnAutoWidth(enabled) {
    S.fileColumnAutoWidth = !!enabled;
    S._fileAutoFitSignature = "";
    if (S.fileColumnAutoWidth) {
        if (S.bookmarkViewActive) renderBookmarkList({forceAutoFit: true});
        else renderFiles(S._lastFileEntries || [], {forceAutoFit: true});
    } else {
        renderFileTableHeader();
    }
    saveFileBrowserUiPrefs();
}

function setFileColumnVisible(key, visible) {
    if (key === "name" && !visible) return;
    S.fileColumns[key] = !!visible;
    S._fileAutoFitSignature = "";
    renderFileTableHeader();
    renderFiles(S._lastFileEntries || [], {forceAutoFit: true});
    saveFileBrowserUiPrefs();
}

function startFileColumnResize(event, key) {
    if (!event) return;
    event.preventDefault();
    event.stopPropagation();
    var def = getFileColumnDef(key);
    if (!def) return;
    if (S.fileColumnAutoWidth) {
        S.fileColumnAutoWidth = false;
        S._fileAutoFitSignature = "";
        saveFileBrowserUiPrefs();
    }
    S._fileColumnResize = {
        key: key,
        startX: event.clientX,
        startWidth: Math.max(def.minWidth, Number(S.fileColumnWidths[key] || def.minWidth)),
        minWidth: def.minWidth
    };
    S._suppressFileSortUntil = Date.now() + 500;
    document.body.classList.add("file-col-resizing");
}

function setFileLayoutMode(mode) {
    S.fileLayoutMode = mode === "tree" ? "tree" : "list";
    syncFileLayoutModeUi();
    saveFileBrowserUiPrefs();
}

function toggleFileSidebar() {
    setFileLayoutMode(S.fileLayoutMode === "tree" ? "list" : "tree");
}

function normalizeFileTreeRootMode(mode) {
    return mode === "home" ? "home" : "root";
}

function fileTreeRootPath() {
    if (normalizeFileTreeRootMode(S.fileTreeRootMode) === "home") {
        return currentFileHomePath();
    }
    return normalizeFilePathKey(currentFileTargetInfo().default_path || "/");
}

function fileTreeRootName() {
    return normalizeFileTreeRootMode(S.fileTreeRootMode) === "home" ?
        "家目录" : filePathRoot(fileTreeRootPath());
}

function filePathWithinTreeRoot(path) {
    var rootPath = fileTreeRootPath();
    var key = normalizeFilePathKey(path || rootPath);
    if (rootPath === "/") return key.charAt(0) === "/";
    var prefix = rootPath + (rootPath.slice(-1) === "/" ? "" : "/");
    return key === rootPath || key.indexOf(prefix) === 0;
}

function syncFileTreeRootControls() {
    syncFileTargetControls();
}

function resetFileTreeExpandedToRoot() {
    var rootPath = fileTreeRootPath();
    S._fileTreeExpanded = {};
    S._fileTreeExpanded[rootPath] = true;
    if (S._fileTreeReadable[rootPath] === undefined) S._fileTreeReadable[rootPath] = true;
}

function setFileTreeRootMode(mode) {
    var next = normalizeFileTreeRootMode(mode);
    var mgmt = S.fileTargetMap.mgmt || {
        target: "mgmt", kind: "login", host: "mgmt",
        label: "mgmt 登录节点", home_path: S.fileBrowserRoot || "/"
    };
    var targetPath = next === "home"
        ? normalizeFilePathKey(mgmt.home_path || S.fileBrowserRoot || "/")
        : "/";
    return switchFileTarget("mgmt", targetPath, {rootMode:next});
}

function loadFileTreeChildren(path, opts) {
    var url = fileApiUrl("/api/file-tree", {path:path, limit:500});
    return loadFileTreePath(path, opts, url);
}

function syncFileLayoutModeUi() {
    var treeMode = S.fileLayoutMode === "tree";
    var treeCol = document.getElementById("fileTreeCol");
    var treeSplitter = document.getElementById("fileTreeSplitter");
    var row = document.getElementById("fileRow");
    if (treeCol) {
        treeCol.classList.toggle("d-none", !treeMode);
        treeCol.style.flexBasis = Math.max(180, S._fileTreeWidth) + "px";
    }
    if (treeSplitter) treeSplitter.classList.toggle("d-none", !treeMode);
    if (row) row.classList.toggle("file-tree-mode", treeMode);
    var sidebarBtn = document.getElementById("btnFileSidebar");
    if (sidebarBtn) {
        sidebarBtn.classList.toggle("active", treeMode);
        sidebarBtn.title = treeMode ? "隐藏目录树侧栏" : "显示目录树侧栏";
    }
    syncFileTreeRootControls();
    if (treeMode) {
        var target = filePathWithinTreeRoot(S.filePath) ? S.filePath : fileTreeRootPath();
        expandFileTreeToPath(target || S.fileBrowserRoot || "/");
    }
}

function fileTreeCanBrowse(path) {
    var key = normalizeFilePathKey(path);
    return !!key && S._fileTreeReadable[key] !== false;
}

function loadFileTreePath(path, opts, preparedUrl) {
    opts = opts || {};
    var key = normalizeFilePathKey(path || "/");
    var requestTarget = S.fileTarget;
    var requestKey = "fileTree:" + fileLocationKey(key, requestTarget);
    if (S._fileTreeReadable[key] === false) {
        if (opts.notifyAccessDenied) showToast("无权限访问", 1000);
        return Promise.resolve([]);
    }
    if (S._fileTreeChildren[key]) return Promise.resolve(S._fileTreeChildren[key]);
    if (S._fileTreeLoading[key]) return S._fileTreeLoading[key];
    var body = document.getElementById("fileTreeBody");
    if (body && key === fileTreeRootPath()) body.innerHTML = '<div class="text-muted small p-2">正在加载目录树...</div>';
    var request = beginLatestRequest(requestKey);
    var url = preparedUrl || fileApiUrl("/api/file-tree", {path:key, limit:500}, requestTarget);
    S._fileTreeLoading[key] = fetch(url, {signal:request.signal})
        .then(function(r) {
            return r.json().then(function(d) {
                d._status = r.status;
                return d;
            });
        })
        .then(function(d) {
            if (!isLatestRequest(requestKey, request) || requestTarget !== S.fileTarget) return [];
            delete S._fileTreeLoading[key];
            if (d.error) {
                if (d._status === 403 || d.error === "Access denied") {
                    S._fileTreeReadable[key] = false;
                    if (opts.notifyAccessDenied) showToast("无权限访问", 1000);
                }
                S._fileTreeChildren[key] = [];
                S._fileTreeTruncated[key] = false;
                renderFileTree();
                return [];
            }
            var normalized = normalizeFilePathKey(d.path || key);
            S._fileTreeReadable[normalized] = d.can_read !== false;
            S._fileTreeChildren[normalized] = Array.isArray(d.entries) ? d.entries : [];
            S._fileTreeChildren[normalized].forEach(function(child) {
                S._fileTreeReadable[normalizeFilePathKey(child.path)] = child.can_read !== false;
            });
            S._fileTreeTruncated[normalized] = !!d.truncated;
            renderFileTree();
            return S._fileTreeChildren[normalized];
        })
        .catch(function(error) {
            if ((error && error.name === "AbortError") || requestTarget !== S.fileTarget) return [];
            delete S._fileTreeLoading[key];
            S._fileTreeChildren[key] = [];
            renderFileTree();
            return [];
        });
    return S._fileTreeLoading[key];
}

function expandFileTreeToPath(path) {
    if (S.fileLayoutMode !== "tree") return;
    var key = normalizeFilePathKey(path || "/");
    var rootPath = fileTreeRootPath();
    if (!filePathWithinTreeRoot(key)) key = rootPath;
    var rootParts = filePathSegments(rootPath);
    var parts = filePathSegments(key);
    var paths = [rootPath];
    var cur = rootPath;
    for (var i = rootParts.length; i < parts.length; i++) {
        cur = joinFilePath(cur, parts[i]);
        paths.push(cur);
    }
    var chain = Promise.resolve();
    paths.forEach(function(nodePath, idx) {
        chain = chain.then(function() {
            if (idx < paths.length - 1) S._fileTreeExpanded[normalizeFilePathKey(nodePath)] = true;
            return loadFileTreePath(nodePath);
        });
    });
    chain.then(renderFileTree);
}

function fileTreeDepth(path) {
    return filePathSegments(path).length;
}

function fileTreeParentPath(path) {
    return fileParentPath(path);
}

function visibleFileTreeChildren(path) {
    var key = normalizeFilePathKey(path);
    return sortFileEntriesForView((S._fileTreeChildren[key] || []).filter(function(child) {
        return S.showHiddenFiles || (!child.hidden && !isHiddenFileName(child.name));
    }));
}

function collectVisibleFileTreePaths(path, out) {
    var key = normalizeFilePathKey(path);
    out.push(key);
    if (!S._fileTreeExpanded[key]) return;
    visibleFileTreeChildren(key).forEach(function(child) {
        collectVisibleFileTreePaths(child.path, out);
    });
}

function collapseDeepestFileTreeLevel() {
    var visible = [];
    var rootPath = fileTreeRootPath();
    collectVisibleFileTreePaths(rootPath, visible);
    var maxDepth = visible.reduce(function(max, path) {
        return Math.max(max, fileTreeDepth(path));
    }, 0);
    if (maxDepth <= fileTreeDepth(rootPath)) return;
    var parents = {};
    visible.forEach(function(path) {
        if (fileTreeDepth(path) === maxDepth) parents[fileTreeParentPath(path)] = true;
    });
    Object.keys(parents).forEach(function(path) {
        S._fileTreeExpanded[path] = false;
    });
    renderFileTree();
}

function collapseFileTreeToCurrentLevel() {
    var rootPath = fileTreeRootPath();
    var current = normalizeFilePathKey(filePathWithinTreeRoot(S.filePath) ? S.filePath : rootPath);
    var parts = filePathSegments(current);
    var rootParts = filePathSegments(rootPath);
    var keepExpanded = {};
    keepExpanded[rootPath] = true;
    var cur = rootPath;
    for (var i = rootParts.length; i < parts.length - 1; i++) {
        cur = joinFilePath(cur, parts[i]);
        keepExpanded[cur] = true;
    }
    S._fileTreeExpanded = keepExpanded;
    renderFileTree();
    if (parts.length > 0) expandFileTreeToPath(current);
}

function toggleFileTreeNode(eventOrPath, pathMaybe) {
    var event = pathMaybe !== undefined ? eventOrPath : null;
    var path = pathMaybe !== undefined ? pathMaybe : eventOrPath;
    if (event) {
        event.preventDefault();
        event.stopPropagation();
    }
    var key = normalizeFilePathKey(path);
    if (!fileTreeCanBrowse(key)) {
        showToast("无权限访问", 1000);
        return false;
    }
    S._fileTreeExpanded[key] = !S._fileTreeExpanded[key];
    if (S._fileTreeExpanded[key]) loadFileTreePath(key, {notifyAccessDenied: true}).then(renderFileTree);
    else renderFileTree();
    return false;
}

function onFileTreeNodeClick(eventOrPath, pathMaybe) {
    var event = pathMaybe !== undefined ? eventOrPath : null;
    var path = pathMaybe !== undefined ? pathMaybe : eventOrPath;
    if (event) {
        event.preventDefault();
        event.stopPropagation();
    }
    var key = normalizeFilePathKey(path);
    if (!fileTreeCanBrowse(key)) {
        showToast("无权限访问", 1000);
        return false;
    }
    if (S._fileTreeClickTimer) clearTimeout(S._fileTreeClickTimer);
    S._fileTreeClickTimer = setTimeout(function() {
        S._fileTreeClickTimer = null;
        browsePath(key, {closeEditorOnSuccess: true});
    }, 180);
    return false;
}

function onFileTreeNodeDoubleClick(event, path) {
    if (event) {
        event.preventDefault();
        event.stopPropagation();
    }
    var key = normalizeFilePathKey(path);
    if (!fileTreeCanBrowse(key)) {
        showToast("无权限访问", 1000);
        return false;
    }
    if (S._fileTreeClickTimer) {
        clearTimeout(S._fileTreeClickTimer);
        S._fileTreeClickTimer = null;
    }
    S._fileTreeExpanded[key] = !S._fileTreeExpanded[key];
    if (S._fileTreeExpanded[key]) {
        loadFileTreePath(key, {notifyAccessDenied: true}).then(renderFileTree);
        browsePath(key, {closeEditorOnSuccess: true});
    } else {
        renderFileTree();
    }
    return false;
}

function fileItemFromRow(row) {
    if (!row) return null;
    return fileEntryItem({
        name: row.dataset.name || fileBaseName(row.dataset.path || ""),
        type: row.dataset.type || "file",
        can_read: row.dataset.canRead !== "false",
        can_edit: row.dataset.canEdit === "true",
        can_mutate: row.dataset.canMutate === "true"
    }, row.dataset.path || "", row.dataset.target || S.fileTarget);
}

function fileCommandItems(contextItem) {
    var selected = FILE_MANAGER.selectedItems();
    if (!contextItem) return selected;
    if (FILE_MANAGER.isSelected(contextItem)) return selected;
    return [contextItem];
}

function fileItemIsRunnable(item) {
    var ext = (String(item && item.name || item && item.path || "").split(".").pop() || "").toLowerCase();
    return !!(item && item.can_edit && ["sh", "bash", "sbatch"].indexOf(ext) >= 0);
}

function fileCommandEnabled(command, items) {
    items = items || [];
    if (!items.length) return false;
    if (command === "copy") {
        return items.every(function(item) {
            return item.can_read !== false && item.target === items[0].target;
        });
    }
    if (command === "download") {
        return items.every(function(item) { return item.can_read !== false; });
    }
    if (command === "move") {
        return items.every(function(item) {
            return item.can_mutate === true && item.target === items[0].target;
        });
    }
    if (command === "delete") {
        return items.every(function(item) { return item.can_mutate === true; });
    }
    if (command === "favorite") return true;
    if (command === "run") return items.length === 1 && fileItemIsRunnable(items[0]);
    return false;
}

function persistBookmarks() {
    fetch("/api/bookmarks", {
        method: "POST",
        headers: {"Content-Type": "application/json"},
        body: JSON.stringify({bookmarks: S.bookmarks})
    }).catch(function() {});
    saveSettingsToServer({bookmarks: S.bookmarks});
}

function favoriteFileItems(items) {
    if (!items.length) return;
    var allBookmarked = items.every(function(item) {
        return bookmarkIndex(item.path, item.target) >= 0;
    });
    items.forEach(function(item) {
        var index = bookmarkIndex(item.path, item.target);
        if (allBookmarked && index >= 0) S.bookmarks.splice(index, 1);
        else if (!allBookmarked && index < 0) {
            S.bookmarks.push({
                target:item.target,
                path:normalizeFilePathKey(item.path),
                type:item.type === "dir" ? "dir" : "file"
            });
        }
    });
    persistBookmarks();
    if (S.bookmarkViewActive) renderBookmarkList({preserveScroll:true});
    else renderFiles(S._lastFileEntries || [], {preserveScroll:true});
    showToast(allBookmarked ? "已取消收藏" : "已收藏", 1000);
}

function downloadFileItems(items) {
    items.forEach(function(item) {
        var endpoint = item.type === "dir" ? "/api/folder-download" : "/api/file-download";
        window.open(fileApiUrl(endpoint, {path:item.path}, item.target), "_blank");
    });
    if (items.length > 1) showToast("已发起 " + items.length + " 个下载", 1400);
}

function fileOperationRequest(url, options) {
    options = Object.assign({cache:"no-store"}, options || {});
    return fetch(url, options).then(function(response) {
        return response.json().catch(function() {
            return {error: "服务器返回无效响应"};
        }).then(function(payload) {
            if (!response.ok || (payload && payload.error)) {
                throw new Error((payload && payload.error) || ("HTTP " + response.status));
            }
            return payload;
        });
    });
}

function fileOperationKindLabel(kind) {
    return {copy:"复制", move:"移动", delete:"删除", pdf:"PDF 导出"}[kind] || String(kind || "-");
}

function fileOperationStateLabel(state) {
    return {
        planned:"已预检", running:"进行中", committed:"已完成", cancelled:"已取消",
        failed:"失败", interrupted:"被重启中断", undoing:"正在撤回",
        undone:"已撤回", undo_failed:"撤回失败"
    }[state] || String(state || "-");
}

function renderFileOperationProgress(operation) {
    if (!operation) return;
    S._activeFileOperation = operation;
    var panel = document.getElementById("fileOperationProgress");
    if (!panel) return;
    panel.classList.remove("d-none");
    var totalBytes = Number(operation.total_bytes || 0);
    var totalEntries = Number(operation.total_entries || 0);
    var completedBytes = Number(operation.completed_bytes || 0);
    var completedEntries = Number(operation.completed_entries || 0);
    var ratio = Number(operation.progress || 0);
    if (!totalBytes && totalEntries) ratio = completedEntries / totalEntries;
    ratio = Math.max(0, Math.min(1, ratio));
    var percent = Math.round(ratio * 100);
    setText("fileOperationProgressTitle", fileOperationKindLabel(operation.kind) + " · " + (operation.strategy || ""));
    setText("fileOperationProgressState", fileOperationStateLabel(operation.state));
    var bar = document.getElementById("fileOperationProgressBar");
    if (bar) {
        bar.style.width = percent + "%";
        bar.textContent = percent + "%";
        bar.classList.toggle("progress-bar-animated", operation.state === "running" || operation.state === "undoing");
        bar.classList.toggle("bg-success", operation.state === "committed" || operation.state === "undone");
        bar.classList.toggle("bg-danger", operation.state === "failed" || operation.state === "undo_failed");
        bar.parentElement.setAttribute("aria-valuenow", String(percent));
    }
    var detail = formatSize(completedBytes) + " / " + formatSize(totalBytes) +
        " · " + completedEntries + " / " + totalEntries + " 项";
    if (Number(operation.bytes_per_second || 0) > 0) {
        detail += " · " + formatSize(Number(operation.bytes_per_second)) + "/s";
    }
    if (operation.eta_seconds !== null && operation.eta_seconds !== undefined) {
        detail += " · 预计 " + Math.ceil(Number(operation.eta_seconds)) + " 秒";
    }
    if (operation.error) detail += " · " + operation.error;
    setText("fileOperationProgressDetail", detail);
    var cancel = document.getElementById("btnFileOperationCancel");
    if (cancel) cancel.classList.toggle("d-none", operation.state !== "running");
}

function showFileOperationCenter(tab) {
    var modalElement = document.getElementById("fileOperationModal");
    if (!modalElement) return;
    bootstrap.Modal.getOrCreateInstance(modalElement).show();
    var tabButton = document.getElementById(tab === "trash" ? "fileOpsTrashTab" : "fileOpsHistoryTab");
    if (tabButton) bootstrap.Tab.getOrCreateInstance(tabButton).show();
    loadFileOperationHistory();
    loadFileTrash();
}

function operationPathsSummary(operation) {
    var source = (operation.sources || []).map(function(item) {
        return esc(item.target || "") + " · " + esc(item.path || "");
    }).join("<br>");
    if (operation.destination) {
        source += "<br><span class=\"text-info\">→ " +
            esc(operation.destination.target || "") + " · " +
            esc(operation.destination.path || "") + "</span>";
    }
    return source;
}

function loadFileOperationHistory() {
    return fileOperationRequest("/api/file-operations?limit=10").then(function(items) {
        var body = document.getElementById("fileOperationHistoryBody");
        if (!body) return;
        if (!items.length) {
            body.innerHTML = '<tr><td colspan="6" class="text-muted text-center">尚无文件操作</td></tr>';
            return;
        }
        body.innerHTML = items.map(function(operation) {
            var when = new Date(Number(operation.created_at || 0) * 1000).toLocaleString();
            var action = operation.undoable ?
                '<button class="btn btn-sm btn-outline-info" onclick="undoFileOperation(\'' +
                escAttr(operation.id) + '\')"><i class="bi bi-arrow-counterclockwise me-1"></i>撤回</button>' : "";
            return "<tr><td class=\"text-nowrap\">" + esc(when) + "</td><td>" +
                esc(fileOperationKindLabel(operation.kind)) + "</td><td>" +
                esc(fileOperationStateLabel(operation.state)) + "</td><td class=\"text-nowrap\">" +
                esc(formatSize(Number(operation.total_bytes || 0))) + "</td><td class=\"small text-break\">" +
                operationPathsSummary(operation) + "</td><td>" + action + "</td></tr>";
        }).join("");
    }).catch(function(error) {
        var body = document.getElementById("fileOperationHistoryBody");
        if (body) body.innerHTML = '<tr><td colspan="6" class="text-danger text-center">' + esc(error.message) + '</td></tr>';
    });
}

function loadFileTrash() {
    return fileOperationRequest("/api/file-trash").then(function(items) {
        var body = document.getElementById("fileTrashBody");
        if (!body) return;
        if (!items.length) {
            body.innerHTML = '<tr><td colspan="5" class="text-muted text-center">回收站为空</td></tr>';
            return;
        }
        body.innerHTML = items.map(function(item) {
            var when = new Date(Number(item.deleted_at || 0) * 1000).toLocaleString();
            return "<tr><td class=\"text-nowrap\">" + esc(when) + "</td><td>" +
                esc(item.target) + "</td><td class=\"small text-break\">" +
                esc(item.original_path) + "</td><td class=\"text-nowrap\">" +
                esc(formatSize(Number(item.size || 0))) +
                '</td><td class="text-nowrap"><button class="btn btn-sm btn-outline-success me-1" onclick="restoreFileTrash(\'' +
                escAttr(item.id) + '\')">恢复</button><button class="btn btn-sm btn-outline-danger" onclick="purgeFileTrash(\'' +
                escAttr(item.id) + '\')">永久删除</button></td></tr>';
        }).join("");
    }).catch(function(error) {
        var body = document.getElementById("fileTrashBody");
        if (body) body.innerHTML = '<tr><td colspan="5" class="text-danger text-center">' + esc(error.message) + '</td></tr>';
    });
}

function waitForFileOperation(operationId) {
    return fileOperationRequest("/api/file-operations/" + encodeURIComponent(operationId)).then(function(operation) {
        renderFileOperationProgress(operation);
        if (["planned", "running", "undoing"].indexOf(operation.state) < 0) return operation;
        return new Promise(function(resolve) {
            S._fileOperationPollTimer = setTimeout(resolve, 250);
        }).then(function() { return waitForFileOperation(operationId); });
    });
}

function startTransactionalFileOperation(specification) {
    return fileOperationRequest("/api/file-operations/plan", {
        method: "POST",
        headers: {"Content-Type": "application/json"},
        body: JSON.stringify(specification)
    }).then(function(plan) {
        renderFileOperationProgress(plan);
        if (plan.requires_confirmation) {
            var reasons = (plan.confirmation_reasons || []).map(function(item) {
                return "• " + item;
            }).join("\n");
            var message = fileOperationKindLabel(plan.kind) + "预检完成\n" +
                "数据量：" + formatSize(Number(plan.total_bytes || 0)) + "\n" +
                "条目数：" + Number(plan.total_entries || 0) + "\n" +
                "策略：" + plan.strategy + "\n\n" + reasons + "\n\n确认执行？";
            if (!confirm(message)) {
                return fileOperationRequest(
                    "/api/file-operations/" + encodeURIComponent(plan.id) + "/cancel",
                    {method:"POST"}
                ).then(function() { return {state:"cancelled-before-start"}; });
            }
        }
        showFileOperationCenter("history");
        return fileOperationRequest("/api/file-operations/" + encodeURIComponent(plan.id) + "/start", {
            method: "POST",
            headers: {"Content-Type": "application/json"},
            body: JSON.stringify({confirmation_token: plan.confirmation_token})
        }).then(function() {
            return waitForFileOperation(plan.id);
        });
    }).then(function(operation) {
        if (operation.state === "cancelled-before-start") return operation;
        loadFileOperationHistory();
        loadFileTrash();
        if (operation.state !== "committed") {
            throw new Error(operation.error || (fileOperationStateLabel(operation.state)));
        }
        return operation;
    });
}

function cancelActiveFileOperation() {
    var operation = S._activeFileOperation;
    if (!operation || operation.state !== "running") return;
    fileOperationRequest("/api/file-operations/" + encodeURIComponent(operation.id) + "/cancel", {
        method:"POST"
    }).catch(function(error) { showToast("取消失败：" + error.message, 2500); });
}

function undoFileOperation(operationId) {
    if (!confirm("撤回这次文件操作？撤回后的目的文件会进入对应回收站。")) return;
    fileOperationRequest("/api/file-operations/" + encodeURIComponent(operationId) + "/undo", {
        method:"POST"
    }).then(function(operation) {
        renderFileOperationProgress(operation);
        refreshFiles();
        loadFileOperationHistory();
        loadFileTrash();
    }).catch(function(error) { showToast("撤回失败：" + error.message, 3500); });
}

function restoreFileTrash(trashId) {
    fileOperationRequest("/api/file-trash/" + encodeURIComponent(trashId) + "/restore", {
        method:"POST"
    }).then(function() {
        refreshFiles();
        loadFileTrash();
        showToast("已从回收站恢复", 1500);
    }).catch(function(error) { showToast("恢复失败：" + error.message, 3500); });
}

function purgeFileTrash(trashId) {
    if (!confirm("永久删除此回收站项目？此操作不能撤回。")) return;
    fileOperationRequest("/api/file-trash/" + encodeURIComponent(trashId) + "/purge", {
        method:"POST"
    }).then(function() {
        loadFileTrash();
        showToast("已永久删除", 1500);
    }).catch(function(error) { showToast("永久删除失败：" + error.message, 3500); });
}

function deleteFileItems(items) {
    if (!fileCommandEnabled("delete", items)) return Promise.resolve(false);
    return startTransactionalFileOperation({
        kind:"delete",
        sources:items.map(function(item) { return {target:item.target, path:item.path}; })
    }).then(function(operation) {
        if (operation.state === "cancelled-before-start") return false;
        FILE_MANAGER.clearSelection();
        refreshFiles();
        showToast("已移入回收站 " + items.length + " 项", 1500);
        return true;
    }).catch(function(error) {
        showToast("删除失败：" + error.message, 4000);
        return false;
    });
}

function setFileClipboard(mode, items) {
    if (!fileCommandEnabled(mode, items)) return;
    FILE_MANAGER.setClipboard(mode, items);
    showToast((mode === "move" ? "等待移动 " : "已复制 ") + items.length + " 项", 1200);
}

function pasteFileClipboard(destination) {
    var clipboard = FILE_MANAGER.getClipboard();
    if (!clipboard) return Promise.resolve(false);
    var target = S.fileTarget;
    if (!S.fileAllowWrite || S.bookmarkViewActive) {
        showToast("当前目录不可写", 1200);
        return Promise.resolve(false);
    }
    destination = normalizeFilePathKey(destination || S.filePath);
    var button = document.getElementById("btnFilePaste");
    if (button) button.disabled = true;
    return startTransactionalFileOperation({
        kind:clipboard.mode,
        sources:clipboard.items.map(function(item) {
            return {target:item.target, path:item.path};
        }),
        destination:{target:target, path:destination}
    }).then(function(operation) {
        if (operation.state === "cancelled-before-start") return false;
        if (clipboard.mode === "move") {
            FILE_MANAGER.clearClipboard();
            FILE_MANAGER.clearSelection();
        }
        refreshFiles();
        showToast(
            (clipboard.mode === "move" ? "移动" : "复制") +
            "完成：" + clipboard.items.length + " 项",
            1800
        );
        return true;
    }).catch(function(error) {
        showToast("粘贴失败：" + (error && error.message ? error.message : error), 3000);
        return false;
    }).then(function(result) {
        if (button) button.disabled = false;
        syncFileManagerUi();
        return result;
    });
}

function executeFileCommand(command, contextItem) {
    var items = fileCommandItems(contextItem);
    if (!fileCommandEnabled(command, items)) return;
    if (command === "copy" || command === "move") setFileClipboard(command, items);
    else if (command === "favorite") favoriteFileItems(items);
    else if (command === "download") downloadFileItems(items);
    else if (command === "delete") deleteFileItems(items);
    else if (command === "run") {
        var item = items[0];
        var ext = (item.name.split(".").pop() || "").toLowerCase();
        if (ext === "sbatch") submitSbatch(item.path);
        else runBash(item.path);
    }
}

function syncFileManagerUi() {
    document.querySelectorAll("#filesBody tr.file-row[data-path]").forEach(function(row) {
        var item = fileItemFromRow(row);
        var selected = FILE_MANAGER.isSelected(item);
        row.classList.toggle("file-selected", selected);
        row.classList.toggle("file-move-source", FILE_MANAGER.isMoveSource(item));
        row.setAttribute("aria-selected", selected ? "true" : "false");
        var checkbox = row.querySelector(".file-select-checkbox");
        if (checkbox) checkbox.checked = selected;
    });
    var visibleItems = (S._fileRenderedEntries || []).map(function(entry) {
        return fileEntryItem(entry, fileEntryPathForLocation(entry, S._fileRenderedLocation), entry.target || S.fileTarget);
    });
    var selectAll = document.getElementById("fileSelectAll");
    if (selectAll) {
        var selectedVisible = visibleItems.filter(function(item) { return FILE_MANAGER.isSelected(item); }).length;
        selectAll.checked = visibleItems.length > 0 && selectedVisible === visibleItems.length;
        selectAll.indeterminate = selectedVisible > 0 && selectedVisible < visibleItems.length;
    }
    var clipboard = FILE_MANAGER.getClipboard();
    var paste = document.getElementById("btnFilePaste");
    if (paste) {
        var canPaste = !!clipboard && S.fileAllowWrite && !S.bookmarkViewActive;
        paste.classList.toggle("d-none", !canPaste);
        paste.title = clipboard ?
            "粘贴 " + clipboard.items.length + " 项到当前目录" :
            "粘贴到当前目录";
    }
    document.querySelectorAll("#fileCommandToolbar [data-file-command]").forEach(function(button) {
        var command = button.dataset.fileCommand;
        button.disabled = !fileCommandEnabled(command, FILE_MANAGER.selectedItems());
    });
    if (typeof DashboardMobile !== "undefined") DashboardMobile.syncFileControls(visibleItems);
    syncBookmarkButton();
}

function contextMenuButton(menu, label, icon, handler, disabled) {
    var button = document.createElement("button");
    button.type = "button";
    button.disabled = !!disabled;
    button.appendChild(domIcon(icon));
    button.appendChild(document.createTextNode(label));
    button.addEventListener("click", function(event) {
        event.stopPropagation();
        menu.classList.add("d-none");
        if (!button.disabled) handler();
    });
    menu.appendChild(button);
}

function contextMenuSeparator(menu) {
    var separator = document.createElement("div");
    separator.className = "file-context-menu-separator";
    menu.appendChild(separator);
}

function showFileContextMenu(event, contextItem) {
    event.preventDefault();
    event.stopPropagation();
    var menu = document.getElementById("fileContextMenu");
    if (!menu) return;
    if (contextItem && !FILE_MANAGER.isSelected(contextItem)) FILE_MANAGER.select(contextItem);
    clearDom(menu);
    if (contextItem) {
        contextMenuButton(menu, "打开", "bi bi-folder2-open", function() {
            if (S.bookmarkViewActive) {
                navigateToFilePath(contextItem.path, {
                    target: contextItem.target,
                    fromLocation: fileNavLocation()
                });
            } else {
                openFileEntry(
                    contextItem.path,
                    contextItem.type,
                    contextItem.name,
                    contextItem.can_read,
                    contextItem.target
                );
            }
        }, contextItem.can_read === false);
        FILE_ACTION_KEYS.forEach(function(command) {
            var labels = {copy:"复制", move:"移动", favorite:"收藏", download:"下载", run:"运行", delete:"删除"};
            var icons = {copy:"bi bi-copy", move:"bi bi-scissors", favorite:"bi bi-star", download:"bi bi-download", run:"bi bi-play-fill", delete:"bi bi-trash"};
            contextMenuButton(menu, labels[command], icons[command], function() {
                executeFileCommand(command, contextItem);
            }, !fileCommandEnabled(command, fileCommandItems(contextItem)));
        });
        contextMenuSeparator(menu);
    }
    var clipboard = FILE_MANAGER.getClipboard();
    if (clipboard) {
        if (contextItem && contextItem.type === "dir") {
            contextMenuButton(menu, "粘贴到文件夹中", "bi bi-folder-symlink", function() {
                pasteFileClipboard(contextItem.path);
            }, contextItem.can_mutate !== true);
        }
        contextMenuButton(menu, "粘贴到此目录", "bi bi-clipboard-check", function() {
            pasteFileClipboard(S.filePath);
        }, !S.fileAllowWrite);
        contextMenuSeparator(menu);
    }
    contextMenuButton(menu, "上一级", "bi bi-arrow-up", browseParent, !S.filePath || S.filePath === "/");
    contextMenuButton(menu, "主目录", "bi bi-house-fill", browseHome, false);
    contextMenuButton(menu, "刷新", "bi bi-arrow-clockwise", refreshFiles, false);
    contextMenuButton(menu, "上传", "bi bi-upload", showUploadDialog, !S.fileAllowWrite);
    contextMenuButton(menu, "新建文件夹", "bi bi-folder-plus", createFolder, !S.fileAllowWrite);
    contextMenuButton(menu, S.showFolderSizes ? "关闭文件夹大小" : "显示文件夹大小", "bi bi-pie-chart", toggleFolderSizes, false);
    var failedDirectorySizes = retryableDirectorySizeEntries();
    if (S.showFolderSizes && !S._directorySizeScanActive && failedDirectorySizes.length) {
        contextMenuButton(menu, "重试失败文件夹", "bi bi-arrow-repeat", retryFailedDirectorySizes, false);
    }
    contextMenuButton(menu, S.bookmarkViewActive ? "返回目录" : "收藏夹", "bi bi-star", toggleBookmarkView, false);
    contextMenuButton(menu, S.fileLayoutMode === "tree" ? "隐藏目录树" : "显示目录树", "bi bi-layout-sidebar-inset", toggleFileSidebar, false);
    contextMenuButton(menu, S.showHiddenFiles ? "隐藏隐藏文件" : "显示隐藏文件", "bi bi-eye", toggleHiddenFiles, false);
    contextMenuButton(menu, "筛选", "bi bi-funnel", function() {
        var input = document.getElementById("filesFilterInput");
        if (input) { input.focus(); input.select(); }
    }, false);
    var x = Math.min(event.clientX, window.innerWidth - 232);
    var estimatedHeight = Math.min(window.innerHeight - 16, menu.childElementCount * 36 + 16);
    var y = Math.min(event.clientY, window.innerHeight - estimatedHeight);
    menu.style.left = Math.max(8, x) + "px";
    menu.style.top = Math.max(8, y) + "px";
    menu.classList.remove("d-none");
}

function bindFileCommandControls() {
    var toolbar = document.getElementById("fileCommandToolbar");
    if (toolbar && !toolbar.dataset.commandsBound) {
        toolbar.dataset.commandsBound = "1";
        toolbar.addEventListener("click", function(event) {
            var button = event.target.closest("[data-file-command]");
            if (!button || button.disabled) return;
            executeFileCommand(button.dataset.fileCommand);
        });
    }
    var head = document.getElementById("fileTableHead");
    if (head && !head.dataset.selectionBound) {
        head.dataset.selectionBound = "1";
        head.addEventListener("change", function(event) {
            if (!event.target.matches("#fileSelectAll")) return;
            if (event.target.checked) {
                FILE_MANAGER.selectAll((S._fileRenderedEntries || []).map(function(entry) {
                    return fileEntryItem(entry, fileEntryPathForLocation(entry, S._fileRenderedLocation), entry.target || S.fileTarget);
                }));
            } else {
                FILE_MANAGER.clearSelection();
            }
        });
    }
    var browser = document.getElementById("fileBrowserCol");
    if (browser && !browser.dataset.contextBound) {
        browser.dataset.contextBound = "1";
        browser.addEventListener("contextmenu", function(event) {
            var row = event.target.closest("#filesBody tr.file-row[data-path]");
            showFileContextMenu(event, fileItemFromRow(row));
        });
    }
}

function bindFileActionDelegation() {
    var tree = document.getElementById("fileTreeBody");
    if (tree && !tree.dataset.actionsBound) {
        tree.dataset.actionsBound = "1";
        tree.addEventListener("click", function(event) {
            var target = event.target.closest("[data-action]");
            if (!target || !tree.contains(target)) return;
            var action = target.dataset.action;
            var path = target.dataset.path || "";
            if (action === "tree-toggle") {
                event.stopPropagation();
                toggleFileTreeNode(event, path);
            } else if (action === "tree-open") {
                onFileTreeNodeClick(event, path);
            }
        });
        tree.addEventListener("dblclick", function(event) {
            var target = event.target.closest('[data-action="tree-open"]');
            if (target && tree.contains(target)) {
                onFileTreeNodeDoubleClick(event, target.dataset.path || "");
            }
        });
    }
    var files = document.getElementById("filesBody");
    if (files && !files.dataset.actionsBound) {
        files.dataset.actionsBound = "1";
        files.addEventListener("click", function(event) {
            var target = event.target.closest("[data-action]");
            var row = event.target.closest("tr.file-row[data-path]");
            if (!row || !files.contains(row)) return;
            if (!target) target = row;
            var action = target.dataset.action;
            var path = target.dataset.path || "";
            var item = fileItemFromRow(row);
            if (action === "open-entry" || action === "bookmark-open" || action === "select-entry") {
                // Keep native checkbox activation: canceling it rolls back checked after UI sync.
                FILE_MANAGER.select(item, {
                    additive: action === "select-entry" || !!(event.ctrlKey || event.metaKey),
                    range: !!(event.shiftKey && (event.ctrlKey || event.metaKey))
                });
                var singleTap = !S.fileDoubleClickOpen || (typeof DashboardMobile !== "undefined" && DashboardMobile.isPhone());
                if (action === "open-entry" && singleTap && !event.ctrlKey && !event.metaKey && !event.shiftKey) {
                    openFileEntry(
                        path,
                        target.dataset.type || "",
                        target.dataset.name || "",
                        target.dataset.canRead !== "false",
                        target.dataset.target || S.fileTarget
                    );
                } else if (action === "bookmark-open" && singleTap && !event.ctrlKey && !event.metaKey && !event.shiftKey) {
                    navigateToFilePath(path, {
                        target: target.dataset.target,
                        fromLocation: fileNavLocation()
                    });
                }
                return;
            }
            event.stopPropagation();
            if (action === "file-command") executeFileCommand(target.dataset.command, item);
            else if (action === "folder-download") downloadFolder(path);
            else if (action === "delete-file") deleteFile(path);
            else if (action === "submit-sbatch") submitSbatch(path);
            else if (action === "run-bash") runBash(path);
            else if (action === "file-download") return;
        });
        files.addEventListener("dblclick", function(event) {
            if (typeof DashboardMobile !== "undefined" && DashboardMobile.isPhone()) return;
            if (!S.fileDoubleClickOpen || event.target.closest("button,a,input,[data-action]:not(.file-row)")) return;
            var row = event.target.closest("tr.file-row[data-path]");
            if (!row || !files.contains(row)) return;
            event.preventDefault();
            var item = fileItemFromRow(row);
            if (row.dataset.action === "bookmark-open") {
                navigateToFilePath(item.path, {
                    target: item.target,
                    fromLocation: fileNavLocation()
                });
            } else {
                openFileEntry(item.path, item.type, item.name, item.can_read, item.target);
            }
        });
    }
}

function renderFileTree() {
    var body = document.getElementById("fileTreeBody");
    if (!body) return;
    var rootPath = fileTreeRootPath();
    if (S._fileTreeExpanded[rootPath] === undefined) S._fileTreeExpanded[rootPath] = true;
    clearDom(body);
    body.appendChild(renderFileTreeNode(rootPath, fileTreeRootName(), 0));
}

function renderFileTreeNode(path, name, depth) {
    var key = normalizeFilePathKey(path);
    var expanded = !!S._fileTreeExpanded[key];
    var children = visibleFileTreeChildren(key);
    var loading = !!S._fileTreeLoading[key];
    var current = normalizeFilePathKey(S.filePath) === key;
    var browseable = fileTreeCanBrowse(key);
    var toggleIcon = loading ? "bi-hourglass-split" : expanded ? "bi-chevron-down" : "bi-chevron-right";
    var folderCls = browseable ? "text-warning" : "text-secondary";
    var fragment = document.createDocumentFragment();
    var node = document.createElement("div"); node.className = "file-tree-node " + (current ? "active " : "") + (browseable ? "" : "readonly ");
    node.style.paddingLeft = (depth * 16 + 6) + "px"; node.title = key; node.dataset.path = key; node.dataset.action = "tree-open";
    var toggle = document.createElement("button"); toggle.type = "button"; toggle.className = "file-tree-toggle"; toggle.title = "展开/收起";
    toggle.dataset.action = "tree-toggle"; toggle.dataset.path = key; toggle.appendChild(domIcon(toggleIcon)); node.appendChild(toggle);
    var label = document.createElement("span"); label.className = "file-tree-name"; label.appendChild(domIcon("bi-folder-fill " + folderCls + " me-1")); label.appendChild(document.createTextNode(String(name || ""))); node.appendChild(label); fragment.appendChild(node);
    if (expanded) {
        children.forEach(function(child) {
            fragment.appendChild(renderFileTreeNode(child.path, child.name, depth + 1));
        });
        if (S._fileTreeTruncated[key]) {
            var truncated = document.createElement("div"); truncated.className = "file-tree-truncated"; truncated.style.paddingLeft = ((depth + 1) * 16 + 26) + "px"; truncated.textContent = "已截断，目录过多"; fragment.appendChild(truncated);
        }
    }
    return fragment;
}

/* 磁盘空间信息 */
function loadDiskInfo() {
    var path = S.filePath || S.fileBrowserRoot || "/";
    var request = beginLatestRequest("fileDisk");
    var requestTarget = S.fileTarget;
    fetch(fileApiUrl("/api/disk-info", {path:path}, requestTarget), {signal:request.signal})
        .then(function(r) { return r.json(); })
        .then(function(d) {
            if (!isLatestRequest("fileDisk", request) || requestTarget !== S.fileTarget) return;
            var el = document.getElementById("diskInfoText");
            if (!el) return;
            if (d.error) {
                el.textContent = "";
                el.title = "目标: " + requestTarget + "\n磁盘信息不可用";
                return;
            }
            var total = formatSizeAuto(d.total);
            var availableBytes = d.avail !== undefined ? d.avail : d.free;
            var avail = formatSizeAuto(availableBytes);
            var used = formatSizeAuto(d.used);
            var pct = d.total > 0 ? Math.round((d.total - availableBytes) / d.total * 100) : 0;
            var mountLabel = d.mount || currentFileTargetInfo().host || requestTarget;
            var txt = mountLabel + " 剩余:" + avail + "/" + total;
            if (d.user_usage > 0) {
                txt += " | 我的目录:" + formatSizeAuto(d.user_usage);
            } else if (d.du_computing) {
                txt += " | 我的目录:计算中...";
            }
            el.textContent = txt;
            el.title = "目标: " + requestTarget + "\n分区: " + mountLabel + "\n总量: " + total + "\n已用: " + used + " (" + pct + "%)\n可用: " + avail;
            if (d.user_usage > 0) el.title += "\n我的目录 (" + (d.user_path || "") + "): " + formatSizeAuto(d.user_usage);
        })
        .catch(function(error) { if (!error || error.name !== "AbortError") console.warn("disk info failed:", error); });
}
function formatSizeAuto(bytes) {
    if (bytes < 0) return "-";
    if (bytes < 1024) return bytes + "B";
    if (bytes < 1048576) return (bytes/1024).toFixed(1) + "KB";
    if (bytes < 1073741824) return (bytes/1048576).toFixed(1) + "MB";
    if (bytes < 1099511627776) return (bytes/1073741824).toFixed(1) + "GB";
    return (bytes/1099511627776).toFixed(1) + "TB";
}

function compareFileEntriesForView(a, b, dirFirst) {
    if (dirFirst !== false && a.type !== b.type) return a.type === "dir" ? -1 : 1;
    var sc = S.fileSortCol;
    if (sc === "size" && S.showFolderSizes && a.type === "dir" && b.type === "dir") {
        var aKnown = typeof a._directorySize === "number";
        var bKnown = typeof b._directorySize === "number";
        if (aKnown !== bKnown) return aKnown ? -1 : 1;
    }
    var va = sc === "ext" ? fileEntryTypeLabel(a) :
        (sc === "size" && a.type === "dir" && typeof a._directorySize === "number" ? a._directorySize : a[sc]);
    var vb = sc === "ext" ? fileEntryTypeLabel(b) :
        (sc === "size" && b.type === "dir" && typeof b._directorySize === "number" ? b._directorySize : b[sc]);
    if (sc === "size" || sc === "mtime") {
        va = Number(va || 0);
        vb = Number(vb || 0);
        return S.fileSortAsc ? va - vb : vb - va;
    }
    va = String(va || "").toLowerCase();
    vb = String(vb || "").toLowerCase();
    return S.fileSortAsc ? va.localeCompare(vb) : vb.localeCompare(va);
}

function sortFileEntriesForView(entries, dirFirst) {
    return (entries || []).slice().sort(function(a, b) {
        return compareFileEntriesForView(a, b, dirFirst);
    });
}

function sortFiles(event, col) {
    if (typeof event === "string" && col === undefined) {
        col = event;
        event = null;
    }
    if (event && event.target && event.target.closest && event.target.closest(".file-col-resizer")) return;
    if (Date.now() < (S._suppressFileSortUntil || 0)) return;
    if (S.fileSortCol === col) S.fileSortAsc = !S.fileSortAsc;
    else { S.fileSortCol = col; S.fileSortAsc = true; }
    renderFiles(S._lastFileEntries || [], {preserveScroll: true});
    if (S.fileLayoutMode === "tree") renderFileTree();
}
function toggleFolderSizes() {
    S.showFolderSizes = !S.showFolderSizes;
    stopDirectorySizes();
    S._directorySizeForce = false;
    syncFolderSizeControls();
    saveSettingsToServer({showFolderSizes:S.showFolderSizes});
    renderFiles(S._lastFileEntries || [], {preserveScroll:true});
}

function syncFolderSizeControls() {
    var btn = document.getElementById("btnFolderSizes");
    if (btn) {
        btn.classList.toggle("active", S.showFolderSizes);
        btn.title = S.showFolderSizes ? "停止显示文件夹大小" : "显示文件夹大小";
    }
    syncFolderSizeRetryControl();
}

function isReadableDirectorySizeEntry(entry) {
    return entry.type === "dir" && entry.can_read !== false;
}

function directorySizePending(entry) {
    return isReadableDirectorySizeEntry(entry) && !entry._directorySizeState;
}

function retryableDirectorySizeEntries() {
    return (S._fileRenderedEntries || []).filter(function(entry) {
        var state = entry._directorySizeState;
        return isReadableDirectorySizeEntry(entry) &&
            (state === "timeout" || state === "error" || state === "busy" || state === "partial");
    });
}

function syncFolderSizeRetryControl() {
    var btn = document.getElementById("btnRetryFolderSizes");
    if (!btn) return;
    var unavailable = (
        !S.showFolderSizes
        || S.bookmarkViewActive
        || S._directorySizeScanActive
    );
    if (unavailable) {
        btn.classList.add("d-none");
        btn.disabled = true;
        return;
    }
    var failed = retryableDirectorySizeEntries();
    btn.classList.toggle("d-none", failed.length === 0);
    btn.disabled = failed.length === 0;
    btn.title = failed.length > 0
        ? "仅重试当前页面中 " + failed.length + " 个失败文件夹"
        : "当前页面没有失败文件夹";
}

function retryFailedDirectorySizes() {
    if (!directorySizeLocation() || S._directorySizeScanActive) return;
    S._directorySizeRetry = retryableDirectorySizeEntries();
    S._directorySizeRetryCanResume = S._directorySizePaused;
    S._directorySizeTransportFailures = 0;
    scheduleDirectorySizes();
}

function setDirectorySizeProgress(done, total, failed, active, more) {
    var progress = document.getElementById("folderSizeProgress");
    var btn = document.getElementById("btnFolderSizes");
    S._directorySizeScanActive = !!active;
    if (btn) btn.classList.toggle("file-size-loading", !!active);
    syncFolderSizeRetryControl();
    if (!progress) return;
    if (!S.showFolderSizes || (total <= 0 && !more)) {
        progress.textContent = "";
        progress.classList.add("d-none");
        return;
    }
    progress.classList.remove("d-none");
    var text = total > 0 ? "大小 " + done + "/" + total : "";
    if (failed > 0) text += " · " + failed + " 未完成";
    if (more) text += (text ? " · " : "") + "滚动计算其他文件夹";
    progress.textContent = text;
    progress.classList.toggle("text-warning", failed > 0);
    progress.classList.toggle("text-muted", failed === 0);
}

function renderDirectorySizeCell(cell, entry) {
    clearDom(cell);
    cell.classList.remove("text-muted", "text-warning");
    cell.title = "";
    if (!S.showFolderSizes) {
        cell.textContent = "-";
        return;
    }
    var state = entry._directorySizeState || (entry.can_read === false ? "error" : "pending");
    if (typeof entry._directorySize === "number" && state !== "loading") {
        cell.textContent = formatSize(entry._directorySize);
        if (state === "partial") {
            cell.textContent = "≥ " + cell.textContent;
            cell.classList.add("text-warning");
            cell.title = "部分内容未能读取；可点击重试失败文件夹";
        } else if (state === "stale") {
            cell.classList.add("text-muted");
            cell.title = "缓存值；点击刷新可重新计算";
        } else if (state === "cached") {
            cell.title = "缓存值";
        } else {
            cell.title = "已计算";
        }
        return;
    }
    cell.classList.add("text-muted");
    if (state === "loading") {
        var spinner = document.createElement("span");
        spinner.className = "spinner-border spinner-border-sm";
        spinner.setAttribute("aria-label", "正在计算");
        cell.appendChild(spinner);
        cell.title = "正在计算";
    } else if (state === "timeout") {
        cell.textContent = "超时";
        cell.classList.add("text-warning");
        cell.title = "该目录在单次时间预算内未完成；可点击重试失败文件夹";
    } else if (state === "busy") {
        cell.textContent = "繁忙";
        cell.classList.add("text-warning");
        cell.title = "目录大小服务正在处理其他请求；可点击重试失败文件夹";
    } else if (state === "error") {
        cell.textContent = "失败";
        cell.classList.add("text-warning");
        cell.title = "目录大小计算失败；可点击重试失败文件夹";
    } else {
        cell.textContent = "…";
        cell.title = "等待计算";
    }
}

function updateDirectorySizeCell(entry) {
    var path = entry.path || fileChildPath(entry.name);
    var row = S._fileRowsByPath[path];
    if (!row) return;
    var cell = row.querySelector('td[data-file-col="size"]');
    if (cell) renderDirectorySizeCell(cell, entry);
}

function directorySizeLocation() {
    var location = S._fileRenderedLocation;
    if (S.showFolderSizes && S.activeTab === "files" && !document.hidden &&
            !S.bookmarkViewActive && !S._directorySizeBrowseRequest &&
            location && location.type === "path" && location.target === S.fileTarget &&
            location.path === normalizeFilePathKey(S.filePath)) {
        return location;
    }
    return null;
}

function stopDirectorySizes() {
    if (S._directorySizeFrame != null) cancelAnimationFrame(S._directorySizeFrame);
    S._directorySizeFrame = null;
    abortLatestRequest("fileSizeCache");
    abortLatestRequest("fileSizes");
    var scan = S._directorySizeScan;
    if (scan && scan.entry._directorySizeState === "loading") {
        scan.entry._directorySizeState = scan.previousState;
        updateDirectorySizeCell(scan.entry);
    }
    S._directorySizeRetry = [];
    S._directorySizeRetryCanResume = false;
    S._directorySizePaused = false;
    S._directorySizeTransportFailures = 0;
    setDirectorySizeProgress(0, 0, 0, false);
}

function scheduleDirectorySizes(resume) {
    if (!directorySizeLocation()) return;
    if (resume && S._directorySizePaused) {
        S._directorySizePaused = false;
        S._directorySizeTransportFailures = 0;
    }
    if (S._directorySizeFrame != null) return;
    S._directorySizeFrame = requestAnimationFrame(function() {
        S._directorySizeFrame = null;
        loadDirectorySizes();
    });
}

function directorySizeViewportEntries() {
    var browser = document.getElementById("fileBrowserCol");
    var body = document.getElementById("filesBody");
    var entries = S._fileRenderedEntries || [];
    if (!browser || !body || !entries.length || !browser.clientHeight) return [];
    var viewport = browser.getBoundingClientRect();
    var head = document.querySelector("#fileTableHead th");
    var top = Math.max(0, viewport.top, head ? head.getBoundingClientRect().bottom : 0);
    var bottom = Math.min(viewport.top + browser.clientHeight, document.documentElement.clientHeight);
    if (bottom <= top) return [];
    var rows = body.children;
    var count = Math.min(rows.length, entries.length);
    // Find the first visible row without measuring every rendered row.
    var first = 0;
    var end = count;
    while (first < end) {
        var middle = (first + end) >> 1;
        if (rows[middle].getBoundingClientRect().bottom <= top) first = middle + 1;
        else end = middle;
    }
    if (first === count || rows[first].getBoundingClientRect().top >= bottom) return [];
    var last = first + 1;
    while (last < count && rows[last].getBoundingClientRect().top < bottom) last += 1;
    var margin = 2;
    return entries.slice(first, last)
        .concat(entries.slice(last, Math.min(count, last + margin)),
            entries.slice(Math.max(0, first - margin), first).reverse())
        .filter(isReadableDirectorySizeEntry);
}

function loadCachedDirectorySizes(entries, location) {
    var endpoint = "/api/directory-sizes/cached";
    var target = location.target;
    var paths = new Map();
    var baseLength = fileApiUrl(endpoint, {}, target).length;
    var queryLength = baseLength;
    for (var i = 0; i < entries.length && paths.size < 32; i++) {
        var entry = entries[i];
        if (entry._directorySizeCacheChecked) continue;
        var path = fileEntryPathForLocation(entry, location);
        if (paths.has(path)) continue;
        var encodedLength = encodeURIComponent(path).length + "&path=".length;
        // Keep enough space for the HTTP request line on the proxy and Agent.
        if (path.length > 4096 || encodedLength + baseLength > 7000) {
            entry._directorySizeCacheChecked = true;
            continue;
        }
        if (queryLength + encodedLength > 7000) break;
        queryLength += encodedLength;
        paths.set(path, entry);
    }
    if (!paths.size) return false;

    var request = beginLatestRequest("fileSizeCache");
    var url = fileApiUrl(endpoint, {path:Array.from(paths.keys())}, target);
    fetch(url, {signal:request.signal}).then(function(response) {
        if (!isLatestRequest("fileSizeCache", request)) return;
        if (response.status === 404) S._directorySizeCacheUnavailable.add(target);
        return response.ok ? response.json() : undefined;
    }).catch(function() {
        // The scan endpoint remains usable when the optional cache lookup fails.
    }).then(function(data) {
        if (!isLatestRequest("fileSizeCache", request)) return;
        var sizes = (data && data.sizes) || {};
        var states = (data && data.states) || {};
        paths.forEach(function(entry, path) {
            entry._directorySizeCacheChecked = true;
            if (typeof sizes[path] === "number" && (states[path] === "cached" || states[path] === "stale")) {
                entry._directorySize = sizes[path];
                entry._directorySizeState = states[path];
                updateDirectorySizeCell(entry);
                if (S.fileSortCol === "size") S._directorySizeNeedsSort = true;
            }
        });
    }).finally(function() {
        if (!isLatestRequest("fileSizeCache", request)) return;
        delete S._requests.fileSizeCache;
        scheduleDirectorySizes();
    });
    return true;
}

function scanDirectorySize(entry, location, force, retrying) {
    var path = fileEntryPathForLocation(entry, location);
    var request = beginLatestRequest("fileSizes");
    var scan = {entry:entry, previousState:entry._directorySizeState};
    S._directorySizeScan = scan;
    entry._directorySizeState = "loading";
    updateDirectorySizeCell(entry);
    var params = {path:path, timeout:S.directorySizeTimeoutSec};
    if (force) params.force = 1;
    var url = fileApiUrl("/api/directory-sizes", params, location.target);
    fetch(url, {signal:request.signal}).then(function(response) {
        if (response.status === 504) return {state:"timeout", transportFailure:true};
        if (!response.ok) throw new Error("HTTP " + response.status);
        return response.json().then(function(data) {
            var details = data.details && data.details[path];
            var state = data.states && data.states[path];
            var size = data.sizes && data.sizes[path];
            if (typeof size === "number") {
                return {size:size, state:details && details.errors > 0 ? "partial" : state || "ready"};
            }
            return {state:state === "timeout" || state === "busy" ? state : "error"};
        });
    }).catch(function() {
        return {state:"error", transportFailure:true};
    }).then(function(result) {
        if (!isLatestRequest("fileSizes", request)) return;
        if (typeof result.size === "number") entry._directorySize = result.size;
        else delete entry._directorySize;
        entry._directorySizeState = result.state;
        if (S.fileSortCol === "size") S._directorySizeNeedsSort = true;
        updateDirectorySizeCell(entry);
        S._directorySizeTransportFailures = result.transportFailure
            ? (S._directorySizeTransportFailures || 0) + 1 : 0;
        if (retrying && (typeof result.size !== "number" || result.state === "partial")) {
            S._directorySizeRetryCanResume = false;
        }
        if (result.state === "busy" || S._directorySizeTransportFailures >= 3) {
            S._directorySizePaused = true;
            S._directorySizeRetry = [];
        } else if (retrying && !S._directorySizeRetry.length && S._directorySizeRetryCanResume) {
            S._directorySizePaused = false;
            S._directorySizeForce = false;
        }
    }).finally(function() {
        if (isLatestRequest("fileSizes", request)) delete S._requests.fileSizes;
        // Hold the scan slot until even an aborted fetch has settled.
        S._directorySizeScan = null;
        scheduleDirectorySizes();
    });
}

function loadDirectorySizes() {
    var location = directorySizeLocation();
    if (!location) return;
    var viewport = directorySizeViewportEntries();
    var pending = viewport.filter(directorySizePending);
    var retry = S._directorySizeRetry || [];
    if (retry.length) {
        var shown = new Set(S._fileRenderedEntries);
        retry = S._directorySizeRetry = retry.filter(function(entry) { return shown.has(entry); });
    }
    var caching = !!S._requests.fileSizeCache;
    if (!caching && !retry.length && !S._directorySizeForce &&
            !S._directorySizeCacheUnavailable.has(location.target)) {
        caching = loadCachedDirectorySizes(pending, location);
    }
    if (!caching && !S._directorySizeScan) {
        if (retry.length) scanDirectorySize(retry.shift(), location, true, true);
        else if (pending.length && !S._directorySizePaused) scanDirectorySize(pending[0], location, S._directorySizeForce);
    }
    var active = caching || !!S._directorySizeScan;
    if (!active && S._directorySizeNeedsSort) {
        S._directorySizeNeedsSort = false;
        if (S.fileSortCol === "size") {
            renderFiles(S._lastFileEntries || [], {preserveScroll:true, directorySizeResort:true});
            viewport = directorySizeViewportEntries();
        }
    }
    var completed = viewport.filter(function(entry) {
        return entry._directorySizeState && entry._directorySizeState !== "loading";
    });
    var failed = completed.filter(function(entry) {
        return typeof entry._directorySize !== "number" || entry._directorySizeState === "partial";
    }).length;
    var more = false;
    if (!active) {
        var visible = new Set(viewport);
        more = (S._fileRenderedEntries || []).some(function(entry) {
            return directorySizePending(entry) && !visible.has(entry);
        });
    }
    setDirectorySizeProgress(completed.length, viewport.length, failed, active, more);
}

function toggleFileViewMode() {
    if (S.fileViewMode === "full") {
        S.fileViewMode = "split";
    } else {
        S.fileViewMode = "full";
    }
    applyFileViewMode();
}

function normalizeFilePreviewSessionLayout(value) {
    value = value && typeof value === "object" ? value : {};
    var ratio = Number(value.splitRatio);
    if (!Number.isFinite(ratio) || ratio < 0.15 || ratio > 0.85) {
        ratio = FILE_PREVIEW_DEFAULT_SPLIT_RATIO;
    }
    return {
        vertical: value.vertical === true,
        horizontal: value.horizontal === true,
        splitRatio: ratio
    };
}

function loadFilePreviewSessionLayout() {
    try {
        var raw = sessionStorage.getItem(FILE_PREVIEW_LAYOUT_SESSION_KEY);
        return normalizeFilePreviewSessionLayout(raw ? JSON.parse(raw) : null);
    } catch(e) {
        return normalizeFilePreviewSessionLayout(null);
    }
}

function deferFilePreviewSplitLayout() {
    if (S.previewKind !== "markdown") return false;
    var article = document.querySelector("#previewContainer > .markdown-preview");
    // A formula-heavy document can have tens of thousands of elements. Its
    // prepaint traversal alone exceeds a frame even without reparsing Markdown.
    return !!article && article.getElementsByTagName("*").length > 5000;
}

function previewSplitGeometry() {
    var row = document.getElementById("fileRow");
    var browser = document.getElementById("fileBrowserCol");
    if (!row || !browser) return null;
    var rowRect = row.getBoundingClientRect();
    var browserRect = browser.getBoundingClientRect();
    var right = S._filePreviewExpandOrigin ?
        window.innerWidth - S._filePreviewExpandOrigin.right : rowRect.right;
    var total = Math.max(1, right - browserRect.left);
    return {browser:browser, browserRect:browserRect, rowRect:rowRect, right:right, total:total};
}

function clampPreviewSplitWidth(width, total) {
    var minPane = Math.min(220, Math.max(80, total * 0.28), total / 2);
    return Math.max(minPane, Math.min(total - minPane, width));
}

function applyFilePreviewSplitRatio(ratio) {
    var geometry = previewSplitGeometry();
    if (!geometry) return;
    var normalized = normalizeFilePreviewSessionLayout({splitRatio:ratio}).splitRatio;
    var width = clampPreviewSplitWidth(geometry.total * normalized, geometry.total);
    geometry.browser.style.flex = "0 0 " + width + "px";
    S.filePreviewSplitRatio = width / geometry.total;
}

function currentFilePreviewSplitRatio() {
    var geometry = previewSplitGeometry();
    if (!geometry) return FILE_PREVIEW_DEFAULT_SPLIT_RATIO;
    return clampPreviewSplitWidth(geometry.browser.getBoundingClientRect().width, geometry.total) /
        geometry.total;
}

function rememberFilePreviewSessionLayout() {
    if (!S.editingFile) return;
    var layout = normalizeFilePreviewSessionLayout({
        vertical: S.filePreviewExpandVertical,
        horizontal: S.filePreviewExpandHorizontal,
        splitRatio: currentFilePreviewSplitRatio()
    });
    S.filePreviewSplitRatio = layout.splitRatio;
    try {
        sessionStorage.setItem(FILE_PREVIEW_LAYOUT_SESSION_KEY, JSON.stringify(layout));
    } catch(e) {}
}

function applyFileViewMode() {
    var row = document.getElementById("fileRow");
    var browserCol = document.getElementById("fileBrowserCol");
    var editorCol = document.getElementById("fileEditorCol");
    var splitter = document.getElementById("fileSplitter");
    if (S.fileViewMode === "full") {
        if (browserCol) {
            browserCol.style.flex = "1";
            browserCol.style.display = "";
        }
        if (editorCol) { editorCol.classList.add("d-none"); editorCol.style.flex = ""; }
        if (splitter) splitter.classList.add("d-none");
    } else {
        if (browserCol) {
            if (!/^0(?:px)? 0(?:px)? /.test(browserCol.style.flex)) browserCol.style.flex = "0 0 40%";
            browserCol.style.display = "";
        }
        if (editorCol) { editorCol.classList.remove("d-none"); editorCol.style.flex = "1"; }
        if (splitter) splitter.classList.remove("d-none");
    }
    syncEditorExpansionMode();
}

function openEditorPane() {
    if (S.fileViewMode === "full") {
        var layout = loadFilePreviewSessionLayout();
        S.fileViewMode = "split";
        S.filePreviewExpandVertical = layout.vertical;
        S.filePreviewExpandHorizontal = layout.horizontal;
        S.filePreviewSplitRatio = layout.splitRatio;
        applyFileViewMode();
        applyFilePreviewSplitRatio(layout.splitRatio);
        return;
    }
    applyFileViewMode();
}

function releasePreviewContent() {
    S._filePreviewSeq += 1;
    if (S._filePreviewSplitCleanup) S._filePreviewSplitCleanup();
    cancelPreviewGesture();
    if (S._filePreviewFrameCleanup) S._filePreviewFrameCleanup();
    S._filePreviewFrameCleanup = null;
    if (S._markdownOutlineCleanup) S._markdownOutlineCleanup();
    S._markdownOutlineCleanup = null;
    S._markdownOutlineCount = 0;
    var container = document.getElementById("previewContainer");
    if (!container) return;
    container.querySelectorAll("iframe").forEach(function(frame) {
        try { frame.removeAttribute("src"); } catch(e) {}
    });
    container.innerHTML = "";
    container.className = "file-preview-container";
    container.style.fontSize = "";
    container.scrollTop = 0;
    container.scrollLeft = 0;
    syncMarkdownTools();
}

function closeEditorNow() {
    rememberFilePreviewSessionLayout();
    rememberMarkdownPreviewZoom();
    S.filePreviewExpandVertical = false;
    S.filePreviewExpandHorizontal = false;
    S._filePreviewExpandOrigin = null;
    syncEditorExpansionMode();
    S.fileViewMode = "full";
    S.editingFile = null;
    S.editingTarget = null;
    S.editingCanEdit = false;
    S.editorMode = null;
    S.editorUsesCodeEditor = false;
    S.editDirty = false;
    S.previewKind = null;
    S.previewZoom = 1;
    S._pendingMarkdownAnchor = "";
    S._editingMarkdownAnchor = "";
    S._markdownExporting = false;
    var ta = document.getElementById("editorTextarea");
    if (ta) {
        ta.value = "";
        ta.style.display = "none";
        ta.oninput = null;
        ta.onselect = null;
    }
    DashboardCodeEditor.close();
    setEditorPath("选择文件");
    var ph = document.getElementById("editorPlaceholder");
    if (ph) ph.style.display = "";
    releasePreviewContent();
    hideEl("previewContainer");
    syncPreviewZoomControls();
    syncEditorScriptRunButton();
    syncMarkdownPreviewButton();
    syncMarkdownTools();
    applyFileViewMode();
    syncEditingFileHighlight();
}

function closeEditor() {
    confirmUnsavedEditorChange().then(function(ok) {
        if (ok) closeEditorNow();
    });
}

function captureEditorExpansionOrigin() {
    var editor = document.getElementById("fileEditorCol");
    if (!editor) return;
    var rect = editor.getBoundingClientRect();
    S._filePreviewExpandOrigin = {
        top: rect.top,
        right: window.innerWidth - rect.right,
        bottom: window.innerHeight - rect.bottom,
        left: rect.left
    };
}

function syncEditorExpansionOriginFromLayout() {
    if (!S._filePreviewExpandOrigin || !S.editingFile) return;
    var row = document.getElementById("fileRow");
    var splitter = document.getElementById("fileSplitter");
    if (!row || !splitter) return;
    var rowRect = row.getBoundingClientRect();
    var splitterRect = splitter.getBoundingClientRect();
    S._filePreviewExpandOrigin.left = splitterRect.right;
    S._filePreviewExpandOrigin.right = window.innerWidth - rowRect.right;
    S._filePreviewExpandOrigin.top = rowRect.top;
    S._filePreviewExpandOrigin.bottom = window.innerHeight - rowRect.bottom;
    syncEditorExpansionMode();
}

function syncEditorExpansionMode() {
    var body = document.body;
    if (!body) return;
    var active = !!S.editingFile;
    var vertical = active && S.filePreviewExpandVertical;
    var horizontal = active && S.filePreviewExpandHorizontal;
    body.classList.toggle("file-preview-expand-y", vertical);
    body.classList.toggle("file-preview-expand-x", horizontal);
    syncEditorExpansionBounds();
    syncEditorExpansionButtons();
    if (S.editorUsesCodeEditor) requestAnimationFrame(function() { DashboardCodeEditor.resize(); });
}

function syncEditorExpansionBounds() {
    var editor = document.getElementById("fileEditorCol");
    if (!editor) return;
    var vertical = !!S.editingFile && S.filePreviewExpandVertical;
    var horizontal = !!S.editingFile && S.filePreviewExpandHorizontal;
    var origin = S._filePreviewExpandOrigin;
    // Position properties do not inherit. Updating body custom properties here made
    // every math descendant recalculate its style for each splitter movement.
    editor.style.inset = origin && (vertical || horizontal) ? [
        (vertical ? 0 : origin.top) + "px",
        (horizontal ? 0 : origin.right) + "px",
        (vertical ? 0 : origin.bottom) + "px",
        (horizontal ? 0 : origin.left) + "px"
    ].join(" ") : "";
}

function syncEditorExpansionButtons() {
    [
        {id:"btnExpandVertical", active:S.filePreviewExpandVertical, icon:"bi-arrows-vertical", shortcut:"Alt+A", expandTitle:"上下伸展预览", collapseTitle:"恢复预览高度"},
        {id:"btnExpandHorizontal", active:S.filePreviewExpandHorizontal, icon:"bi-arrows", shortcut:"Alt+S", expandTitle:"左右伸展预览", collapseTitle:"恢复预览宽度"}
    ].forEach(function(config) {
        var btn = document.getElementById(config.id);
        if (!btn) return;
        btn.classList.toggle("active", !!config.active);
        btn.innerHTML = '<i class="bi ' + config.icon + '"></i>';
        btn.title = (config.active ? config.collapseTitle : config.expandTitle) + "（" + config.shortcut + "）";
        btn.setAttribute("aria-label", btn.title);
        btn.setAttribute("aria-pressed", config.active ? "true" : "false");
    });
}

function toggleEditorExpansion(axis) {
    if (!S.editingFile) return;
    if (!S.filePreviewExpandVertical && !S.filePreviewExpandHorizontal) captureEditorExpansionOrigin();
    if (axis === "vertical") S.filePreviewExpandVertical = !S.filePreviewExpandVertical;
    else if (axis === "horizontal") S.filePreviewExpandHorizontal = !S.filePreviewExpandHorizontal;
    if (!S.filePreviewExpandVertical && !S.filePreviewExpandHorizontal) S._filePreviewExpandOrigin = null;
    syncEditorExpansionMode();
}

function clearEditorExpansion() {
    S.filePreviewExpandVertical = false;
    S.filePreviewExpandHorizontal = false;
    S._filePreviewExpandOrigin = null;
    syncEditorExpansionMode();
}

/* 复制选中内容 */
function editorCopy() {
    if (S.editorUsesCodeEditor) {
        DashboardCodeEditor.copySelection().then(function(text) {
            if (!text) return;
            S._hasCopied = true;
            showEditorButtons(S.editingCanEdit);
            showToast("已复制");
        }).catch(function() { showToast("复制失败"); });
        return;
    }
    var ta = document.getElementById("editorTextarea");
    if (!ta) return;
    var sel = ta.value.substring(ta.selectionStart, ta.selectionEnd);
    if (sel) {
        navigator.clipboard.writeText(sel).then(function() {
            S._hasCopied = true;
            var btn = document.getElementById("btnPaste");
            if (btn) btn.classList.remove("d-none");
            showToast("已复制");
        }).catch(function() { showToast("复制失败"); });
    }
}

/* 粘贴 */
function editorPaste() {
    if (S.editorUsesCodeEditor) {
        if (!S.editingCanEdit) return;
        DashboardCodeEditor.paste().then(function(ok) {
            if (ok) S.editDirty = true;
        }).catch(function() { showToast("粘贴失败"); });
        return;
    }
    var ta = document.getElementById("editorTextarea");
    if (!ta || ta.readOnly || !S.editingCanEdit) return;
    navigator.clipboard.readText().then(function(text) {
        var start = ta.selectionStart;
        var end = ta.selectionEnd;
        ta.value = ta.value.substring(0, start) + text + ta.value.substring(end);
        ta.selectionStart = ta.selectionEnd = start + text.length;
        S.editDirty = true;
        ta.focus();
    }).catch(function() { showToast("粘贴失败"); });
}

/* 拖拽分割条 */
(function() {
    var splitterEl = document.getElementById("fileSplitter");
    var splitFrame = null;
    var splitPointerX = null;
    var deferredSplit = null;
    function beginDeferredSplit() {
        var editorCol = document.getElementById("fileEditorCol");
        var geometry = previewSplitGeometry();
        if (!editorCol || !geometry) return;
        var splitRect = splitterEl.getBoundingClientRect();
        var editorRect = editorCol.getBoundingClientRect();
        var overlay = document.createElement("div");
        overlay.className = "file-splitter-drag-overlay";
        overlay.setAttribute("aria-hidden", "true");
        var guide = document.createElement("div");
        guide.className = "file-splitter-drag-guide";
        guide.style.top = Math.min(splitRect.top, editorRect.top) + "px";
        guide.style.height = (Math.max(splitRect.bottom, editorRect.bottom) -
            Math.min(splitRect.top, editorRect.top)) + "px";
        guide.style.transform = "translate3d(" + splitRect.left + "px,0,0)";
        overlay.appendChild(guide);
        document.body.appendChild(overlay);
        deferredSplit = {geometry:geometry, splitRect:splitRect, overlay:overlay, guide:guide};
    }
    function applySplitPointer() {
        splitFrame = null;
        if (!S._splitterDragging || splitPointerX === null || !S.editingFile) return;
        if (deferredSplit) {
            var geometry = deferredSplit.geometry;
            var splitRect = deferredSplit.splitRect;
            var nextWidth = clampPreviewSplitWidth(
                splitPointerX - geometry.browserRect.left - splitRect.width / 2, geometry.total);
            var left = splitRect.left + nextWidth - geometry.browserRect.width;
            // Only this isolated guide moves; no layout reads or content resize.
            deferredSplit.guide.style.transform = "translate3d(" + left + "px,0,0)";
            return;
        }
        commitSplitPointer();
    }
    function commitSplitPointer() {
        if (splitPointerX === null || !S.editingFile) return;
        var editorCol = document.getElementById("fileEditorCol");
        var geometry = previewSplitGeometry();
        if (!editorCol || !geometry) return;
        var splitRect = splitterEl.getBoundingClientRect();
        var nextWidth = clampPreviewSplitWidth(
            splitPointerX - geometry.browserRect.left - splitRect.width / 2, geometry.total);
        var origin = S._filePreviewExpandOrigin;
        if (origin) {
            // Derive the new edge from the old geometry before writing any sizes.
            // Reading splitter bounds after the flex write forced another layout.
            origin.left = splitRect.right + nextWidth - geometry.browserRect.width;
            origin.right = window.innerWidth - geometry.rowRect.right;
            origin.top = geometry.rowRect.top;
            origin.bottom = window.innerHeight - geometry.rowRect.bottom;
        }
        geometry.browser.style.flex = "0 0 " + nextWidth + "px";
        editorCol.style.flex = "1 1 0";
        S.filePreviewSplitRatio = nextWidth / geometry.total;
        syncEditorExpansionBounds();
        if (S.editorUsesCodeEditor) DashboardCodeEditor.resize();
    }
    function finishSplitDrag(event, cancel) {
        if (!S._splitterDragging) return;
        var finalX = splitPointerX !== null && event && Number.isFinite(event.clientX) ?
            event.clientX : splitPointerX;
        var pending = splitFrame !== null;
        if (pending) cancelAnimationFrame(splitFrame);
        splitFrame = null;
        try {
            if (!cancel && (deferredSplit || pending || finalX !== splitPointerX)) {
                splitPointerX = finalX;
                commitSplitPointer();
            }
        } finally {
            S._splitterDragging = false;
            splitPointerX = null;
            S._filePreviewSplitCleanup = null;
            if (deferredSplit) {
                deferredSplit.overlay.remove();
                deferredSplit = null;
            } else {
                document.body.style.cursor = "";
                document.body.style.userSelect = "";
            }
        }
    }
    if (splitterEl) {
        splitterEl.addEventListener("mousedown", function(e) {
            if (e.button !== 0 || S._splitterDragging || !S.editingFile) return;
            e.preventDefault();
            S._splitterDragging = true;
            splitPointerX = null;
            S._filePreviewSplitCleanup = function() { finishSplitDrag(null, true); };
            if (deferFilePreviewSplitLayout()) beginDeferredSplit();
            // The overlay owns the cursor/selection in deferred mode. Inherited
            // body properties would invalidate every formula at drag start/end.
            if (deferredSplit) return;
            document.body.style.cursor = "col-resize";
            document.body.style.userSelect = "none";
        });
    }
    var treeSplitterEl = document.getElementById("fileTreeSplitter");
    if (treeSplitterEl) {
        treeSplitterEl.addEventListener("mousedown", function(e) {
            e.preventDefault();
            S._fileTreeDragging = true;
            document.body.style.cursor = "col-resize";
            document.body.style.userSelect = "none";
        });
    }
    document.addEventListener("mousemove", function(e) {
        if (S._fileColumnResize) {
            e.preventDefault();
            var resize = S._fileColumnResize;
            var nextW = Math.max(resize.minWidth, resize.startWidth + (e.clientX - resize.startX));
            S.fileColumnWidths[resize.key] = nextW;
            var col = document.querySelector('col[data-file-col="' + resize.key + '"]');
            var th = document.querySelector('th[data-file-col="' + resize.key + '"]');
            if (col) col.style.width = nextW + "px";
            if (th) th.style.width = nextW + "px";
            updateFileTableWidth();
            return;
        }
        if (S._fileTreeDragging) {
            e.preventDefault();
            var rowForTree = document.getElementById("fileRow");
            var treeCol = document.getElementById("fileTreeCol");
            if (!rowForTree || !treeCol) return;
            var rectTree = rowForTree.getBoundingClientRect();
            S._fileTreeWidth = Math.max(180, Math.min(520, e.clientX - rectTree.left));
            treeCol.style.flexBasis = S._fileTreeWidth + "px";
            syncEditorExpansionOriginFromLayout();
            return;
        }
        if (!S._splitterDragging) return;
        if (!Number.isFinite(e.clientX)) return;
        e.preventDefault();
        splitPointerX = e.clientX;
        if (splitFrame === null) splitFrame = requestAnimationFrame(applySplitPointer);
    });
    document.addEventListener("mouseup", function(e) {
        if (S._fileColumnResize) {
            S._fileColumnResize = null;
            S._suppressFileSortUntil = Date.now() + 350;
            document.body.classList.remove("file-col-resizing");
            saveFileBrowserUiPrefs();
        }
        if (S._fileTreeDragging) {
            S._fileTreeDragging = false;
            saveFileBrowserUiPrefs();
            document.body.style.cursor = "";
            document.body.style.userSelect = "";
        }
        finishSplitDrag(e);
    });
    window.addEventListener("blur", finishSplitDrag);
    window.addEventListener("resize", function() { finishSplitDrag(null, true); });
})();

function fileChildPath(name) {
    var base = normalizeFilePathKey(S.filePath || S.fileBrowserRoot || "/");
    return joinFilePath(base, name);
}

function fileEntryTypeLabel(e) {
    if (e.type === "dir") return "文件夹";
    var ext = String(e.ext || "").toLowerCase();
    if (!ext) ext = (String(e.name || "").split(".").pop() || "").toLowerCase();
    if (!ext || ext === String(e.name || "").toLowerCase()) return "文件";
    return ext;
}

function fileEntryActionHtml(e, fp) {
    return ""; // Actions are constructed by appendFileEntryActions with DOM listeners.
}

function openFileEntry(path, type, name, canRead, target) {
    if (canRead === false) {
        showToast("当前条目没有读取权限", 1200);
        return;
    }
    target = target || S.fileTarget;
    if (target !== S.fileTarget || (type !== "file" && type !== "dir")) {
        navigateToFilePath(path, {target:target, fromLocation:fileNavLocation()});
        return;
    }
    if (type === "dir") {
        browsePath(path);
        return;
    }
    navigateToResolvedFile({type:"file", path:path, can_read:canRead !== false}, target, {
        fromLocation: fileNavLocation()
    });
}

function isEditingFileLocation(path, target) {
    if (!S.editingFile) return false;
    return fileLocationKey(path, target || S.fileTarget) ===
        fileLocationKey(S.editingFile, S.editingTarget || S.fileTarget);
}

function syncEditingFileHighlight() {
    document.querySelectorAll("#filesBody tr.file-row[data-path]").forEach(function(row) {
        var active = row.dataset.type !== "dir" &&
            isEditingFileLocation(row.dataset.path || "", row.dataset.target || S.fileTarget);
        row.classList.toggle("file-preview-highlight", active);
        if (active) row.setAttribute("aria-current", "true");
        else row.removeAttribute("aria-current");
    });
}

function activateEditingFileVisualState() {
    if ((S.filePreviewExpandVertical || S.filePreviewExpandHorizontal) && !S._filePreviewExpandOrigin) {
        captureEditorExpansionOrigin();
    }
    syncEditorExpansionMode();
    syncEditingFileHighlight();
}

function fileEntryCellHtml(def, e, fp) {
    if (def.key === "name") {
        var icon = e.type === "dir" ? "bi-folder-fill text-warning" : getFileIcon(e.name);
        var isBookmarked = bookmarkIndex(fp, S.fileTarget) >= 0;
        var starCls = isBookmarked ? "bi-star-fill text-warning" : "bi-star";
        return '<td class="file-cell file-cell-name"><i class="bi ' + icon + ' me-1"></i><span class="file-name-text" title="' + escAttr(e.name) + '">' + esc(e.name) + '</span></td>';
    }
    if (def.key === "size") {
        var size = fileColumnDisplayText(def, e);
        return '<td class="file-cell text-end">' + size + '</td>';
    }
    if (def.key === "mtime") return '<td class="file-cell small text-muted">' + new Date(e.mtime * 1000).toLocaleString() + '</td>';
    if (def.key === "owner") return '<td class="file-cell">' + esc(e.owner || "-") + '</td>';
    if (def.key === "perm") return '<td class="file-cell font-monospace">' + esc(e.perm || "-") + '</td>';
    if (def.key === "ext") return '<td class="file-cell">' + esc(fileEntryTypeLabel(e)) + '</td>';
    if (def.key === "actions") return '<td class="file-cell">' + fileEntryActionHtml(e, fp) + '</td>';
    return '<td class="file-cell"></td>';
}

function renderFiles(entries, opts) {
    opts = opts || {};
    S._lastFileEntries = entries;
    // 如果收藏夹视图激活，显示收藏夹
    if (S.bookmarkViewActive) { renderBookmarkList(opts); return; }
    var browserCol = document.getElementById("fileBrowserCol");
    var renderedLocation = normalizeFileNavLocation(opts.renderedLocation || {
        type: "path", target: S.fileTarget, path: S.filePath
    });
    var sameRenderedLocation = renderedLocation && sameFileNavLocation(S._fileRenderedLocation, renderedLocation);
    var scrollSnapshot = opts.restoreScrollSnapshot ||
        (!opts.resetScroll && sameRenderedLocation ? captureFileScrollSnapshot(browserCol) : null);
    if (Object.prototype.hasOwnProperty.call(opts, "highlightPath")) {
        S._fileHighlightedPath = opts.highlightPath || "";
    } else if (!sameRenderedLocation) {
        S._fileHighlightedPath = "";
    }
    var fileMatcher = S.filesFilterText.trim() ? SEARCH.compile(S.filesFilterText) : null;
    var filtered = entries.filter(function(e) {
        if (!S.showHiddenFiles && (e.hidden || isHiddenFileName(e.name))) return false;
        return !fileMatcher || fileMatcher(fileSearchDocument(e));
    });
    var sorted = sortFileEntriesForView(filtered, true);
    FILE_MANAGER.setVisibleItems(sorted.map(function(entry) {
        return fileEntryItem(entry, fileEntryPathForLocation(entry, renderedLocation), S.fileTarget);
    }));
    var tbody = document.getElementById("filesBody");
    if (!tbody) return;
    tbody.classList.toggle("has-unreadable", sorted.some(function(e) { return e.can_read === false; }));
    var cols = getVisibleFileColumns();
    autoFitFileColumnWidths(sorted, !!opts.forceAutoFit || !!opts.resetScroll);
    renderFileTableHeader();
    clearDom(tbody);
    S._fileRowsByPath = {};
    S._fileRenderToken += 1;
    S._fileRenderedEntries = sorted;
    S._fileRenderedCount = 0;
    var initialRenderCount = initialFileRenderCount(sorted, scrollSnapshot, renderedLocation);
    appendNextFileRows(S._fileRenderToken, initialRenderCount, cols);
    if (!sorted.length) {
        var emptyRow = document.createElement("tr"); var emptyCell = domCell(emptyRow, "无匹配文件", "text-center text-muted py-3"); emptyCell.colSpan = visibleFileColspan(); tbody.appendChild(emptyRow);
    }
    S._fileRenderedLocation = renderedLocation;
    syncFileManagerUi();
    if (browserCol && scrollSnapshot) restoreFileScrollSnapshot(browserCol, scrollSnapshot, S._fileRenderToken);
    else if (browserCol && opts.resetScroll) {
        cancelPendingFileScrollRestore();
        browserCol.scrollTop = 0;
        browserCol.scrollLeft = 0;
    }
    syncFolderSizeRetryControl();
    if (opts.directorySizeResort && browserCol) {
        // The anchor restoration can dispatch a scroll event after size sorting.
        S._directorySizeRestoredScrollTop = browserCol.scrollTop;
    } else {
        scheduleDirectorySizes(true);
    }
}

function fileEntryPathForLocation(entry, location) {
    if (entry && entry.path) return String(entry.path);
    return joinFilePath(location && location.path || S.filePath || "/", entry.name);
}

function initialFileRenderCount(entries, snapshot, location) {
    if (!snapshot || !snapshot.anchorPath) return FILE_INITIAL_RENDER_LIMIT;
    for (var i = 0; i < entries.length; i++) {
        if (fileEntryPathForLocation(entries[i], location) === snapshot.anchorPath) {
            return Math.max(FILE_INITIAL_RENDER_LIMIT, Math.min(entries.length, i + FILE_RENDER_CHUNK));
        }
    }
    return FILE_INITIAL_RENDER_LIMIT;
}

function cancelPendingFileScrollRestore() {
    if (S._fileScrollRestoreFrame === null) return;
    cancelAnimationFrame(S._fileScrollRestoreFrame);
    S._fileScrollRestoreFrame = null;
}

function restoreFileScrollSnapshot(browser, snapshot, token) {
    cancelPendingFileScrollRestore();
    var applySnapshot = function() {
        if (token !== S._fileRenderToken || !browser.isConnected) return;
        browser.scrollLeft = snapshot.left || 0;
        browser.scrollTop = snapshot.top || 0;
        var anchor = snapshot.anchorPath ? S._fileRowsByPath[snapshot.anchorPath] : null;
        if (anchor && anchor.isConnected) {
            var delta = anchor.getBoundingClientRect().top - browser.getBoundingClientRect().top - snapshot.anchorOffset;
            if (Math.abs(delta) > 0.5) browser.scrollTop += delta;
        }
    };
    applySnapshot();
    S._fileScrollRestoreFrame = requestAnimationFrame(function() {
        S._fileScrollRestoreFrame = null;
        applySnapshot();
    });
}

function appendNextFileRows(token, count, columns) {
    if (token !== S._fileRenderToken) return;
    var tbody = document.getElementById("filesBody");
    if (!tbody) return;
    var entries = S._fileRenderedEntries || [];
    var start = S._fileRenderedCount || 0;
    var end = Math.min(entries.length, start + count);
    if (end <= start) return;
    var cols = columns || getVisibleFileColumns();
    var fragment = document.createDocumentFragment();
    for (var i = start; i < end; i++) {
        var e = entries[i];
        var fp = e.path || fileChildPath(e.name);
        var readable = e.can_read !== false;
        var row = document.createElement("tr");
        row.className = "file-row" + (readable ? "" : " file-entry-unreadable");
        if (fp === S._fileHighlightedPath) row.className += " file-return-highlight";
        if (e.type !== "dir" && isEditingFileLocation(fp, S.fileTarget)) row.className += " file-preview-highlight";
        row.dataset.path = fp;
        row.dataset.type = e.type || "";
        row.dataset.name = e.name || "";
        row.dataset.canRead = readable ? "true" : "false";
        row.dataset.canEdit = e.can_edit === true ? "true" : "false";
        row.dataset.canMutate = e.can_mutate === true ? "true" : "false";
        row.dataset.target = S.fileTarget;
        row.dataset.action = "open-entry";
        var item = fileEntryItem(e, fp, S.fileTarget);
        if (FILE_MANAGER.isSelected(item)) row.className += " file-selected";
        if (FILE_MANAGER.isMoveSource(item)) row.className += " file-move-source";
        row.setAttribute("aria-selected", FILE_MANAGER.isSelected(item) ? "true" : "false");
        if (row.classList.contains("file-preview-highlight")) row.setAttribute("aria-current", "true");
        S._fileRowsByPath[fp] = row;
        if (!readable) row.setAttribute("aria-disabled", "true");
        cols.forEach(function(def) { row.appendChild(fileEntryCellNode(def, e, fp)); });
        fragment.appendChild(row);
    }
    tbody.appendChild(fragment);
    if (typeof DashboardMobile !== "undefined") DashboardMobile.decorateFiles(tbody);
    S._fileRenderedCount = end;
}

function bindFileIncrementalScroll() {
    var browser = document.getElementById("fileBrowserCol");
    if (!browser || browser.dataset.incrementalBound) return;
    browser.dataset.incrementalBound = "1";
    if (typeof ResizeObserver !== "undefined") {
        // The listing can arrive before the Bootstrap pane becomes visible.
        new ResizeObserver(function() { scheduleDirectorySizes(); }).observe(browser);
    }
    var scheduled = false;
    browser.addEventListener("scroll", function() {
        if (browser.scrollTop !== S._directorySizeRestoredScrollTop) {
            S._directorySizeRestoredScrollTop = null;
            scheduleDirectorySizes(true);
        }
        if (scheduled || S._fileRenderedCount >= (S._fileRenderedEntries || []).length) return;
        if (browser.scrollTop + browser.clientHeight < browser.scrollHeight - 500) return;
        scheduled = true;
        requestAnimationFrame(function() {
            scheduled = false;
            appendNextFileRows(S._fileRenderToken, FILE_RENDER_CHUNK);
            scheduleDirectorySizes();
        });
    }, {passive:true});
}

function fileEntryCellNode(def, e, fp) {
    var cell = document.createElement("td"); cell.className = "file-cell";
    if (def.key === "select") {
        cell.className += " file-cell-select";
        var checkbox = document.createElement("input");
        checkbox.type = "checkbox";
        checkbox.className = "form-check-input file-select-checkbox";
        checkbox.dataset.action = "select-entry";
        checkbox.dataset.path = fp;
        checkbox.setAttribute("aria-label", "选择 " + String(e.name || fp));
        checkbox.checked = FILE_MANAGER.isSelected(fileEntryItem(e, fp, S.fileTarget));
        cell.appendChild(checkbox);
    } else if (def.key === "name") {
        cell.className += " file-cell-name";
        cell.appendChild(domIcon((e.type === "dir" ? "bi-folder-fill text-warning" : getFileIcon(e.name)) + " me-1"));
        var label = document.createElement("span"); label.className = "file-name-text"; label.title = String(e.name || ""); label.textContent = e.name || ""; cell.appendChild(label);
    } else if (def.key === "size") {
        cell.className += " text-end";
        cell.dataset.fileCol = "size";
        if (e.type === "dir") renderDirectorySizeCell(cell, e);
        else cell.textContent = formatSize(e.size);
    }
    else if (def.key === "mtime") { cell.className += " small text-muted"; cell.textContent = new Date(e.mtime * 1000).toLocaleString(); }
    else if (def.key === "owner") cell.textContent = e.owner || "-";
    else if (def.key === "perm") { cell.className += " font-monospace"; cell.textContent = e.perm || "-"; }
    else if (def.key === "ext") cell.textContent = fileEntryTypeLabel(e);
    else if (def.key === "actions") appendFileEntryActions(cell, e, fp, S.fileTarget);
    return cell;
}
function fileCommandButtonClass(command) {
    return "btn btn-sm file-command-btn file-command-" + command + " py-0";
}
function appendFileCommandButton(actions, command, item, title, icon) {
    if (S.fileVisibleActions.indexOf(command) < 0 || !fileCommandEnabled(command, [item])) return;
    var button = domDelegatedActionButton(fileCommandButtonClass(command), title, icon, "file-command", item.path);
    button.dataset.command = command;
    actions.appendChild(button);
}
function appendFileEntryActions(cell, e, fp, target) {
    var actions = document.createElement("div"); actions.className = "file-actions";
    if (e.can_read === false) { cell.appendChild(actions); return; }
    var item = fileEntryItem(e, fp, target || S.fileTarget);
    appendFileCommandButton(actions, "download", item, e.type === "dir" ? "下载文件夹(zip)" : "下载", "bi-download");
    appendFileCommandButton(actions, "copy", item, "复制", "bi-copy");
    appendFileCommandButton(actions, "move", item, "移动", "bi-scissors");
    appendFileCommandButton(actions, "favorite", item, bookmarkIndex(fp, item.target) >= 0 ? "取消收藏" : "收藏",
        bookmarkIndex(fp, item.target) >= 0 ? "bi-star-fill" : "bi-star");
    appendFileCommandButton(actions, "run", item,
        String(e.name || "").endsWith(".sbatch") ? "提交 sbatch 作业" : "运行 bash 脚本",
        String(e.name || "").endsWith(".sbatch") ? "bi-send-fill" : "bi-play-fill");
    appendFileCommandButton(actions, "delete", item, "删除", "bi-trash");
    cell.appendChild(actions);
}

function getFileIcon(name) {
    var ext = (name.split(".").pop() || "").toLowerCase();
    if (["py","pyx","pxd"].indexOf(ext) >= 0) return "bi-filetype-py text-info";
    if (["js","ts"].indexOf(ext) >= 0) return "bi-filetype-js text-warning";
    if (["html","htm"].indexOf(ext) >= 0) return "bi-filetype-html text-danger";
    if (["css"].indexOf(ext) >= 0) return "bi-filetype-css text-primary";
    if (["json"].indexOf(ext) >= 0) return "bi-filetype-json text-success";
    if (["md","txt","log","out","err"].indexOf(ext) >= 0) return "bi-file-earmark-text text-muted";
    if (["png","jpg","jpeg","gif","bmp","svg","webp"].indexOf(ext) >= 0) return "bi-file-earmark-image text-success";
    if (["pdf"].indexOf(ext) >= 0) return "bi-file-earmark-pdf text-danger";
    if (["sh","sbatch","bash"].indexOf(ext) >= 0) return "bi-terminal text-success";
    if (["npz","npy","h5","hdf5"].indexOf(ext) >= 0) return "bi-file-earmark-binary text-info";
    return "bi-file-earmark text-muted";
}

function isPreviewable(name) {
    var ext = (name.split(".").pop() || "").toLowerCase();
    return ["png","jpg","jpeg","gif","bmp","svg","webp","pdf"].indexOf(ext) >= 0;
}

function isUnsupportedPreviewPath(path) {
    var ext = (String(path || "").split(".").pop() || "").toLowerCase();
    return ["zip", "gz", "bz2", "xz", "7z", "rar", "tar", "zst", "exe", "dll", "so", "bin",
        "npy", "npz", "h5", "hdf5", "pickle", "pkl", "pyc", "mp4", "mp3", "wav"].indexOf(ext) >= 0;
}

function showUnavailableFilePreview(path, target, message) {
    previewFile(path, target);
    S.previewKind = "unavailable";
    var container = ensurePreviewContainer();
    container.replaceChildren();
    var status = document.createElement("div");
    status.className = "text-muted p-3";
    status.setAttribute("role", "status");
    status.textContent = message;
    container.appendChild(status);
}

function hasUnsavedTextEdit() {
    return !!S.editingFile && !!S.editDirty;
}

function ensureUnsavedEditorModal() {
    var el = document.getElementById("unsavedEditorModal");
    if (el) return el;
    el = document.createElement("div");
    el.className = "modal fade";
    el.id = "unsavedEditorModal";
    el.tabIndex = -1;
    el.innerHTML = [
        '<div class="modal-dialog modal-dialog-centered"><div class="modal-content">',
        '<div class="modal-header py-2"><h6 class="modal-title">存在未保存的编辑</h6></div>',
        '<div class="modal-body">',
        '<div class="small text-muted mb-2">当前文本文件还没有保存。</div>',
        '<div class="font-monospace small text-break" id="unsavedEditorPath"></div>',
        '</div>',
        '<div class="modal-footer py-2">',
        '<button type="button" class="btn btn-sm btn-outline-secondary" id="unsavedEditorCancel">取消</button>',
        '<button type="button" class="btn btn-sm btn-outline-danger" id="unsavedEditorDiscard">不保存</button>',
        '<button type="button" class="btn btn-sm btn-primary" id="unsavedEditorSave"><i class="bi bi-floppy me-1"></i>保存</button>',
        '</div></div></div>'
    ].join("");
    document.body.appendChild(el);
    return el;
}

function askUnsavedEditorChoice() {
    return new Promise(function(resolve) {
        var el = ensureUnsavedEditorModal();
        var pathEl = document.getElementById("unsavedEditorPath");
        if (pathEl) pathEl.textContent = S.editingFile || "当前文件";
        var modal = bootstrap.Modal.getOrCreateInstance(el, {backdrop: "static", keyboard: true});
        var done = false;
        var finish = function(choice) {
            if (done) return;
            done = true;
            el.removeEventListener("hidden.bs.modal", onHidden);
            document.getElementById("unsavedEditorSave").onclick = null;
            document.getElementById("unsavedEditorDiscard").onclick = null;
            document.getElementById("unsavedEditorCancel").onclick = null;
            modal.hide();
            resolve(choice);
        };
        var onHidden = function() { finish("cancel"); };
        document.getElementById("unsavedEditorSave").onclick = function() { finish("save"); };
        document.getElementById("unsavedEditorDiscard").onclick = function() { finish("discard"); };
        document.getElementById("unsavedEditorCancel").onclick = function() { finish("cancel"); };
        el.addEventListener("hidden.bs.modal", onHidden);
        modal.show();
    });
}

function confirmUnsavedEditorChange() {
    if (!hasUnsavedTextEdit()) return Promise.resolve(true);
    return askUnsavedEditorChoice().then(function(choice) {
        if (choice === "save") {
            return editorSave({silent: true}).then(function(ok) {
                if (ok) showToast("已保存", 1000);
                return ok;
            });
        }
        if (choice === "discard") {
            S.editDirty = false;
            return true;
        }
        return false;
    });
}

function ensurePreviewContainer() {
    var container = document.getElementById("previewContainer");
    if (!container) {
        var ec = document.getElementById("fileEditorCol");
        container = document.createElement("div");
        container.id = "previewContainer";
        container.className = "file-preview-container";
        if (ec) ec.appendChild(container);
    }
    bindPreviewGestures(container);
    return container;
}

function ensurePreviewZoomControls() {
    var controls = document.getElementById("previewZoomControls");
    if (controls) return controls;
    var ec = document.getElementById("fileEditorCol");
    controls = document.createElement("div");
    controls.id = "previewZoomControls";
    controls.className = "preview-zoom-controls d-none";
    controls.innerHTML = [
        '<button class="btn btn-sm btn-outline-light" id="btnPreviewZoomOut" onclick="zoomPreview(-0.1)" title="缩小（Alt+-）" aria-label="缩小预览" aria-keyshortcuts="Alt+-"><i class="bi bi-dash-lg"></i></button>',
        '<button class="btn btn-sm btn-outline-light" id="btnPreviewZoomReset" onclick="resetPreviewZoom()" title="还原为 100%"><i class="bi bi-arrow-counterclockwise"></i></button>',
        '<button class="btn btn-sm btn-outline-light" id="btnPreviewZoomIn" onclick="zoomPreview(0.1)" title="放大（Alt+=）" aria-label="放大预览" aria-keyshortcuts="Alt+="><i class="bi bi-plus-lg"></i></button>'
    ].join("");
    if (ec) ec.appendChild(controls);
    return controls;
}

function currentFilePreviewViewport() {
    if (S.previewKind === "markdown") {
        return document.getElementById("markdownPreviewArticle") || document.getElementById("previewContainer");
    }
    return document.getElementById("previewContainer");
}

function previewZoomAvailable() {
    return !!S.editingFile && (S.editorMode === "text" || S.previewKind === "image" ||
        S.previewKind === "pdf" || S.previewKind === "markdown");
}

function previewZoomShortcutDirection(event) {
    if (!event.altKey || event.ctrlKey || event.metaKey || event.shiftKey) return 0;
    if (event.code === "Equal") return 1;
    if (event.code === "Minus") return -1;
    return 0;
}

function syncPreviewZoomControls() {
    var visible = previewZoomAvailable();
    var controls = ensurePreviewZoomControls();
    controls.classList.toggle("d-none", !visible);
    var outBtn = document.getElementById("btnPreviewZoomOut");
    var resetBtn = document.getElementById("btnPreviewZoomReset");
    var inBtn = document.getElementById("btnPreviewZoomIn");
    if (outBtn) outBtn.disabled = S.previewZoom <= FILE_PREVIEW_MIN_ZOOM;
    if (resetBtn) resetBtn.disabled = Math.abs(S.previewZoom - 1) < 0.001;
    if (inBtn) inBtn.disabled = S.previewZoom >= FILE_PREVIEW_MAX_ZOOM;
}

function filePreviewUrl(path, target) {
    target = target || S.editingTarget || S.fileTarget;
    if (target && target.indexOf("local:") === 0) {
        return "/api/local-preview/" + encodeURIComponent(target.slice(6)) + "?path=" + encodeURIComponent(path);
    }
    return fileApiUrl("/api/file-preview", {path:path}, target);
}

function applyPreviewZoom() {
    var zoom = Math.max(FILE_PREVIEW_MIN_ZOOM, Math.min(FILE_PREVIEW_MAX_ZOOM, Number(S.previewZoom) || 1));
    S.previewZoom = Math.round(zoom * 100) / 100;
    var ta = document.getElementById("editorTextarea");
    if (ta && S.editorMode === "text") {
        ta.style.fontSize = Math.max(10, Math.round(12 * S.previewZoom)) + "px";
    }
    if (S.editorUsesCodeEditor) {
        DashboardCodeEditor.setFontSize(Math.max(10, Math.round(12 * S.previewZoom)));
        DashboardCodeEditor.resize();
    }
    var scaleEl = document.getElementById("previewScaleWrap");
    if (scaleEl && (S.previewKind === "image" || S.previewKind === "pdf")) {
        scaleEl.style.transform = "scale(" + S.previewZoom + ")";
    } else if (scaleEl) {
        scaleEl.style.transform = "";
    }
    var markdown = document.getElementById("markdownPreviewArticle");
    if (markdown && S.previewKind === "markdown") {
        markdown.style.fontSize = Math.max(8, Math.round(13 * S.previewZoom)) + "px";
    }
    syncPreviewZoomControls();
}

function zoomPreview(delta) {
    var step = (clampPreviewZoomStep(S.previewZoomStep) / 100) * (delta < 0 ? -1 : 1);
    setPreviewZoom(S.previewZoom + step, true);
}

function setPreviewZoom(nextZoom, notify) {
    S.previewZoom = Math.max(FILE_PREVIEW_MIN_ZOOM, Math.min(FILE_PREVIEW_MAX_ZOOM, nextZoom));
    applyPreviewZoom();
    if (notify) showPreviewZoomToast();
}

function rememberMarkdownPreviewZoom() {
    if (S.previewKind !== "markdown") return;
    try {
        localStorage.setItem(MARKDOWN_ZOOM_STORAGE_KEY, String(S.previewZoom));
    } catch(e) {}
}

function restoreMarkdownPreviewZoom() {
    try {
        var stored = localStorage.getItem(MARKDOWN_ZOOM_STORAGE_KEY);
        if (stored === null || stored.trim() === "") return;
        var saved = Number(stored);
        if (Number.isFinite(saved) && saved > 0) {
            S.previewZoom = Math.max(FILE_PREVIEW_MIN_ZOOM, Math.min(FILE_PREVIEW_MAX_ZOOM, saved));
        }
    } catch(e) {}
}

function resetPreviewZoom() {
    cancelPreviewGesture();
    setPreviewZoom(1, true);
    var container = document.getElementById("previewContainer");
    if (container) {
        container.scrollLeft = 0;
        container.scrollTop = 0;
    }
    var markdown = document.getElementById("markdownPreviewArticle");
    if (markdown) markdown.scrollTop = 0;
    if (S.editorUsesCodeEditor) DashboardCodeEditor.setScrollPosition({top:0, left:0});
}

function previewGestureEnabled() {
    return S.previewKind === "image" || S.previewKind === "pdf";
}

function previewTouchDistance(touches) {
    var dx = touches[0].clientX - touches[1].clientX;
    var dy = touches[0].clientY - touches[1].clientY;
    return Math.sqrt(dx * dx + dy * dy);
}

function previewTouchCenter(touches) {
    return {
        x: (touches[0].clientX + touches[1].clientX) / 2,
        y: (touches[0].clientY + touches[1].clientY) / 2
    };
}

function applyPreviewZoomAtPoint(container, nextZoom, clientX, clientY) {
    var oldZoom = S.previewZoom || 1;
    var rect = container.getBoundingClientRect();
    var offsetX = Math.max(0, clientX - rect.left);
    var offsetY = Math.max(0, clientY - rect.top);
    var contentX = (container.scrollLeft + offsetX) / oldZoom;
    var contentY = (container.scrollTop + offsetY) / oldZoom;
    setPreviewZoom(nextZoom, false);
    container.scrollLeft = Math.max(0, contentX * S.previewZoom - offsetX);
    container.scrollTop = Math.max(0, contentY * S.previewZoom - offsetY);
}

function queuePreviewGestureZoom(container, nextZoom, clientX, clientY) {
    var gesture = S._previewGesture || {};
    gesture.container = container;
    gesture.nextZoom = nextZoom;
    gesture.clientX = clientX;
    gesture.clientY = clientY;
    if (!gesture.frame) {
        gesture.frame = requestAnimationFrame(function() {
            gesture.frame = null;
            if (!previewGestureEnabled() || !gesture.container) return;
            applyPreviewZoomAtPoint(gesture.container, gesture.nextZoom, gesture.clientX, gesture.clientY);
        });
    }
    S._previewGesture = gesture;
}

function cancelPreviewGesture() {
    if (S._previewGesture && S._previewGesture.frame) cancelAnimationFrame(S._previewGesture.frame);
    S._previewGesture = null;
    if (S._previewWheelTimer) clearTimeout(S._previewWheelTimer);
    S._previewWheelTimer = null;
}

function finishPreviewGesture() {
    if (!S._previewGesture) return;
    if (S._previewGesture.frame) {
        cancelAnimationFrame(S._previewGesture.frame);
        applyPreviewZoomAtPoint(
            S._previewGesture.container,
            S._previewGesture.nextZoom,
            S._previewGesture.clientX,
            S._previewGesture.clientY
        );
    }
    S._previewGesture = null;
    showPreviewZoomToast();
}

function bindPreviewGestures(container) {
    if (!container || container.dataset.gesturesBound === "1") return;
    container.dataset.gesturesBound = "1";
    container.addEventListener("touchstart", function(event) {
        if (!previewGestureEnabled() || event.touches.length !== 2) return;
        event.preventDefault();
        var center = previewTouchCenter(event.touches);
        S._previewGesture = {
            startDistance: Math.max(1, previewTouchDistance(event.touches)),
            startZoom: S.previewZoom,
            container: container,
            nextZoom: S.previewZoom,
            clientX: center.x,
            clientY: center.y,
            frame: null
        };
    }, {passive:false});
    container.addEventListener("touchmove", function(event) {
        var gesture = S._previewGesture;
        if (!previewGestureEnabled() || !gesture || !gesture.startDistance || event.touches.length !== 2) return;
        event.preventDefault();
        var center = previewTouchCenter(event.touches);
        var nextZoom = gesture.startZoom * previewTouchDistance(event.touches) / gesture.startDistance;
        queuePreviewGestureZoom(container, nextZoom, center.x, center.y);
    }, {passive:false});
    container.addEventListener("touchend", function(event) {
        if (S._previewGesture && S._previewGesture.startDistance && event.touches.length < 2) finishPreviewGesture();
    }, {passive:true});
    container.addEventListener("touchcancel", finishPreviewGesture, {passive:true});
    container.addEventListener("gesturestart", function(event) {
        if (!previewGestureEnabled()) return;
        event.preventDefault();
        S._previewGesture = {startZoom:S.previewZoom, container:container, nextZoom:S.previewZoom, frame:null};
    }, {passive:false});
    container.addEventListener("gesturechange", function(event) {
        if (!previewGestureEnabled() || !S._previewGesture) return;
        event.preventDefault();
        var rect = container.getBoundingClientRect();
        queuePreviewGestureZoom(container, S._previewGesture.startZoom * event.scale, event.clientX || rect.left + rect.width / 2, event.clientY || rect.top + rect.height / 2);
    }, {passive:false});
    container.addEventListener("gestureend", finishPreviewGesture, {passive:true});
    container.addEventListener("wheel", function(event) {
        if (!previewGestureEnabled() || !event.ctrlKey) return;
        event.preventDefault();
        queuePreviewGestureZoom(container, S.previewZoom * Math.exp(-event.deltaY * 0.006), event.clientX, event.clientY);
        if (S._previewWheelTimer) clearTimeout(S._previewWheelTimer);
        S._previewWheelTimer = setTimeout(function() {
            S._previewWheelTimer = null;
            finishPreviewGesture();
        }, 120);
    }, {passive:false});
}

function showPreviewZoomToast() {
    var pct = Math.round(S.previewZoom * 100) + "%";
    var badge = document.getElementById("previewZoomToast");
    if (!badge) {
        var ec = document.getElementById("fileEditorCol");
        badge = document.createElement("div");
        badge.id = "previewZoomToast";
        badge.className = "preview-zoom-toast";
        if (ec) ec.appendChild(badge);
    }
    badge.textContent = pct;
    badge.classList.add("show");
    if (S._previewToastTimer) clearTimeout(S._previewToastTimer);
    S._previewToastTimer = setTimeout(function() {
        badge.classList.remove("show");
        S._previewToastTimer = null;
    }, 3000);
}

function scrollMarkdownAnchor(container, anchor) {
    if (!container) return false;
    if (!anchor) {
        container.scrollTop = 0;
        return true;
    }
    var nodes = container.querySelectorAll("[id]");
    for (var index = 0; index < nodes.length; index += 1) {
        if (nodes[index].id === anchor) {
            nodes[index].scrollIntoView({block: "start"});
            return true;
        }
    }
    return false;
}

function openMarkdownAnchor(anchor) {
    if (S.previewKind !== "markdown" || S._fileNavPending) return false;
    var article = document.getElementById("markdownPreviewArticle");
    var from = fileNavLocation();
    if (!scrollMarkdownAnchor(article, anchor)) {
        showToast("文内引用目标不存在：" + anchor, 2000);
        return false;
    }
    S._editingMarkdownAnchor = String(anchor || "");
    pushFileNavTransition(from, fileNavLocation(), {includeScroll:true});
    return true;
}

function openMarkdownLocalLink(path, hash, target) {
    if (S.previewKind === "markdown" && target === (S.editingTarget || S.fileTarget) &&
            normalizeFilePathKey(path) === normalizeFilePathKey(S.editingFile)) {
        return Promise.resolve(openMarkdownAnchor(hash || ""));
    }
    return navigateToFilePath(path, {target:target, anchor:hash || ""});
}

function loadMarkdownOutlinePrefs() {
    if (S._markdownOutlinePrefsLoaded) return;
    S._markdownOutlinePrefsLoaded = true;
    try {
        var raw = sessionStorage.getItem(MARKDOWN_OUTLINE_SESSION_KEY);
        var value = raw ? JSON.parse(raw) : {};
        S.markdownOutlineOpen = value.open === true;
        S.markdownOutlineSide = value.side === "left" ? "left" : "right";
    } catch(e) {
        S.markdownOutlineOpen = false;
        S.markdownOutlineSide = "right";
    }
}

function saveMarkdownOutlinePrefs() {
    try {
        sessionStorage.setItem(MARKDOWN_OUTLINE_SESSION_KEY, JSON.stringify({
            open: S.markdownOutlineOpen,
            side: S.markdownOutlineSide
        }));
    } catch(e) {}
}

function syncMarkdownTools() {
    var previewing = isMarkdownEditorFile() && S.previewKind === "markdown";
    var refresh = document.getElementById("btnRefreshEditor");
    if (refresh) {
        refresh.classList.toggle("d-none", !isMarkdownEditorFile());
        refresh.disabled = !!S._editorRefresh;
    }
    var outline = document.getElementById("btnMarkdownOutline");
    var pdf = document.getElementById("btnMarkdownPdf");
    if (outline) {
        outline.classList.toggle("d-none", !previewing);
        outline.classList.toggle("active", previewing && S.markdownOutlineOpen && S._markdownOutlineCount > 0);
        outline.disabled = !previewing || S._markdownOutlineCount === 0;
        outline.title = S._markdownOutlineCount ?
            (S.markdownOutlineOpen ? "隐藏 Markdown 大纲" : "显示 Markdown 大纲") : "此文档没有标题";
        outline.setAttribute("aria-label", outline.title);
        outline.setAttribute("aria-pressed", outline.classList.contains("active") ? "true" : "false");
    }
    if (pdf) {
        pdf.classList.toggle("d-none", !previewing);
        pdf.disabled = !previewing || S._markdownExporting;
        pdf.innerHTML = S._markdownExporting ?
            '<span class="spinner-border spinner-border-sm" aria-hidden="true"></span>' :
            '<i class="bi bi-file-earmark-pdf"></i>';
        pdf.title = S._markdownExporting ? "正在导出 PDF" : "导出同目录同名 PDF";
        pdf.setAttribute("aria-label", pdf.title);
    }
}

function syncMarkdownOutlineLayout() {
    var container = document.getElementById("previewContainer");
    var outline = document.getElementById("markdownOutline");
    if (!container || !outline) {
        syncMarkdownTools();
        return;
    }
    var hasOutline = S._markdownOutlineCount > 0;
    outline.hidden = !(S.markdownOutlineOpen && hasOutline);
    container.classList.toggle("markdown-outline-left", S.markdownOutlineSide === "left");
    container.classList.toggle("markdown-outline-right", S.markdownOutlineSide !== "left");
    container.classList.toggle("markdown-outline-open", !outline.hidden);
    var dock = document.getElementById("btnMarkdownOutlineDock");
    if (dock) {
        var movingTo = S.markdownOutlineSide === "left" ? "右侧" : "左侧";
        dock.title = "移动大纲到" + movingTo;
        dock.setAttribute("aria-label", dock.title);
        dock.innerHTML = '<i class="bi ' +
            (S.markdownOutlineSide === "left" ? "bi-layout-sidebar-inset-reverse" : "bi-layout-sidebar-inset") +
            '"></i>';
    }
    syncMarkdownTools();
}

function toggleMarkdownOutline() {
    if (S.previewKind !== "markdown" || !S._markdownOutlineCount) return;
    S.markdownOutlineOpen = !S.markdownOutlineOpen;
    saveMarkdownOutlinePrefs();
    syncMarkdownOutlineLayout();
}

function toggleMarkdownOutlineSide() {
    if (S.previewKind !== "markdown") return;
    S.markdownOutlineSide = S.markdownOutlineSide === "left" ? "right" : "left";
    saveMarkdownOutlinePrefs();
    syncMarkdownOutlineLayout();
}

function createMarkdownPreviewLayout(container) {
    loadMarkdownOutlinePrefs();
    container.className = "file-preview-container markdown-preview-shell";
    container.style.display = "flex";
    container.replaceChildren();
    var article = document.createElement("article");
    article.id = "markdownPreviewArticle";
    article.className = "markdown-preview";
    article.textContent = "正在渲染 Markdown...";
    var outline = document.createElement("aside");
    outline.id = "markdownOutline";
    outline.className = "markdown-outline";
    outline.hidden = true;
    outline.setAttribute("aria-label", "Markdown 大纲");
    container.appendChild(article);
    container.appendChild(outline);
    syncMarkdownOutlineLayout();
    return {article: article, outline: outline};
}

function buildMarkdownOutline(article, outline) {
    if (S._markdownOutlineCleanup) S._markdownOutlineCleanup();
    var headings = Array.prototype.slice.call(article.querySelectorAll("h1,h2,h3,h4,h5,h6"));
    S._markdownOutlineCount = headings.length;
    outline.replaceChildren();
    if (!headings.length) {
        syncMarkdownOutlineLayout();
        return;
    }

    var header = document.createElement("div");
    header.className = "markdown-outline-header";
    var title = document.createElement("span");
    title.textContent = "文档大纲";
    var tools = document.createElement("span");
    tools.className = "markdown-outline-header-tools";
    var dock = document.createElement("button");
    dock.id = "btnMarkdownOutlineDock";
    dock.type = "button";
    dock.className = "btn btn-sm btn-outline-secondary";
    var close = document.createElement("button");
    close.type = "button";
    close.className = "btn btn-sm btn-outline-secondary";
    close.title = "关闭大纲";
    close.setAttribute("aria-label", close.title);
    close.innerHTML = '<i class="bi bi-x-lg"></i>';
    tools.appendChild(dock);
    tools.appendChild(close);
    header.appendChild(title);
    header.appendChild(tools);

    var list = document.createElement("nav");
    list.className = "markdown-outline-list";
    var buttons = headings.map(function(heading, index) {
        var button = document.createElement("button");
        button.type = "button";
        button.className = "markdown-outline-link";
        button.dataset.headingIndex = String(index);
        button.dataset.level = heading.tagName.slice(1);
        button.textContent = heading.textContent.trim() || "未命名标题";
        button.title = button.textContent;
        list.appendChild(button);
        return button;
    });
    outline.appendChild(header);
    outline.appendChild(list);

    var activeIndex = -1;
    var frame = null;
    function activate(index) {
        if (index === activeIndex) return;
        if (buttons[activeIndex]) buttons[activeIndex].classList.remove("active");
        activeIndex = index;
        if (buttons[activeIndex]) buttons[activeIndex].classList.add("active");
    }
    function updateActiveHeading() {
        frame = null;
        var marker = article.scrollTop + 36;
        var low = 0;
        var high = headings.length - 1;
        var selected = 0;
        while (low <= high) {
            var middle = Math.floor((low + high) / 2);
            if (headings[middle].offsetTop <= marker) {
                selected = middle;
                low = middle + 1;
            } else {
                high = middle - 1;
            }
        }
        activate(selected);
    }
    function onScroll() {
        if (!frame) frame = requestAnimationFrame(updateActiveHeading);
    }
    function onOutlineClick(event) {
        var button = event.target.closest("button[data-heading-index]");
        if (!button) return;
        var index = Number(button.dataset.headingIndex);
        if (headings[index]) openMarkdownAnchor(headings[index].id);
    }
    article.addEventListener("scroll", onScroll, {passive: true});
    list.addEventListener("click", onOutlineClick);
    dock.addEventListener("click", toggleMarkdownOutlineSide);
    close.addEventListener("click", toggleMarkdownOutline);
    S._markdownOutlineCleanup = function() {
        article.removeEventListener("scroll", onScroll);
        list.removeEventListener("click", onOutlineClick);
        dock.removeEventListener("click", toggleMarkdownOutlineSide);
        close.removeEventListener("click", toggleMarkdownOutline);
        if (frame) cancelAnimationFrame(frame);
    };
    updateActiveHeading();
    syncMarkdownOutlineLayout();
}

function renderMarkdownPreview(opts) {
    opts = opts || {};
    if (!isMarkdownEditorFile()) return Promise.resolve(false);
    var content = currentEditorSourceValue();
    if (content.length > MARKDOWN_PREVIEW_SOFT_LIMIT && !opts.largeFileConfirmed &&
            !confirm("Markdown 文件较大，渲染可能使页面暂时变慢。仍然预览吗？")) {
        return Promise.resolve(false);
    }

    releasePreviewContent();
    var previewSeq = S._filePreviewSeq;
    var container = ensurePreviewContainer();
    var layout = createMarkdownPreviewLayout(container);
    var article = layout.article;
    var textarea = document.getElementById("editorTextarea");
    if (textarea) textarea.style.display = "none";
    if (S.editorUsesCodeEditor) DashboardCodeEditor.hide();
    hideEl("editorPlaceholder");
    S.editorMode = "markdown";
    S.previewKind = "markdown";
    restoreMarkdownPreviewZoom();
    showEditorButtons(false);
    syncMarkdownPreviewButton();
    applyPreviewZoom();

    var target = S.editingTarget || S.fileTarget;
    return DashboardMarkdown.render(article, content, {
        documentPath: S.editingFile,
        target: target,
        assetUrl: filePreviewUrl,
        openLocal: function(path, hash) {
            openMarkdownLocalLink(path, hash, target);
        },
        openAnchor: openMarkdownAnchor,
        isCurrent: function() {
            return previewSeq === S._filePreviewSeq && S.previewKind === "markdown";
        }
    }).then(function() {
        if (previewSeq !== S._filePreviewSeq || S.previewKind !== "markdown") return false;
        buildMarkdownOutline(article, layout.outline);
        applyPreviewZoom();
        var anchor = S._pendingMarkdownAnchor;
        S._pendingMarkdownAnchor = "";
        if (anchor) setTimeout(function() { scrollMarkdownAnchor(article, anchor); }, 0);
        return true;
    }).catch(function(error) {
        if (previewSeq !== S._filePreviewSeq) return false;
        showToast("Markdown 预览失败: " + (error && error.message ? error.message : error), 2500);
        showMarkdownSource();
        return false;
    });
}

function showMarkdownSource() {
    if (!isMarkdownEditorFile()) return;
    rememberMarkdownPreviewZoom();
    showTextSource();
}

function toggleMarkdownPreview() {
    if (S.previewKind === "markdown") showMarkdownSource();
    else renderMarkdownPreview();
}

function showTextSource() {
    releasePreviewContent();
    hideEl("previewContainer");
    var textarea = document.getElementById("editorTextarea");
    if (S.editorUsesCodeEditor) showCodeEditorSource();
    else if (textarea) textarea.style.display = "block";
    S.editorMode = "text";
    S.previewKind = "text";
    showEditorButtons(S.editingCanEdit);
    applyPreviewZoom();
}

function viewFile(path, opts) {
    opts = opts || {};
    if (isUnsupportedPreviewPath(path)) {
        showUnavailableFilePreview(path, opts.target || S.fileTarget, "此文件暂不支持预览");
        return Promise.resolve(true);
    }
    var previewMarkdown = opts.previewMarkdown;
    if (typeof previewMarkdown !== "boolean") {
        previewMarkdown = isMarkdownPath(path);
    }
    openEditorPane();
    releasePreviewContent();
    var request = beginLatestRequest("fileContent");
    var requestTarget = opts.target || S.fileTarget;
    return fetch(fileApiUrl("/api/file-content", {path:path}, requestTarget), {signal:request.signal}).then(function(r) {
        return r.json().then(function(d) { d._status = r.status; return d; });
    }).then(function(d) {
        if (!isLatestRequest("fileContent", request) || requestTarget !== S.fileTarget) return false;
        if (d.error) {
            if (d._status === 413 || d._status === 415 || /too large|binary|decode|utf-?8|not.*text/i.test(d.error)) {
                showUnavailableFilePreview(path, requestTarget, d._status === 413 || /too large/i.test(d.error) ? "文件过大，无法预览" : "此文件暂不支持文本预览");
                return true;
            }
            showToast(d.error); return false;
        }
        if (String(d.content || "").indexOf("\u0000") >= 0) {
            showUnavailableFilePreview(path, requestTarget, "此文件暂不支持文本预览");
            return true;
        }
        S.editingFile = d.path;
        S.editingTarget = requestTarget;
        S.editingCanEdit = d.can_edit === true;
        S.editorMode = "text";
        S.editorUsesCodeEditor = pathUsesCodeEditor(d.path);
        S.editDirty = false;
        S.previewKind = "text";
        S.previewZoom = 1;
        S._editingMarkdownAnchor = isMarkdownEditorFile() ? String(opts.markdownAnchor || "") : "";
        S._pendingMarkdownAnchor = S._editingMarkdownAnchor;
        activateEditingFileVisualState();
        setEditorPath(d.path);
        var ta = document.getElementById("editorTextarea");
        ta.value = d.content;
        ta.readOnly = !S.editingCanEdit;
        ta.oninput = null;
        ta.onselect = null;
        if (S.editorUsesCodeEditor) {
            ta.style.display = "none";
            DashboardCodeEditor.open({
                host: document.getElementById("editorCodeHost"),
                path: d.path,
                value: d.content,
                readOnly: !S.editingCanEdit,
                fontSize: Math.max(10, Math.round(12 * S.previewZoom)),
                focus: false,
                onChange: S.editingCanEdit ? function() {
                    if (S.editingFile === d.path) S.editDirty = true;
                } : null
            });
        } else {
            DashboardCodeEditor.close();
            ta.style.display = "block";
            ta.oninput = S.editingCanEdit ? function() { S.editDirty = true; } : null;
            ta.onselect = function() {
                var sel = ta.value.substring(ta.selectionStart, ta.selectionEnd);
                var btn = document.getElementById("btnCopy");
                if (btn) btn.classList.toggle("d-none", !sel);
            };
        }
        hideEl("editorPlaceholder"); hideEl("previewContainer");
        showEditorButtons(S.editingCanEdit);
        applyPreviewZoom();
        if (previewMarkdown && isMarkdownEditorFile()) {
            return renderMarkdownPreview().then(function() { return true; });
        }
        if (S.editorUsesCodeEditor) showCodeEditorSource();
        return true;
    }).catch(function(e) {
        if (!e || e.name !== "AbortError") showToast("读取失败: " + e, 2000);
        return false;
    });
}

function bindFilePreviewFrameKeyboard(frame) {
    var frameWindow = null;
    function unbind() {
        if (!frameWindow) return;
        try { frameWindow.removeEventListener("keydown", handleFileEscape, true); } catch(e) {}
        frameWindow = null;
    }
    function bind() {
        unbind();
        try {
            frameWindow = frame.contentWindow;
            if (frameWindow) frameWindow.addEventListener("keydown", handleFileEscape, true);
        } catch(e) {
            // Browser-owned PDF viewers can have an inaccessible origin.
            frameWindow = null;
        }
    }
    frame.addEventListener("load", bind);
    bind();
    S._filePreviewFrameCleanup = function() {
        frame.removeEventListener("load", bind);
        unbind();
    };
}

function previewFile(path, target) {
    openEditorPane();
    releasePreviewContent();
    var previewSeq = S._filePreviewSeq;
    S.editingFile = path;
    S.editingTarget = target || S.fileTarget;
    S.editingCanEdit = false;
    S.editorMode = "preview";
    S.editorUsesCodeEditor = false;
    DashboardCodeEditor.close();
    S.editDirty = false;
    S._editingMarkdownAnchor = "";
    S._pendingMarkdownAnchor = "";
    activateEditingFileVisualState();
    setEditorPath(path);
    hideEl("editorPlaceholder");
    document.getElementById("editorTextarea").style.display = "none";
    var container = ensurePreviewContainer();
    container.style.display = "block";
    S.previewZoom = 1;
    var ext = (path.split(".").pop() || "").toLowerCase();
    var url = filePreviewUrl(path, S.editingTarget);
    if (["png","jpg","jpeg","gif","bmp","svg","webp"].indexOf(ext) >= 0) {
        S.previewKind = "image";
        container.innerHTML = '<div id="previewScaleWrap" class="file-preview-scale-wrap file-preview-scale-wrap-image"><img id="previewImage" class="file-preview-image" src="' + escAttr(url) + '"></div>';
    } else if (ext === "pdf") {
        S.previewKind = "pdf";
        container.innerHTML = '<div id="previewScaleWrap" class="file-preview-scale-wrap file-preview-scale-wrap-pdf"><iframe id="previewPdfFrame" class="file-preview-pdf" title="PDF preview"></iframe></div>';
        var frame = document.getElementById("previewPdfFrame");
        if (frame) {
            bindFilePreviewFrameKeyboard(frame);
            setTimeout(function() {
                if (previewSeq === S._filePreviewSeq && frame.isConnected) frame.src = url;
            }, 0);
        }
    } else {
        S.previewKind = null;
        container.innerHTML = '<div class="text-muted py-3">此文件暂不支持预览</div>';
    }
    showEditorButtons(false);
    applyPreviewZoom();
    var bd = document.getElementById("btnDownload");
    if (bd) bd.classList.remove("d-none");
}

function showEditorButtons(showEditBtns) {
    showEditBtns = !!showEditBtns && S.editingCanEdit === true;
    ["btnUndo","btnRedo","btnSave","btnRunScript"].forEach(function(id) {
        var el = document.getElementById(id);
        if (el) { if (showEditBtns) el.classList.remove("d-none"); else el.classList.add("d-none"); }
    });
    var bd = document.getElementById("btnDownload");
    if (bd) bd.classList.remove("d-none");
    var bc = document.getElementById("btnCopy");
    if (bc) bc.classList.toggle("d-none", !(S.editorUsesCodeEditor && S.previewKind === "text"));
    // 粘贴按钮仅在有复制内容时显示
    var bp = document.getElementById("btnPaste");
    if (bp) { if (S._hasCopied && showEditBtns) bp.classList.remove("d-none"); else bp.classList.add("d-none"); }
    syncEditorScriptRunButton();
    syncMarkdownPreviewButton();
    syncMarkdownTools();
}

function currentEditorFileExt() {
    var path = String(S.editingFile || "");
    return (path.split(".").pop() || "").toLowerCase();
}

function isMarkdownPath(path) {
    var ext = (String(path || "").split(".").pop() || "").toLowerCase();
    return ext === "md" || ext === "markdown";
}

function isMarkdownEditorFile() {
    return isMarkdownPath(S.editingFile);
}

function captureEditorRefreshPosition() {
    var position = {zoom:S.previewZoom};
    if (S.previewKind === "text" && S.editorUsesCodeEditor) {
        position.code = DashboardCodeEditor.getViewState();
        return position;
    }
    var viewport = S.previewKind === "text" ?
        document.getElementById("editorTextarea") : currentFilePreviewViewport();
    if (!viewport) return position;
    var maxTop = Math.max(0, viewport.scrollHeight - viewport.clientHeight);
    position.ratio = maxTop ? viewport.scrollTop / maxTop : 0;
    position.left = viewport.scrollLeft;
    if (S.previewKind === "markdown") {
        var top = viewport.getBoundingClientRect().top;
        var blocks = Array.from(viewport.children);
        for (var i = 0; i < blocks.length; i++) {
            var rect = blocks[i].getBoundingClientRect();
            if (!rect.height || rect.bottom <= top) continue;
            position.block = {
                id:blocks[i].id, tag:blocks[i].tagName,
                text:blocks[i].textContent.replace(/\s+/g, " ").trim().slice(0, 160),
                indexRatio:i / Math.max(1, blocks.length - 1),
                offset:top - rect.top, height:rect.height
            };
            break;
        }
    } else {
        position.selection = [viewport.selectionStart, viewport.selectionEnd, viewport.selectionDirection];
    }
    return position;
}

function restoreEditorRefreshPosition(position) {
    if (position.code) {
        DashboardCodeEditor.restoreViewState(position.code);
        return;
    }
    var viewport = S.previewKind === "text" ?
        document.getElementById("editorTextarea") : currentFilePreviewViewport();
    if (!viewport) return;
    if (position.selection) viewport.setSelectionRange.apply(viewport, position.selection);
    viewport.scrollLeft = position.left || 0;
    var block = position.block;
    var match = null;
    var distance = Infinity;
    if (block) {
        var blocks = Array.from(viewport.children);
        blocks.forEach(function(node, index) {
            if (block.id && node.id === block.id) { match = node; distance = -1; return; }
            if (distance < 0 || node.tagName !== block.tag ||
                    node.textContent.replace(/\s+/g, " ").trim().slice(0, 160) !== block.text) return;
            var nextDistance = Math.abs(index / Math.max(1, blocks.length - 1) - block.indexRatio);
            if (nextDistance < distance) { match = node; distance = nextDistance; }
        });
    }
    if (match) {
        var rect = match.getBoundingClientRect();
        var offset = block.offset > 0 ? block.offset / block.height * rect.height : block.offset;
        viewport.scrollTop += rect.top - viewport.getBoundingClientRect().top + offset;
    } else {
        viewport.scrollTop = (position.ratio || 0) * Math.max(0, viewport.scrollHeight - viewport.clientHeight);
    }
}

function refreshEditingFile() {
    if (!isMarkdownEditorFile() || S._editorRefresh) return Promise.resolve(false);
    if (hasUnsavedTextEdit() && !confirm("当前有未保存的修改。刷新将放弃这些修改并读取文件的最新内容，是否继续？")) {
        return Promise.resolve(false);
    }
    var operation = {path:S.editingFile, target:S.editingTarget || S.fileTarget,
        seq:S._filePreviewSeq, kind:S.previewKind, source:currentEditorSourceValue(), dirty:S.editDirty};
    var request = beginLatestRequest("fileContent");
    S._editorRefresh = operation;
    syncMarkdownTools();
    function current() {
        return S._editorRefresh === operation && isLatestRequest("fileContent", request) &&
            S.editingFile === operation.path && (S.editingTarget || S.fileTarget) === operation.target &&
            S._filePreviewSeq === operation.seq && S.previewKind === operation.kind;
    }
    return fetch(fileApiUrl("/api/file-content", {path:operation.path}, operation.target),
        {cache:"no-store", signal:request.signal}).then(function(response) {
        return response.json().then(function(data) {
            if (!response.ok || data.error || typeof data.content !== "string" || data.content.indexOf("\u0000") >= 0) {
                throw new Error(data.error || "无法读取文本内容");
            }
            return data;
        });
    }).then(function(data) {
        if (!current()) return false;
        if (currentEditorSourceValue() !== operation.source || S.editDirty !== operation.dirty) {
            showToast("刷新期间有新编辑，已保留当前内容", 2500);
            return false;
        }
        if (operation.kind === "markdown" && data.content.length > MARKDOWN_PREVIEW_SOFT_LIMIT &&
                !confirm("Markdown 文件较大，渲染可能使页面暂时变慢。仍然刷新预览吗？")) return false;
        // Capture at response time: scrolling/zooming while the read is pending
        // should not send the reader back to the position of the button click.
        var position = captureEditorRefreshPosition();
        S.editingCanEdit = data.can_edit === true;
        var textarea = document.getElementById("editorTextarea");
        textarea.value = data.content;
        textarea.readOnly = !S.editingCanEdit;
        if (S.editorUsesCodeEditor) {
            DashboardCodeEditor.open({host:document.getElementById("editorCodeHost"),
                path:operation.path, value:data.content, readOnly:!S.editingCanEdit, focus:false,
                onChange:S.editingCanEdit ? function() {
                    if (S.editingFile === operation.path) S.editDirty = true;
                } : null});
        } else {
            textarea.oninput = S.editingCanEdit ? function() { S.editDirty = true; } : null;
        }
        S.editDirty = false;
        var rendering = operation.kind === "markdown" ?
            renderMarkdownPreview({largeFileConfirmed:true}) : Promise.resolve(true);
        operation.seq = S._filePreviewSeq;
        return rendering.then(function(ok) {
            if (!ok || !current()) return false;
            S.previewZoom = position.zoom;
            applyPreviewZoom();
            return new Promise(function(resolve) {
                requestAnimationFrame(function() {
                    if (!current()) { resolve(false); return; }
                    restoreEditorRefreshPosition(position);
                    showEditorButtons(S.editingCanEdit && S.previewKind === "text");
                    showToast("文件已刷新", 1000);
                    resolve(true);
                });
            });
        });
    }).catch(function(error) {
        if (current() && (!error || error.name !== "AbortError")) {
            showToast("刷新失败，已保留当前内容：" + (error && error.message ? error.message : error), 3000);
        }
        return false;
    }).finally(function() {
        if (S._editorRefresh === operation) S._editorRefresh = null;
        syncMarkdownTools();
    });
}

function pathUsesCodeEditor(path) {
    var ext = (String(path || "").split(".").pop() || "").toLowerCase();
    return CODE_EDITOR_EXTENSIONS.indexOf(ext) >= 0;
}

function currentEditorSourceValue() {
    if (S.editorUsesCodeEditor) return DashboardCodeEditor.getValue();
    var textarea = document.getElementById("editorTextarea");
    return textarea ? textarea.value : "";
}

function showCodeEditorSource() {
    var textarea = document.getElementById("editorTextarea");
    if (textarea) textarea.style.display = "none";
    DashboardCodeEditor.show();
    requestAnimationFrame(function() { DashboardCodeEditor.resize(); });
}

function syncMarkdownPreviewButton() {
    var btn = document.getElementById("btnMarkdownPreview");
    if (!btn) return;
    var visible = isMarkdownEditorFile();
    btn.classList.toggle("d-none", !visible);
    if (!visible) return;
    if (S.previewKind === "markdown") {
        btn.title = "返回 Markdown 源码（Alt+M）";
        btn.innerHTML = '<i class="bi bi-code-slash"></i>';
        btn.classList.add("active");
    } else {
        btn.title = "预览 Markdown（Alt+M）";
        btn.innerHTML = '<i class="bi bi-markdown"></i>';
        btn.classList.remove("active");
    }
    btn.setAttribute("aria-label", btn.title);
    btn.setAttribute("aria-keyshortcuts", "Alt+M");
    syncMarkdownTools();
}

function exportMarkdownPdf() {
    if (S._markdownExporting || S.previewKind !== "markdown" || !isMarkdownEditorFile()) return;
    if (!S.editingFile) return;
    var sourcePath = S.editingFile;
    var target = S.editingTarget || S.fileTarget;
    var content = currentEditorSourceValue();
    S._markdownExporting = true;
    syncMarkdownTools();

    function attempt(overwrite) {
        return fetch(fileApiUrl("/api/markdown-export", {}, target), {
            method: "POST",
            headers: {"Content-Type": "application/json"},
            body: JSON.stringify({
                path: sourcePath,
                target: target,
                content: content,
                overwrite: overwrite === true
            })
        }).then(function(response) {
            return response.json().catch(function() { return {error: "服务器返回了无效响应"}; }).then(function(payload) {
                return {ok: response.ok, status: response.status, payload: payload};
            });
        }).then(function(result) {
            if (result.status === 409 && result.payload.exists && !overwrite) {
                if (confirm("同名 PDF 已存在，是否原子覆盖？\n" + result.payload.output_path)) {
                    return attempt(true);
                }
                return {cancelled: true};
            }
            if (!result.ok) throw new Error(result.payload.error || "PDF 导出失败");
            return result.payload;
        });
    }

    attempt(false).then(function(result) {
        if (!result || result.cancelled) return;
        showToast("PDF 已保存：" + result.path + "（" + formatSize(result.size) + "）", 3500);
        var sourceDirectory = fileParentPath(sourcePath);
        if (target === S.fileTarget && normalizeFilePathKey(sourceDirectory) === normalizeFilePathKey(S.filePath)) {
            refreshFiles();
        }
    }).catch(function(error) {
        showToast("PDF 导出失败：" + (error && error.message ? error.message : error), 4500);
    }).then(function() {
        S._markdownExporting = false;
        syncMarkdownTools();
    });
}

function isRunableScriptFile() {
    if (S.editorMode !== "text" || !S.editingFile || !S.editingCanEdit) return false;
    return ["sh", "bash", "sbatch"].indexOf(currentEditorFileExt()) >= 0;
}

function syncEditorScriptRunButton() {
    var btn = document.getElementById("btnRunScript");
    if (!btn) return;
    var visible = isRunableScriptFile();
    btn.classList.toggle("d-none", !visible);
    if (!visible) return;
    if (currentEditorFileExt() === "sbatch") {
        btn.title = "提交 sbatch 脚本";
        btn.innerHTML = '<i class="bi bi-send-fill"></i>';
    } else {
        btn.title = "运行 bash 脚本";
        btn.innerHTML = '<i class="bi bi-play-fill"></i>';
    }
}

function editorUndo() {
    if (S.editorUsesCodeEditor) { DashboardCodeEditor.undo().focus(); return; }
    document.getElementById("editorTextarea").focus();
    document.execCommand("undo");
}
function editorRedo() {
    if (S.editorUsesCodeEditor) { DashboardCodeEditor.redo().focus(); return; }
    document.getElementById("editorTextarea").focus();
    document.execCommand("redo");
}
function runEditingScript() {
    if (!isRunableScriptFile()) {
        showToast("当前文件不是可运行脚本", 1000);
        return;
    }
    var path = S.editingFile;
    var ext = currentEditorFileExt();
    var proceed = function() {
        if (ext === "sbatch") submitSbatch(path);
        else runBash(path);
    };
    if (!S.editDirty) {
        proceed();
        return;
    }
    if (confirm("脚本有未保存修改，先保存再运行吗？")) {
        editorSave({silent: true}).then(function(ok) {
            if (ok) proceed();
        });
    } else {
        proceed();
    }
}
function editorSave(opts) {
    opts = opts || {};
    if (!S.editingFile || (S.editorMode !== "text" && S.editorMode !== "markdown") || !S.editingCanEdit) {
        if (!opts.silent) showToast("当前预览不可保存", 1000);
        return Promise.resolve(false);
    }
    var content = currentEditorSourceValue();
    return saveFileContent(S.editingFile, content, S.editingTarget)
    .then(function(r){return r.json();}).then(function(d) {
        if (d.error) { alert("保存失败: " + d.error); return false; }
        S.editDirty = false;
        var btn = document.getElementById("btnSave");
        if (btn && !opts.silent) {
            btn.classList.remove("btn-outline-success"); btn.classList.add("btn-success");
            setTimeout(function() { btn.classList.remove("btn-success"); btn.classList.add("btn-outline-success"); }, 1000);
            showToast("保存成功", 1200);
        }
        syncEditorScriptRunButton();
        return true;
    }).catch(function(e) { alert("保存失败: " + e); return false; });
}
function saveFileContent(path, content, target) {
    return fetch(fileApiUrl("/api/file-save", {}, target || S.fileTarget), {method:"POST",headers:{"Content-Type":"application/json"},
        body:JSON.stringify({path:path,content:content,target:target || S.fileTarget})});
}
function downloadFile() {
    if (!S.editingFile) return;
    window.open(fileApiUrl("/api/file-download", {path:S.editingFile}, S.editingTarget || S.fileTarget));
}

function downloadFolder(path) {
    showToast("正在打包文件夹，请稍候...");
    window.open(fileApiUrl("/api/folder-download", {path:path}));
}
function deleteFile(path) {
    deleteFileItems([{
        target:S.fileTarget,
        path:path,
        name:fileBaseName(path),
        type:"file",
        can_mutate:true,
        can_read:true
    }]);
}

/* 提交sbatch脚本到集群 */
function submitSbatch(path) {
    if (!confirm("确定提交此sbatch脚本？\n" + path)) return;
    fetch(fileApiUrl("/api/sbatch", {}), {
        method: "POST",
        headers: {"Content-Type": "application/json"},
        body: JSON.stringify({path: path, target: S.fileTarget})
    })
    .then(function(r) { return r.json(); })
    .then(function(d) {
        if (d.success) {
            showToast(d.message || "提交成功");
        } else {
            alert("提交失败: " + (d.message || d.error || "未知错误"));
        }
    })
    .catch(function(e) { alert("提交请求失败: " + e); });
}

/* 运行bash脚本 */
function runBash(path) {
    if (!confirm("确定运行此bash脚本？\n" + path)) return;
    showToast("正在执行脚本...");
    fetch(fileApiUrl("/api/bash", {}), {
        method: "POST",
        headers: {"Content-Type": "application/json"},
        body: JSON.stringify({path: path, target: S.fileTarget})
    })
    .then(function(r) { return r.json(); })
    .then(function(d) {
        if (d.success) {
            // 显示输出结果
            var msg = d.message || "执行完成";
            if (msg.length > 200) {
                alert("脚本输出:\n" + msg);
            } else {
                showToast(msg);
            }
        } else {
            alert("执行失败: " + (d.message || d.error || "未知错误"));
        }
    })
    .catch(function(e) { alert("执行请求失败: " + e); });
}

/* ── 收藏夹/书签功能 ── */
function normalizeBookmark(bookmark) {
    if (typeof bookmark === "string" && bookmark) return {target:"mgmt", path:normalizeFilePathKey(bookmark)};
    if (!bookmark || typeof bookmark !== "object" || !bookmark.path) return null;
    var normalized = {
        target:String(bookmark.target || "mgmt"),
        path:normalizeFilePathKey(bookmark.path)
    };
    if (bookmark.type === "file" || bookmark.type === "dir") normalized.type = bookmark.type;
    return normalized;
}

function bookmarkIndex(path, target) {
    var key = fileLocationKey(path, target || S.fileTarget);
    for (var i = 0; i < (S.bookmarks || []).length; i++) {
        var bookmark = normalizeBookmark(S.bookmarks[i]);
        if (bookmark && fileLocationKey(bookmark.path, bookmark.target) === key) return i;
    }
    return -1;
}

function toggleBookmarkView() {
    var fromLocation = fileNavLocation();
    S.bookmarkViewActive = !S.bookmarkViewActive;
    syncBookmarkButton();
    if (!S._fileNavSuppress) pushFileNavTransition(fromLocation, fileNavLocation());
    if (S.bookmarkViewActive) {
        renderBookmarkList();
    } else {
        // 返回正常文件浏览
        if (S._lastFileEntries) renderFiles(S._lastFileEntries);
        else refreshFiles();
    }
    updateFileNavButtons();
}

function renderBookmarkList(opts) {
    if (S.showFolderSizes) stopDirectorySizes();
    return renderBookmarkListDom(opts);
}

function bookmarkTypeCacheKey(bookmark) {
    return fileLocationKey(bookmark.path, bookmark.target);
}

function resolveLegacyBookmarkTypes(bookmarks) {
    var unresolved = bookmarks.filter(function(bookmark) {
        var key = bookmarkTypeCacheKey(bookmark);
        return !bookmark.type &&
            !Object.prototype.hasOwnProperty.call(S._bookmarkTypeCache, key) &&
            !S._bookmarkTypePending[key];
    });
    if (!unresolved.length) return;
    var cursor = 0;
    var changed = false;

    function resolveNext() {
        if (cursor >= unresolved.length) return Promise.resolve();
        var bookmark = unresolved[cursor++];
        var key = bookmarkTypeCacheKey(bookmark);
        var request = fetch(fileApiUrl("/api/file-info", {path:bookmark.path}, bookmark.target))
            .then(function(response) {
                return response.json().then(function(info) {
                    if (!response.ok || info.error || (info.type !== "file" && info.type !== "dir")) {
                        S._bookmarkTypeCache[key] = "unresolved";
                        return;
                    }
                    S._bookmarkTypeCache[key] = info.type;
                    var index = bookmarkIndex(bookmark.path, bookmark.target);
                    if (index >= 0) {
                        var current = normalizeBookmark(S.bookmarks[index]);
                        if (current && !current.type) {
                            current.type = info.type;
                            S.bookmarks[index] = current;
                            changed = true;
                        }
                    }
                });
            })
            .catch(function() {
                S._bookmarkTypeCache[key] = "unresolved";
            })
            .then(function() {
                delete S._bookmarkTypePending[key];
                return resolveNext();
            });
        S._bookmarkTypePending[key] = request;
        return request;
    }

    var workers = [];
    var workerCount = Math.min(4, unresolved.length);
    for (var i = 0; i < workerCount; i++) workers.push(resolveNext());
    Promise.all(workers).then(function() {
        if (!changed) return;
        persistBookmarks();
        if (S.bookmarkViewActive) renderBookmarkListDom({preserveScroll:true});
    });
}

function renderBookmarkListDom(opts) {
    opts = opts || {};
    rememberRenderedFileScroll();
    S._fileRenderedLocation = {type:"bookmarks", target:S.fileTarget};
    S._fileHighlightedPath = "";
    var tbody = document.getElementById("filesBody");
    var browserCol = document.getElementById("fileBrowserCol");
    var oldScrollLeft = browserCol ? browserCol.scrollLeft : 0;
    var cols = getVisibleFileColumns();
    if (!S.bookmarks || S.bookmarks.length === 0) {
        S._fileRenderedEntries = [];
        S._fileRenderedCount = 0;
        FILE_MANAGER.setVisibleItems([]);
        renderFileTableHeader();
        clearDom(tbody); var emptyRow = document.createElement("tr"); var emptyCell = domCell(emptyRow, "暂无收藏", "text-center text-muted py-3"); emptyCell.colSpan = visibleFileColspan(); emptyCell.insertBefore(domIcon("bi-star me-2"), emptyCell.firstChild); tbody.appendChild(emptyRow);
        syncFileManagerUi();
        return;
    }
    var normalizedBookmarks = S.bookmarks.map(normalizeBookmark).filter(Boolean);
    var bookmarkEntries = normalizedBookmarks.map(function(bm) {
        var name = fileBaseName(bm.path);
        var cachedType = S._bookmarkTypeCache[bookmarkTypeCacheKey(bm)];
        var resolvedType = bm.type || (cachedType === "file" || cachedType === "dir" ? cachedType : "");
        var maybeDir = resolvedType === "dir";
        return {
            name: name,
            type: maybeDir ? "dir" : "file",
            size: 0,
            mtime: 0,
            owner: "-",
            perm: "-",
            ext: maybeDir ? "文件夹" : "",
            path: bm.path,
            target: bm.target,
            can_read: true,
            can_edit: false,
            can_mutate: false
        };
    });
    resolveLegacyBookmarkTypes(normalizedBookmarks);
    S._fileRenderedEntries = bookmarkEntries;
    S._fileRenderedCount = bookmarkEntries.length;
    FILE_MANAGER.setVisibleItems(bookmarkEntries.map(function(entry) {
        return fileEntryItem(entry, entry.path, entry.target);
    }));
    autoFitFileColumnWidths(bookmarkEntries, !!opts.forceAutoFit || !!opts.resetScroll);
    renderFileTableHeader();
    clearDom(tbody);
    bookmarkEntries.forEach(function(entry) {
        var bm = {path:entry.path, target:entry.target};
        var name = entry.name;
        var dir = fileParentPath(bm.path);
        var maybeDir = entry.type === "dir";
        var item = fileEntryItem(entry, bm.path, bm.target);
        var row = document.createElement("tr"); row.className = "file-row"; row.dataset.path = bm.path; row.dataset.target = bm.target; row.dataset.type = entry.type; row.dataset.name = name; row.dataset.canRead = "true"; row.dataset.canEdit = "false"; row.dataset.canMutate = "false"; row.dataset.action = "bookmark-open";
        if (FILE_MANAGER.isSelected(item)) row.classList.add("file-selected");
        if (FILE_MANAGER.isMoveSource(item)) row.classList.add("file-move-source");
        row.setAttribute("aria-selected", FILE_MANAGER.isSelected(item) ? "true" : "false");
        if (!maybeDir && isEditingFileLocation(bm.path, bm.target)) {
            row.classList.add("file-preview-highlight");
            row.setAttribute("aria-current", "true");
        }
        cols.forEach(function(def) {
            if (def.key === "select") {
                var selectCell = domCell(row, "", "file-cell file-cell-select");
                var checkbox = document.createElement("input"); checkbox.type = "checkbox"; checkbox.className = "form-check-input file-select-checkbox"; checkbox.dataset.action = "select-entry"; checkbox.dataset.path = bm.path; checkbox.checked = FILE_MANAGER.isSelected(item); checkbox.setAttribute("aria-label", "选择 " + name); selectCell.appendChild(checkbox);
            } else if (def.key === "name") {
                var cell = domCell(row, "", "file-cell file-cell-name"); cell.appendChild(domIcon((maybeDir ? "bi-folder-fill text-warning" : getFileIcon(name)) + " me-1")); var label = document.createElement("span"); label.className = "file-name-text"; label.textContent = name; cell.appendChild(label); var directory = document.createElement("small"); directory.className = "text-muted ms-2"; directory.textContent = (S.fileTargetMap[bm.target] ? S.fileTargetMap[bm.target].label : bm.target) + ":" + dir; cell.appendChild(directory);
            } else if (def.key === "ext") {
                domCell(row, maybeDir ? "文件夹" : fileEntryTypeLabel({name:name,type:"file"}), "file-cell");
            } else if (def.key === "actions") {
                var actionCell = domCell(row, "", "file-cell");
                appendFileEntryActions(actionCell, entry, bm.path, bm.target);
            } else {
                domCell(row, "-", "file-cell text-muted");
            }
        });
        tbody.appendChild(row);
    });
    if (typeof DashboardMobile !== "undefined") DashboardMobile.decorateFiles(tbody);
    syncFileManagerUi();
    if (browserCol && opts.resetScroll) {
        browserCol.scrollLeft = 0;
    } else if (browserCol && (opts.preserveScroll || !opts.resetScroll)) {
        browserCol.scrollLeft = oldScrollLeft;
    }
}

function showUploadDialog() {
    if (!S.fileAllowWrite) { showToast("当前目录为只读", 1200); return; }
    S.uploadFiles = [];
    document.getElementById("uploadList").innerHTML = "";
    var fi = document.getElementById("uploadFileInput"); if (fi) fi.value = "";
    new bootstrap.Modal(document.getElementById("uploadModal")).show();
}
function handleFileSelect(files) {
    S.uploadFiles = Array.prototype.slice.call(files);
    var list = document.getElementById("uploadList");
    if (!list) return;
    clearDom(list);
    S.uploadFiles.forEach(function(f) { var item = document.createElement("div"); item.className = "small"; item.textContent = f.name + " (" + formatSize(f.size) + ")"; list.appendChild(item); });
}
function doUpload() {
    if (!S.uploadFiles.length || !S.filePath) return;
    var promises = uploadFiles(S.uploadFiles, S.filePath);
    Promise.all(promises).then(function(results) {
        var ok = results.filter(function(r){return r.status === "ok";}).length;
        alert("上传: " + ok + "/" + results.length + " 成功");
        bootstrap.Modal.getInstance(document.getElementById("uploadModal")).hide();
        refreshFiles();
    });
}
function uploadFiles(files, dest) {
    return (files || []).map(function(f) {
        var fd = new FormData();
        fd.append("file", f);
        fd.append("dest", dest);
        fd.append("target", S.fileTarget);
        return fetch(fileApiUrl("/api/file-upload", {}), {method:"POST", body:fd}).then(function(r){return r.json();});
    });
}
function createFolder() {
    if (!S.fileAllowWrite) { showToast("当前目录为只读", 1200); return; }
    var name = prompt("新文件夹名称:");
    if (!name) return;
    var path = S.filePath + "/" + name;
    fetch(fileApiUrl("/api/file-mkdir", {}), {method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({path:path,target:S.fileTarget})})
    .then(function(r){return r.json();}).then(function(d) { if (d.error) alert(d.error); else refreshFiles(); });
}

function renameFile(path, name) {
    return fetch(fileApiUrl("/api/file-rename", {}), {
        method:"POST",
        headers:{"Content-Type":"application/json"},
        body:JSON.stringify({path:path,name:name,target:S.fileTarget})
    }).then(function(r){return r.json();});
}

/* ── Helpers ── */
function hideEl(id) { var el = document.getElementById(id); if (el) el.style.display = "none"; }
function formatSize(bytes) {
    if (bytes < 0) return "-";
    if (bytes < 1024) return bytes + " B";
    if (bytes < 1048576) return (bytes/1024).toFixed(1) + " KB";
    if (bytes < 1073741824) return (bytes/1048576).toFixed(1) + " MB";
    return (bytes/1073741824).toFixed(2) + " GB";
}
function esc(s) { return s ? String(s).replace(/&/g,"&amp;").replace(/</g,"&lt;").replace(/>/g,"&gt;").replace(/"/g,"&quot;") : ""; }
function escAttr(s) { return s === undefined || s === null ? "" : String(s).replace(/&/g,"&amp;").replace(/</g,"&lt;").replace(/>/g,"&gt;").replace(/"/g,"&quot;").replace(/'/g,"&#39;"); }

/* ===== 登录节点管理 ===== */
var LOGIN_PROC_SORT_LABELS = {
    node: "节点",
    cpu_pct: "CPU%",
    rss_kb: "RAM (RSS)",
    mem_pct: "MEM%",
    elapsed: "运行时间",
    pid: "PID"
};

var LOGIN_TARGET_LABELS = {
    mgmt: "mgmt 登录节点",
    backend: "当前后端节点",
    compute: "所有计算节点"
};

function isLoginComputeTarget(target) {
    return target === "compute" || String(target || "").indexOf("node:") === 0;
}

function isLoginSingleNodeTarget(target) {
    return String(target || "").indexOf("node:") === 0;
}

function isValidLoginMonitorTarget(target) {
    var val = String(target || "");
    if (LOGIN_TARGET_LABELS[val]) return true;
    return /^node:[A-Za-z0-9_.-]+$/.test(val);
}

function loginTargetFallbackLabel(target) {
    var val = String(target || "");
    if (val.indexOf("node:") === 0) return val.substring(5);
    return LOGIN_TARGET_LABELS[val] || LOGIN_TARGET_LABELS.mgmt;
}

function applyLoginMonitorTargets(targets) {
    var base = [
        {target: "mgmt", kind: "login", label: LOGIN_TARGET_LABELS.mgmt},
        {target: "backend", kind: "backend", label: LOGIN_TARGET_LABELS.backend},
        {target: "compute", kind: "all_compute", label: LOGIN_TARGET_LABELS.compute}
    ];
    var seen = {};
    var merged = [];
    base.concat(Array.isArray(targets) ? targets : []).forEach(function(t) {
        if (!t || !isValidLoginMonitorTarget(t.target) || seen[t.target]) return;
        seen[t.target] = true;
        merged.push({
            target: t.target,
            kind: t.kind || "",
            label: t.label || loginTargetFallbackLabel(t.target),
            node: t.node || "",
            partition: t.partition || "",
            state: t.state || ""
        });
    });
    S.loginMonitorTargets = merged;
    S.loginMonitorTargetMap = {};
    merged.forEach(function(t) {
        S.loginMonitorTargetMap[t.target] = t;
    });
    renderLoginTargetMenus();
    updateLoginNodeControls();
}

function loadLoginMonitorTargets() {
    fetch("/api/login-node/targets").then(function(r) { return r.json(); }).then(function(d) {
        applyLoginMonitorTargets(d.targets || []);
    }).catch(function() {
        applyLoginMonitorTargets([]);
    });
}

function loginTargetMenuButton(t) {
    var icon = t.kind === "node" ? "bi-hdd-network" :
               t.target === "compute" ? "bi-hdd-rack" :
               t.target === "backend" ? "bi-cpu" : "bi-display";
    var muted = t.kind === "node" && t.state ? ' <span class="text-muted small">' + esc(t.state) + '</span>' : "";
    return '<li><button class="dropdown-item" type="button" data-login-target="' + escAttr(t.target) + '">' +
           '<i class="bi ' + icon + ' me-2"></i>' + esc(t.label) + muted + '</button></li>';
}

function renderLoginTargetMenus() {
    var targets = S.loginMonitorTargets.length ? S.loginMonitorTargets : [
        {target: "mgmt", kind: "login", label: LOGIN_TARGET_LABELS.mgmt},
        {target: "backend", kind: "backend", label: LOGIN_TARGET_LABELS.backend},
        {target: "compute", kind: "all_compute", label: LOGIN_TARGET_LABELS.compute}
    ];
    var menu = document.getElementById("loginTargetMenu");
    if (menu) {
        var html = "";
        targets.forEach(function(t, idx) {
            if (idx === 3 && targets.length > 3) html += '<li><hr class="dropdown-divider"></li>';
            html += loginTargetMenuButton(t);
        });
        menu.innerHTML = html;
        menu.querySelectorAll("[data-login-target]").forEach(function(btn) {
            btn.addEventListener("click", function() {
                setLoginMonitorTarget(this.getAttribute("data-login-target"));
            });
        });
    }
}

function clampLoginNodeSampleInterval(val) {
    var secs = parseInt(val, 10);
    if (!secs || secs < 5) secs = 30;
    if (secs > 3600) secs = 3600;
    return secs;
}

function normalizeLoginProcessSort(value) {
    var sort = String(value || "");
    return ["cpu_pct", "rss_kb", "mem_pct", "elapsed", "pid"].indexOf(sort) >= 0
        ? sort : "cpu_pct";
}

function normalizeLoginProcessLimit(value) {
    var limit = parseInt(value, 10);
    if (limit === 0) return 0;
    if (!limit || limit < 1) return 50;
    return Math.min(limit, 500);
}

function loginSamplingLabel() {
    if (!S.loginNodeAutoMonitorEnabled) return "手动";
    var secs = clampLoginNodeSampleInterval(S.loginNodeAutoMonitorIntervalSec);
    if (secs >= 60 && secs % 60 === 0) return "自动 " + (secs / 60) + "分";
    return "自动 " + secs + "秒";
}

function loginProcessColspan() {
    return isLoginComputeTarget(S.loginNodeMonitorTarget) ? 10 : 9;
}

function loginMonitorTargetLabel() {
    var target = S.loginMonitorTargetMap[S.loginNodeMonitorTarget];
    return target ? target.label : loginTargetFallbackLabel(S.loginNodeMonitorTarget);
}

function loginSnapshotCacheKey(target, detailedCommands, sortBy, limit, excludeRoot) {
    return [
        String(target || "mgmt"),
        detailedCommands ? "detail" : "fast",
        String(sortBy || "cpu_pct"),
        String(Number(limit) || 0),
        excludeRoot ? "hide-root" : "show-root"
    ].join("|");
}

function updateLoginNodeControls() {
    setText("loginSortLabel", LOGIN_PROC_SORT_LABELS[S.loginProcessSort] || "CPU%");
    setText("loginLimitLabel", S.loginProcessLimit === 0 ? "全部" : "Top " + (S.loginProcessLimit || 50));
    setText("loginCmdModeLabel", S.loginDetailedCommands ? "详细命令" : "快速命令");
    setText("loginRootFilterLabel", S.loginExcludeRoot ? "隐藏 root" : "显示 root");
    setText("loginSamplingLabel", loginSamplingLabel());
    setText("loginTargetLabel", loginMonitorTargetLabel());
    var btn = document.getElementById("loginCmdModeBtn");
    if (btn) btn.classList.toggle("active", !!S.loginDetailedCommands);
    var rootBtn = document.getElementById("loginRootFilterBtn");
    if (rootBtn) rootBtn.classList.toggle("active", !!S.loginExcludeRoot);
    var sampleBtn = document.getElementById("loginSamplingBtn");
    if (sampleBtn) sampleBtn.classList.toggle("active", !!S.loginNodeAutoMonitorEnabled);
    var targetBtn = document.getElementById("loginTargetBtn");
    if (targetBtn) targetBtn.classList.toggle("active", isLoginComputeTarget(S.loginNodeMonitorTarget));
    var nodeHeader = document.getElementById("loginNodeColumnHeader");
    if (nodeHeader) nodeHeader.classList.toggle("d-none", !isLoginComputeTarget(S.loginNodeMonitorTarget));
    renderLoginTargetMenus();
    syncLoginProcessSearchUi();
}

function setLoginMonitorTarget(target) {
    if (!isValidLoginMonitorTarget(target)) target = "mgmt";
    S.loginNodeMonitorTarget = target;
    if (!isLoginComputeTarget(target) && S.loginProcessSort === "node") {
        S.loginProcessSort = "cpu_pct";
        S.loginSortCol = "cpu_pct";
        S.loginSortAsc = false;
    }
    updateLoginNodeControls();
    saveSettingsToServer({loginNodeMonitorTarget: S.loginNodeMonitorTarget});
    if (S.activeTab === "loginnode") {
        showLastLoginNodeResult();
        if (S.loginNodeAutoMonitorEnabled) loadLoginNodeInfo({automatic: true});
    }
}

function setLoginSamplingMode(intervalSec) {
    var secs = parseInt(intervalSec, 10) || 0;
    S.loginNodeAutoMonitorIntervalSec = secs > 0 ? clampLoginNodeSampleInterval(secs) : 30;
    applyLoginAutoMonitor(secs > 0);
    saveSettingsToServer({
        loginNodeAutoMonitorEnabled: S.loginNodeAutoMonitorEnabled,
        loginNodeAutoMonitorIntervalSec: S.loginNodeAutoMonitorIntervalSec
    });
}

function applyLoginAutoMonitor(enabled) {
    S.loginNodeAutoMonitorEnabled = enabled;
    if (!enabled) clearLoginNodeAutoTimer();
    if (!enabled && !S._loginNodeManualRefreshInFlight) {
        abortLatestRequest("loginNodeInfo");
        stopLoginProgressPolling();
        if (S._loginProgressFinishTimer) clearTimeout(S._loginProgressFinishTimer);
        S._loginProgressFinishTimer = null;
        S._loginNodePollInFlight = false;
        setLoginPollingProgress("hidden");
    }
    updateLoginNodeControls();
    if (S.activeTab === "loginnode") activateLoginNodeTab();
    else syncLoginNodeAutoTimer();
}

function clearLoginNodeAutoTimer() {
    if (!S.loginNodeAutoTimer) return;
    clearTimeout(S.loginNodeAutoTimer);
    S.loginNodeAutoTimer = null;
}

function setLoginPollingProgress(mode, value) {
    var wrap = document.getElementById("loginPollingProgressWrap");
    var bar = document.getElementById("loginPollingProgressBar");
    var progress = wrap ? wrap.querySelector(".progress") : null;
    if (!wrap || !bar) return;
    if (mode === "hidden") {
        if (S._loginProgressHideTimer) clearTimeout(S._loginProgressHideTimer);
        if (wrap.classList.contains("d-none")) {
            bar.style.transition = "none";
            bar.style.width = "0%";
            return;
        }
        wrap.classList.add("is-hiding");
        S._loginProgressHideTimer = setTimeout(function() {
            S._loginProgressHideTimer = null;
            wrap.classList.add("d-none");
            wrap.classList.remove("is-hiding");
            wrap.setAttribute("aria-hidden", "true");
            bar.style.transition = "none";
            bar.style.width = "0%";
        }, 280);
        return;
    }
    if (S._loginProgressHideTimer) {
        clearTimeout(S._loginProgressHideTimer);
        S._loginProgressHideTimer = null;
    }
    wrap.classList.remove("d-none", "is-hiding");
    wrap.removeAttribute("aria-hidden");
    var state = value || {};
    var percent = Math.max(0, Math.min(100, Number(state.percent || 0)));
    setText("loginPollingProgressLabel", state.stage || "正在创建采样任务");
    setText("loginPollingProgressHint", state.hint || (Math.round(percent) + "%"));
    if (progress) progress.setAttribute("aria-valuenow", String(Math.round(percent)));
    bar.style.width = percent + "%";
    bar.style.transition = "width 180ms ease-out";
}

function setTaskMonitorRefreshing(refreshing) {
    ["loginNodeStats", "loginNodeProcessPanel"].forEach(function(id) {
        var element = document.getElementById(id);
        if (element) element.classList.toggle("is-refreshing", !!refreshing);
    });
}

function stopLoginProgressPolling() {
    if (S._loginProgressTimer) clearTimeout(S._loginProgressTimer);
    S._loginProgressTimer = null;
}

function pollLoginRefreshProgress(requestId, request) {
    stopLoginProgressPolling();
    function stillPolling() {
        return S._loginProgressTimer !== null && isLatestRequest("loginNodeInfo", request);
    }
    function poll() {
        if (!stillPolling()) return;
        fetch("/api/login-node/progress/" + encodeURIComponent(requestId) + "?_=" + Date.now(), {
            signal: request.signal,
            cache: "no-store"
        }).then(function(response) {
            if (!response.ok) throw new Error("HTTP " + response.status);
            return response.json();
        }).then(function(state) {
            if (!stillPolling()) return;
            var completed = Math.max(0, Number(state.completed || 0));
            var total = Math.max(1, Number(state.total || 1));
            var percent = Math.max(0, Math.min(100, Number(state.percent || completed / total * 100)));
            setLoginPollingProgress("loading", {
                percent: percent,
                stage: state.stage || "正在采样",
                hint: completed + " / " + total + " · " + Math.round(percent) + "%"
            });
            if (!state.done) {
                S._loginProgressTimer = setTimeout(poll, 200);
            }
        }).catch(function(error) {
            if (!stillPolling() || (error && error.name === "AbortError")) return;
            S._loginProgressTimer = setTimeout(poll, 400);
        });
    }
    S._loginProgressTimer = setTimeout(poll, 80);
}

function syncLoginNodeAutoTimer() {
    clearLoginNodeAutoTimer();
    if (S.activeTab !== "loginnode" || document.hidden ||
        S._loginNodePollInFlight || !S.loginNodeAutoMonitorEnabled) return;
    var secs = clampLoginNodeSampleInterval(S.loginNodeAutoMonitorIntervalSec);
    S.loginNodeAutoTimer = setTimeout(function() {
        S.loginNodeAutoTimer = null;
        if (S.activeTab === "loginnode" && !document.hidden) loadLoginNodeInfo({automatic: true});
    }, secs * 1000);
}

function activateLoginNodeTab() {
    if (S._loginNodePollInFlight) return;
    if (S.loginNodeAutoMonitorEnabled) loadLoginNodeInfo({automatic: true});
    else showLastLoginNodeResult();
}

function syncLoginProcessSearchUi() {
    var input = document.getElementById("loginProcessSearch");
    if (input && input.value !== S.loginProcessSearch) input.value = S.loginProcessSearch;
    var clearBtn = document.getElementById("btnClearLoginProcessSearch");
    if (clearBtn) clearBtn.disabled = !S.loginProcessSearch.trim();
}

function setLoginProcessSearch(text) {
    S.loginProcessSearch = String(text || "");
    syncLoginProcessSearchUi();
    if (S._loginSearchTimer) clearTimeout(S._loginSearchTimer);
    S._loginSearchTimer = setTimeout(function() {
        S._loginSearchTimer = null;
        renderLoginNodeProcesses();
    }, 120);
}

function clearLoginProcessSearch() {
    S.loginProcessSearch = "";
    syncLoginProcessSearchUi();
    renderLoginNodeProcesses();
}

function setLoginProcSort(col) {
    col = normalizeLoginProcessSort(col);
    S.loginProcessSort = col;
    S.loginSortCol = col;
    S.loginSortAsc = false;
    updateLoginNodeControls();
    saveSettingsToServer({loginNodeProcessSort: S.loginProcessSort});
    if (S.loginNodeAutoMonitorEnabled && S.activeTab === "loginnode") loadLoginNodeInfo({automatic: true});
    else if (S.activeTab === "loginnode") showLastLoginNodeResult();
}

function setLoginProcLimit(limit) {
    if (limit === "all") {
        S.loginProcessLimit = 0;
    } else {
        S.loginProcessLimit = normalizeLoginProcessLimit(limit);
    }
    updateLoginNodeControls();
    saveSettingsToServer({loginNodeProcessLimit: S.loginProcessLimit});
    if (S.loginNodeAutoMonitorEnabled && S.activeTab === "loginnode") loadLoginNodeInfo({automatic: true});
    else if (S.activeTab === "loginnode") showLastLoginNodeResult();
}

function setLoginCommandMode(detailed) {
    S.loginDetailedCommands = !!detailed;
    updateLoginNodeControls();
    saveSettingsToServer({loginNodeDetailedCommands: S.loginDetailedCommands});
    if (S.loginNodeAutoMonitorEnabled && S.activeTab === "loginnode") loadLoginNodeInfo({automatic: true});
    else if (S.activeTab === "loginnode") showLastLoginNodeResult();
}

function setLoginExcludeRoot(excludeRoot) {
    S.loginExcludeRoot = !!excludeRoot;
    updateLoginNodeControls();
    saveSettingsToServer({loginNodeExcludeRoot: S.loginExcludeRoot});
    if (S.loginNodeAutoMonitorEnabled && S.activeTab === "loginnode") loadLoginNodeInfo({automatic: true});
    else if (S.activeTab === "loginnode") showLastLoginNodeResult();
}

function clearLoginNodeResult() {
    setTaskMonitorRefreshing(false);
    S._loginProcs = [];
    S._loginHasVisibleSnapshot = false;
    setText("loginNodeHostname", "🖥️ " + loginMonitorTargetLabel());
    setText("loginNodeUptime", "");
    setText("loginNodeSampleTime", "");
    setText("loginNodeOnline", "");
    setText("loginNodeLoad", "-");
    setText("loginNodeCpus", "-");
    setBar("loginNodeMemBar", 0, "-");
    setText("loginNodeMemText", "-");
    setText("loginNodeMemAvail", "-");
    renderLoginNodeProcesses();
}

function applyLoginNodeResult(d, remember, instant) {
    if (!d || d.error) return false;
    var resultTarget = isValidLoginMonitorTarget(d.monitor_target)
        ? d.monitor_target : S.loginNodeMonitorTarget;
    var requestedDetail = typeof d.requested_command_detail === "boolean"
        ? d.requested_command_detail : !!d.command_detail;
    var resultSort = d.process_sort || "cpu_pct";
    var resultLimit = Number(d.process_limit) || 0;
    var resultExcludeRoot = !!d.exclude_root;
    if (remember !== false) {
        var resultCacheKey = loginSnapshotCacheKey(
            resultTarget, requestedDetail, resultSort, resultLimit, resultExcludeRoot
        );
        S._loginSnapshotsByTarget[resultCacheKey] = d;
    }
    if (resultTarget !== S.loginNodeMonitorTarget || requestedDetail !== S.loginDetailedCommands ||
            resultSort !== S.loginProcessSort || resultLimit !== S.loginProcessLimit ||
            resultExcludeRoot !== S.loginExcludeRoot) {
        return false;
    }

    var load1 = Number(d.load_1 || 0);
    var load5 = Number(d.load_5 || 0);
    var load15 = Number(d.load_15 || 0);
    var memTotal = Number(d.mem_total || 0);
    var memUsed = Number(d.mem_used || 0);
    var memFree = Number(d.mem_free || 0);
    var memAvail = Number(d.mem_available || memFree || 0);
    if (S.loginNodeMonitorTargetMap && d.monitor_target && d.monitor_target_host) {
        S.loginMonitorTargetMap[d.monitor_target] = S.loginMonitorTargetMap[d.monitor_target] || {
            target: d.monitor_target,
            kind: isLoginSingleNodeTarget(d.monitor_target) ? "node" : "",
            label: d.monitor_target_host
        };
    }
    if (S.loginNodeMonitorTarget === "compute") {
        setText("loginNodeHostname", "🖥️ 计算节点 " + (d.sampled_node_count || 0) + "/" + (d.node_count || 0));
    } else if (isLoginSingleNodeTarget(S.loginNodeMonitorTarget)) {
        setText("loginNodeHostname", "🖥️ " + (d.monitor_target_host || loginMonitorTargetLabel()));
    } else {
        setText("loginNodeHostname", "🖥️ " + (d.hostname || "-"));
    }
    setText("loginNodeUptime", d.uptime || "");
    var sampledAt = Number(d.sampled_at || 0);
    setText("loginNodeSampleTime", sampledAt > 0
        ? "采样: " + new Date(sampledAt * 1000).toLocaleTimeString()
        : "采样: 刚刚");
    var procText = "进程: " + (d.process_count_total || 0);
    if (d.exclude_root && Number(d.root_process_count || 0) > 0) {
        procText += " / 已隐藏 root " + Number(d.root_process_count || 0);
    }
    if (isLoginComputeTarget(S.loginNodeMonitorTarget)) {
        setText("loginNodeOnline", "节点: " + (d.sampled_node_count || 0) + "/" + (d.node_count || 0) + " | " + procText);
    } else {
        setText("loginNodeOnline", "在线用户: " + (d.online_users || 0) + " | " + procText);
    }
    setText("loginNodeLoad", load1.toFixed(2) + " / " + load5.toFixed(2) + " / " + load15.toFixed(2));
    setText("loginNodeCpus", d.cpus || "-");
    var memPct = memTotal > 0 ? Math.round(memUsed / memTotal * 100) : 0;
    var memBar = document.getElementById("loginNodeMemBar");
    if (memBar) memBar.classList.toggle("is-instant", !!instant);
    setBar("loginNodeMemBar", memPct, formatSizeAuto(memUsed) + "/" + formatSizeAuto(memTotal) + " (" + memPct + "%)");
    setText("loginNodeMemText", formatSizeAuto(memUsed) + " / " + formatSizeAuto(memTotal));
    setText("loginNodeMemAvail", formatSizeAuto(memAvail));
    S._loginProcs = Array.isArray(d.processes) ? d.processes : [];
    S._loginHasVisibleSnapshot = true;
    updateLoginNodeControls();
    renderLoginNodeProcesses();
    return true;
}

function showLastLoginNodeResult() {
    setTaskMonitorRefreshing(false);
    var cacheKey = loginSnapshotCacheKey(
        S.loginNodeMonitorTarget, S.loginDetailedCommands,
        S.loginProcessSort, S.loginProcessLimit, S.loginExcludeRoot
    );
    var cached = S._loginSnapshotsByTarget[cacheKey];
    if (!applyLoginNodeResult(cached, false)) clearLoginNodeResult();
    syncLoginNodeAutoTimer();
}

function manualRefreshLoginNode() {
    return loadLoginNodeInfo({manual: true});
}

function loadLoginNodeInfo(options) {
    options = options || {};
    var explicitManual = options.manual === true;
    if (!explicitManual && (!S.loginNodeAutoMonitorEnabled || S.activeTab !== "loginnode" || document.hidden)) {
        return Promise.resolve(null);
    }
    clearLoginNodeAutoTimer();
    stopLoginProgressPolling();
    if (S._loginProgressFinishTimer) clearTimeout(S._loginProgressFinishTimer);
    S._loginProgressFinishTimer = null;
    S._loginNodePollInFlight = true;
    S._loginNodeManualRefreshInFlight = explicitManual;
    var sort = encodeURIComponent(S.loginProcessSort || "cpu_pct");
    var limit = S.loginProcessLimit === 0 ? 0 : parseInt(S.loginProcessLimit || 50, 10);
    var detail = S.loginDetailedCommands ? 1 : 0;
    var excludeRoot = S.loginExcludeRoot ? 1 : 0;
    var target = encodeURIComponent(S.loginNodeMonitorTarget || "mgmt");
    var request = beginLatestRequest("loginNodeInfo");
    var refreshSucceeded = false;
    var requestUrl = "/api/login-node/info?sort=" + sort + "&limit=" + limit + "&detail=" + detail + "&exclude_root=" + excludeRoot + "&force=1&target=" + target + "&_=" + Date.now();
    setTaskMonitorRefreshing(explicitManual);
    if (explicitManual) {
        var tbody = document.getElementById("loginNodeProcesses");
        if (tbody) tbody.innerHTML = '<tr><td colspan="' + loginProcessColspan() + '" class="text-center text-muted py-3"><div class="spinner-border spinner-border-sm me-2"></div>加载中...</td></tr>';
        setLoginPollingProgress("loading", {percent: 0, stage: "正在创建采样任务", hint: "0%"});
        var refreshId = Date.now().toString(36) + "-" + Math.random().toString(36).slice(2, 10);
        requestUrl += "&request_id=" + encodeURIComponent(refreshId);
        pollLoginRefreshProgress(refreshId, request);
    } else {
        setLoginPollingProgress("hidden");
    }
    return fetch(requestUrl, {signal: request.signal, cache: "no-store"})
        .then(function(r) {
            if (!r.ok) throw new Error("HTTP " + r.status);
            return r.json();
        })
        .then(function(d) {
            if (!isLatestRequest("loginNodeInfo", request)) return;
            if (d.error) {
                if (explicitManual) showToast("获取失败: " + d.error);
                return;
            }
            refreshSucceeded = applyLoginNodeResult(d, true, !explicitManual);
        })
        .catch(function(e) {
            if (!isLatestRequest("loginNodeInfo", request) || (e && e.name === "AbortError")) return;
            if (explicitManual) showToast("获取登录节点信息失败: " + e);
        })
        .finally(function() {
            if (!isLatestRequest("loginNodeInfo", request)) return;
            if (!explicitManual) {
                S._loginNodePollInFlight = false;
                syncLoginNodeAutoTimer();
                return;
            }
            setTaskMonitorRefreshing(false);
            stopLoginProgressPolling();
            if (!refreshSucceeded) showLastLoginNodeResult();
            setLoginPollingProgress("loading", refreshSucceeded
                ? {percent: 100, stage: "采样完成", hint: "100%"}
                : {percent: 0, stage: "采样失败", hint: "请重试"});
            S._loginProgressFinishTimer = setTimeout(function() {
                if (!isLatestRequest("loginNodeInfo", request)) return;
                S._loginProgressFinishTimer = null;
                S._loginNodePollInFlight = false;
                S._loginNodeManualRefreshInFlight = false;
                setLoginPollingProgress("hidden");
                syncLoginNodeAutoTimer();
            }, 350);
        });
}

function sortLoginProcs(col) {
    if (S.loginSortCol === col) S.loginSortAsc = !S.loginSortAsc;
    else { S.loginSortCol = col; S.loginSortAsc = (col === 'user' || col === 'state' || col === 'elapsed'); }
    renderLoginNodeProcesses();
}

function renderLoginNodeProcesses() {
    var procs = (S._loginProcs || []).slice();
    var tbody = document.getElementById("loginNodeProcesses");
    if (!tbody) return;
    var q = S.loginProcessSearch;
    if (q.trim()) {
        var processMatcher = SEARCH.compile(q);
        procs = procs.filter(function(p) { return processMatcher(processSearchDocument(p)); });
    }
    if (S.loginExcludeRoot) {
        procs = procs.filter(function(p) { return p.user !== "root"; });
    }
    if (!procs.length) {
        var emptyText = q.trim() ? "无匹配进程" : (S._loginHasVisibleSnapshot ? "无进程" : "暂无采样结果，请点击刷新");
        clearDom(tbody); var emptyRow = document.createElement("tr"); var emptyCell = domCell(emptyRow, emptyText, "text-center text-muted py-3"); emptyCell.colSpan = loginProcessColspan(); tbody.appendChild(emptyRow);
        return;
    }
    /* 排序 */
    var col = S.loginSortCol, asc = S.loginSortAsc;
    procs.sort(function(a, b) {
        var va, vb;
        if (col === 'elapsed') {
            va = Number(a.elapsed_seconds) || 0; vb = Number(b.elapsed_seconds) || 0;
            return asc ? va - vb : vb - va;
        }
        if (col === 'pid' || col === 'cpu_pct' || col === 'mem_pct' || col === 'rss_kb') {
            va = Number(a[col]) || 0; vb = Number(b[col]) || 0;
            return asc ? va - vb : vb - va;
        }
        va = String(a[col] || ''); vb = String(b[col] || '');
        return asc ? va.localeCompare(vb) : vb.localeCompare(va);
    });
    if (S.loginProcessLimit > 0) procs = procs.slice(0, S.loginProcessLimit);
    var fragment = document.createDocumentFragment();
    procs.forEach(function(p) {
        var dashboardBackend = isDashboardBackendProcess(p);
        var rssKb = Number(p.rss_kb || 0);
        var cpuPct = Number(p.cpu_pct || 0);
        var memPct = Number(p.mem_pct || 0);
        var cmd = String(p.cmd || "");
        var rss = rssKb > 1048576 ? (rssKb / 1048576).toFixed(1) + "G" :
                  rssKb > 1024 ? (rssKb / 1024).toFixed(1) + "M" : rssKb + "K";
        var cpuCls = cpuPct > 50 ? 'text-danger fw-bold' : cpuPct > 10 ? 'text-warning' : '';
        var cmdShort = cmd.length > 80 ? cmd.substring(0, 77) + '...' : cmd;
        var userCls = p.user === S.clusterUsername ? 'text-info fw-bold' : '';
        var row = document.createElement("tr");
        if (dashboardBackend) row.classList.add("task-monitor-app-backend");
        row.dataset.mobileKey = [p.target_id || S.loginNodeMonitorTarget, p.node || "", p.pid, p.start_ticks || ""].join(":");
        if (isLoginComputeTarget(S.loginNodeMonitorTarget)) {
            domCell(row, p.node_label || p.node || p.hostname || "-", "small");
        }
        var userCell = domCell(row, p.user, userCls);
        if (dashboardBackend) {
            var backendBadge = document.createElement("span");
            backendBadge.className = "badge text-bg-warning ms-2 task-monitor-app-backend-badge";
            backendBadge.textContent = "本应用后端";
            userCell.appendChild(backendBadge);
        }
        domCell(row, p.pid); var stateCell = domCell(row, ""); var state = document.createElement("span"); state.className = "badge bg-" + procStateBadge(p.state); state.textContent = p.state || ""; stateCell.appendChild(state);
        domCell(row, cpuPct.toFixed(1), cpuCls); domCell(row, memPct.toFixed(1)); domCell(row, rss); domCell(row, p.elapsed, "small"); var cmdCell = domCell(row, cmdShort, "small"); cmdCell.title = cmd; cmdCell.style.cssText = "max-width:300px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap";
        var actionCell = domCell(row, "", "task-monitor-actions");
        var canTerminate = p.can_terminate === true || canTerminateLegacyMgmtProcess(p);
        var canForceKill = p.can_force_kill === true || canForceKillLegacyMgmtProcess(p);
        if (dashboardBackend) {
            actionCell.appendChild(domActionButton("btn btn-sm btn-warning py-0", "停止本应用后端（需要二次确认）", "bi-stop-circle", function() {
                stopDashboardBackendFromTaskMonitor();
            }, "停止后端"));
        } else if (canTerminate) {
            actionCell.appendChild(domActionButton("btn btn-sm btn-outline-danger py-0", "终止进程", "bi-x-circle", function() {
                signalLoginProcess(p, false);
            }, "停止"));
        }
        if (!dashboardBackend && canForceKill) {
            actionCell.appendChild(domActionButton("btn btn-sm btn-danger py-0 ms-1", "强制停止进程", "bi-exclamation-octagon", function() {
                signalLoginProcess(p, true);
            }, "强停"));
        }
        if (!dashboardBackend && !canTerminate && !canForceKill) {
            var unavailable = document.createElement("span");
            unavailable.className = "text-muted small";
            unavailable.textContent = "—";
            unavailable.title = String(p.control_reason || "control unavailable");
            actionCell.appendChild(unavailable);
        }
        fragment.appendChild(row);
    });
    tbody.replaceChildren(fragment);
    if (typeof DashboardMobile !== "undefined") DashboardMobile.decorateRows(tbody);
}

function canTerminateLegacyMgmtProcess(process) {
    return process && process.target_id === "mgmt" &&
        process.control_reason === "mgmt_watcher_capability_unavailable" &&
        process.user === S.clusterUsername && Number(process.pid) > 1 &&
        Number(process.start_ticks) > 0;
}

function canForceKillLegacyMgmtProcess(process) {
    return process && process.target_id === "mgmt" &&
        process.user === S.clusterUsername && Number(process.pid) > 1 &&
        Number(process.start_ticks) > 0;
}

function isDashboardBackendProcess(process) {
    if (!process || process.target_id !== "backend" || process.user !== S.clusterUsername) return false;
    if (process.is_dashboard_backend === true) return true;
    var command = String(process.cmd || "");
    return process.control_reason === "protected_process" &&
        (command.indexOf("slurm_dashboard.cluster_agent.cli") >= 0 ||
         command.indexOf("slurm-dashboard-local-agent") >= 0);
}

function stopDashboardBackendFromTaskMonitor() {
    var jobId = S.clusterConnection && S.clusterConnection.job_id;
    if (!jobId) {
        showToast("当前没有可确认的 Agent Job，请打开右上角后端管理查看状态");
        return;
    }
    if (!confirm("这是本应用自身的 Cluster 后端。停止后当前页面会离线，并取消对应的 Agent Job。\n\n第一次确认：继续停止？")) return;
    runClusterBackendCommand("stop");
}

function procStateBadge(state) {
    if (state === 'R') return 'success';
    if (state === 'S') return 'secondary';
    if (state === 'D') return 'warning';
    if (state === 'Z') return 'danger';
    if (state === 'T') return 'info';
    return 'secondary';
}

function signalLoginProcess(process, force) {
    var pid = Number(process && process.pid);
    var startTicks = Number(process && process.start_ticks);
    var targetId = String(process && process.target_id || "");
    var command = String(process && process.cmd || "");
    if (!pid || !startTicks || !targetId) {
        showToast("进程标识已过期，请刷新后重试");
        return;
    }
    var action = force ? "强制停止" : "终止";
    if (!confirm(action + "进程 " + pid + "？\n目标：" + targetId + "\n命令：" + command)) return;
    if (force && !confirm("再次确认：向进程 " + pid + " 发送 SIGKILL，进程将无法清理或保存现场。")) return;
    fetch(force ? "/api/login-node/force-kill" : "/api/login-node/kill", {
        method: "POST",
        headers: {"Content-Type": "application/json"},
        body: JSON.stringify({pid: pid, start_ticks: startTicks, target_id: targetId})
    })
    .then(function(r) {
        return r.json().catch(function() { return {}; }).then(function(body) {
            if (!r.ok) throw new Error(body.message || body.error || ("HTTP " + r.status));
            return body;
        });
    })
    .then(function(d) {
        showToast(d.message || (d.success ? "控制信号已发送" : "控制失败"));
        if (d.success) setTimeout(loadLoginNodeInfo, 1000);
    })
    .catch(function(e) { alert(action + "失败：" + e.message); });
}
