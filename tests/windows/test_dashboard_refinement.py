"""Executable frontend contracts for family grouping and file navigation."""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[2]
APP = ROOT / "src/slurm_dashboard/windows_host/web/static/js/app.js"


def run_app_script(script: str) -> None:
    node = shutil.which("node")
    if not node:
        pytest.skip("Node.js required")
    harness = rf"""
const fs = require('fs'), vm = require('vm'), assert = require('assert');
const source = fs.readFileSync({json.dumps(str(APP))}, 'utf8');
vm.runInThisContext(fs.readFileSync({json.dumps(str(APP.with_name('chart_history.js')))}, 'utf8'));
function pick(name) {{
    const start = source.indexOf('function ' + name + '(');
    assert(start >= 0, name);
    const end = source.indexOf('\nfunction ', start + 1);
    vm.runInThisContext(source.slice(start, end < 0 ? undefined : end));
}}
global.S = {{nodePanels: {{}}}};
function chartHarness() {{
    const path = require('path');
    global.echarts = require(path.join({json.dumps(str(APP.parent.parent))},
        'vendor/echarts/5.5.0/echarts.min.js'));
    echarts.setPlatformAPI({{measureText: text => ({{width: String(text).length * 7}})}});
    global.window = {{echarts}};
    vm.runInThisContext(fs.readFileSync(
        {json.dumps(str(APP.with_name('memory_presentation.js')))}, 'utf8'));
    global.MemoryPresentation = window.MemoryPresentation;
    global._jobColorMap = {{}}; global._jobColorIndex = 0; global._GOLDEN_ANGLE = 137.508;
    S.charts = {{}};
    const elements = {{}};
    global.document = {{getElementById: id => elements[id] || (elements[id] = {{
        offsetWidth: 800, offsetHeight: 300, style: {{}}, textContent: '',
        classList: {{contains: () => false, add() {{}}, remove() {{}}}}
    }})}};
    global.getOrCreateChart = key => S.charts[key] ||
        (S.charts[key] = echarts.init(null, 'dark',
            {{renderer:'svg', ssr:true, width:800, height:300}}));
    global.disposeChart = key => {{
        if (S.charts[key]) S.charts[key].dispose(); delete S.charts[key];
    }};
}}
{script}
"""
    result = subprocess.run(
        [node, "-"],
        input=harness,
        text=True,
        encoding="utf-8",
        capture_output=True,
        timeout=20,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_directory_sizes_prioritize_cache_and_follow_visible_rows() -> None:
    run_app_script("""
[
    'beginLatestRequest','isLatestRequest','abortLatestRequest','fileApiUrl',
    'normalizeFilePathKey','fileEntryPathForLocation','isReadableDirectorySizeEntry',
    'directorySizePending','retryableDirectorySizeEntries','retryFailedDirectorySizes',
    'directorySizeLocation','stopDirectorySizes','scheduleDirectorySizes',
    'directorySizeViewportEntries','loadCachedDirectorySizes','scanDirectorySize',
    'loadDirectorySizes','bindFileIncrementalScroll','compareFileEntriesForView'
].forEach(pick);
const frames = new Map(), calls = [], progress = [];
let frameId = 0, scroll, onResize;
const browser = {dataset:{}, scrollTop:0, clientHeight:0, scrollHeight:3500,
    getBoundingClientRect:()=>({top:100}),
    addEventListener:(event, fn)=>{ assert.equal(event,'scroll'); scroll=fn; }};
const body = {children:[]};
global.document = {
    hidden:false, documentElement:{clientHeight:600},
    querySelector:()=>({getBoundingClientRect:()=>({bottom:120})}),
    getElementById:id=>id==='fileBrowserCol'?browser:id==='filesBody'?body:null
};
global.requestAnimationFrame = fn => { frames.set(++frameId, fn); return frameId; };
global.cancelAnimationFrame = id => frames.delete(id);
global.ResizeObserver = class {
    constructor(fn) { onResize=fn; }
    observe(element) { assert.equal(element,browser); }
};
global.setDirectorySizeProgress = (done,total,failed,active,more) => {
    S._directorySizeScanActive = active; progress.push({done,total,failed,active,more});
};
global.updateDirectorySizeCell = () => {};
global.renderFiles = () => {};
global.fetch = (url, options) => new Promise(resolve => {
    const parsed = new URL(url, 'http://localhost');
    calls.push({endpoint:parsed.pathname, paths:parsed.searchParams.getAll('path'),
        query:parsed.searchParams, options, resolve});
});
Object.assign(S, {activeTab:'files', showFolderSizes:true, directorySizeTimeoutSec:30,
    fileSortCol:'name', fileSortAsc:true, _requests:{}, _requestGenerations:{},
    _directorySizeCacheUnavailable:new Set()});
function listing(target, path) {
    const entries = Array.from({length:70}, (_,i)=>({type:'dir',name:String(i),path:path+'/'+i}));
    entries[2].can_read = false;
    Object.assign(S, {fileTarget:target,filePath:path,_fileRenderedEntries:entries,
        _fileRenderedCount:entries.length,_fileRenderedLocation:{type:'path',target,path}});
    body.children = entries.map((_,i)=>({getBoundingClientRect:()=>{
        const top = 120 + i*20 - browser.scrollTop; return {top,bottom:top+20};
    }}));
    return entries;
}
function tick() { return new Promise(setImmediate); }
async function frame() {
    assert(frames.size, 'size work should have been scheduled');
    const pending = Array.from(frames.values()); frames.clear();
    pending.forEach(fn=>fn()); await tick();
}
async function respond(call, status, payload={}) {
    call.resolve({status,ok:status===200,json:async()=>payload}); await tick();
}
function sizes(entries, state) {
    return {sizes:Object.fromEntries(entries.map((path,i)=>[path,i*100])),
        states:Object.fromEntries(entries.map(path=>[path,state]))};
}
const cacheEndpoint = '/api/directory-sizes/cached', scanEndpoint = '/api/directory-sizes';
(async()=>{
    const first = listing('mgmt','/one');
    bindFileIncrementalScroll();
    scheduleDirectorySizes(true); await frame();
    assert.equal(calls.length,0);
    assert.equal(frames.size,0);
    browser.clientHeight=100; onResize(); await frame();
    assert.equal(calls[0].endpoint,cacheEndpoint);
    assert.deepEqual(calls[0].paths,['/one/0','/one/1','/one/3','/one/4','/one/5']);
    await respond(calls[0], 200, sizes(['/one/1','/one/3'],'stale'));
    assert.equal(first[1]._directorySize,0);
    assert.equal(first[3]._directorySizeState,'stale');
    await frame();
    assert.deepEqual(calls[1].paths,['/one/0']);
    assert.equal(calls[1].endpoint,scanEndpoint);
    assert(!calls[1].query.has('force'));
    assert.equal(first[0]._directorySizeState,'loading');

    browser.scrollTop=600; scroll(); await frame();
    assert.equal(calls[2].endpoint,cacheEndpoint);
    assert.deepEqual(calls[2].paths,[30,31,32,33,34,35,29,28].map(i=>'/one/'+i));
    await respond(calls[2], 200, sizes(calls[2].paths.slice(1),'cached'));
    assert.equal(first[31]._directorySizeState,'cached');
    await frame();
    assert.equal(calls.length,3);
    await respond(calls[1], 200, sizes(['/one/0'],'ready'));
    await frame();
    assert.deepEqual(calls[3].paths,['/one/30']);
    assert.equal(calls[3].endpoint,scanEndpoint);
    assert.equal(first[4]._directorySizeState,undefined);
    assert.equal(first[69]._directorySizeState,undefined);

    stopDirectorySizes();
    assert(calls[3].options.signal.aborted);
    assert.equal(first[30]._directorySizeState,undefined);
    browser.scrollTop=0;
    const old = listing('node:n1', '/two');
    scheduleDirectorySizes(true); await frame();
    assert.equal(calls[4].endpoint,cacheEndpoint);
    assert.equal(calls[4].query.get('target'),'node:n1');
    await respond(calls[4], 404);
    await frame();
    assert.equal(calls.length,5);
    await respond(calls[3], 200, sizes(['/one/30'],'ready'));
    await frame();
    assert.equal(calls[5].endpoint,scanEndpoint);
    assert.deepEqual(calls[5].paths,['/two/0']);
    assert.deepEqual([...calls[5].query.keys()],['path','timeout','target']);
    assert.equal(first[30]._directorySizeState,undefined);
    await respond(calls[5], 504);
    await frame();
    assert.equal(old[0]._directorySizeState,'timeout');
    assert.deepEqual(calls[6].paths,['/two/1']);
    await respond(calls[6], 200, {states:{'/two/1':'busy'}});
    await frame();
    assert.equal(old[1]._directorySizeState,'busy');
    assert.equal(calls.length,7);
    assert.equal(frames.size,0);
    assert.equal(progress.at(-1).more,true);
    assert.equal(progress.at(-1).active,false);
    retryFailedDirectorySizes(); await frame();
    assert.deepEqual(calls[7].paths,['/two/0']);
    assert.equal(calls[7].query.get('force'),'1');
    await respond(calls[7], 200, {sizes:{'/two/0':50}, states:{'/two/0':'cached'},
        details:{'/two/0':{errors:2}}});
    await frame();
    assert.equal(old[0]._directorySizeState,'partial');
    assert.deepEqual(calls[8].paths,['/two/1']);
    assert.equal(calls[8].query.get('force'),'1');
    await respond(calls[8], 200, {sizes:{'/two/1':75},states:{'/two/1':'ready'}});
    await frame();
    assert.equal(calls.length,9);
    assert.deepEqual(retryableDirectorySizeEntries(),[old[0]]);
    S.fileSortCol='size';
    assert(compareFileEntriesForView(old[0],old[1],true)<0);
    assert(compareFileEntriesForView(old[1],old[3],true)<0);
    S.fileSortAsc=false;
    assert(compareFileEntriesForView(old[0],old[1],true)>0);
    assert(compareFileEntriesForView(old[1],old[3],true)<0);
    S._directorySizeForce=true;
    retryFailedDirectorySizes(); await frame();
    assert.deepEqual(calls[9].paths,['/two/0']);
    assert.equal(calls[9].query.get('force'),'1');
    await respond(calls[9], 200, sizes(['/two/0'],'ready'));
    await frame();
    assert.deepEqual(calls[10].paths,['/two/3']);
    assert(!calls[10].query.has('force'));
})().catch(error=>{console.error(error);process.exitCode=1;});
""")


def test_directory_size_cache_batches_bound_path_count_and_encoded_url() -> None:
    run_app_script("""
[
    'beginLatestRequest','isLatestRequest','fileApiUrl',
    'fileEntryPathForLocation','loadCachedDirectorySizes'
].forEach(pick);
Object.assign(S,{_requests:{},_requestGenerations:{}});
const requests = [];
global.fetch = url => { requests.push(url); return new Promise(()=>{}); };
const location = {target:'mgmt',path:'/data'};
function cache(paths) {
    assert(loadCachedDirectorySizes(paths.map(path=>({path})),location));
    return new URL(requests.at(-1),'http://localhost');
}
const shortPaths = Array.from({length:45}, (_,i)=>'/data/'+i);
const shortBatch = cache([shortPaths[0], ...shortPaths]).searchParams.getAll('path');
assert.deepEqual(shortBatch,shortPaths.slice(0,32));
const tooLong = '/'+String.fromCodePoint(0x1f600).repeat(700);
const widePaths = Array.from({length:8}, (_,i)=>'/data/'+i+'\\u897f'.repeat(250));
const wide = cache([tooLong, ...widePaths]);
assert(requests.at(-1).length<=7000);
assert.deepEqual(wide.searchParams.getAll('path'),widePaths.slice(0,3));
""")


def test_task_monitor_automatic_and_manual_refresh_contract() -> None:
    run_app_script("""
pick('loadLoginNodeInfo');
const calls=[], progress=[], refreshing=[], applied=[], timers=[];
const body={innerHTML:'existing rows'};
global.document={hidden:false,getElementById:id=>id==='loginNodeProcesses'?body:null};
Object.assign(S,{activeTab:'loginnode',loginNodeAutoMonitorEnabled:true,
    loginNodeMonitorTarget:'mgmt',loginProcessLimit:50});
global.clearLoginNodeAutoTimer=()=>{}; global.stopLoginProgressPolling=()=>{};
global.setTaskMonitorRefreshing=value=>refreshing.push(value);
global.setLoginPollingProgress=(mode,value)=>progress.push({mode,value});
global.loginProcessColspan=()=>8;
global.beginLatestRequest=()=>({signal:{}}); global.isLatestRequest=()=>true;
global.pollLoginRefreshProgress=(id,request)=>calls.push({progress:id,request});
global.applyLoginNodeResult=(data,remember,instant)=>{
    applied.push({data,remember,instant}); return true;
};
global.syncLoginNodeAutoTimer=()=>calls.push({scheduled:true});
global.showLastLoginNodeResult=()=>{throw Error('unexpected failure');};
global.showToast=message=>{throw Error(message);};
global.setTimeout=(fn,delay)=>{timers.push({fn,delay});return timers.length;};
global.fetch=(url,options)=>{calls.push({url,options});
    return Promise.resolve({ok:true,json:()=>Promise.resolve({sample:1})});};
(async()=>{
    await loadLoginNodeInfo({automatic:true});
    assert.equal(body.innerHTML,'existing rows');
    assert.equal(calls.filter(c=>c.progress).length,0);
    const automatic=calls.find(c=>c.url);
    assert(automatic.url.includes('force=1')); assert(!automatic.url.includes('request_id='));
    assert.equal(automatic.options.cache,'no-store');
    assert.deepEqual(refreshing,[false]); assert.deepEqual(progress.map(p=>p.mode),['hidden']);
    assert.deepEqual(applied[0],{data:{sample:1},remember:true,instant:true});
    assert(calls.some(c=>c.scheduled));
    calls.length=0; progress.length=0; refreshing.length=0;
    await loadLoginNodeInfo({manual:true});
    assert(body.innerHTML.includes('spinner-border'));
    assert.equal(calls.filter(c=>c.progress).length,1);
    assert(calls.find(c=>c.url).url.includes('request_id='));
    assert.deepEqual(refreshing,[true,false]);
    assert.deepEqual(progress.map(p=>p.mode),['loading','loading']);
    assert.equal(progress[1].value.percent,100);
    assert.equal(applied[1].instant,false);
    const finish=timers.find(t=>t.delay===350); assert(finish); finish.fn();
    assert.equal(progress.at(-1).mode,'hidden'); assert(calls.some(c=>c.scheduled));
    S.loginNodeAutoMonitorEnabled=false; calls.length=0;
    await loadLoginNodeInfo({automatic:true}); assert.equal(calls.length,0);
})().catch(e=>{console.error(e);process.exitCode=1;});
""")


def test_task_monitor_timer_has_no_countdown_and_respects_visibility() -> None:
    run_app_script("""
['syncLoginNodeAutoTimer','clearLoginNodeAutoTimer'].forEach(pick);
const timers=[]; let loads=0;
global.document={hidden:false};
global.clampLoginNodeSampleInterval=value=>value;
global.setLoginPollingProgress=()=>{throw Error('automatic countdown must not render');};
global.loadLoginNodeInfo=options=>{assert(options.automatic);loads++;};
global.setTimeout=(fn,delay)=>{timers.push({fn,delay});return timers.length;};
global.clearTimeout=()=>{};
Object.assign(S,{activeTab:'loginnode',loginNodeAutoMonitorEnabled:true,
    loginNodeAutoMonitorIntervalSec:30,_loginNodePollInFlight:false});
syncLoginNodeAutoTimer(); assert.equal(timers[0].delay,30000); timers[0].fn();
assert.equal(loads,1);
for (const changes of [{loginNodeAutoMonitorEnabled:false},{activeTab:'files'},
    {_loginNodePollInFlight:true}]) {
    Object.assign(S,{activeTab:'loginnode',loginNodeAutoMonitorEnabled:true,
        _loginNodePollInFlight:false},changes);
    const count=timers.length; syncLoginNodeAutoTimer(); assert.equal(timers.length,count);
}
S.activeTab='loginnode'; S.loginNodeAutoMonitorEnabled=true; S._loginNodePollInFlight=false;
document.hidden=true; const count=timers.length; syncLoginNodeAutoTimer();
assert.equal(timers.length,count);
""")


def test_equation_history_restores_scroll_and_uses_keyboard_and_mouse_navigation() -> None:
    run_app_script("""
['fileNavLocation','normalizeFileNavLocation','sameFileNavLocation','pushFileNavTransition',
 'updateFileNavButtons','applyFileNavLocation','stepFileNavHistory','goFileBack','goFileForward',
 'restoreFilePreviewViewport','scrollMarkdownAnchor','openMarkdownAnchor','openMarkdownLocalLink',
 'fileHistoryDirectionForMouseButton','consumeFileHistoryMouseEvent','handleFileBrowserShortcut'
].forEach(pick);
global.FILE_PREVIEW_MIN_ZOOM=.5; global.FILE_PREVIEW_MAX_ZOOM=3;
global.normalizeFilePathKey=p=>p;
global.fileParentPath=p=>p.slice(0,p.lastIndexOf('/')) || '/';
global.isMarkdownEditorFile=()=>true;
global.currentFilePreviewViewport=()=>article;
global.confirmUnsavedEditorChange=()=>Promise.resolve(true);
global.requestAnimationFrame=cb=>cb(); global.applyPreviewZoom=()=>{};
global.eventTargetAcceptsText=t=>!!t.textInput;
global.previewZoomShortcutDirection=()=>0;
global.showToast=message=>toasts.push(message);
global.browsePath=()=>{throw Error('same-document history must not browse');};
const remote=[]; global.navigateToFilePath=(path,opts)=>{
    remote.push({path,opts});return Promise.resolve(true);};
const article={scrollTop:140,scrollLeft:7,querySelectorAll:()=>anchors};
const anchors=['eq-a','eq-b','eq-c'].map((id,i)=>({id,
    scrollIntoView:()=>{article.scrollTop=(i+1)*900;}}));
const back={},forward={},toasts=[];
global.document={getElementById:id=>({markdownPreviewArticle:article,
    btnFileBack:back,btnFileForward:forward}[id] || null)};
Object.assign(S,{activeTab:'files',fileTarget:'mgmt',filePath:'/docs',editingTarget:'mgmt',
    editingFile:'/docs/report.md',previewKind:'markdown',previewZoom:1.5,
    _editingMarkdownAnchor:'',_fileNavBack:[],_fileNavForward:[],_fileNavPending:false});
const actions=[]; global.navigateFileHistory=direction=>actions.push(stepFileNavHistory(direction));
function key(name,textInput=false) {return {key:name,code:name,altKey:true,target:{textInput},
    preventDefault(){this.prevented=true;}};}
function mouse(type,button) {return {type,button,cancelable:true,
    preventDefault(){this.prevented=true;},stopPropagation(){}};}
(async()=>{
    assert(openMarkdownAnchor('eq-a')); assert.equal(article.scrollTop,900);
    assert.equal(back.disabled,false); assert.equal(forward.disabled,true);
    article.scrollTop=1300;
    assert(openMarkdownAnchor('eq-b')); assert.equal(S._fileNavBack.length,2);
    const left=key('ArrowLeft'); assert(handleFileBrowserShortcut(left)); assert(left.prevented);
    await actions.pop();
    assert.equal(S._editingMarkdownAnchor,'eq-a'); assert.equal(article.scrollTop,1300);
    assert.equal(article.scrollLeft,7); assert.equal(S.previewZoom,1.5);
    assert.equal(forward.disabled,false);
    const sequence=['pointerdown','mousedown','pointerup','mouseup','auxclick'].map(t=>mouse(t,4));
    sequence.forEach(e=>{assert(consumeFileHistoryMouseEvent(e));assert(e.prevented);});
    assert.equal(actions.length,1); await actions.pop();
    assert.equal(S._editingMarkdownAnchor,'eq-b'); assert.equal(article.scrollTop,1800);
    assert(consumeFileHistoryMouseEvent(mouse('auxclick',3))); await actions.pop();
    assert.equal(article.scrollTop,1300);
    const right=key('ArrowRight'); assert(handleFileBrowserShortcut(right)); await actions.pop();
    assert.equal(S._editingMarkdownAnchor,'eq-b');
    assert.equal(handleFileBrowserShortcut(key('ArrowLeft',true)),false);
    await goFileBack();
    assert(openMarkdownAnchor('eq-c')); assert.equal(S._fileNavForward.length,0);
    article.scrollTop=4200;
    const beforeRepeat=S._fileNavBack.length;
    assert(openMarkdownAnchor('eq-c')); assert.equal(S._fileNavBack.length,beforeRepeat+1);
    await goFileBack(); assert.equal(article.scrollTop,4200);
    const beforeLocal=S._fileNavBack.length;
    assert(await openMarkdownLocalLink('/docs/report.md','eq-a','mgmt'));
    assert.equal(S._fileNavBack.length,beforeLocal+1); assert.equal(remote.length,0);
    const beforeMissing=S._fileNavBack.length;
    assert.equal(openMarkdownAnchor('missing'),false);
    assert.equal(S._fileNavBack.length,beforeMissing); assert(toasts[0].includes('missing'));
    await openMarkdownLocalLink('/docs/other.md','eq-other','mgmt');
    assert.equal(remote[0].opts.anchor,'eq-other');
    S.activeTab='cluster'; const outside=mouse('mousedown',3);
    assert.equal(consumeFileHistoryMouseEvent(outside),false); assert(!outside.prevented);
})().catch(e=>{console.error(e);process.exitCode=1;});
""")


def test_connection_badge_keeps_sync_faults_visible_when_lifecycle_is_online() -> None:
    run_app_script("""
pick('updateConnectionBadge');
const badges = [], backlogLoads = [];
global.setStatusBadge = (cls, icon, text) => badges.push({cls, icon, text});
global.setClusterBackendBadge = state => badges.push({lifecycle: state});
global.loadBacklogDecision = show => backlogLoads.push(show);
S._clusterBackendStatusError = '';
S.wsPushEnabled = false;
S.clusterConnection = {state:'online'};
updateConnectionBadge({_host_connection:{event_source:true, sync_state:'backpressure'}});
assert.equal(S.wsPushEnabled, true);
assert.deepEqual(badges.pop(), {cls:'danger', icon:'bi-device-ssd', text:'持久化阻塞'});
assert.deepEqual(backlogLoads, [true]);

badges.length = 0; backlogLoads.length = 0;
updateConnectionBadge({_host_connection:{event_source:false, sync_state:'pending_decision'}});
assert.equal(S.wsPushEnabled, false);
assert.deepEqual(badges.pop(), {cls:'warning', icon:'bi-clock-history', text:'积压待确认'});
assert.deepEqual(backlogLoads, [true]);

badges.length = 0;
updateConnectionBadge({_host_connection:{sync_state:'replaying'}});
assert.deepEqual(badges.pop(), {cls:'info', icon:'bi-arrow-repeat', text:'历史回写中'});

badges.length = 0;
updateConnectionBadge({_host_connection:{sync_state:'online'}});
assert.deepEqual(badges.pop(), {lifecycle:'online'});
assert.equal(S._chartHistoryNeedsRefresh, true);
S._chartHistoryNeedsRefresh = false;
updateConnectionBadge({_host_connection:{sync_state:'online'}});
assert.equal(S._chartHistoryNeedsRefresh, false);

badges.length = 0;
S.clusterConnection = {state:'provisioning', job_state:'PENDING'};
backlogLoads.length = 0;
updateConnectionBadge({_host_connection:{sync_state:'backpressure'}});
assert.deepEqual(badges.pop(), {cls:'warning', icon:'bi-hourglass-split', text:'排队中'});
assert.equal(backlogLoads.length, 0);
""")


def test_partition_families_deduplicate_resources_and_separate_jobs() -> None:
    run_app_script("""
['partitionFamily', 'groupPartitions', 'nodeJobRows', 'nodeJobLink', 'groupedJobEntries',
 'normalizeJobCollapseThreshold', 'normalizeJobExemptUsers', 'jobGroupSummary',
 'formatJobPartition', 'esc'].forEach(pick);
const nodes = {n1: {cpus_total: 64, cpus_alloc: 32}, n2: {cpus_total: 8, cpus_alloc: 0}};
const groups = groupPartitions([
    {name: 'cpuhigh', node_list: ['n1']}, {name: 'cpulow', node_list: ['n1']},
    {name: 'servicehigh', node_list: ['n2']}, {name: 'servicelow', node_list: ['n2']}
], nodes);
assert.deepEqual(groups.map(p => p.name), ['cpu', 'service']);
assert.equal(groups[0].cpus_total, 64);
assert.equal(groups[0].nodes_total, 1);
const rows = nodeJobRows({jobs: ['1', '2']}, {
    '1': {partition: 'cpuhigh', name: 'A', user: 'u'},
    '2': {partition: 'cpulow', name: 'B', user: 'u'}
});
assert(rows.includes('任务-high') && rows.includes('任务-low'));
assert(rows.indexOf('A') < rows.indexOf('任务-low'));
""")


def test_drawer_resize_skips_unchanged_and_hidden_charts_but_handles_sibling_width() -> None:
    run_app_script("""
pick('resizeChangedCharts');
const reads = [], writes = [];
global.window = {getComputedStyle: host => {
    assert.equal(writes.length, 0, 'all measurements must precede writes');
    reads.push(host.name);
    return {paddingLeft:'4px',paddingRight:'4px',paddingTop:'0px',paddingBottom:'0px'};
}};
function chart(name, width, oldWidth, height=200, disposed=false) {
    return {isDisposed:()=>disposed, getDom:()=>({name,clientWidth:width,clientHeight:height}),
        getWidth:()=>oldWidth, getHeight:()=>200, resize:()=>writes.push(name)};
}
S.charts = {unchanged:chart('unchanged',408,400), changed:chart('changed',508,400),
    sibling:chart('sibling',400,400), hidden:chart('hidden',0,400),
    disposed:chart('disposed',600,400,200,true)};
resizeChangedCharts();
assert.deepEqual(reads, ['unchanged','changed','sibling']);
assert.deepEqual(writes, ['changed','sibling']);
""")


def test_missing_markdown_zoom_preference_keeps_readable_default() -> None:
    run_app_script("""
pick('restoreMarkdownPreviewZoom');
global.MARKDOWN_ZOOM_STORAGE_KEY='markdown-zoom';
global.FILE_PREVIEW_MIN_ZOOM=0.5; global.FILE_PREVIEW_MAX_ZOOM=4;
let stored=null;
global.localStorage={getItem:()=>stored};
for (stored of [null, '', ' ', 'invalid', '0']) {
    S.previewZoom=1; restoreMarkdownPreviewZoom(); assert.equal(S.previewZoom,1);
}
stored='1.25'; restoreMarkdownPreviewZoom(); assert.equal(S.previewZoom,1.25);
stored='0.5'; restoreMarkdownPreviewZoom(); assert.equal(S.previewZoom,0.5);
""")


def test_preview_expansion_positions_only_the_panel_without_inherited_variables() -> None:
    run_app_script("""
pick('syncEditorExpansionBounds');
const editor = {style:{}};
global.document = {getElementById:id => id === 'fileEditorCol' ? editor : null};
S.editingFile = '/report.md';
S._filePreviewExpandOrigin = {top:120,right:20,bottom:30,left:650};
S.filePreviewExpandVertical = true; S.filePreviewExpandHorizontal = false;
syncEditorExpansionBounds(); assert.equal(editor.style.inset,'0px 20px 0px 650px');
S.filePreviewExpandVertical = false; S.filePreviewExpandHorizontal = true;
syncEditorExpansionBounds(); assert.equal(editor.style.inset,'120px 0px 30px 0px');
S.filePreviewExpandVertical = true;
syncEditorExpansionBounds(); assert.equal(editor.style.inset,'0px 0px 0px 0px');
S.filePreviewExpandHorizontal = false; S.filePreviewExpandVertical = false;
syncEditorExpansionBounds(); assert.equal(editor.style.inset,'');
S.filePreviewExpandVertical = true; S.editingFile = null;
syncEditorExpansionBounds(); assert.equal(editor.style.inset,'');
""")


def test_preview_splitter_coalesces_moves_flushes_release_and_avoids_read_after_write() -> None:
    run_app_script(r"""
['previewSplitGeometry','clampPreviewSplitWidth','syncEditorExpansionBounds',
 'deferFilePreviewSplitLayout'].forEach(pick);
const handlers = {}, windowHandlers = {}, frames = new Map();
let frameId = 0, writes = 0, wroteSize = false, width = 600, reads = 0;
const geometry = value => {assert(!wroteSize,'layout read after size write');reads++;return value;};
const browser = {style:{},getBoundingClientRect:() => geometry({left:100,width,right:100+width})};
Object.defineProperty(browser.style,'flex',{set:value => {
    wroteSize=true;writes++;width=Number.parseFloat(value.slice(4));
}});
const editor = {style:{}};
const row = {getBoundingClientRect:() => geometry({top:120,right:1500,bottom:900})};
const splitter = {getBoundingClientRect:() => geometry({width:6,right:106+width}),
    addEventListener:(name,handler) => {handlers['split-'+name]=handler;}};
global.document = {body:{style:{}},
    getElementById:id => ({fileRow:row,fileBrowserCol:browser,
        fileEditorCol:editor,fileSplitter:splitter})[id] || null,
    addEventListener:(name,handler) => {handlers[name]=handler;}};
global.window = {innerWidth:1520,innerHeight:930,
    addEventListener:(name,handler) => {windowHandlers[name]=handler;}};
global.requestAnimationFrame = handler => {frames.set(++frameId,handler);return frameId;};
global.cancelAnimationFrame = id => frames.delete(id);
S.editingFile='/report.md';S._splitterDragging=false;S.editorUsesCodeEditor=false;
S.filePreviewExpandVertical=true;S.filePreviewExpandHorizontal=false;
S._filePreviewExpandOrigin={left:706,right:20,top:120,bottom:30};
const start=source.indexOf('/* 拖拽分割条 */');
vm.runInThisContext(source.slice(start,source.indexOf('\nfunction fileChildPath',start)));
const event = (clientX,button=0) => ({clientX,button,preventDefault(){}});
const flush = () => {wroteSize=false;const jobs=[...frames.values()];frames.clear();
    jobs.forEach(handler=>handler());};
handlers['split-mousedown'](event(703,2));assert(!S._splitterDragging);
handlers['split-mousedown'](event(703));
for(let x=710;x<=900;x++)handlers.mousemove(event(x));
assert.equal(frames.size,1);assert.equal(writes,0);assert.equal(reads,0);
flush();assert.equal(writes,1);assert.equal(reads,3);assert.equal(width,797);
assert.equal(editor.style.inset,'0px 20px 0px 903px');
assert.equal(S.filePreviewSplitRatio,797/1400);
handlers.mousemove(event(1000));assert.equal(frames.size,1);
wroteSize=false;handlers.mouseup(event(1020));
assert.equal(frames.size,0);assert.equal(width,917);assert(!S._splitterDragging);
assert.equal(editor.style.inset,'0px 20px 0px 1023px');
assert.equal(document.body.style.cursor,'');assert.equal(document.body.style.userSelect,'');
const releasedWrites=writes;handlers.mousemove(event(1100));flush();
assert.equal(writes,releasedWrites);
handlers['split-mousedown'](event(1020));handlers.mousemove(event(-200));
wroteSize=false;windowHandlers.blur();assert.equal(width,220);
assert.equal(frames.size,0);assert(!S._splitterDragging);
""")


def test_only_complex_markdown_defers_split_layout() -> None:
    run_app_script("""
pick('deferFilePreviewSplitLayout');
let elements = 5000, queries = 0, present = true;
global.document = {querySelector:selector => {
    queries++; assert.equal(selector,'#previewContainer > .markdown-preview');
    return present ? {getElementsByTagName:tag => {
        assert.equal(tag,'*'); return {length:elements};
    }} : null;
}};
S.previewKind='image'; assert(!deferFilePreviewSplitLayout()); assert.equal(queries,0);
S.previewKind='markdown'; assert(!deferFilePreviewSplitLayout());
elements=5001; assert(deferFilePreviewSplitLayout());
present=false; assert(!deferFilePreviewSplitLayout());
""")


def test_complex_markdown_drag_keeps_layout_stable_until_release_and_cleans_up() -> None:
    run_app_script(r"""
['previewSplitGeometry','clampPreviewSplitWidth','syncEditorExpansionBounds',
 'deferFilePreviewSplitLayout'].forEach(pick);
const handlers={}, windowHandlers={}, frames=new Map(), overlays=[];
let frameId=0, reads=0, writes=0, width=600, wroteSize=false;
const geometry=value=>{assert(!wroteSize,'layout read after size write');reads++;return value;};
const browser={style:{},getBoundingClientRect:()=>geometry({left:100,width,right:100+width})};
Object.defineProperty(browser.style,'flex',{set:value=>{
    wroteSize=true;writes++;width=Number.parseFloat(value.slice(4));
}});
const editor={style:{},getBoundingClientRect:()=>geometry({top:0,bottom:900})};
const row={getBoundingClientRect:()=>geometry({top:120,right:1500,bottom:900})};
const splitter={getBoundingClientRect:()=>geometry({width:6,left:100+width,right:106+width,
        top:120,bottom:900}),
    addEventListener:(name,handler)=>{handlers['split-'+name]=handler;}};
global.document={body:{style:new Proxy({cursor:'crosshair'},
    {set(){throw Error('inherited body drag style invalidates math descendants');}}),
    appendChild:el=>overlays.push(el)},
    getElementById:id=>({fileRow:row,fileBrowserCol:browser,
        fileEditorCol:editor,fileSplitter:splitter})[id]||null,
    querySelector:()=>({getElementsByTagName:()=>({length:38000})}),
    createElement:()=>({style:{},setAttribute(){},children:[],
        appendChild(child){this.children.push(child);},remove(){this.removed=true;}}),
    addEventListener:(name,handler)=>{handlers[name]=handler;}};
global.window={innerWidth:1520,innerHeight:930,
    addEventListener:(name,handler)=>{windowHandlers[name]=handler;}};
global.requestAnimationFrame=handler=>{frames.set(++frameId,handler);return frameId;};
global.cancelAnimationFrame=id=>frames.delete(id);
S.editingFile='/report.md';S.previewKind='markdown';S.editorUsesCodeEditor=false;
S.filePreviewExpandVertical=true;S.filePreviewExpandHorizontal=false;
S._filePreviewExpandOrigin={left:706,right:20,top:120,bottom:30};
S.filePreviewSplitRatio=600/1400;
const start=source.indexOf('/* 拖拽分割条 */');
vm.runInThisContext(source.slice(start,source.indexOf('\nfunction fileChildPath',start)));
const event=(clientX,button=0)=>({clientX,button,preventDefault(){}});
const flush=()=>{wroteSize=false;const jobs=[...frames.values()];frames.clear();
    jobs.forEach(handler=>handler());};
handlers['split-mousedown'](event(703));
assert.equal(reads,4);assert.equal(overlays.length,1);
const guide=overlays[0].children[0];assert.equal(guide.style.top,'0px');
for(let x=710;x<=900;x++)handlers.mousemove(event(x));
assert.equal(frames.size,1);flush();
assert.equal(guide.style.transform,'translate3d(897px,0,0)');
assert.equal(reads,4);assert.equal(writes,0);assert.equal(width,600);
assert.equal(S.filePreviewSplitRatio,600/1400);
handlers.mousemove(event(1000));handlers.mouseup(event(1020));
assert.equal(writes,1);assert.equal(width,917);assert.equal(reads,7);
assert.equal(editor.style.inset,'0px 20px 0px 1023px');
assert(overlays[0].removed);assert.equal(frames.size,0);assert(!S._splitterDragging);
assert.equal(S._filePreviewSplitCleanup,null);
// Blur commits the last known/clamped pointer, even if its rAF has not run.
wroteSize=false;handlers['split-mousedown'](event(1020));handlers.mousemove(event(-200));
windowHandlers.blur();assert.equal(width,220);assert(overlays[1].removed);
assert.equal(frames.size,0);assert(!S._splitterDragging);
// Closing/replacing a preview or resizing the window cancels an outstanding drag.
wroteSize=false;handlers['split-mousedown'](event(323));handlers.mousemove(event(800));
S._filePreviewSplitCleanup();assert.equal(width,220);assert(overlays[2].removed);
assert.equal(frames.size,0);assert(!S._splitterDragging);
wroteSize=false;handlers['split-mousedown'](event(323));handlers.mousemove(event(900));
windowHandlers.resize();assert.equal(width,220);assert(overlays[3].removed);
assert.equal(frames.size,0);assert(!S._splitterDragging);
// A click without movement must not resize the document.
wroteSize=false;const savedWrites=writes;
handlers['split-mousedown'](event(323));handlers.mouseup(event(323));
assert.equal(writes,savedWrites);assert(overlays[4].removed);
assert.equal(document.body.style.cursor,'crosshair');
""")


def test_markdown_refresh_restores_matching_paragraph_or_relative_progress() -> None:
    run_app_script(r"""
['captureEditorRefreshPosition','restoreEditorRefreshPosition'].forEach(pick);
S.previewKind='markdown';S.previewZoom=1.7;
const viewport={scrollTop:370,scrollLeft:37,scrollHeight:1100,clientHeight:100,
    getBoundingClientRect:()=>({top:100})};
const block=(text,offset,height)=>({id:'',tagName:'P',textContent:text,
    getBoundingClientRect:()=>({top:100+offset-viewport.scrollTop,
        bottom:100+offset+height-viewport.scrollTop,height})});
viewport.children=[block('Introduction',0,280),block('The paragraph being read',300,200)];
global.currentFilePreviewViewport=()=>viewport;
const position=captureEditorRefreshPosition();
assert.equal(position.block.text,'The paragraph being read');assert.equal(position.zoom,1.7);
// An insertion above the reader and a taller paragraph preserve the same point inside it.
viewport.children=[block('New section',0,400),block('Introduction',500,280),
    block('The paragraph being read',800,400)];viewport.scrollHeight=1800;
restoreEditorRefreshPosition(position);assert.equal(viewport.scrollTop,940);
assert.equal(viewport.scrollLeft,37);
// When that paragraph is rewritten/deleted, keep the original fraction of the document.
viewport.children=[block('Rewritten document',0,2600)];viewport.scrollHeight=2600;
restoreEditorRefreshPosition(position);assert.equal(viewport.scrollTop,925);
""")


def test_markdown_refresh_preserves_edits_on_cancel_failure_and_stale_responses() -> None:
    run_app_script(r"""
['refreshEditingFile','beginLatestRequest','isLatestRequest'].forEach(pick);
let content='old', reads=0, renders=0, restored=0, captured=null, readingPosition=1;
const pending=[], toasts=[], textarea={};
S.editingFile='/paper.md';S.editingTarget='mgmt';S.fileTarget='mgmt';S.editDirty=false;
S.previewKind='markdown';S.previewZoom=1.7;S.editorUsesCodeEditor=true;S._filePreviewSeq=1;
S._requests={};S._requestGenerations={};
global.MARKDOWN_PREVIEW_SOFT_LIMIT=1000;
global.isMarkdownEditorFile=()=>S.editingFile?.endsWith('.md');
global.hasUnsavedTextEdit=()=>S.editDirty;
global.confirm=()=>true;global.syncMarkdownTools=()=>{};
global.currentEditorSourceValue=()=>content;
global.fileApiUrl=(path,params,target)=>{assert.equal(target,'mgmt');return path;};
global.fetch=(url,opts)=>{reads++;assert.equal(opts.cache,'no-store');
    return new Promise((resolve,reject)=>pending.push({resolve,reject}));};
global.document={getElementById:()=>textarea};
global.DashboardCodeEditor={open:opts=>content=opts.value};
global.captureEditorRefreshPosition=()=>({zoom:S.previewZoom,marker:readingPosition});
global.restoreEditorRefreshPosition=p=>{restored++;captured=p.marker;};
global.renderMarkdownPreview=()=>{renders++;S._filePreviewSeq++;return Promise.resolve(true);};
global.applyPreviewZoom=()=>{};global.showEditorButtons=()=>{};
global.showToast=text=>toasts.push(text);global.requestAnimationFrame=f=>f();
const reply=value=>pending.shift().resolve({ok:true,json:()=>Promise.resolve(
    {content:value,can_edit:true})});
(async()=>{
    S.editDirty=true;global.confirm=()=>false;
    assert.equal(await refreshEditingFile(),false);assert.equal(reads,0);
    assert.equal(content,'old');
    global.confirm=()=>true;S.editDirty=false;
    const success=refreshEditingFile();assert.equal(await refreshEditingFile(),false);
    assert.equal(reads,1);readingPosition=8;reply('new');
    assert(await success);assert.equal(content,'new');assert.equal(renders,1);
    assert.equal(captured,8);assert.equal(restored,1);assert.equal(S.previewZoom,1.7);
    assert.equal(S._editorRefresh,null);assert(!S.editDirty);
    const failure=refreshEditingFile();pending.shift().reject(new Error('offline'));
    assert.equal(await failure,false);assert.equal(content,'new');assert.equal(renders,1);
    const typing=refreshEditingFile();content='new local edit';S.editDirty=true;
    reply('disk update');
    assert.equal(await typing,false);assert.equal(content,'new local edit');assert(S.editDirty);
    S.editDirty=false;
    const closed=refreshEditingFile();S._filePreviewSeq++;S.editingFile=null;reply('late response');
    assert.equal(await closed,false);assert.equal(content,'new local edit');assert.equal(renders,1);
    S.editingFile='/paper.md';
    const switched=refreshEditingFile();S.previewKind='text';S._filePreviewSeq++;
    reply('wrong mode');
    assert.equal(await switched,false);assert.equal(content,'new local edit');
    S.previewKind='markdown';global.confirm=()=>false;
    const large=refreshEditingFile();reply('x'.repeat(1001));
    assert.equal(await large,false);assert.equal(content,'new local edit');assert.equal(renders,1);
    assert.equal(S._editorRefresh,null);
})().catch(e=>{console.error(e);process.exitCode=1;});
""")


def test_unsupported_preview_keeps_successful_parent_navigation() -> None:
    run_app_script("""
['isUnsupportedPreviewPath', 'openFilePreviewForNavigation',
 'navigateToResolvedFile'].forEach(pick);
S.fileTarget = 'mgmt';
global.fileNavLocation = () => ({path: '/old'});
global.normalizeFileNavLocation = () => null;
global.normalizeFilePathKey = p => p;
global.confirmUnsavedEditorChange = () => Promise.resolve(true);
global.fileParentPath = p => p.slice(0, p.lastIndexOf('/'));
let browsed = '', previewed = '', transitions = 0;
global.browsePath = p => { browsed = p; return Promise.resolve(true); };
global.showUnavailableFilePreview = p => { previewed = p; };
global.restoreFilePreviewViewport = () => Promise.resolve(true);
global.pushFileNavTransition = () => { transitions++; };
global.applyFileNavLocation = () => { throw Error('unexpected rollback'); };
(async () => {
    assert(await navigateToResolvedFile({path: '/new/archive.zip', type: 'file'}, 'mgmt'));
    assert.equal(browsed, '/new'); assert.equal(previewed, '/new/archive.zip');
    assert.equal(transitions, 1);
})().catch(e => { console.error(e); process.exitCode = 1; });
""")


def test_unavailable_live_samples_are_explicit_gaps() -> None:
    run_app_script("""
['hasLiveMetrics', 'appendNodeChartPoint'].forEach(pick);
S.historyDuration = 3600; S.showJobCurves = true;
S.nodePanels.cpu = {name:'n1', data:[], jobs:{}};
S.data = {timestamp:Date.now()/1000, nodes:[{name:'n1', jobs:['1'], metrics_available:false}],
    jobs:[{job_id:'1', state:'RUNNING', num_nodes:1, metrics_available:false}]};
global.drawNodeChart = () => {};
appendNodeChartPoint('cpu');
assert.equal(S.nodePanels.cpu.data[0]._gap, true);
assert.equal(S.nodePanels.cpu.jobs['1'][0]._gap, true);
""")


def test_chart_window_uses_real_time_and_bounded_sorted_samples() -> None:
    run_app_script("""
let data = [], t = 100000;
for (let i = 0; i <= 7200; i += 10) {
    const p = {t:t+i, cpu:50};
    data = ChartHistory.merge(data, [p, p], t+i-1800);
    const axis = ChartHistory.axis(t+i, 1800, false, data, false);
    assert.equal(axis.type, 'time');
    assert.equal(axis.max-axis.min, 1800000);
    assert(data.length <= 181);
}
const last = data[data.length-1];
data = ChartHistory.merge(data, [{t:last.t, _gap:true}, {t:last.t-5,cpu:10}], last.t-1800);
assert.equal(data[data.length-1]._gap, undefined);
assert(data.every((p,i) => !i || p.t > data[i-1].t));
assert(ChartHistory.needsReload(100000, 2200000, 10));
const sparse = ChartHistory.gaps([{t:1000}, {t:2500}], 30);
assert.equal(sparse.length, 3); assert.equal(sparse[1]._gap, true);
assert.equal(ChartHistory.axis(3000, 1800, true, [{t:1000},{t:2000}], true).max, 2000000);
""")


def test_node_chart_keeps_time_scale_and_replaces_equal_count_job_identity() -> None:
    run_app_script("""
chartHarness();
['drawNodeChart','jobIdToColor'].forEach(pick);
let now = 100000; Date.now = () => now*1000;
S.historyDuration = 1800; S.refreshInterval = 10;
S.nodePanels.debug = {name:'debug01'};
S.data = {nodes:[{name:'debug01',cpus_total:32}],
    jobs:[{job_id:'1',name:'old'},{job_id:'2',name:'new'}]};
const points = [now-1600,now-1590,now-90,now-80].map(t => ({t,cpu:50,mem_used:2,mem_total:4}));
drawNodeChart(points, [{jid:'1',data:points.map(p => ({t:p.t,cpu:1600}))}], false, 'debug');
const chart = S.charts.nodeChart_debug;
const px = points.map(p => chart.convertToPixel({xAxisIndex:0}, p.t*1000));
assert(px[2]-px[1] > 100*(px[1]-px[0]), 'missing time must occupy real horizontal space');
drawNodeChart(points, [{jid:'2',data:points.map(p => ({t:p.t,cpu:1600}))}], true, 'debug');
let option = chart.getOption();
assert.deepEqual(option.series.map(s => s.id), ['job:2','node:cpu','node:mem']);
assert.equal(option.series[0].name, 'new (2)');
assert.equal(option.series[0].data[0][1], 50);
assert.equal(option.series[1].data[0][1], 50);
assert(option.series[0].data.some(p => p[1] === null));
now += 2100;
drawNodeChart([{t:now,cpu:40}], [], true, 'debug');
option = chart.getOption();
assert.equal(option.xAxis[0].max-option.xAxis[0].min, 1800000);
assert.deepEqual(option.series.filter(s => s && s.id).map(s => s.id), ['node:cpu','node:mem']);
assert(chart.renderToSVGString().includes('<path'));
chart.dispose();
""")


def test_job_cpu_memory_gpu_charts_roll_with_current_tooltip_data() -> None:
    run_app_script("""
chartHarness();
['drawJobCharts','drawJobGpuCharts','hasGpuHistory','showJobGpuCharts','hideJobGpuCharts'].forEach(pick);
let now = 100000; Date.now = () => now*1000;
S.historyDuration = 1800; S.refreshInterval = 10; S.jobMemoryShowCache = true;
function point(t, gpu) {return {t,cpu:240, num_cpus:2, mem:3, mem_rss:2, mem_file_cache:1,
    gpu,gpu_mem:2,gpu_mem_total:8,gpu_count:1};}
drawJobCharts([point(now-10,20),point(now,30)],2,false);
now += 2100;
drawJobCharts([point(now-10,80),point(now,90)],2,true);
for (const key of ['jobCpu','jobMem','jobGpu','jobGpuMem']) {
    const opt = S.charts[key].getOption();
    assert.equal(opt.xAxis[0].type,'time',key);
    assert.equal(opt.xAxis[0].max-opt.xAxis[0].min,1800000,key);
    assert(opt.series.every(s => s.data.every(p => Array.isArray(p.value || p))),key);
}
assert(S.charts.jobGpu.getOption().tooltip[0].formatter([{dataIndex:1,axisValue:now*1000}]).includes('90.0%'));
assert.equal(S.charts.jobCpu.getOption().series[0].data[0].value[1],120);
S._jobFullHistory = true; S._jobIsFinished = true;
drawJobCharts([point(now-4000,50),point(now-2000,50)],2,false);
assert.equal(S.charts.jobCpu.getOption().xAxis[0].max,(now-2000)*1000);
Object.values(S.charts).forEach(c => c.dispose());
""")


def test_history_capacity_error_retains_actionable_server_message() -> None:
    run_app_script("""
pick('fetchJsonWithByteProgress');
global.fetch = () => Promise.resolve({status:413,ok:false,
    json:()=>Promise.resolve({error:'请缩短时间范围'})});
(async () => {
    await assert.rejects(fetchJsonWithByteProgress('/history',{},0), e =>
        e.historyLimit === true && e.message === '请缩短时间范围');
})().catch(e => {console.error(e);process.exitCode=1;});
""")


def test_job_history_response_merges_live_points_and_empty_manifest_keeps_them() -> None:
    run_app_script("""
pick('requestJobHistory');
const now = Date.now()/1000;
S.historyDuration = 1800; S.currentJobId='1';
S._jobModalChartData = [{t:now,cpu:42}];
for (const name of ['beginJobHistoryProgress','setJobHistoryProgress',
    'renderJobHistoryAvailability','drawJobCharts']) global[name] = () => {};
global.document = {getElementById: () => ({classList:{contains:()=>true}})};
global.isLatestRequest = () => true;
global.renderEmptyJobCharts = () => {throw Error('live samples must not be erased');};
global.fetch = () => Promise.resolve({ok:true,json:()=>Promise.resolve({total_points:0})});
global.fetchJsonWithByteProgress = () => Promise.resolve({data:[{t:now-10,cpu:10}]});
(async () => {
    await requestJobHistory('1',now-1800,1,{});
    assert.equal(S._jobModalChartData.length,1);
    global.fetch = () => Promise.resolve({ok:true,json:()=>Promise.resolve({total_points:1})});
    await requestJobHistory('1',now-1800,1,{});
    assert.equal(S._jobModalChartData.length,2);
    assert.equal(S._jobModalChartData[1].cpu,42);
    assert.equal(S._jobHistoryLoading,false);
})().catch(e => {console.error(e);process.exitCode=1;});
""")


def test_background_resume_backfills_node_window_without_overwriting_live_data() -> None:
    run_app_script("""
['autoRefreshCharts','loadNodeChart','appendNodeChartPoint','hasLiveMetrics',
 'beginLatestRequest','isLatestRequest'].forEach(pick);
let now = 100000; Date.now = () => now*1000;
S.historyDuration=1800; S.refreshInterval=10; S.activeTab='cluster';
S._requests={}; S._requestGenerations={};
S.nodePanels.debug={name:'debug01',data:[{t:now,cpu:10}],jobs:{},updatedAt:now*1000};
global.document={getElementById:()=>null}; global.drawNodeChart=()=>{};
let resolve, requests=0;
global.fetch=()=>{requests++;return new Promise(r=>{resolve=r;});};
now+=2100;
S.data={timestamp:now,nodes:[{name:'debug01',sampled_at:now,cpu_percent:40,metrics_available:true}],jobs:[]};
autoRefreshCharts();
assert.equal(requests,1); assert.equal(S.nodePanels.debug.data.length,1);
const history=[];for(let t=now-1800;t<now;t+=10)history.push({t,cpu:20});
resolve({ok:true,json:()=>Promise.resolve({node:{data:history},jobs:[]})});
(async()=>{
    await new Promise(r=>setImmediate(r));
    const data=S.nodePanels.debug.data;
    assert.equal(data.length,181); assert.equal(data[180].cpu,40);
    autoRefreshCharts(); assert.equal(data.length,S.nodePanels.debug.data.length);
    assert.equal(requests,1);
    loadNodeChart('debug01','debug');
    const replacement={name:'debug02',data:[],jobs:{}};S.nodePanels.debug=replacement;
    resolve({ok:true,json:()=>Promise.resolve({node:{data:history}})});
    await new Promise(r=>setImmediate(r));
    assert.equal(replacement.data.length,0);
})().catch(e=>{console.error(e);process.exitCode=1;});
""")


def test_frequent_live_updates_still_backfill_node_and_job_history() -> None:
    run_app_script("""
['autoRefreshCharts','appendNodeChartPoint','appendJobChartPoint','hasLiveMetrics'].forEach(pick);
let now=100000000; Date.now=()=>now;
S.historyDuration=1800; S.refreshInterval=10; S.activeTab='cluster';
S.currentJobId='42'; S._jobIsFinished=false; S._jobModalNumCpus=96;
S._jobChartUpdatedAt=now; S._jobModalChartData=[{t:now/1000,cpu:1}];
S.nodePanels.cpu={name:'cpu01',data:[{t:now/1000,cpu:1}],jobs:{},updatedAt:now};
global.document={getElementById:id=>id==='jobModal'?{classList:{contains:()=>true}}:null};
global.drawNodeChart=()=>{}; global.drawJobCharts=()=>{}; global.loadJobLog=()=>{};
let nodeLoads=0,jobLoads=0;
global.loadNodeChart=()=>{nodeLoads++;S.nodePanels.cpu.updatedAt=now;};
global.reloadJobChartHistory=()=>{jobLoads++;S._jobChartUpdatedAt=now;};
// Six-second pushes must not postpone the thirty-second history backfill forever.
for(let i=0;i<6;i++) {
    now+=6000;
    S.data={timestamp:now/1000,nodes:[{name:'cpu01',metrics_available:true,
        sampled_at:now/1000,cpu_percent:20}],jobs:[{job_id:'42',state:'RUNNING',
        metrics_available:true,sampled_at:now/1000,cpu_percent:42,num_cpus:96}]};
    autoRefreshCharts();
}
assert.equal(nodeLoads,1); assert.equal(jobLoads,1);
assert.equal(S.nodePanels.cpu.data.length,7);
assert.equal(S._jobModalChartData.length,7);
assert.equal(S._jobModalChartData[6].cpu,42);
""")


def test_open_job_finishing_switches_to_frozen_full_history() -> None:
    run_app_script("""
pick('appendJobChartPoint');
S.currentJobId='1'; S._jobModalChartData=[{t:1000,cpu:100}];
S.data={jobs:[{job_id:'1',state:'COMPLETED'}]};
let reloads=0;
global.document={getElementById:()=>null};
global.renderJobDetailInfo=()=>{}; global.refreshJobStopControls=()=>{};
global.reloadJobChartHistory=()=>reloads++;
appendJobChartPoint();
assert.equal(S._jobIsFinished,true); assert.equal(S._jobFullHistory,true);
assert.equal(reloads,1); assert.equal(S._jobModalChartData.length,1);
""")


def test_job_table_cpu_units_and_grouped_array_column_count() -> None:
    run_app_script("""
['renderJobs', 'groupedJobEntries', 'normalizeJobCollapseThreshold',
 'normalizeJobExemptUsers', 'domCell', 'hasLiveMetrics', 'formatJobPartition'].forEach(pick);
function element() { return {children:[], style:{}, dataset:{},
    appendChild(child) { this.children.push(child); }, addEventListener() {}}; }
const body = element();
global.document = {createElement: element,
    getElementById: id => id === 'jobsBody' ? body : null};
global.clearDom = el => { el.children = []; };
global.renderJobQueryStatus = () => {};
global.canControlLegacyStaleOwnedJob = () => false;
S.jobFilter = 'all'; S.jobSortCol = 'job_id'; S.jobSortAsc = true;
const base = {name:'test', user:'user', state:'RUNNING', partition:'debughigh',
    nodes:'debug01', time_used:'0:10', metrics_available:true, stale:false,
    mem_used_gb:1, can_cancel:false, can_force_cancel:false};
S.data = {jobs:[
    {...base, job_id:'1', cpu_percent:99.66, num_cpus:1},
    {...base, job_id:'2', cpu_percent:200, num_cpus:16},
    {...base, job_id:'3_[1-99%32]', state:'PENDING', metrics_available:false,
        cpu_percent:0, num_cpus:16, control_reason:'grouped_array_pending'}
]};
renderJobs(true);
assert.equal(body.children.length, 3);
assert(body.children.every(row => row.children.length === 11));
assert.equal(body.children[0].children[7].textContent, '99.7%');
assert.equal(body.children[1].children[7].textContent, '12.5%');
assert.equal(body.children[2].children[7].textContent, '--%');
assert.equal(body.children[2].children[10].textContent, '数组汇总');
""")


def test_user_job_folding_boundary_exemptions_and_refresh_state() -> None:
    run_app_script("""
['groupedJobEntries', 'normalizeJobCollapseThreshold', 'normalizeJobExemptUsers',
 'nodeJobRows', 'nodeJobLink', 'jobGroupSummary', 'formatJobPartition', 'esc',
 'toggleJobGroup'].forEach(pick);
S.jobAutoCollapseThreshold = 5; S.jobGroupExpanded = new Map();
S.jobAutoCollapseExemptUsers = ['alex'];
const many = user => Array.from({length:6}, (_,i) => ({
    user, job_id:user+i, name:'task'+i, state:'RUNNING', partition:'servicehigh'}));
assert.equal(groupedJobEntries(many('other').slice(0,5), 'jobs').length,5);
let entries = groupedJobEntries([...many('other'), ...many('alex')], 'jobs');
assert.equal(entries.length,7); assert.equal(entries[0].expanded,false);
assert.equal(entries.filter(e => e.job && e.job.user === 'alex').length,6);
let focused = false;
const button = {dataset:{jobGroupScope:'jobs',jobGroupUser:'other'},
    closest:() => null, getAttribute:() => 'false', focus:() => {focused=true;}};
global.document = {querySelectorAll:() => [button]};
global.refreshJobGroups = () => {};
toggleJobGroup(button); assert(focused);
// New snapshot objects do not reset a manually expanded group.
assert(groupedJobEntries(many('other'), 'jobs')[0].expanded);
assert(!groupedJobEntries(many('other'), 'node:svc01:high')[0].expanded);
const all = [...many('other'), {...many('alex')[0],partition:'servicelow'}];
const map = Object.fromEntries(all.map(j => [j.job_id,j]));
let rows = nodeJobRows({name:'svc01',jobs:all.map(j => j.job_id)},map);
assert(rows.includes('6 个任务')); assert(!rows.includes('other0'));
assert(rows.includes('alex0')); assert(rows.includes('任务-low'));
S.jobGroupExpanded.set(JSON.stringify(['node:svc01:high','other']),true);
rows = nodeJobRows({name:'svc01',jobs:all.map(j => j.job_id)},map);
assert(rows.includes('other0') && rows.includes('other5'));
S.jobAutoCollapseExemptUsers = [];
assert(!groupedJobEntries(many('alex'), 'jobs')[0].expanded);
assert.deepEqual(normalizeJobExemptUsers('alex, abc\uFF0Calex  def'),['alex','abc','def']);
assert.deepEqual(normalizeJobExemptUsers(''),[]);
assert.equal(normalizeJobCollapseThreshold(undefined),5);
assert.equal(normalizeJobCollapseThreshold(0),5);
assert.equal(normalizeJobCollapseThreshold(10001),10000);
const escaped = jobGroupSummary({scope:'jobs',user:'<img onerror="bad">',
    jobs:many('x'),expanded:false});
assert(!escaped.includes('<img')); assert(escaped.includes('&quot;bad&quot;'));
""")


def test_job_folding_keeps_scroll_and_disclosure_position_after_repaint() -> None:
    run_app_script("""
pick('toggleJobGroup');
S.jobGroupExpanded = new Map();
const area = {scrollTop:800, scrollLeft:120};
const dataset = {jobGroupScope:'jobs',jobGroupUser:'other'};
let expanded = false, focused = false, rowTop = 920;
const button = {dataset, closest:() => area,
    getAttribute:() => String(expanded),
    getBoundingClientRect:() => ({top:rowTop-area.scrollTop})};
const replacement = {dataset,
    getBoundingClientRect:() => ({top:rowTop-area.scrollTop}),
    focus:options => {assert(options.preventScroll); focused=true;}};
global.document = {querySelectorAll:() => [replacement]};
global.refreshJobGroups = () => {
    // Simulate the empty-table layout resetting scroll and a preceding row changing height.
    area.scrollTop=0; area.scrollLeft=0; rowTop+=35;
};
for (const expected of [true,false]) {
    const before = button.getBoundingClientRect().top;
    toggleJobGroup(button);
    assert.equal(S.jobGroupExpanded.get(JSON.stringify(['jobs','other'])),expected);
    assert.equal(replacement.getBoundingClientRect().top,before);
    assert(area.scrollTop > 0); assert.equal(area.scrollLeft,120); assert(focused);
    expanded=expected;
}
""")


def test_job_table_folding_keeps_search_sort_and_all_matching_jobs() -> None:
    run_app_script("""
['renderJobs', 'groupedJobEntries', 'normalizeJobCollapseThreshold',
 'normalizeJobExemptUsers', 'jobGroupSummary', 'domCell', 'hasLiveMetrics',
 'formatJobPartition', 'esc'].forEach(pick);
function element() { return {children:[], style:{}, dataset:{},
    appendChild(child) { this.children.push(child); }, addEventListener() {}}; }
const body = element(), search = {value:''};
global.document = {createElement:element,
    getElementById:id => id === 'jobsBody' ? body : id === 'jobSearch' ? search : null};
global.clearDom = el => {el.children=[];};
global.renderJobQueryStatus = () => {};
global.canControlLegacyStaleOwnedJob = () => false;
global.SEARCH = {compile:q => text => text.includes(q)};
global.jobSearchDocument = j => j.name;
S.jobFilter='all'; S.jobSortCol='job_id'; S.jobSortAsc=true;
S.jobAutoCollapseThreshold=5; S.jobAutoCollapseExemptUsers=['alex'];
S.jobGroupExpanded = new Map();
const base={name:'task',user:'other',state:'RUNNING',partition:'servicehigh',nodes:'svc01',
    num_cpus:1,cpu_percent:10,mem_used_gb:1,time_used:'1:00',metrics_available:true};
S.data={jobs:Array.from({length:6},(_,i) => ({...base,job_id:String(i),name:'task'+i}))};
S.data.jobs.push({...base,job_id:'8',user:'alex'});
renderJobs(true);
assert.equal(body.children.length,2);
assert.equal(body.children[0].children[0].colSpan,11);
assert.equal(body.children[1].dataset.jobId,'8');
S.jobGroupExpanded.set(JSON.stringify(['jobs','other']),true);
renderJobs(true);
assert.equal(body.children.length,8);
assert.deepEqual(body.children.slice(1).map(r => r.dataset.jobId),['0','1','2','3','4','5','8']);
S.jobGroupExpanded.clear(); search.value='task5'; renderJobs(true);
assert.equal(body.children.length,1); assert.equal(body.children[0].dataset.jobId,'5');
search.value=''; S.jobSortAsc=false; renderJobs(true);
assert.equal(body.children[0].dataset.jobId,'8');
S.jobFilter='PENDING'; renderJobs(true); assert.equal(body.children.length,0);
""")


def test_file_checkbox_activation_keeps_selection_and_native_state_consistent() -> None:
    run_app_script("""
pick('bindFileActionDelegation');
const handlers = {}, selected = new Set();
const row = {dataset:{path:'/folder'}};
const checkbox = {checked:false, dataset:{action:'select-entry',path:'/folder'},
    closest: selector => selector === '[data-action]' ? checkbox : row};
const files = {dataset:{}, contains: r => r === row,
    addEventListener: (name, handler) => { handlers[name] = handler; }};
global.document = {getElementById: id => id === 'filesBody' ? files : null};
global.fileItemFromRow = () => ({path:'/folder'});
global.FILE_MANAGER = {select: (item, options) => {
    if (!options.additive) selected.clear();
    if (selected.has(item.path)) selected.delete(item.path); else selected.add(item.path);
    checkbox.checked = selected.has(item.path);
}};
bindFileActionDelegation();
for (const expected of [true, false, true]) {
    const before = checkbox.checked;
    checkbox.checked = !before; // Native legacy-pre-activation behavior.
    const event = {target:checkbox, defaultPrevented:false,
        preventDefault() { this.defaultPrevented = true; }};
    handlers.click(event);
    if (event.defaultPrevented) checkbox.checked = before;
    assert.equal(checkbox.checked, expected);
    assert.equal(selected.has('/folder'), expected);
}
""")


def test_escape_parent_navigation_respects_editing_and_overlays() -> None:
    run_app_script("""
pick('handleFileParentEscape');
S.activeTab = 'files';
let navigations = 0, overlay = false;
global.document = {querySelector: () => overlay};
global.eventTargetAcceptsText = target => !!target.text;
global.browseParent = () => navigations++;
function event(extra) { return Object.assign({key:'Escape', target:{},
    preventDefault() { this.defaultPrevented = true; }, stopPropagation() {}}, extra); }
assert(handleFileParentEscape(event()));
assert.equal(navigations, 1);
for (const extra of [{repeat:true}, {defaultPrevented:true}, {target:{text:true}}, {key:'Enter'}]) {
    assert(!handleFileParentEscape(event(extra)));
}
overlay = true; assert(!handleFileParentEscape(event())); overlay = false;
S.editingFile = '/file'; assert(!handleFileParentEscape(event())); S.editingFile = null;
S.activeTab = 'jobs'; assert(!handleFileParentEscape(event()));
assert.equal(navigations, 1);
""")


def test_preview_escape_routes_menus_editors_overlays_and_held_keys() -> None:
    run_app_script("""
['handleFileEscape','filePreviewOwnsTextTarget','handleFilePreviewEscape',
 'handleFileParentEscape'].forEach(pick);
assert(source.includes('document.addEventListener("keydown", handleFileEscape, true)'));
S.activeTab = 'files'; S.editingFile = '/report.md';
let closed = 0, navigations = 0, overlay = false, menuVisible = false;
const menu = {classList:{contains:()=>!menuVisible, add:()=>{menuVisible=false;}}};
global.document = {querySelector:()=>overlay,
    getElementById:id=>id==='fileContextMenu'?menu:null};
global.window = {DashboardCodeEditor:{contains:t=>!!t.ace}};
global.DashboardCodeEditor = window.DashboardCodeEditor;
global.eventTargetAcceptsText = target => !!target.text;
global.closeEditor = () => closed++;
global.browseParent = () => navigations++;
function event(extra) { return Object.assign({key:'Escape', target:{},
    preventDefault() { this.defaultPrevented = true; }, stopPropagation() {}}, extra); }
for(const target of [{id:'previewImage'},{id:'markdownPreviewArticle'},
    {id:'editorTextarea',text:true},{id:'editorPath',text:true},{ace:true,text:true}]) {
    assert(handleFileEscape(event({target})));
}
assert.equal(closed,5);
for(const extra of [{repeat:true},{isComposing:true},{ctrlKey:true},{altKey:true},
    {metaKey:true},{defaultPrevented:true},{key:'Enter'},{target:{text:true,id:'pathInput'}}]) {
    assert(!handleFileEscape(event(extra)));
}
assert(!handleFileEscape(event({target:{text:true,ace:true,
    closest:selector=>selector==='.ace_search'}})));
overlay = true; assert(!handleFileEscape(event())); overlay = false;
menuVisible = true; assert(handleFileEscape(event())); assert(!menuVisible);
assert.equal(closed,5); assert.equal(navigations,0);
// Address/filter/rename inputs retain their own Escape behavior even with a menu.
menuVisible = true;
assert(!handleFileEscape(event({target:{text:true,id:'fileFilter'}})));
assert(menuVisible); menuVisible = false;
S.editingFile = null;
assert(handleFileEscape(event())); assert.equal(navigations,1);
assert(!handleFileEscape(event({repeat:true}))); assert.equal(navigations,1);
S.activeTab = 'jobs'; assert(!handleFileEscape(event()));
""")


def test_preview_frame_keyboard_bridge_rebinds_and_releases_owned_listeners() -> None:
    run_app_script("""
pick('bindFilePreviewFrameKeyboard');
global.handleFileEscape = () => {};
let loads, removed = 0, attached = 0;
const windows = [0,1].map(()=>({
    addEventListener:(type,fn,capture)=>{
        assert.equal(type,'keydown'); assert.equal(fn,handleFileEscape);
        assert(capture); attached++;
    },
    removeEventListener:(type,fn,capture)=>{
        assert.equal(type,'keydown'); assert.equal(fn,handleFileEscape); assert(capture); removed++;
    }
}));
const frame = {contentWindow:windows[0],
    addEventListener:(type,fn)=>{assert.equal(type,'load'); loads=fn;},
    removeEventListener:(type,fn)=>{
        assert.equal(type,'load'); assert.equal(fn,loads); loads=null;}};
bindFilePreviewFrameKeyboard(frame); assert.equal(attached,1);
frame.contentWindow=windows[1]; loads();
assert.equal(attached,2); assert.equal(removed,1);
S._filePreviewFrameCleanup(); assert.equal(removed,2); assert.equal(loads,null);
// A browser-owned/cross-origin viewer must not break preview creation/cleanup.
const blocked = {...frame};
Object.defineProperty(blocked,'contentWindow',{get(){throw new Error('SecurityError');}});
bindFilePreviewFrameKeyboard(blocked); S._filePreviewFrameCleanup();
""")


def test_backend_priority_transitions_to_deploying_and_keeps_failure_visible() -> None:
    run_app_script("""
['renderClusterBackendManager', 'clusterBackendPendingReason',
 'clusterBackendDefaultReason'].forEach(pick);
const text = {};
global.setText = (id, value) => { text[id] = value; };
global.document = {getElementById: () => null, querySelector: () => null,
    querySelectorAll: () => []};
global.renderClusterBackendLaunchOptions = () => {};
global.renderClusterBackendHandoff = () => {};
global.setClusterBackendAction = () => {};
global.updateClusterBackendSwitchAction = () => {};
const status = {state:'provisioning', job_state:'PENDING', job_reason:'Priority',
    health_reason:'Agent Job is pending in Slurm: Priority'};
renderClusterBackendManager(status);
assert(text.clusterBackendReason.includes('等待调度优先级'));
assert(text.clusterBackendReason.includes('作业已提交'));
renderClusterBackendManager({...status, job_state:'RUNNING', compute_node:'svc01'});
assert(text.clusterBackendState.includes('已获得节点'));
assert(!text.clusterBackendReason.includes('Priority'));
renderClusterBackendManager({...status, state:'failed', health_reason:'release checksum failed'});
assert.equal(text.clusterBackendState, '启动失败');
assert.equal(text.clusterBackendReason, 'release checksum failed');
""")


def test_backend_refresh_error_cannot_be_overwritten_by_cached_priority() -> None:
    run_app_script("""
['loadClusterBackendStatus', 'clusterBackendPollDelay'].forEach(pick);
S.clusterConnection = {state:'provisioning', job_state:'PENDING', job_reason:'Priority'};
S._clusterBackendModalOpen = false;
assert.equal(clusterBackendPollDelay(), 1000);
S.clusterConnection = {state:'online'};
assert.equal(clusterBackendPollDelay(), 30000);
let rendered = 0, error = '', nextDelay = 0;
global.fetch = (url, options) => {
    assert.equal(options.cache, 'no-store');
    return Promise.reject(Error('network unavailable'));
};
global.renderClusterBackendManager = () => { rendered++; };
global.setClusterBackendManagerError = value => { error = value; };
global.scheduleClusterBackendPoll = value => { nextDelay = value; };
(async () => {
    loadClusterBackendStatus();
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(rendered, 0);
    assert.equal(error, 'network unavailable');
    assert.equal(S._clusterBackendStatusError, 'network unavailable');
    assert.equal(nextDelay, 5000);
    assert.equal(S._clusterBackendRequestInFlight, false);
})().catch(e => { console.error(e); process.exitCode = 1; });
""")


def test_backlog_replay_requires_explicit_confirmation_only_for_local_rollback() -> None:
    run_app_script("""
pick('replayBacklog');
const requests = [], confirmations = [];
global.runBacklogAction = (path, body) => requests.push({path, body});
global.confirm = message => { confirmations.push(message); return false; };
S._backlogDecision = {decision_id:'rollback-1', recovery:{kind:'local_rollback',
    first_missing_sequence:10100, last_missing_sequence:10200}};
replayBacklog();
assert.equal(requests.length, 0);
assert.equal(confirmations.length, 1);

global.confirm = message => { confirmations.push(message); return true; };
replayBacklog();
assert.deepEqual(requests.pop(), {path:'/api/sync/backlog/replay', body:{
    decision_id:'rollback-1', confirm_missing:true}});

confirmations.length = 0;
S._backlogDecision = {decision_id:'contiguous-1'};
replayBacklog();
assert.equal(confirmations.length, 0);
assert.deepEqual(requests.pop(), {path:'/api/sync/backlog/replay', body:{
    decision_id:'contiguous-1'}});
""")
