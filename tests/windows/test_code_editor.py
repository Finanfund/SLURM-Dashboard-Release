"""Behavior contracts for the isolated Ace editor adapter."""

import json
import shutil
import subprocess
from pathlib import Path
from textwrap import dedent

ROOT = Path(__file__).parents[2]
ADAPTER = ROOT / "src/slurm_dashboard/windows_host/web/static/js/code_editor.js"


def run_node(script: str) -> None:
    node = shutil.which("node") or shutil.which("node.exe")
    if not node:
        raise AssertionError("Node.js runtime not found")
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
    assert result.returncode == 0, f"Node harness failed:\n{result.stdout}\n{result.stderr}"


def test_ace_adapter_coalesces_ordinary_wheel_scroll_and_cleans_it_up() -> None:
    source = ADAPTER.read_text(encoding="utf-8")

    assert 'addEventListener("wheel", wheelListener, {capture: true, passive: false})' in source
    assert "requestAnimationFrame(flushWheelScroll)" in source
    assert "wheelTargetX + deltaX" in source
    assert "wheelTargetY + deltaY" in source
    assert "cancelAnimationFrame(wheelFrame)" in source
    assert 'removeEventListener("wheel", wheelListener, {capture: true})' in source
    assert "unbindWheelScrolling();" in source
    assert "cancelWheelScroll();" in source


def test_ace_refresh_restores_selection_and_relative_scroll_after_content_growth() -> None:
    run_node(
        dedent(
            f"""
            const assert=require('node:assert/strict');
            const adapter=require({json.dumps(str(ADAPTER))});
            let lines=100, selected=null;
            const range={{start:{{row:40,column:2}},end:{{row:40,column:7}}}};
            const host={{nodeType:1,hidden:false,clientWidth:100,clientHeight:100,
                addEventListener(){{}},removeEventListener(){{}},replaceChildren(){{}}}};
            const session={{top:0,left:0,on(){{}},off(){{}},setMode(){{}},setUseWorker(){{}},
                getScrollTop:()=>session.top,getScrollLeft:()=>session.left,
                setScrollTop:v=>session.top=v,setScrollLeft:v=>session.left=v,
                getScreenLength:()=>lines,getScreenWidth:()=>100}};
            const editor={{session,renderer:{{lineHeight:10,characterWidth:10,
                $size:{{scrollerWidth:100,scrollerHeight:100}}}},
                setTheme(){{}},setOptions(){{}},setReadOnly(){{}},resize(){{}},destroy(){{}},
                setValue(){{session.top=0;}},getValue:()=>'',getSelectionRange:()=>range,
                selection:{{isBackwards:()=>true,setRange:(r,b)=>selected={{r,b}}}}}};
            globalThis.ace={{edit:()=>editor}};
            adapter.open({{host,value:'old',focus:false}});
            session.top=450;session.left=30;
            const view=adapter.getViewState();assert.equal(view.maxTop,900);
            lines=200;adapter.setValue('new');adapter.restoreViewState(view);
            assert.equal(session.top,950);assert.equal(session.left,30);
            assert.deepEqual(selected,{{r:range,b:true}});
            lines=5;adapter.restoreViewState(view);assert.equal(session.top,0);
            adapter.close();
            """
        )
    )


def test_ace_adapter_preserves_outer_ctrl_zoom_and_reduced_motion() -> None:
    source = ADAPTER.read_text(encoding="utf-8")

    assert "if (!editor || event.ctrlKey || event.metaKey) return;" in source
    assert 'matchMedia("(prefers-reduced-motion: reduce)")' in source
    assert "event.deltaMode === 1" in source
    assert "event.deltaMode === 2" in source
    assert 'axis === "deltaY"' in source


def test_ace_wheel_scroll_interpolates_and_accumulates_without_double_handling() -> None:
    run_node(
        dedent(
            f"""
            const assert = require("node:assert/strict");
            const adapter = require({json.dumps(str(ADAPTER))});
            const frames = [];
            let aceWheelCalls = 0;
            const listeners = {{}};
            const host = {{
              nodeType: 1, hidden: true, clientWidth: 100, clientHeight: 100,
              contains: () => false, replaceChildren: () => {{ }},
              addEventListener: (name, listener, options) => {{
                listeners[name] = {{listener, options}};
              }},
              removeEventListener: (name, listener) => {{
                if (listeners[name]?.listener === listener) delete listeners[name];
              }}
            }};
            const session = {{
              top: 0, left: 0, on: () => {{ }}, off: () => {{ }}, setUseWorker: () => {{ }},
              setMode: () => {{ }}, getValue: () => "", getSelectedText: () => "",
              getScrollTop: () => session.top, getScrollLeft: () => session.left,
              setScrollTop: value => {{ session.top = value; }},
              setScrollLeft: value => {{ session.left = value; }},
              getScreenLength: () => 100, getScreenWidth: () => 100
            }};
            const fakeEditor = {{
              session, renderer: {{lineHeight: 10, characterWidth: 10,
                $size: {{scrollerHeight: 100, scrollerWidth: 100}}}},
              setTheme: () => {{ }}, setOptions: () => {{ }}, setReadOnly: () => {{ }},
              setFontSize: () => {{ }}, resize: () => {{ }}, focus: () => {{ }},
              setValue: () => {{ }}, getValue: () => "", getSelectedText: () => "",
              getReadOnly: () => false, insert: () => {{ }}, undo: () => {{ }}, redo: () => {{ }},
              destroy: () => {{ }}, on: () => {{ }}, off: () => {{ }}
            }};
            globalThis.requestAnimationFrame = callback => {{
              frames.push(callback); return frames.length;
            }};
            globalThis.cancelAnimationFrame = id => {{ frames[id - 1] = null; }};
            globalThis.matchMedia = () => ({{matches: false}});
            globalThis.ace = {{edit: () => fakeEditor}};
            adapter.open({{host, value: "x"}});
            assert.equal(listeners.wheel.options.capture, true);
            assert.equal(listeners.wheel.options.passive, false);
            const event = {{deltaX: 20, deltaY: 400, deltaMode: 0, ctrlKey: false, metaKey: false,
              preventDefault: () => event.prevented = true,
              stopPropagation: () => event.stopped = true}};
            listeners.wheel.listener(event);
            assert.equal(event.prevented, true);
            assert.equal(event.stopped, true);
            if (!event.stopped) aceWheelCalls += 1;
            assert.equal(aceWheelCalls, 0);
            assert.equal(session.top, 0);
            frames.shift()();
            assert(session.top > 0 && session.top < 900);
            const intermediate = session.top;
            listeners.wheel.listener(event);
            listeners.wheel.listener(event);
            while (frames.length) {{ const frame = frames.shift(); if (frame) frame(); }}
            assert.equal(session.top, 900);
            assert(session.top > intermediate);
            adapter.close();
            assert.equal(listeners.wheel, undefined);
            """
        )
    )


def test_ace_wheel_scroll_cancel_clears_pending_animation() -> None:
    run_node(
        dedent(
            f"""
            const assert = require("node:assert/strict");
            const adapter = require({json.dumps(str(ADAPTER))});
            const frames = [];
            const listeners = {{}};
            const host = {{nodeType: 1, hidden: true, clientWidth: 100, clientHeight: 100,
              contains: () => false, replaceChildren: () => {{ }},
              addEventListener: (n, l) => listeners[n] = l,
              removeEventListener: () => {{ }}}};
            const session = {{top: 0, left: 0, on: () => {{ }}, off: () => {{ }},
              setUseWorker: () => {{ }},
              setMode: () => {{ }}, getValue: () => "", getSelectedText: () => "",
              getScrollTop: () => session.top, getScrollLeft: () => session.left,
              setScrollTop: v => session.top = v, setScrollLeft: v => session.left = v,
              getScreenLength: () => 100, getScreenWidth: () => 100}};
            const editor = {{session, renderer: {{
                $size: {{scrollerHeight: 100, scrollerWidth: 100}},
                lineHeight: 10, characterWidth: 10}},
              setTheme: () => {{ }}, setOptions: () => {{ }}, setReadOnly: () => {{ }},
              setFontSize: () => {{ }}, resize: () => {{ }}, focus: () => {{ }},
              setValue: () => {{ }}, getValue: () => "", getSelectedText: () => "",
              getReadOnly: () => false, insert: () => {{ }}, undo: () => {{ }},
              redo: () => {{ }}, destroy: () => {{ }}}};
            globalThis.requestAnimationFrame = callback => {{
              frames.push(callback); return frames.length;
            }};
            globalThis.cancelAnimationFrame = id => frames[id - 1] = null;
            globalThis.matchMedia = () => ({{matches: false}});
            globalThis.ace = {{edit: () => editor}};
            adapter.open({{host, value: "x"}});
            const event = {{deltaX: 0, deltaY: 100, deltaMode: 0, ctrlKey: false, metaKey: false,
              preventDefault: () => {{ }}, stopPropagation: () => {{ }}}};
            listeners.wheel(event);
            adapter.open({{host, value: "y"}});
            assert.equal(frames[0], null);
            adapter.close();
            """
        )
    )
