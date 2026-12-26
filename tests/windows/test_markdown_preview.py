"""Executable path-resolution and real-DOM clipboard checks for Markdown previews."""

# CJK punctuation is intentional regression input.
# ruff: noqa: RUF001

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path
from textwrap import dedent

import pytest

from slurm_dashboard.windows_host.markdown import _discover_playwright_browser_path

ROOT = Path(__file__).parents[2]
MARKDOWN_JS = json.dumps(
    str(ROOT / "src/slurm_dashboard/windows_host/web/static/js/markdown_preview.js")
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


def test_windows_markdown_resources_preserve_drive_paths() -> None:
    run_node(
        dedent(
            f"""
            const assert = require("node:assert/strict");
            const api = require({MARKDOWN_JS});
            const documentPath =
              "C:/Users/ExampleUser/Documents/report folder/REPORT.md";

            assert.deepEqual(
              api.resolveResource("figures/result image.png", documentPath),
              {{
                kind: "local",
                path: "C:/Users/ExampleUser/Documents/report folder/figures/result image.png",
                hash: ""
              }}
            );
            assert.deepEqual(
              api.resolveResource("C:\\\\Users\\\\ExampleUser\\\\Pictures\\\\plot.png", documentPath),
              {{
                kind: "local",
                path: "C:/Users/ExampleUser/Pictures/plot.png",
                hash: ""
              }}
            );
            assert.deepEqual(
              api.resolveResource("../figures/%E7%BB%93%E6%9E%9C.png", documentPath),
              {{
                kind: "local",
                path: "C:/Users/ExampleUser/Documents/figures/结果.png",
                hash: ""
              }}
            );
            assert.equal(api.resolveResource("file:///C:/secret.png", documentPath).kind, "unsafe");
            """
        )
    )


@pytest.fixture(scope="module")
def dom_browser():
    """Use the existing bundled browser as a DOM engine; never install/download one."""
    browser_root = _discover_playwright_browser_path()
    if browser_root is None:
        pytest.skip("The project Playwright Chromium bundle is required for DOM tests")
    browser_exe = next(browser_root.glob("chromium-*/chrome-win*/chrome.exe"), None)
    if browser_exe is None:
        pytest.skip("The project Chromium executable is unavailable")
    from playwright.sync_api import sync_playwright

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=True, executable_path=str(browser_exe))
        yield browser
        browser.close()


@pytest.fixture
def markdown_dom(dom_browser):
    page = dom_browser.new_page()
    static = ROOT / "src/slurm_dashboard/windows_host/web/static"
    page.set_content(
        '<!doctype html><link data-markdown-href="/static/vendor/katex/0.17.0/katex.min.css">'
        '<article id="preview"></article><p id="outside">outside</p><textarea></textarea>'
    )
    for asset in (
        "vendor/markdown-it/14.3.0/markdown-it.min.js",
        "vendor/dompurify/3.4.7/purify.min.js",
        "vendor/katex/0.17.0/katex.min.js",
        "js/markdown_preview.js",
    ):
        page.add_script_tag(path=str(static / asset))
    page.evaluate("""() => {
        window.renderPreview = source => DashboardMarkdown.render(
            document.getElementById('preview'), source,
            {documentPath:'/report.md', assetUrl:p=>p, openLocal:()=>{}});
        window.copyRange = range => {
            const selection = getSelection();
            selection.removeAllRanges(); selection.addRange(range);
            const before = [selection.anchorNode, selection.anchorOffset,
                selection.focusNode, selection.focusOffset];
            const data = {};
            const event = new Event('copy', {bubbles:true, cancelable:true});
            Object.defineProperty(event, 'clipboardData', {value:{
                setData:(type,value)=>{ data[type] = value; }
            }});
            document.dispatchEvent(event);
            return {data, prevented:event.defaultPrevented,
                selectionUnchanged:before.every((v,i)=>v === [selection.anchorNode,
                    selection.anchorOffset, selection.focusNode, selection.focusOffset][i])};
        };
    }""")
    yield page
    page.close()


def test_local_image_url_keeps_volume_without_target_query(markdown_dom) -> None:
    app = (ROOT / "src/slurm_dashboard/windows_host/web/static/js/app.js").read_text("utf-8")
    for name in ("fileApiUrl", "filePreviewUrl"):
        start = app.index(f"function {name}(")
        markdown_dom.add_script_tag(content=app[start : app.index("\n}", start) + 2])
    result = markdown_dom.evaluate("""async () => {
        const article = document.getElementById("preview");
        await DashboardMarkdown.render(article, "![board](assets/a%26b.jpg)", {
            target: "local:F", documentPath: "F:/示例资料/示例课程/讲义.md",
            assetUrl: filePreviewUrl, openLocal: () => {}
        });
        const image = new URL(article.querySelector("img").getAttribute("src"), "http://localhost");
        return [image.pathname, [...image.searchParams], filePreviewUrl("/a.jpg", "mgmt")];
    }""")
    assert result == [
        "/api/local-preview/F",
        [["path", "F:/示例资料/示例课程/assets/a&b.jpg"]],
        "/api/file-preview?path=%2Fa.jpg&target=mgmt",
    ]


@pytest.mark.parametrize(
    "source",
    [r"$E = mc^2$", r"\(\frac{x_1}{y} + \alpha\)",
     "$$\n\\begin{aligned}a&=b\\\\\nc&=d\\end{aligned}\n$$",
     r"\[x < y \text{ and } z > 0\]", r"$\unknowncommand{x}$",
     "\\[\n\\frac{x_1}{y}\n\n+z^2\n\\]",
     "\\[\nx % \\] inside a TeX comment\n+y\n\\]",
     r"\begin{equation*}E=mc^2\end{equation*}",
     r"\begin{align}a&=b\\c&=d\end{align}",
     r"\begin{aligned}x_1&=y\\x_2&=z\end{aligned}",
     r"\begin{alignat}{2}a&=b&c&=d\end{alignat}"],
)
def test_formula_copy_keeps_original_source_and_selection(markdown_dom, source: str) -> None:
    page = markdown_dom
    page.evaluate("source => renderPreview(source)", source)
    if "unknowncommand" not in source:
        assert page.locator(".katex").count() == 1, page.locator("#preview").inner_html()
    result = page.evaluate("""() => {
        const math = document.querySelector('.markdown-math');
        const walker = document.createTreeWalker(math.querySelector('.katex-html') || math,
            NodeFilter.SHOW_TEXT);
        const text = walker.nextNode();
        const range = document.createRange();
        range.setStart(text, 0); range.setEnd(text, Math.min(1, text.length));
        return copyRange(range);
    }""")
    assert result["prevented"]
    assert result["selectionUnchanged"]
    assert result["data"]["text/plain"] == source
    html_source = page.evaluate(
        "html => {const d=document.createElement('div'); d.innerHTML=html; return d.textContent;}",
        result["data"]["text/html"],
    )
    assert html_source == source
    assert "katex" not in result["data"]["text/html"]


def test_mixed_copy_keeps_paragraphs_tables_code_and_each_formula(markdown_dom) -> None:
    page = markdown_dom
    page.evaluate("source => renderPreview(source)",
        "Before $x_1$ after.\n\nSecond \\(y^2\\) end.\n\n"
        "| A | B |\n|---|---|\n| $z$ | `literal $code$` |\n\n"
        "```text\ncode $not_math$\n\nlast line\n```")
    result = page.evaluate("""() => {
        const range=document.createRange();
        range.selectNodeContents(document.getElementById('preview'));
        return copyRange(range);
    }""")
    copied = result["data"]["text/plain"]
    assert "Before $x_1$ after." in copied
    assert "Second \\(y^2\\) end." in copied
    assert "after.\n" in copied
    assert "A\tB" in copied
    assert "$z$\tliteral $code$" in copied
    assert "code $not_math$\n\nlast line" in copied
    assert result["selectionUnchanged"]


def test_copy_without_math_outside_preview_or_collapsed_is_native(markdown_dom) -> None:
    page = markdown_dom
    page.evaluate("() => renderPreview('ordinary **text** and `literal $code$`')")
    for selector, collapsed in [("#preview", False), ("#outside", False), ("#preview", True)]:
        result = page.evaluate("""({selector,collapsed}) => {
            const range=document.createRange();
            range.selectNodeContents(document.querySelector(selector));
            if(collapsed) range.collapse(true);
            return copyRange(range);
        }""", {"selector": selector, "collapsed": collapsed})
        assert not result["prevented"]
        assert result["data"] == {}


def test_partial_mixed_selection_and_rerender_do_not_duplicate_copy(markdown_dom) -> None:
    page = markdown_dom
    page.evaluate("() => renderPreview('old $old$')")
    page.evaluate("source => renderPreview(source)", r"Before \(x_1\) middle $y^2$ after")
    assert page.locator(".katex").count() == 2, page.locator("#preview").inner_html()
    result = page.evaluate("""() => {
        const math=document.querySelector('.markdown-math .katex-html');
        const first=document.createTreeWalker(math,NodeFilter.SHOW_TEXT).nextNode();
        const last=document.querySelector('#preview p').lastChild;
        const range=document.createRange(); range.setStart(first,0); range.setEnd(last,6);
        return copyRange(range);
    }""")
    assert result["data"]["text/plain"] == r"\(x_1\) middle $y^2$ after"
    assert result["selectionUnchanged"]


def test_math_source_cannot_inject_html_or_unsafe_attributes(markdown_dom) -> None:
    page = markdown_dom
    source = '$x \\text{</span><img src=x onerror=alert(1)>}$'
    page.evaluate("source => renderPreview(source)", source)
    assert page.locator("#preview img, #preview script, #preview [onerror]").count() == 0
    assert page.locator(".markdown-math").get_attribute("data-markdown-math-source") == source


def test_cjk_strong_punctuation_uses_native_nesting_and_math(markdown_dom) -> None:
    page = markdown_dom
    page.evaluate("source => renderPreview(source)",
        "**与 Pan 原文统一的记号：**共振角用 $Q$。\n\n"
        "**导数记号统一约定：**全文所有导数。\n\n"
        "正文**“记号”**后文。\n\n"
        r"**公式 \(Q_1\)：**共振角与 *嵌套强调*。")
    assert page.locator("#preview strong").all_text_contents()[:3] == [
        "与 Pan 原文统一的记号：", "导数记号统一约定：", "“记号”"]
    assert page.locator("#preview strong").count() == 4
    assert page.locator("#preview em").inner_text() == "嵌套强调"
    assert page.locator("#preview .katex").count() == 2
    assert "**" not in page.locator("#preview").inner_text()


def test_code_escapes_and_english_emphasis_keep_their_boundaries(markdown_dom) -> None:
    page = markdown_dom
    page.evaluate("source => renderPreview(source)",
        "`**中文：**正文 \\(x\\)`\n\n"
        "```latex\n**中文：**正文\n\\begin{align}a&=b\\end{align}\n```\n\n"
        "\\*\\*中文：\\*\\*正文\n\n"
        "\\$literal\\$ and \\\\[literal\\\\]\n\n"
        "**normal bold** and *normal italic*. **English:**Next")
    assert page.locator("#preview .katex, #preview .markdown-math").count() == 0
    assert page.locator("#preview strong").all_text_contents() == ["normal bold"]
    assert page.locator("#preview em").inner_text() == "normal italic"
    assert page.locator("#preview pre code").inner_text() == (
        "**中文：**正文\n\\begin{align}a&=b\\end{align}\n")
    assert "**English:**Next" in page.locator("#preview").inner_text()
    assert "**中文：**正文" in page.locator("#preview").inner_text()


def test_display_blocks_keep_lists_quotes_paragraphs_and_shared_macros(markdown_dom) -> None:
    page = markdown_dom
    page.evaluate("source => renderPreview(source)",
        "前文\n\\[\nx_1=y\n\\]\n后文\n\n"
        "> \\[\n> x=y\n> \\]\n\n"
        "- \\[\n  x=y\n\n  +z\n  \\]\n\n"
        "$\\gdef\\shared{Q}$ 然后 \\(\\shared_1\\)")
    assert page.locator("#preview .katex").count() == 5
    assert page.locator("#preview .katex-error").count() == 0
    assert page.locator("#preview blockquote .markdown-math").count() == 1
    assert page.locator("#preview li .markdown-math").count() == 1
    assert "前文" in page.locator("#preview p").all_text_contents()
    assert "后文" in page.locator("#preview p").all_text_contents()


def test_empty_equation_anchors_render_and_references_scroll(markdown_dom) -> None:
    page = markdown_dom
    page.evaluate("source => renderPreview(source)",
        '[式（A1）](#eq-teaching-resonance) 和 [中文公式](#%E5%85%AC%E5%BC%8F%3AA2)\n\n'
        + '\n\n'.join('占位段落 ' + str(i) for i in range(40)) + '\n\n'
        '<a id="eq-teaching-resonance"></a>\n'
        r'\[ Q(u)=\frac{u^2}{2}\tag{A1} \]' + '\n\n'
        "<a name='公式:A2'></a>\n\n" + r'$$x=y\tag{A2}$$' + '\n\n'
        + '\n\n'.join('后文段落 ' + str(i) for i in range(30)))
    assert page.locator('#preview [id="eq-teaching-resonance"]').count() == 1
    assert page.locator('#preview [id="公式:A2"]').count() == 1
    assert '<a id=' not in page.locator('#preview').inner_text()
    assert '<a name=' not in page.locator('#preview').inner_text()
    assert page.locator('#preview .katex').count() == 2
    assert page.locator('#preview .katex-error').count() == 0
    page.locator('a[data-markdown-anchor="eq-teaching-resonance"]').click()
    assert abs(page.locator('[id="eq-teaching-resonance"]').evaluate(
        'el => el.getBoundingClientRect().top')) < 1
    assert page.evaluate('location.hash') == ''
    page.locator('a[data-markdown-anchor="公式:A2"]').click()
    assert abs(page.evaluate("document.getElementById('公式:A2').getBoundingClientRect().top")) < 1


def test_anchor_support_preserves_code_and_does_not_enable_html(markdown_dom) -> None:
    page = markdown_dom
    page.evaluate("source => renderPreview(source)",
        '`<a id="inline-code"></a>`\n\n'
        '```html\n<a id="fenced-code"></a>\n```\n\n'
        '    <a id="indented-code"></a>\n\n'
        r'\<a id="escaped"></a>' + '\n\n'
        '<a id="bad" onclick="alert(1)"></a>\n\n'
        '<a id="nonempty">text</a>\n\n'
        '<script>alert(1)</script><img src=x onerror=alert(1)>\n\n'
        '> <a id="quoted"></a>\n> \\[x=y\\]\n\n'
        '- <a id="listed"></a>\n  \\[x=y\\]\n\n'
        'text <a id="inline"></a> after')
    unsafe = '#preview [onclick], #preview [onerror], #preview script, #preview img'
    assert page.locator(unsafe).count() == 0
    for anchor in ('inline-code', 'fenced-code', 'indented-code', 'escaped', 'bad', 'nonempty'):
        assert page.locator(f'#preview [id="{anchor}"]').count() == 0
    assert page.locator('#preview blockquote [id="quoted"]').count() == 1
    assert page.locator('#preview li [id="listed"]').count() == 1
    assert page.locator('#preview span[id="inline"]').count() == 1
    assert page.locator('#preview pre code').all_text_contents() == [
        '<a id="fenced-code"></a>\n', '<a id="indented-code"></a>\n']


def test_equation_reference_calls_host_navigation_without_native_hash_change(markdown_dom) -> None:
    page = markdown_dom
    page.evaluate("""() => DashboardMarkdown.render(document.getElementById('preview'),
        '[式 (1)](#eq-one)\\n\\n<a id="eq-one"></a>\\n\\n$$x=y$$', {
            documentPath:'/report.md', assetUrl:p=>p, openLocal:()=>{},
            openAnchor:anchor => { window.anchorCalls = (window.anchorCalls || []).concat(anchor); }
        })""")
    page.locator('a[data-markdown-anchor="eq-one"]').click()
    assert page.evaluate('window.anchorCalls') == ['eq-one']
    assert page.evaluate('location.hash') == ''
