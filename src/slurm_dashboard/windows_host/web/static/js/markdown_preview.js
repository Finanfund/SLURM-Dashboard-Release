(function(root, factory) {
    var api = factory(root);
    if (typeof module === "object" && module.exports) module.exports = api;
    if (root && root.document) root.DashboardMarkdown = api;
})(typeof window !== "undefined" ? window : globalThis, function(root) {
    "use strict";

    var ASSETS = {
        markdown: "/static/vendor/markdown-it/14.3.0/markdown-it.min.js",
        purify: "/static/vendor/dompurify/3.4.7/purify.min.js",
        katex: "/static/vendor/katex/0.17.0/katex.min.js",
        katexCss: "/static/vendor/katex/0.17.0/katex.min.css"
    };
    var dependencyPromise = null;
    var parser = null;
    var previewContainers = new WeakSet();
    var MATH_DELIMITERS = [
        {left: "$$", right: "$$", display: true},
        {left: "\\[", right: "\\]", display: true},
        {left: "\\(", right: "\\)", display: false},
        {left: "$", right: "$", display: false}
    ];
    ["equation", "equation*", "align", "align*", "alignat", "alignat*",
        "aligned", "alignedat", "gather", "gather*", "gathered", "CD"].forEach(function(name) {
        MATH_DELIMITERS.push({left: "\\begin{" + name + "}",
            right: "\\end{" + name + "}", display: true, environment: true});
    });

    function decodeUrlPart(value) {
        try {
            return decodeURIComponent(value);
        } catch (error) {
            return value;
        }
    }

    function normalizeLocalPath(value) {
        var normalized = String(value || "").replace(/\\/g, "/");
        var driveMatch = normalized.match(/^\/?([a-z]):(?:\/|$)/i);
        var drive = driveMatch ? driveMatch[1].toUpperCase() + ":" : "";
        if (driveMatch) normalized = normalized.slice(driveMatch[0].length);
        var parts = normalized.split("/");
        var result = [];
        parts.forEach(function(part) {
            if (!part || part === ".") return;
            if (part === "..") {
                if (result.length) result.pop();
                return;
            }
            result.push(part);
        });
        return (drive ? drive + "/" : "/") + result.join("/");
    }

    function resolveResource(raw, documentPath) {
        var value = String(raw || "").trim();
        if (!value) return {kind: "unsafe"};
        if (value.charAt(0) === "#") {
            return {kind: "anchor", hash: decodeUrlPart(value.slice(1))};
        }
        if (/^https?:\/\//i.test(value)) return {kind: "external", url: value};
        if (/^\/\//.test(value)) return {kind: "external", url: value};
        var windowsAbsolute = /^[a-z]:[\\/]/i.test(value);
        if (!windowsAbsolute && /^[a-z][a-z0-9+.-]*:/i.test(value)) return {kind: "unsafe"};

        var hashIndex = value.indexOf("#");
        var hash = hashIndex >= 0 ? decodeUrlPart(value.slice(hashIndex + 1)) : "";
        var pathPart = hashIndex >= 0 ? value.slice(0, hashIndex) : value;
        var queryIndex = pathPart.indexOf("?");
        if (queryIndex >= 0) pathPart = pathPart.slice(0, queryIndex);
        pathPart = decodeUrlPart(pathPart).replace(/\\/g, "/");
        if (!pathPart) return {kind: "anchor", hash: hash};

        var base = String(documentPath || "/").replace(/\\/g, "/");
        var slash = base.lastIndexOf("/");
        var directory = slash >= 0 ? base.slice(0, slash + 1) : "/";
        var absolute = windowsAbsolute || pathPart.charAt(0) === "/" ? pathPart : directory + pathPart;
        return {kind: "local", path: normalizeLocalPath(absolute), hash: hash};
    }

    function loadScript(src, ready) {
        if (ready()) return Promise.resolve();
        return new Promise(function(resolve, reject) {
            var existing = root.document.querySelector('script[data-markdown-src="' + src + '"]');
            if (existing) {
                existing.addEventListener("load", function() { ready() ? resolve() : reject(new Error("Dependency unavailable: " + src)); }, {once: true});
                existing.addEventListener("error", function() { reject(new Error("Dependency failed: " + src)); }, {once: true});
                return;
            }
            var script = root.document.createElement("script");
            script.src = src;
            script.async = true;
            script.dataset.markdownSrc = src;
            script.onload = function() { ready() ? resolve() : reject(new Error("Dependency unavailable: " + src)); };
            script.onerror = function() { reject(new Error("Dependency failed: " + src)); };
            root.document.head.appendChild(script);
        });
    }

    function loadStyle(href) {
        if (root.document.querySelector('link[data-markdown-href="' + href + '"]')) return Promise.resolve();
        return new Promise(function(resolve, reject) {
            var link = root.document.createElement("link");
            link.rel = "stylesheet";
            link.href = href;
            link.dataset.markdownHref = href;
            link.onload = resolve;
            link.onerror = function() { reject(new Error("Stylesheet failed: " + href)); };
            root.document.head.appendChild(link);
        });
    }

    function ensureDependencies() {
        if (!root || !root.document) return Promise.reject(new Error("Markdown preview requires a browser"));
        if (dependencyPromise) return dependencyPromise;
        dependencyPromise = loadStyle(ASSETS.katexCss)
            .then(function() { return loadScript(ASSETS.markdown, function() { return typeof root.markdownit === "function"; }); })
            .then(function() { return loadScript(ASSETS.purify, function() { return !!root.DOMPurify; }); })
            .then(function() { return loadScript(ASSETS.katex, function() { return !!root.katex; }); })
            .catch(function(error) {
                dependencyPromise = null;
                throw error;
            });
        return dependencyPromise;
    }

    function isEscaped(source, index) {
        var slashes = 0;
        for (var cursor = index - 1; cursor >= 0 && source.charAt(cursor) === "\\"; cursor -= 1) {
            slashes += 1;
        }
        return slashes % 2 === 1;
    }

    function closingDelimiterIndex(source, delimiter, from) {
        var braces = 0;
        var environments = 0;
        var cursor = from;
        while (cursor < source.length) {
            if (braces === 0 && source.slice(cursor, cursor + delimiter.right.length) === delimiter.right) {
                if (!environments) return cursor;
                environments -= 1;
                cursor += delimiter.right.length;
                continue;
            }
            if (delimiter.environment &&
                    source.slice(cursor, cursor + delimiter.left.length) === delimiter.left) {
                environments += 1;
                cursor += delimiter.left.length;
                continue;
            }
            var character = source.charAt(cursor);
            if (character === "%") {
                var newline = source.indexOf("\n", cursor + 1);
                if (newline < 0) return -1;
                cursor = newline;
            } else if (character === "\\") cursor += 1;
            else if (character === "{") braces += 1;
            else if (character === "}") braces = Math.max(0, braces - 1);
            cursor += 1;
        }
        return -1;
    }

    function mathDelimiterAt(source, start) {
        if (isEscaped(source, start)) return null;
        for (var index = 0; index < MATH_DELIMITERS.length; index += 1) {
            var candidate = MATH_DELIMITERS[index];
            if (source.slice(start, start + candidate.left.length) === candidate.left) return candidate;
        }
        return null;
    }

    function installMathPreservationRule(markdownParser) {
        markdownParser.inline.ruler.before("escape", "dashboard_math", function(state, silent) {
            var source = state.src;
            var start = state.pos;
            var delimiter = mathDelimiterAt(source, start);
            if (!delimiter) return false;

            var contentStart = start + delimiter.left.length;
            var close = closingDelimiterIndex(source, delimiter, contentStart);
            if (close < 0 || close === contentStart) return false;
            if (!silent) {
                var token = state.push("dashboard_math", "", 0);
                token.content = source.slice(start, close + delimiter.right.length);
            }
            state.pos = close + delimiter.right.length;
            return true;
        });
        // Preserve display math before Markdown splits paragraphs or consumes LaTeX escapes.
        markdownParser.block.ruler.before("fence", "dashboard_math_block", function(state, startLine, endLine, silent) {
            if (state.sCount[startLine] - state.blkIndent >= 4) return false;
            var start = state.bMarks[startLine] + state.tShift[startLine];
            var delimiter = mathDelimiterAt(state.src, start);
            if (!delimiter || !delimiter.display) return false;
            for (var line = startLine; line < endLine; line += 1) {
                if (line > startLine && state.sCount[line] < state.blkIndent && !state.isEmpty(line)) break;
                var lineText = state.src.slice(state.bMarks[line] + state.tShift[line], state.eMarks[line]);
                if (lineText.indexOf(delimiter.right) < 0) continue;
                var content = state.getLines(startLine, line + 1, state.blkIndent, false).trim();
                var close = closingDelimiterIndex(content, delimiter, delimiter.left.length);
                if (close < 0) continue;
                var end = close + delimiter.right.length;
                if (content.slice(end).trim()) return false;
                if (!silent) {
                    var token = state.push("dashboard_math", "", 0);
                    token.block = true;
                    token.content = content.slice(0, end);
                    token.map = [startLine, line + 1];
                    state.line = line + 1;
                }
                return true;
            }
            return false;
        }, {alt: ["paragraph", "reference", "blockquote", "list"]});
        markdownParser.renderer.rules.dashboard_math = function(tokens, index) {
            var token = tokens[index];
            var tag = token.block ? "div" : "span";
            return '<' + tag + ' class="markdown-math">' +
                markdownParser.utils.escapeHtml(token.content) + '</' + tag + '>' + (token.block ? "\n" : "");
        };
        return markdownParser;
    }

    function installCjkEmphasisRule(markdownParser) {
        // Keep markdown-it's delimiter balancing/nesting; only relax punctuation beside CJK text.
        var cjkBefore = /[\p{Script=Han}\p{Script=Hiragana}\p{Script=Katakana}\p{Script=Hangul}]$/u;
        var cjkAfter = /^[\p{Script=Han}\p{Script=Hiragana}\p{Script=Katakana}\p{Script=Hangul}]/u;
        markdownParser.inline.ruler.before("emphasis", "dashboard_cjk_emphasis", function(state) {
            if (state._dashboardCjkDelimiters) return false;
            state._dashboardCjkDelimiters = true;
            var scan = state.scanDelims;
            state.scanDelims = function(start, canSplitWord) {
                var result = scan.call(this, start, canSplitWord);
                if (this.src.charAt(start) !== "*" || result.length < 2) return result;
                var end = start + result.length;
                var before = this.src.slice(Math.max(0, start - 2), start);
                var after = this.src.slice(end, end + 2);
                if (cjkAfter.test(after) && markdownParser.utils.isPunctChar(before.slice(-1))) {
                    result.can_close = true;
                }
                if (cjkBefore.test(before) && markdownParser.utils.isPunctChar(after.charAt(0))) {
                    result.can_open = true;
                }
                return result;
            };
            return false;
        });
        return markdownParser;
    }

    function installAnchorRule(markdownParser) {
        // Recognize only empty, quoted id/name anchors; other raw HTML stays disabled.
        var anchorPattern = /^<a[ \t]+(?:id|name)[ \t]*=[ \t]*(?:"([^"<>\r\n]+)"|'([^'<>\r\n]+)')[ \t]*>[ \t]*<\/a[ \t]*>/i;
        function pushAnchor(state, match, block) {
            var token = state.push("dashboard_anchor", "", 0);
            token.content = markdownParser.utils.unescapeAll(match[1] || match[2]);
            token.block = block;
            return token;
        }
        markdownParser.inline.ruler.before("escape", "dashboard_anchor", function(state, silent) {
            var match = anchorPattern.exec(state.src.slice(state.pos));
            if (!match) return false;
            if (!silent) pushAnchor(state, match, false);
            state.pos += match[0].length;
            return true;
        });
        markdownParser.block.ruler.before("fence", "dashboard_anchor_block", function(state, startLine, endLine, silent) {
            if (state.sCount[startLine] - state.blkIndent >= 4) return false;
            var source = state.src.slice(state.bMarks[startLine] + state.tShift[startLine], state.eMarks[startLine]);
            var match = anchorPattern.exec(source);
            if (!match || source.slice(match[0].length).trim()) return false;
            if (!silent) {
                var token = pushAnchor(state, match, true);
                token.map = [startLine, startLine + 1];
                state.line = startLine + 1;
            }
            return true;
        }, {alt: ["paragraph", "reference", "blockquote", "list"]});
        markdownParser.renderer.rules.dashboard_anchor = function(tokens, index) {
            var token = tokens[index];
            var tag = token.block ? "div" : "span";
            return '<' + tag + ' id="' + markdownParser.utils.escapeHtml(token.content) +
                '"></' + tag + '>' + (token.block ? "\n" : "");
        };
        return markdownParser;
    }

    function previewContaining(node) {
        var element = node && (node.nodeType === 1 ? node : node.parentElement);
        while (element) {
            if (previewContainers.has(element)) return element;
            element = element.parentElement;
        }
        return null;
    }

    function closestMath(node) {
        var element = node && (node.nodeType === 1 ? node : node.parentElement);
        return element && (element.closest(".markdown-math") ||
            element.closest(".katex-display") || element.closest(".katex"));
    }

    function clipboardText(node) {
        if (node.nodeType === 3) return node.textContent;
        if (node.nodeName === "BR") return "\n";
        var tableStructure = /^(TABLE|THEAD|TBODY|TFOOT|TR)$/.test(node.nodeName);
        var text = Array.prototype.map.call(node.childNodes, function(child) {
            if (tableStructure && child.nodeType === 3 && !child.textContent.trim()) return "";
            return clipboardText(child);
        }).join("");
        if (/^(P|DIV|H[1-6]|LI|PRE|BLOCKQUOTE|TR)$/.test(node.nodeName) && !text.endsWith("\n")) {
            text += "\n";
        }
        if (/^(TD|TH)$/.test(node.nodeName) && node.nextElementSibling) text += "\t";
        return text;
    }

    // Adapted from KaTeX 0.17.0 contrib/copy-tex (MIT; see vendor/THIRD_PARTY_LICENSES.md).
    // Expand math on a cloned range, preserving both the live selection and original delimiters.
    function copyMarkdownSelection(event) {
        if (event.defaultPrevented || !event.clipboardData) return;
        var selection = root.getSelection();
        if (!selection || selection.isCollapsed || selection.rangeCount !== 1) return;
        var range = selection.getRangeAt(0).cloneRange();
        var container = previewContaining(range.startContainer);
        if (!container || previewContaining(range.endContainer) !== container) return;
        var startMath = closestMath(range.startContainer);
        var endMath = closestMath(range.endContainer);
        if (startMath && container.contains(startMath)) range.setStartBefore(startMath);
        if (endMath && container.contains(endMath)) range.setEndAfter(endMath);
        var fragment = range.cloneContents();
        var replaced = false;
        fragment.querySelectorAll(".markdown-math, .katex").forEach(function(math) {
            // An outer source wrapper replaces its entire rendered subtree once.
            if (!fragment.contains(math)) return;
            var source = math.getAttribute("data-markdown-math-source");
            var replacement = math;
            if (source === null) {
                var annotation = math.querySelector('annotation[encoding="application/x-tex"]');
                if (!annotation) return;
                var display = math.closest(".katex-display");
                var delimiter = display ? "$$" : "$";
                source = delimiter + annotation.textContent + delimiter;
                if (display && fragment.contains(display)) replacement = display;
            }
            replacement.replaceWith(root.document.createTextNode(source));
            replaced = true;
        });
        if (!replaced) return; // Leave ordinary text/code copying to the browser.
        var html = root.document.createElement("div");
        html.appendChild(fragment);
        // Rich-text destinations must receive the source too, without duplicate KaTeX glyphs.
        event.clipboardData.setData("text/html", html.innerHTML);
        event.clipboardData.setData("text/plain",
            Array.prototype.map.call(html.childNodes, clipboardText).join(""));
        event.preventDefault();
    }

    if (root && root.document) root.document.addEventListener("copy", copyMarkdownSelection);

    function getParser() {
        if (!parser) {
            parser = installAnchorRule(installCjkEmphasisRule(installMathPreservationRule(root.markdownit({
                html: false,
                linkify: true,
                typographer: false,
                breaks: false
            }))));
        }
        return parser;
    }

    function headingSlug(text, counts) {
        var value = String(text || "").trim().toLowerCase();
        if (value.normalize) value = value.normalize("NFKC");
        value = value.replace(/[^a-z0-9_\-\u00c0-\uffff\s]/g, "").replace(/\s+/g, "-").replace(/-+/g, "-");
        value = value.replace(/^-|-$/g, "") || "section";
        var seen = counts[value] || 0;
        counts[value] = seen + 1;
        return seen ? value + "-" + seen : value;
    }

    function findPreviewAnchor(container, id) {
        var nodes = container.querySelectorAll("[id]");
        for (var index = 0; index < nodes.length; index += 1) {
            if (nodes[index].id === id) return nodes[index];
        }
        return null;
    }

    function rewriteContent(fragment, container, options) {
        var headings = {};
        fragment.querySelectorAll("h1,h2,h3,h4,h5,h6").forEach(function(heading) {
            heading.id = headingSlug(heading.textContent, headings);
        });
        fragment.querySelectorAll("a[href]").forEach(function(link) {
            var resolved = resolveResource(link.getAttribute("href"), options.documentPath);
            if (resolved.kind === "external") {
                link.href = resolved.url;
                link.target = "_blank";
                link.rel = "noopener noreferrer";
            } else if (resolved.kind === "anchor") {
                link.href = "#" + encodeURIComponent(resolved.hash);
                link.dataset.markdownAnchor = resolved.hash;
            } else if (resolved.kind === "local") {
                link.href = "#";
                link.dataset.markdownPath = resolved.path;
                link.dataset.markdownHash = resolved.hash;
            } else {
                link.removeAttribute("href");
            }
        });
        fragment.querySelectorAll("img[src]").forEach(function(image) {
            var resolved = resolveResource(image.getAttribute("src"), options.documentPath);
            image.loading = options.eagerImages ? "eager" : "lazy";
            image.decoding = "async";
            if (resolved.kind === "external") {
                image.src = resolved.url;
                image.referrerPolicy = "no-referrer";
            } else if (resolved.kind === "local") {
                image.src = options.assetUrl(resolved.path, options.target);
            } else {
                image.removeAttribute("src");
                image.classList.add("markdown-image-failed");
            }
            image.addEventListener("error", function() {
                image.classList.add("markdown-image-failed");
                image.title = image.alt ? "Image failed: " + image.alt : "Image failed";
            }, {once: true});
        });

        if (container._dashboardMarkdownClickHandler) {
            container.removeEventListener("click", container._dashboardMarkdownClickHandler);
        }
        container._dashboardMarkdownClickHandler = function(event) {
            var link = event.target.closest ? event.target.closest("a") : null;
            if (!link || !container.contains(link)) return;
            if (link.dataset.markdownAnchor !== undefined) {
                event.preventDefault();
                var anchor = link.dataset.markdownAnchor;
                if (typeof options.openAnchor === "function") options.openAnchor(anchor);
                else {
                    var target = findPreviewAnchor(container, anchor);
                    if (target) target.scrollIntoView({block: "start"});
                }
            } else if (link.dataset.markdownPath) {
                event.preventDefault();
                options.openLocal(link.dataset.markdownPath, link.dataset.markdownHash || "");
            }
        };
        container.addEventListener("click", container._dashboardMarkdownClickHandler);
    }

    function render(container, markdown, options) {
        options = options || {};
        if (!container) return Promise.reject(new Error("Markdown preview container is missing"));
        if (typeof options.assetUrl !== "function" || typeof options.openLocal !== "function") {
            return Promise.reject(new Error("Markdown preview callbacks are missing"));
        }
        return ensureDependencies().then(function() {
            if (typeof options.isCurrent === "function" && !options.isCurrent()) return false;
            var rendered = getParser().render(String(markdown || ""));
            var clean = root.DOMPurify.sanitize(rendered, {
                FORBID_TAGS: ["script", "style", "iframe", "object", "embed", "form", "input", "button", "textarea", "select", "option"],
                FORBID_ATTR: ["style"],
                ALLOW_DATA_ATTR: false
            });
            var template = root.document.createElement("template");
            template.innerHTML = clean;
            rewriteContent(template.content, container, options);
            template.content.querySelectorAll(".markdown-math").forEach(function(math) {
                // Set after sanitizing; user-supplied HTML/data attributes remain disabled.
                math.dataset.markdownMathSource = math.textContent;
            });
            container.replaceChildren(template.content);
            previewContainers.add(container);
            var highlight = root.DashboardCodeHighlight && root.DashboardCodeHighlight.highlightBlocks ?
                root.DashboardCodeHighlight.highlightBlocks(container) : Promise.resolve();
            return highlight.then(function() {
                if (typeof options.isCurrent === "function" && !options.isCurrent()) return false;
                var macros = {};
                container.querySelectorAll(".markdown-math").forEach(function(math) {
                    var source = math.dataset.markdownMathSource;
                    var delimiter = mathDelimiterAt(source, 0);
                    var tex = delimiter.environment ? source :
                        source.slice(delimiter.left.length, -delimiter.right.length);
                    root.katex.render(tex, math, {
                        displayMode: delimiter.display,
                        throwOnError: false,
                        trust: false,
                        maxExpand: 1000,
                        strict: "ignore",
                        macros: macros
                    });
                });
                return true;
            });
        });
    }

    return {
        ensureDependencies: ensureDependencies,
        installCjkEmphasisRule: installCjkEmphasisRule,
        installMathPreservationRule: installMathPreservationRule,
        render: render,
        resolveResource: resolveResource
    };
});
