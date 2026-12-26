(function(root, factory) {
    var api = factory(root);
    if (typeof module === "object" && module.exports) module.exports = api;
    if (root && root.document) root.DashboardCodeEditor = api;
})(typeof window !== "undefined" ? window : globalThis, function(root) {
    "use strict";

    var editor = null;
    var host = null;
    var changeHandler = null;
    var changeListener = null;
    var visible = false;
    var programmaticChange = false;
    var wheelFrame = 0;
    var wheelTargetX = 0;
    var wheelTargetY = 0;
    var wheelHasTarget = false;
    var wheelHost = null;
    var wheelListener = null;

    function cancelWheelScroll() {
        if (wheelFrame && root && typeof root.cancelAnimationFrame === "function") {
            root.cancelAnimationFrame(wheelFrame);
        }
        wheelFrame = 0;
        wheelTargetX = 0;
        wheelTargetY = 0;
        wheelHasTarget = false;
    }

    function reducedMotionRequested() {
        return !!(root && typeof root.matchMedia === "function" &&
            root.matchMedia("(prefers-reduced-motion: reduce)").matches);
    }

    function normalizeWheelDelta(event, axis) {
        var value = Number(event && event[axis]) || 0;
        if (event && event.deltaMode === 1) return value * 16;
        if (event && event.deltaMode === 2) {
            var size = axis === "deltaY" ? (wheelHost && wheelHost.clientHeight) :
                (wheelHost && wheelHost.clientWidth);
            return value * Math.max(1, Number(size) || 1);
        }
        return value;
    }

    function scrollBounds() {
        if (!editor) return {x: 0, y: 0};
        var renderer = editor.renderer || {};
        var size = renderer.$size || {};
        var lineHeight = Number(renderer.lineHeight) || 16;
        var characterWidth = Number(renderer.characterWidth) || 8;
        var contentHeight = Number(editor.session.getScreenLength && editor.session.getScreenLength()) * lineHeight;
        var contentWidth = Number(editor.session.getScreenWidth && editor.session.getScreenWidth()) * characterWidth;
        var viewportHeight = Number(size.scrollerHeight) || Number(wheelHost && wheelHost.clientHeight) || 0;
        var viewportWidth = Number(size.scrollerWidth) || Number(wheelHost && wheelHost.clientWidth) || 0;
        return {
            x: Math.max(0, contentWidth - viewportWidth),
            y: Math.max(0, contentHeight - viewportHeight)
        };
    }

    function applyWheelPosition(nextX, nextY) {
        if (!editor) return;
        var bounds = scrollBounds();
        wheelTargetX = Math.max(0, Math.min(bounds.x, nextX));
        wheelTargetY = Math.max(0, Math.min(bounds.y, nextY));
        editor.session.setScrollLeft(wheelTargetX);
        editor.session.setScrollTop(wheelTargetY);
    }

    function flushWheelScroll() {
        wheelFrame = 0;
        if (!editor) return;
        var position = getScrollPosition();
        var nextX = position.left + (wheelTargetX - position.left) * 0.35;
        var nextY = position.top + (wheelTargetY - position.top) * 0.35;
        if (Math.abs(wheelTargetX - nextX) < 0.5) nextX = wheelTargetX;
        if (Math.abs(wheelTargetY - nextY) < 0.5) nextY = wheelTargetY;
        editor.session.setScrollLeft(nextX);
        editor.session.setScrollTop(nextY);
        if (nextX !== wheelTargetX || nextY !== wheelTargetY) {
            wheelFrame = root.requestAnimationFrame(flushWheelScroll);
        } else {
            wheelHasTarget = false;
        }
    }

    function bindWheelScrolling(hostElement) {
        if (!hostElement || wheelListener) return;
        wheelHost = hostElement;
        wheelListener = function(event) {
            // Ctrl+wheel remains available to the outer preview zoom handler.
            if (!editor || event.ctrlKey || event.metaKey) return;
            var deltaX = normalizeWheelDelta(event, "deltaX");
            var deltaY = normalizeWheelDelta(event, "deltaY");
            if (!deltaX && !deltaY) return;
            event.preventDefault();
            event.stopPropagation();
            var position = getScrollPosition();
            var bounds = scrollBounds();
            if (!wheelHasTarget) {
                wheelTargetX = position.left;
                wheelTargetY = position.top;
                wheelHasTarget = true;
            }
            if (reducedMotionRequested()) {
                cancelWheelScroll();
                applyWheelPosition(position.left + deltaX, position.top + deltaY);
                wheelHasTarget = false;
                return;
            }
            wheelTargetX = Math.max(0, Math.min(bounds.x, wheelTargetX + deltaX));
            wheelTargetY = Math.max(0, Math.min(bounds.y, wheelTargetY + deltaY));
            if (!wheelFrame && root && typeof root.requestAnimationFrame === "function") {
                wheelFrame = root.requestAnimationFrame(flushWheelScroll);
            } else if (!wheelFrame) {
                applyWheelPosition(wheelTargetX, wheelTargetY);
                wheelHasTarget = false;
            }
        };
        hostElement.addEventListener("wheel", wheelListener, {capture: true, passive: false});
    }

    function unbindWheelScrolling() {
        cancelWheelScroll();
        if (wheelHost && wheelListener) wheelHost.removeEventListener("wheel", wheelListener, {capture: true});
        wheelHost = null;
        wheelListener = null;
    }

    var LANGUAGE_ALIASES = {
        bash: "sh", shell: "sh", sh: "sh", zsh: "sh", sbatch: "sh", slurm: "sh",
        py: "python", python: "python", python3: "python", cython: "python",
        js: "javascript", mjs: "javascript", cjs: "javascript", node: "javascript", javascript: "javascript",
        html: "html", htm: "html", xhtml: "html", markup: "html", xml: "html",
        md: "markdown", markdown: "markdown",
        yml: "yaml", yaml: "yaml",
        plain: "text", plaintext: "text", txt: "text", text: "text"
    };
    var EXTENSIONS = {
        sh: "sh", bash: "sh", zsh: "sh", sbatch: "sh", slurm: "sh",
        py: "python", pyw: "python", pyx: "python", pxd: "python", pxi: "python",
        json: "json", jsonl: "json", geojson: "json",
        js: "javascript", mjs: "javascript", cjs: "javascript", jsx: "javascript",
        css: "css",
        html: "html", htm: "html", xhtml: "html", xml: "html",
        md: "markdown", markdown: "markdown",
        yml: "yaml", yaml: "yaml",
        txt: "text", text: "text", log: "text"
    };

    function hasOwn(object, key) {
        return Object.prototype.hasOwnProperty.call(object || {}, key);
    }

    function requireEditor() {
        if (!root || !root.ace || typeof root.ace.edit !== "function") {
            throw new Error("Ace must be loaded before DashboardCodeEditor");
        }
        return root.ace;
    }

    function resolveHost(value) {
        if (typeof value === "string") return root.document.querySelector(value);
        return value;
    }

    function normalizeLanguage(value, source) {
        var input = String(value || "").trim().toLowerCase();
        var highlighter = root.DashboardCodeHighlight;
        var byPath = "";
        if (input && highlighter && typeof highlighter.languageForPath === "function") {
            byPath = highlighter.languageForPath(input);
        }
        input = LANGUAGE_ALIASES[byPath] || LANGUAGE_ALIASES[input] || input;
        if (LANGUAGE_ALIASES[input]) return LANGUAGE_ALIASES[input];

        var filename = String(value || "").split("/").pop() || "";
        var dot = filename.lastIndexOf(".");
        if (dot >= 0) {
            var extension = filename.slice(dot + 1).toLowerCase();
            if (EXTENSIONS[extension]) return EXTENSIONS[extension];
        }

        var firstLine = String(source || "").split(/\r?\n/, 1)[0];
        if (/^#!.*\b(?:python3?|pypy)\b/i.test(firstLine)) return "python";
        if (/^#!.*\b(?:node|nodejs)\b/i.test(firstLine)) return "javascript";
        if (/^#!.*\b(?:ba)?sh\b/i.test(firstLine) || /^#!.*\bzsh\b/i.test(firstLine)) return "sh";
        return "text";
    }

    function languageForPath(path, source) {
        return normalizeLanguage(path, source);
    }

    function withProgrammaticChange(callback) {
        programmaticChange = true;
        try {
            return callback();
        } finally {
            programmaticChange = false;
        }
    }

    function notifyChange(event) {
        if (!programmaticChange && typeof changeHandler === "function") {
            changeHandler(editor.getValue(), event);
        }
    }

    function applyOptions(options) {
        options = options || {};
        if (hasOwn(options, "onChange")) changeHandler = options.onChange || null;
        if (hasOwn(options, "readOnly")) setReadOnly(options.readOnly);
        if (hasOwn(options, "fontSize")) setFontSize(options.fontSize);
        if (hasOwn(options, "language")) setLanguage(options.language, options.value);
        else if (hasOwn(options, "path")) setLanguage(options.path, options.value);
        if (hasOwn(options, "value")) setValue(options.value);
    }

    function initialize(hostElement, options) {
        cancelWheelScroll();
        var nextHost = resolveHost(hostElement);
        if (!nextHost) throw new Error("DashboardCodeEditor host is missing");
        if (editor && host === nextHost) {
            applyOptions(options);
            return api;
        }
        if (editor) close();

        var ace = requireEditor();
        host = nextHost;
        host.hidden = false;
        editor = ace.edit(host);
        editor.setTheme("ace/theme/tomorrow_night_blue");
        editor.setOptions({
            fontSize: "12px",
            showPrintMargin: false,
            useWorker: false
        });
        editor.session.setUseWorker(false);
        changeListener = notifyChange;
        editor.session.on("change", changeListener);
        bindWheelScrolling(host);
        visible = true;
        applyOptions(options);
        return api;
    }

    function open(options, openOptions) {
        cancelWheelScroll();
        if (arguments.length > 1 || typeof options === "string" || (options && options.nodeType === 1)) {
            initialize(options, openOptions);
            show();
            return api;
        }
        options = options || {};
        if (!editor) {
            if (!options.host) throw new Error("Initialize DashboardCodeEditor before opening it");
            initialize(options.host, options);
        } else {
            applyOptions(options);
        }
        show();
        if (options.focus !== false) focus();
        return api;
    }

    function close() {
        if (!editor) return api;
        unbindWheelScrolling();
        if (changeListener) editor.session.off("change", changeListener);
        editor.destroy();
        if (host) {
            host.replaceChildren();
            host.hidden = true;
        }
        editor = null;
        host = null;
        changeListener = null;
        changeHandler = null;
        visible = false;
        return api;
    }

    function show() {
        if (!editor || !host) return api;
        host.hidden = false;
        visible = true;
        resize();
        return api;
    }

    function hide() {
        if (!host) return api;
        cancelWheelScroll();
        host.hidden = true;
        visible = false;
        return api;
    }

    function getValue() {
        return editor ? editor.getValue() : "";
    }

    function setValue(value) {
        if (!editor) return api;
        withProgrammaticChange(function() {
            editor.setValue(String(value == null ? "" : value), -1);
        });
        return api;
    }

    function setLanguage(value, source) {
        if (!editor) return "text";
        var language = normalizeLanguage(value, source == null ? editor.getValue() : source);
        editor.session.setMode("ace/mode/" + language);
        editor.session.setUseWorker(false);
        return language;
    }

    function setReadOnly(readOnly) {
        if (editor) editor.setReadOnly(readOnly === true);
        return api;
    }

    function focus() {
        if (editor) editor.focus();
        return api;
    }

    function copyWithSelection(text) {
        if (root.navigator && root.navigator.clipboard && root.navigator.clipboard.writeText) {
            return root.navigator.clipboard.writeText(text).then(function() { return text; });
        }
        var textarea = root.document.createElement("textarea");
        textarea.value = text;
        textarea.style.position = "fixed";
        textarea.style.opacity = "0";
        root.document.body.appendChild(textarea);
        textarea.select();
        try {
            if (!root.document.execCommand("copy")) throw new Error("Clipboard copy was rejected");
        } finally {
            textarea.remove();
        }
        return Promise.resolve(text);
    }

    function copySelection() {
        if (!editor) return Promise.resolve("");
        return copyWithSelection(editor.getSelectedText());
    }

    function paste(value) {
        if (!editor || editor.getReadOnly()) return Promise.resolve(false);
        if (typeof value === "string") {
            editor.insert(value);
            return Promise.resolve(true);
        }
        if (!root.navigator || !root.navigator.clipboard || !root.navigator.clipboard.readText) {
            return Promise.reject(new Error("Clipboard read is unavailable"));
        }
        return root.navigator.clipboard.readText().then(function(text) {
            editor.insert(text);
            return true;
        });
    }

    function undo() {
        if (editor) editor.undo();
        return api;
    }

    function redo() {
        if (editor) editor.redo();
        return api;
    }

    function setFontSize(value) {
        if (!editor) return api;
        var fontSize = Math.max(8, Math.min(48, Number(value) || 12));
        editor.setFontSize(fontSize);
        return api;
    }

    function resize() {
        if (editor) editor.resize();
        return api;
    }

    function getScrollPosition() {
        if (!editor) return {top: 0, left: 0};
        return {
            top: Math.max(0, Number(editor.session.getScrollTop()) || 0),
            left: Math.max(0, Number(editor.session.getScrollLeft()) || 0)
        };
    }

    function setScrollPosition(position) {
        if (!editor) return api;
        position = position || {};
        editor.session.setScrollTop(Math.max(0, Number(position.top) || 0));
        editor.session.setScrollLeft(Math.max(0, Number(position.left) || 0));
        return api;
    }

    function getViewState() {
        var position = getScrollPosition();
        var bounds = scrollBounds();
        return {
            top: position.top, left: position.left, maxTop: bounds.y,
            range: editor ? editor.getSelectionRange() : null,
            backwards: editor ? editor.selection.isBackwards() : false
        };
    }

    function restoreViewState(state) {
        if (!editor || !state) return api;
        cancelWheelScroll();
        if (state.range) editor.selection.setRange(state.range, state.backwards);
        var bounds = scrollBounds();
        return setScrollPosition({
            top: state.maxTop > 0 ? Math.min(1, state.top / state.maxTop) * bounds.y : 0,
            left: Math.min(bounds.x, state.left)
        });
    }

    function contains(node) {
        return !!(host && node && host.contains(node));
    }

    function isActive() {
        return !!(editor && host && visible && !host.hidden);
    }

    var api = {
        initialize: initialize,
        open: open,
        close: close,
        show: show,
        hide: hide,
        getValue: getValue,
        setValue: setValue,
        setLanguage: setLanguage,
        setReadOnly: setReadOnly,
        focus: focus,
        copySelection: copySelection,
        paste: paste,
        undo: undo,
        redo: redo,
        setFontSize: setFontSize,
        resize: resize,
        getScrollPosition: getScrollPosition,
        setScrollPosition: setScrollPosition,
        getViewState: getViewState,
        restoreViewState: restoreViewState,
        contains: contains,
        isActive: isActive,
        languageForPath: languageForPath
    };

    return api;
});
