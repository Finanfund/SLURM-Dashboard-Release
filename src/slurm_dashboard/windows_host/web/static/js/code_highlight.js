(function(root, factory) {
    var api = factory(root);
    if (typeof module === "object" && module.exports) module.exports = api;
    if (root && root.document) root.DashboardCodeHighlight = api;
})(typeof window !== "undefined" ? window : globalThis, function(root) {
    "use strict";

    var BASE = "/static/vendor/prismjs/1.30.0/";
    var ASSETS = [
        "components/prism-core.min.js",
        "components/prism-markup.min.js",
        "components/prism-clike.min.js",
        "components/prism-css.min.js",
        "components/prism-javascript.min.js",
        "components/prism-bash.min.js",
        "components/prism-python.min.js",
        "components/prism-json.min.js",
        "components/prism-markdown.min.js"
    ];
    var THEME = BASE + "themes/prism-tomorrow.min.css";
    var MAX_BLOCK_CHARS = 256 * 1024;
    var MAX_DOCUMENT_CHARS = 768 * 1024;
    var dependencyPromise = null;
    var stylePromise = null;

    var EXTENSIONS = {
        sh: "bash", bash: "bash", zsh: "bash", sbatch: "sbatch", slurm: "sbatch",
        md: "markdown", markdown: "markdown",
        py: "python", pyw: "python",
        pyx: "cython", pxd: "cython", pxi: "cython",
        json: "json", jsonl: "json", geojson: "json",
        js: "javascript", mjs: "javascript", cjs: "javascript", jsx: "javascript",
        css: "css"
    };
    var ALIASES = {
        shell: "bash", sh: "bash", zsh: "bash", console: "bash",
        slurm: "sbatch", batch: "sbatch",
        md: "markdown", mkdown: "markdown",
        py: "python", python3: "python",
        pyx: "cython",
        js: "javascript", node: "javascript",
        json5: "json"
    };

    function loadScript(src) {
        return new Promise(function(resolve, reject) {
            var existing = root.document.querySelector('script[data-code-highlight-src="' + src + '"]');
            if (existing) {
                if (existing.dataset.loaded === "1") {
                    resolve();
                    return;
                }
                existing.addEventListener("load", resolve, {once: true});
                existing.addEventListener("error", function() {
                    reject(new Error("Dependency failed: " + src));
                }, {once: true});
                return;
            }
            var script = root.document.createElement("script");
            script.src = src;
            script.async = false;
            script.dataset.codeHighlightSrc = src;
            script.onload = function() {
                script.dataset.loaded = "1";
                resolve();
            };
            script.onerror = function() { reject(new Error("Dependency failed: " + src)); };
            root.document.head.appendChild(script);
        });
    }

    function loadStyle(href) {
        if (stylePromise) return stylePromise;
        stylePromise = new Promise(function(resolve, reject) {
            var existing = root.document.querySelector('link[data-code-highlight-href="' + href + '"]');
            if (existing) {
                if (existing.dataset.loaded === "1" || existing.sheet) {
                    resolve();
                    return;
                }
                existing.addEventListener("load", resolve, {once: true});
                existing.addEventListener("error", reject, {once: true});
                return;
            }
            var link = root.document.createElement("link");
            link.rel = "stylesheet";
            link.href = href;
            link.dataset.codeHighlightHref = href;
            link.onload = function() {
                link.dataset.loaded = "1";
                resolve();
            };
            link.onerror = function() { reject(new Error("Stylesheet failed: " + href)); };
            root.document.head.appendChild(link);
        }).catch(function(error) {
            stylePromise = null;
            throw error;
        });
        return stylePromise;
    }

    function installDerivedLanguages() {
        var Prism = root.Prism;
        if (!Prism || !Prism.languages) throw new Error("Prism is unavailable");
        if (!Prism.languages.sbatch) {
            Prism.languages.sbatch = Prism.languages.extend("bash", {});
            Prism.languages.insertBefore("sbatch", "comment", {
                "slurm-directive": {
                    pattern: /^[ \t]*#SBATCH\b.*$/m,
                    alias: "property"
                }
            });
        }
        if (!Prism.languages.cython) {
            Prism.languages.cython = Prism.languages.extend("python", {});
            Prism.languages.insertBefore("cython", "keyword", {
                "cython-keyword": {
                    pattern: /\b(?:cdef|cpdef|ctypedef|cimport|cppclass|extern|include|DEF|IF|ELIF|ELSE|nogil|gil|public|api|readonly|fused)\b/,
                    alias: "keyword"
                },
                "cython-builtin": {
                    pattern: /\b(?:bint|Py_ssize_t|size_t|ssize_t|int8_t|int16_t|int32_t|int64_t|uint8_t|uint16_t|uint32_t|uint64_t)\b/,
                    alias: "builtin"
                }
            });
        }
    }

    function ensureDependencies() {
        if (!root || !root.document) return Promise.reject(new Error("Code highlighting requires a browser"));
        if (dependencyPromise) return dependencyPromise;
        root.Prism = root.Prism || {};
        root.Prism.manual = true;
        dependencyPromise = loadStyle(THEME).then(function() {
            return ASSETS.reduce(function(chain, path) {
                return chain.then(function() { return loadScript(BASE + path); });
            }, Promise.resolve());
        }).then(function() {
            installDerivedLanguages();
            return true;
        }).catch(function(error) {
            dependencyPromise = null;
            throw error;
        });
        return dependencyPromise;
    }

    function normalizeLanguage(value) {
        var language = String(value || "").trim().toLowerCase().replace(/^language-/, "");
        language = ALIASES[language] || language;
        return Object.values(EXTENSIONS).indexOf(language) >= 0 ? language : "";
    }

    function languageForPath(path) {
        var name = String(path || "").split("/").pop() || "";
        var extension = name.indexOf(".") >= 0 ? name.split(".").pop().toLowerCase() : "";
        return EXTENSIONS[extension] || "";
    }

    function languageFromElement(element) {
        var classes = String(element.className || "").split(/\s+/);
        for (var index = 0; index < classes.length; index += 1) {
            if (classes[index].indexOf("language-") === 0) return normalizeLanguage(classes[index]);
            if (classes[index].indexOf("lang-") === 0) return normalizeLanguage(classes[index].slice(5));
        }
        return "";
    }

    function markSkipped(element) {
        element.classList.add("syntax-highlight-skipped");
        element.dataset.highlighted = "skipped";
    }

    function highlightElement(element, language) {
        language = normalizeLanguage(language);
        if (!element || !language) return false;
        var source = element.textContent || "";
        if (source.length > MAX_BLOCK_CHARS) {
            markSkipped(element);
            return false;
        }
        var grammar = root.Prism && root.Prism.languages && root.Prism.languages[language];
        if (!grammar) return false;
        element.innerHTML = root.Prism.highlight(source, grammar, language);
        element.classList.add("language-" + language);
        element.dataset.highlighted = "1";
        return true;
    }

    function highlightBlocks(container) {
        if (!container) return Promise.resolve({highlighted: 0, skipped: 0});
        var candidates = [];
        var total = 0;
        container.querySelectorAll("pre code").forEach(function(element) {
            var language = languageFromElement(element);
            if (!language) return;
            var length = (element.textContent || "").length;
            total += length;
            candidates.push({element: element, language: language, length: length});
        });
        if (!candidates.length) return Promise.resolve({highlighted: 0, skipped: 0});
        if (total > MAX_DOCUMENT_CHARS) {
            candidates.forEach(function(item) { markSkipped(item.element); });
            return Promise.resolve({highlighted: 0, skipped: candidates.length});
        }
        return ensureDependencies().then(function() {
            var result = {highlighted: 0, skipped: 0};
            candidates.forEach(function(item) {
                if (highlightElement(item.element, item.language)) result.highlighted += 1;
                else result.skipped += 1;
            });
            return result;
        });
    }

    function renderCode(element, source, language) {
        if (!element) return Promise.reject(new Error("Code preview container is missing"));
        language = normalizeLanguage(language);
        element.textContent = String(source || "");
        if (!language) return Promise.resolve(false);
        if (element.textContent.length > MAX_BLOCK_CHARS) {
            markSkipped(element);
            return Promise.resolve(false);
        }
        return ensureDependencies().then(function() { return highlightElement(element, language); });
    }

    return {
        ensureDependencies: ensureDependencies,
        highlightBlocks: highlightBlocks,
        languageForPath: languageForPath,
        normalizeLanguage: normalizeLanguage,
        renderCode: renderCode,
        maxBlockChars: MAX_BLOCK_CHARS
    };
});
