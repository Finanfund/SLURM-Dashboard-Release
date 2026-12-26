/* Shared boolean search parser for dashboard list filters. */
(function(root, factory) {
    var api = factory();
    if (typeof module === "object" && module.exports) module.exports = api;
    if (root) root.DashboardSearch = api;
})(typeof globalThis !== "undefined" ? globalThis : this, function() {
    "use strict";

    var MAX_QUERY_LENGTH = 2048;
    var MAX_TOKENS = 256;

    function normalize(value) {
        return String(value === undefined || value === null ? "" : value).toLowerCase();
    }

    function createDocument(fields, aliases) {
        var normalizedFields = {};
        var all = [];
        Object.keys(fields || {}).forEach(function(key) {
            var values = Array.isArray(fields[key]) ? fields[key] : [fields[key]];
            var text = values.map(function(value) {
                return value === undefined || value === null ? "" : String(value);
            }).join(" ");
            var normalized = normalize(text);
            normalizedFields[normalize(key)] = normalized;
            if (normalized) all.push(normalized);
        });
        Object.keys(aliases || {}).forEach(function(alias) {
            var canonical = normalize(aliases[alias]);
            if (Object.prototype.hasOwnProperty.call(normalizedFields, canonical)) {
                normalizedFields[normalize(alias)] = normalizedFields[canonical];
            }
        });
        return {all: all.join("\n"), fields: normalizedFields};
    }

    function createDocumentFactory(builder, aliases) {
        var cache = typeof WeakMap !== "undefined" ? new WeakMap() : null;
        return function(item) {
            var canCache = cache && item && (typeof item === "object" || typeof item === "function");
            if (canCache && cache.has(item)) return cache.get(item);
            var document = createDocument(builder(item), aliases);
            if (canCache) cache.set(item, document);
            return document;
        };
    }

    function isFieldStart(char) {
        return !!char && /[A-Za-z_\u3400-\u9fff]/.test(char);
    }

    function isFieldChar(char) {
        return !!char && /[A-Za-z0-9_\u3400-\u9fff-]/.test(char);
    }

    function isDelimiter(char) {
        return !char || /\s/.test(char) || char === "&" || char === "|" ||
            char === "!" || char === "(" || char === ")";
    }

    function readQuoted(text, start) {
        var value = "";
        var index = start + 1;
        while (index < text.length) {
            var char = text.charAt(index);
            if (char === "\\") {
                if (index + 1 < text.length) {
                    value += text.charAt(index + 1);
                    index += 2;
                    continue;
                }
                index += 1;
                break;
            }
            if (char === "\"") {
                index += 1;
                break;
            }
            value += char;
            index += 1;
        }
        return {value: value, index: index};
    }

    function readBare(text, start) {
        var value = "";
        var index = start;
        while (index < text.length && !isDelimiter(text.charAt(index))) {
            var char = text.charAt(index);
            if (char === "\\" && index + 1 < text.length) {
                value += text.charAt(index + 1);
                index += 2;
                continue;
            }
            value += char;
            index += 1;
        }
        return {value: value, index: index};
    }

    function tokenize(query) {
        var text = String(query === undefined || query === null ? "" : query).slice(0, MAX_QUERY_LENGTH);
        var tokens = [];
        var index = 0;
        var parenDepth = 0;

        while (index < text.length && tokens.length < MAX_TOKENS) {
            while (index < text.length && /\s/.test(text.charAt(index))) index += 1;
            if (index >= text.length) break;

            var char = text.charAt(index);
            if (char === "&") {
                while (text.charAt(index) === "&") index += 1;
                tokens.push({type: "AND"});
                continue;
            }
            if (char === "|") {
                while (text.charAt(index) === "|") index += 1;
                tokens.push({type: "OR"});
                continue;
            }
            if (char === "!") {
                index += 1;
                tokens.push({type: "NOT"});
                continue;
            }
            if (char === "(") {
                index += 1;
                parenDepth += 1;
                tokens.push({type: "LPAREN"});
                continue;
            }
            if (char === ")") {
                index += 1;
                if (parenDepth > 0) {
                    parenDepth -= 1;
                    tokens.push({type: "RPAREN"});
                }
                continue;
            }
            if (char === "\"") {
                var quoted = readQuoted(text, index);
                index = quoted.index;
                if (quoted.value) tokens.push({type: "TERM", value: quoted.value, field: ""});
                continue;
            }

            var field = "";
            var fieldEnd = index;
            if (isFieldStart(text.charAt(fieldEnd))) {
                fieldEnd += 1;
                while (isFieldChar(text.charAt(fieldEnd))) fieldEnd += 1;
                if (text.charAt(fieldEnd) === ":") {
                    field = text.slice(index, fieldEnd);
                    index = fieldEnd + 1;
                    var fieldValue;
                    if (text.charAt(index) === "\"") fieldValue = readQuoted(text, index);
                    else fieldValue = readBare(text, index);
                    index = fieldValue.index;
                    if (fieldValue.value) {
                        tokens.push({type: "TERM", value: fieldValue.value, field: field});
                    } else {
                        tokens.push({type: "TERM", value: field + ":", field: ""});
                    }
                    continue;
                }
            }

            var bare = readBare(text, index);
            index = bare.index;
            if (!bare.value) {
                index += 1;
                continue;
            }
            var keyword = bare.value.toUpperCase();
            if (keyword === "AND") tokens.push({type: "AND"});
            else if (keyword === "OR") tokens.push({type: "OR"});
            else if (keyword === "NOT") tokens.push({type: "NOT"});
            else tokens.push({type: "TERM", value: bare.value, field: ""});
        }
        return tokens;
    }

    function parse(query) {
        var tokens = tokenize(query);
        var index = 0;

        function peek() {
            return tokens[index] || null;
        }

        function startsUnary(token) {
            return !!token && (token.type === "TERM" || token.type === "LPAREN" || token.type === "NOT");
        }

        function combine(type, left, right) {
            if (!left) return right;
            if (!right) return left;
            return {type: type, left: left, right: right};
        }

        function parsePrimary() {
            var token = peek();
            if (!token) return null;
            if (token.type === "TERM") {
                index += 1;
                return {type: "TERM", value: token.value, field: token.field};
            }
            if (token.type === "LPAREN") {
                index += 1;
                var group = parseOr();
                if (peek() && peek().type === "RPAREN") index += 1;
                return group;
            }
            return null;
        }

        function parseUnary() {
            var negate = false;
            while (peek() && peek().type === "NOT") {
                negate = !negate;
                index += 1;
            }
            var node = parsePrimary();
            if (!node) return null;
            return negate ? {type: "NOT", value: node} : node;
        }

        function parseAnd() {
            var left = parseUnary();
            while (index < tokens.length) {
                var token = peek();
                if (token.type === "AND") {
                    while (peek() && peek().type === "AND") index += 1;
                    left = combine("AND", left, parseUnary());
                    continue;
                }
                if (startsUnary(token)) {
                    left = combine("AND", left, parseUnary());
                    continue;
                }
                break;
            }
            return left;
        }

        function parseOr() {
            var left = parseAnd();
            while (peek() && peek().type === "OR") {
                while (peek() && peek().type === "OR") index += 1;
                left = combine("OR", left, parseAnd());
            }
            return left;
        }

        return parseOr();
    }

    function termMatches(term, document) {
        var doc = document || {all: "", fields: {}};
        var needle = normalize(term.value);
        if (!needle) return true;
        if (term.field) {
            var field = normalize(term.field);
            if (Object.prototype.hasOwnProperty.call(doc.fields || {}, field)) {
                return normalize(doc.fields[field]).indexOf(needle) >= 0;
            }
            return false;
        }
        return normalize(doc.all).indexOf(needle) >= 0;
    }

    function evaluate(node, document) {
        if (!node) return true;
        if (node.type === "TERM") return termMatches(node, document);
        if (node.type === "NOT") return !evaluate(node.value, document);
        if (node.type === "AND") return evaluate(node.left, document) && evaluate(node.right, document);
        if (node.type === "OR") return evaluate(node.left, document) || evaluate(node.right, document);
        return true;
    }

    var compileCache = typeof Map !== "undefined" ? new Map() : null;
    var COMPILE_CACHE_LIMIT = 64;

    function compile(query) {
        var key = normalize(query).trim().slice(0, MAX_QUERY_LENGTH);
        if (compileCache && compileCache.has(key)) {
            var cached = compileCache.get(key);
            compileCache.delete(key);
            compileCache.set(key, cached);
            return cached;
        }
        var ast = parse(key);
        var matcher = function(document) {
            return evaluate(ast, document);
        };
        if (compileCache) {
            compileCache.set(key, matcher);
            if (compileCache.size > COMPILE_CACHE_LIMIT) {
                compileCache.delete(compileCache.keys().next().value);
            }
        }
        return matcher;
    }

    return {
        compile: compile,
        createDocument: createDocument,
        createDocumentFactory: createDocumentFactory,
        parse: parse,
        tokenize: tokenize
    };
});
