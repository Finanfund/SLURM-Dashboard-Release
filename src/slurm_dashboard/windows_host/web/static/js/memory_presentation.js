"use strict";

/* Pure Gate R1 memory presentation model. It has no DOM, chart, or state dependency. */
(function (root) {
    var MODES = Object.freeze({
        RSS_ONLY: "rss-only",
        RSS_CACHE: "rss-cache",
        LEGACY_TOTAL: "legacy-total"
    });

    var COLORS = Object.freeze({
        rss: "#4e8cff",
        cache: "#a855f7",
        legacyTotal: "#8a8fa8"
    });

    var FIELDS = Object.freeze({
        total: ["mem", "mem_used_gb", "mem_used", "total_gb", "total", "memory_gb", "memory"],
        rss: ["mem_rss", "mem_rss_gb", "rss_gb", "rss"],
        cache: ["mem_file_cache", "mem_file_cache_gb", "file_cache_gb", "file_cache", "cache_gb", "cache"]
    });

    function finiteNonNegative(value) {
        if (value === null || value === undefined || value === "" || typeof value === "boolean") return null;
        var number = Number(value);
        return isFinite(number) && number >= 0 ? number : null;
    }

    function pick(record, names) {
        for (var i = 0; i < names.length; i++) {
            if (!Object.prototype.hasOwnProperty.call(record, names[i])) continue;
            var value = finiteNonNegative(record[names[i]]);
            if (value !== null) return {value: value, field: names[i]};
        }
        return {value: null, field: null};
    }

    function timestampSeconds(record, names) {
        names = names || ["t", "timestamp", "time", "ts", "sampled_at"];
        for (var i = 0; i < names.length; i++) {
            if (!Object.prototype.hasOwnProperty.call(record, names[i])) continue;
            var raw = record[names[i]];
            if (raw === null || raw === undefined || raw === "") continue;
            var numeric = finiteNonNegative(raw);
            if (numeric !== null) return numeric > 100000000000 ? numeric / 1000 : numeric;
            var parsed = Date.parse(String(raw));
            if (!isNaN(parsed)) return parsed / 1000;
        }
        return null;
    }

    function normalizePoint(record, index) {
        record = record && typeof record === "object" ? record : {};
        var total = pick(record, FIELDS.total);
        var rss = pick(record, FIELDS.rss);
        var cache = pick(record, FIELDS.cache);
        return {
            index: index,
            timestamp: timestampSeconds(record),
            label: null,
            gap: record._gap === true,
            totalGb: total.value,
            rssGb: rss.value,
            cacheGb: cache.value,
            fields: {total: total.field, rss: rss.field, cache: cache.field}
        };
    }

    function inputPoints(input) {
        if (Array.isArray(input)) return input;
        if (!input || typeof input !== "object") return [];
        if (Array.isArray(input.data)) return input.data;
        if (Array.isArray(input.points)) return input.points;
        if (Array.isArray(input.history)) return input.history;
        return [];
    }

    function canonicalMode(mode) {
        if (mode === MODES.RSS_CACHE || mode === "rss+cache" || mode === "cache") return MODES.RSS_CACHE;
        if (mode === MODES.LEGACY_TOTAL) return MODES.LEGACY_TOTAL;
        return MODES.RSS_ONLY;
    }

    function resolveMode(requestedMode, points) {
        var requested = canonicalMode(requestedMode);
        var hasRss = points.some(function (point) { return point.rssGb !== null; });
        var hasLegacy = points.some(function (point) { return point.totalGb !== null; });
        if (requested === MODES.RSS_CACHE && hasRss) return requested;
        if (hasRss) return MODES.RSS_ONLY;
        return hasLegacy ? MODES.LEGACY_TOTAL : MODES.RSS_ONLY;
    }

    function pad(number) { return number < 10 ? "0" + number : String(number); }

    function deterministicLabel(timestamp, index) {
        if (timestamp === null) return "#" + pad(index + 1);
        var date = new Date(timestamp * 1000);
        return pad(date.getUTCHours()) + ":" + pad(date.getUTCMinutes()) + ":" + pad(date.getUTCSeconds());
    }

    function selectedMode(showCache) {
        return showCache ? MODES.RSS_CACHE : MODES.RSS_ONLY;
    }

    function makeSeries(name, role, color, data, stack, opacity) {
        var series = {
            name: name, role: role, type: "line", data: data, smooth: true,
            symbol: "none", connectNulls: false,
            areaStyle: {opacity: opacity, color: color},
            lineStyle: {color: color, width: 1}, itemStyle: {color: color}
        };
        if (stack) series.stack = stack;
        return series;
    }

    function chooseUnit(points, mode, includeCache) {
        var max = 0;
        points.forEach(function (point) {
            var base = point.rssGb !== null ? point.rssGb : point.totalGb || 0;
            var cache = includeCache && point.cacheGb !== null ? point.cacheGb : 0;
            if (!point.gap && base + cache > max) max = base + cache;
        });
        return max < 0.5 ? {name: "MB", scale: 1024, precision: 1} : {name: "GB", scale: 1, precision: 3};
    }

    function layoutHints(legendCount) {
        var bands = {
            header: {owner: "dom", minHeight: 54},
            message: {owner: "dom", minHeight: 0},
            legend: {owner: "chart", top: 4, height: 22},
            plot: {owner: "chart", top: 38, bottom: 34, left: 16, right: 16}
        };
        var legend = {data: [], type: "scroll", left: 8, right: 8, top: bands.legend.top,
            height: bands.legend.height, itemGap: 10, textStyle: {fontSize: 10}};
        return {
            bands: bands, titleTop: 0, legendTop: bands.legend.top,
            legendHeight: bands.legend.height, gridTop: bands.plot.top,
            gridBottom: bands.plot.bottom, gridLeft: bands.plot.left,
            gridRight: bands.plot.right, containLabel: true,
            legend: legend, xAxisLabel: {fontSize: 9, margin: 8, hideOverlap: true, interval: "auto"}
        };
    }

    function build(input, options) {
        options = options && typeof options === "object" ? options : {};
        var showCache = options.showCache === true;
        var rawPoints = inputPoints(input);
        var points = rawPoints.map(normalizePoint);
        var requestedMode = selectedMode(showCache);
        var actualMode = requestedMode;
        var unavailableReason = null;
        points.forEach(function (point, index) {
            point.label = deterministicLabel(point.timestamp, index);
        });
        if (showCache && !points.some(function (point) { return point.cacheGb !== null; })) {
            unavailableReason = unavailableReason || "当前历史没有文件缓存样本。";
        }
        if (!points.some(function (point) { return point.rssGb !== null; }) &&
                points.some(function (point) { return point.totalGb !== null; })) {
            actualMode = MODES.LEGACY_TOTAL;
            unavailableReason = unavailableReason ||
                "这段历史只有旧版总内存字段，无法区分 RSS 与文件缓存。";
        }

        var includeCache = actualMode === MODES.RSS_CACHE;
        var unit = chooseUnit(points, actualMode, includeCache);
        var rssData = [], cacheData = [], legacyData = [];
        points.forEach(function (point) {
            var gap = point.gap;
            rssData.push(gap || point.rssGb === null ? null : +(point.rssGb * unit.scale).toFixed(unit.precision));
            cacheData.push(gap || point.cacheGb === null || !includeCache ? null : +(point.cacheGb * unit.scale).toFixed(unit.precision));
            legacyData.push(gap || point.totalGb === null ? null : +(point.totalGb * unit.scale).toFixed(unit.precision));
        });

        var series = [];
        if (points.some(function (point) { return point.rssGb !== null; })) {
            series.push(makeSeries("RSS", "rss", COLORS.rss, rssData, includeCache ? "job-memory" : null, 0.5));
        } else if (points.some(function (point) { return point.totalGb !== null; })) {
            series.push(makeSeries("总内存（旧字段）", "legacy-total", COLORS.legacyTotal, legacyData, includeCache ? "job-memory" : null, 0.28));
        }
        if (includeCache) series.push(makeSeries("文件缓存", "file-cache", COLORS.cache, cacheData, "job-memory", 0.48));

        var legendNames = series.map(function (item) { return item.name; });
        var layout = layoutHints(legendNames.length);
        layout.legend.data = legendNames;
        var title = includeCache ? "内存 RSS + 文件缓存" :
            (series.length && series[0].role === "legacy-total" ? "内存总占用（旧数据）" : "内存 RSS");
        var legend = Object.assign({}, layout.legend, {data: legendNames});
        var axis = {
            x: {type: "category", data: points.map(function (point) { return point.label; }), axisLabel: layout.xAxisLabel, boundaryGap: false},
            y: {type: "value", min: 0, axisLabel: {fontSize: 9}}
        };
        var controls = {
            cache: {name: "文件缓存", checked: showCache, disabled: false}
        };
        var grid = {left: layout.gridLeft, right: layout.gridRight, top: layout.gridTop,
            bottom: layout.gridBottom, containLabel: layout.containLabel};
        return {
            version: 2, requestedMode: requestedMode, mode: actualMode,
            fallback: requestedMode !== actualMode, showCache: showCache,
            unavailableReason: unavailableReason, unavailable: unavailableReason ? {reason: unavailableReason} : null,
            points: points, unit: unit, controls: controls,
            labels: {title: title, timeZone: "UTC", legend: legendNames,
                axis: {x: "时间", y: unit.name},
                series: series.map(function (item) { return {name: item.name, role: item.role, color: item.itemStyle.color}; })},
            layout: layout, legend: legend, axis: axis, series: series,
            option: {title: null,
                legend: legend, grid: grid, xAxis: axis.x, yAxis: axis.y, series: series}
        };
    }

    root.MemoryPresentation = Object.freeze({
        MODES: MODES,
        COLORS: COLORS,
        normalizePoint: normalizePoint,
        resolveMode: function (mode, input) {
            var points = inputPoints(input).map(normalizePoint);
            return resolveMode(mode, points);
        },
        build: build
    });
}(window));
