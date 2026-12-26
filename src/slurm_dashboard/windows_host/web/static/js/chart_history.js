"use strict";

/* Time-domain operations shared by rolling node and job charts. */
(function(root) {
    function merge(previous, incoming, since) {
        var points = new Map();
        [previous || [], incoming || []].forEach(function(list) {
            list.forEach(function(p) {
                var t = Number(p.t);
                if (!isFinite(t) || t <= 0 || t < since) return;
                var key = Math.round(t * 1000), old = points.get(key);
                if (!old || !p._gap || old._gap) points.set(key, p);
            });
        });
        return Array.from(points.values()).sort(function(a, b) { return a.t - b.t; });
    }
    function gaps(data, seconds) {
        var result = [];
        data.forEach(function(p, index) {
            var prev = data[index - 1];
            if (prev && p.t - prev.t > seconds) result.push({t: prev.t + 0.001, _gap: true});
            result.push(p);
        });
        return result;
    }
    function series(data, values) {
        return values.map(function(value, index) {
            if (value && typeof value === "object" && !Array.isArray(value)) {
                return Object.assign({}, value, {value: [data[index].t * 1000, value.value]});
            }
            return [data[index].t * 1000, value];
        });
    }
    function label(value) { return new Date(Number(value)).toLocaleTimeString(); }
    function axis(now, duration, full, data, finished) {
        var end = full && finished && data.length ? data[data.length - 1].t : now;
        var start = full && data.length ? data[0].t : end - duration;
        return {type: "time", min: start * 1000, max: Math.max(start + 1, end) * 1000,
            boundaryGap: false, axisLabel: {fontSize: 9, formatter: label, hideOverlap: true}};
    }
    function value(param) {
        var v = param && param.value;
        return Array.isArray(v) ? v[1] : v;
    }
    function needsReload(lastUpdate, now, interval) {
        return lastUpdate > 0 && now - lastUpdate > Math.max(30, 3 * interval) * 1000;
    }
    root.ChartHistory = Object.freeze({merge: merge, gaps: gaps, series: series,
        axis: axis, label: label, value: value, needsReload: needsReload});
})(typeof globalThis !== "undefined" ? globalThis : this);
