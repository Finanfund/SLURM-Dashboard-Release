var DashboardUsage = (function() {
    "use strict";

    var pane = document.getElementById("tabUsage");
    var tab = document.getElementById("usageTabLink");
    var presets = pane.querySelectorAll("[data-usage-preset]");
    var sortButtons = pane.querySelectorAll("[data-usage-sort]");
    var dateButton = document.getElementById("usageDatesButton");
    var dateLabel = document.getElementById("usageDateLabel");
    var dateForm = document.getElementById("usageDateForm");
    var startInput = document.getElementById("usageStart");
    var endInput = document.getElementById("usageEnd");
    var granularity = document.getElementById("usageGranularity");
    var notice = document.getElementById("usageNotice");
    var status = document.getElementById("usageStatus");
    var retry = document.getElementById("usageRetry");
    var content = document.getElementById("usageContent");
    var usersBody = document.getElementById("usageUsers");
    var plots = document.getElementById("usagePlots");
    var chartStatus = document.getElementById("usageChartStatus");
    var segmentElement = document.getElementById("usageSegmentChart");
    var cumulativeElement = document.getElementById("usageCumulativeChart");
    var details = document.getElementById("usageData");
    var excluded = document.getElementById("usageExcluded");
    var scope = {preset: "7", start: "", end: ""};
    var sort = null;
    var request = null;
    var result = null;
    var selectedUser = null;
    var charts = null;
    var data = null;
    var drawnData = null;
    var numberFormat = new Intl.NumberFormat("zh-CN", {maximumFractionDigits: 0});
    var shanghaiCalendar = new Intl.DateTimeFormat("en", {
        timeZone: "Asia/Shanghai", year: "numeric", month: "2-digit", day: "2-digit"
    });

    function todayInShanghai() {
        var parts = Object.fromEntries(shanghaiCalendar.formatToParts(new Date()).map(function(part) {
            return [part.type, part.value];
        }));
        return parts.year + "-" + parts.month + "-" + parts.day;
    }

    function shiftDate(date, days) {
        var calendar = new Date(date + "T00:00:00Z");
        calendar.setUTCDate(calendar.getUTCDate() + days);
        return calendar.toISOString().slice(0, 10);
    }

    function formatCoreHours(value) {
        return numberFormat.format(value > 0 && value < 1 ? 1 : value);
    }

    function updateDateControls() {
        if (scope.preset && scope.preset !== "all") {
            scope.end = shiftDate(todayInShanghai(), -1);
            scope.start = shiftDate(scope.end, 1 - Number(scope.preset));
        }
        dateLabel.textContent = scope.start && scope.end
            ? scope.start.replaceAll("-", "/") + " – " + scope.end.replaceAll("-", "/")
            : "全部历史";
        presets.forEach(function(button) {
            button.setAttribute("aria-pressed", String(button.dataset.usagePreset === scope.preset));
        });
    }

    function showNotice(state, message, canRetry) {
        status.textContent = message;
        notice.dataset.state = state;
        notice.hidden = !message;
        retry.hidden = !canRetry;
    }

    async function load() {
        updateDateControls();
        if (request) request.abort();
        var current = new AbortController();
        request = current;
        var query = new URLSearchParams({granularity: granularity.value});
        if (scope.preset === "all") {
            query.set("all_history", "true");
        } else {
            query.set("start", scope.start);
            query.set("end", scope.end);
        }
        content.hidden = true;
        details.hidden = true;
        excluded.hidden = true;
        showNotice("loading", "正在读取历史任务用量…", false);
        try {
            var response = await fetch("/api/history/usage?" + query, {signal: current.signal});
            if (request !== current) return;
            if (response.status === 422) {
                showNotice("error", "日期范围无效或超过 3,660 天。", false);
                return;
            }
            if (response.status === 413) {
                showNotice("error", "所选日期范围的数据量过大，请缩短范围或改用按周、按月。", false);
                return;
            }
            if (!response.ok) throw new Error("HTTP " + response.status);
            var payload = await response.json();
            if (request !== current) return;
            if (!Array.isArray(payload.users) || !Array.isArray(payload.bins)) throw new Error("Invalid usage response");
            result = payload;
            if (scope.preset === "all") {
                scope.start = payload.start || "";
                scope.end = payload.end || "";
                updateDateControls();
            }
            renderResult();
        } catch (error) {
            if (request !== current || error.name === "AbortError") return;
            console.warn("Usage statistics fetch error:", error);
            content.hidden = true;
            details.hidden = true;
            excluded.hidden = true;
            showNotice("error", "暂时无法读取用量统计。", true);
        } finally {
            if (request === current) request = null;
        }
    }

    function renderResult() {
        excluded.hidden = !(result.excluded_jobs > 0);
        excluded.textContent = " · " + numberFormat.format(result.excluded_jobs) + " 条记录无法计算核时";
        if (!result.users.length) {
            showNotice("empty", "暂无历史任务用户记录。", false);
            return;
        }

        renderUsers();
        document.getElementById("usageAllTotal").textContent = formatCoreHours(result.total_core_hours);
        showNotice("ready", "", false);
        content.hidden = false;
        renderSelectedUser();
    }

    function compareUsers(a, b) {
        var names = a.user.localeCompare(b.user);
        if (!sort) {
            return b.core_hours - a.core_hours || names;
        }
        if (sort.key === "user") return sort.direction * names;
        return sort.direction * (a.core_hours - b.core_hours) || names;
    }

    function setRowSelected(row, isSelected) {
        row.classList.toggle("is-selected", isSelected);
        row.querySelector("button").setAttribute("aria-pressed", String(isSelected));
    }

    function renderUsers() {
        var users = result.users.slice().sort(compareUsers);
        if (!users.some(function(entry) { return entry.user === selectedUser; })) {
            selectedUser = users[0].user;
        }
        var rows = document.createDocumentFragment();
        users.forEach(function(entry) {
            var row = document.createElement("tr");
            row.dataset.usageUser = entry.user;
            var nameCell = document.createElement("th");
            nameCell.scope = "row";
            var button = document.createElement("button");
            button.type = "button";
            button.className = "usage-user-button";
            button.textContent = entry.user;
            nameCell.appendChild(button);
            var value = document.createElement("td");
            value.textContent = formatCoreHours(entry.core_hours);
            row.append(nameCell, value);
            setRowSelected(row, entry.user === selectedUser);
            rows.appendChild(row);
        });
        usersBody.replaceChildren(rows);
    }

    function renderSelectedUser() {
        var entry = result.users.find(function(user) { return user.user === selectedUser; });
        document.getElementById("usageSelectedUser").textContent = selectedUser;
        document.getElementById("usageSelectedTotal").textContent = formatCoreHours(entry.core_hours);
        var hasUsage = entry.core_hours > 0 && result.bins.length > 0;
        var hasRenderer = Boolean(window.echarts);
        plots.hidden = !hasUsage || !hasRenderer;
        chartStatus.hidden = hasUsage && hasRenderer;
        chartStatus.textContent = hasUsage ? "图表暂不可用，可查看下方的分段数据。" : "该用户在所选日期范围内没有核时记录。";
        details.hidden = !hasUsage;
        data = null;
        if (!hasUsage) return;

        var total = 0;
        data = result.bins.map(function(date, index) {
            var segment = Number(entry.bins[date] || 0);
            total += segment;
            return {date: date, dateLabel: binDateLabel(index), segment: segment, cumulative: total};
        });
        if (hasRenderer) drawCharts();
        if (details.open) renderDataTable();
    }

    function binDateLabel(index) {
        var start = result.bins[index];
        if (result.granularity === "day") return start;
        var next = result.bins[index + 1];
        var end = next ? shiftDate(next, -1) : result.end;
        return start === end ? start : start + " – " + end;
    }

    function renderDataTable() {
        if (!data) return;
        var rows = document.createDocumentFragment();
        data.forEach(function(item) {
            var row = document.createElement("tr");
            [item.dateLabel, formatCoreHours(item.segment), formatCoreHours(item.cumulative)].forEach(function(value) {
                var cell = document.createElement("td");
                cell.textContent = value;
                row.appendChild(cell);
            });
            rows.appendChild(row);
        });
        document.getElementById("usageDataBody").replaceChildren(rows);
    }

    function chartOptions(isCumulative) {
        var color = isCumulative ? "#21ddf3" : "#2784f7";
        var label = isCumulative ? "区间累计核时" : "分段核时";
        var chartData = data;
        var monthly = result.granularity === "month";
        var values = chartData.map(function(item) { return isCumulative ? item.cumulative : item.segment; });
        var sparse = chartData.length <= 12;
        var series = {
            type: isCumulative ? "line" : "bar",
            name: label,
            data: values,
            itemStyle: {color: color},
            label: {
                show: sparse,
                position: "top",
                color: "#e8e8f0",
                formatter: function(point) { return point.value > 0 ? formatCoreHours(point.value) : ""; }
            },
            labelLayout: {hideOverlap: true}
        };
        if (isCumulative) {
            series.showSymbol = sparse;
            series.symbol = "emptyCircle";
            series.symbolSize = 7;
            series.lineStyle = {width: 2, color: color};
        } else {
            series.barMaxWidth = 90;
            series.barWidth = "67%";
        }
        return {
            animation: false,
            backgroundColor: "transparent",
            textStyle: {fontFamily: getComputedStyle(document.body).fontFamily},
            grid: {left: 71, right: 19, top: 18, bottom: 32},
            tooltip: {
                trigger: "axis",
                triggerOn: "mousemove|click",
                renderMode: "richText",
                backgroundColor: "#1a2238",
                borderColor: "#4a5879",
                textStyle: {color: "#e8e8f0"},
                formatter: function(points) {
                    var point = points[0];
                    return point ? chartData[point.dataIndex].dateLabel + "\n" + label + "  " +
                        formatCoreHours(point.value) + " 核时" : "";
                },
                axisPointer: {type: "line", lineStyle: {color: "#7b93b8", type: "dashed"}}
            },
            xAxis: {
                type: "category",
                boundaryGap: true,
                data: chartData.map(function(item) { return item.date; }),
                axisTick: {alignWithLabel: true, lineStyle: {color: "#7784a1"}},
                axisLine: {lineStyle: {color: "#7784a1"}},
                axisLabel: {
                    color: "#cdd3e4",
                    hideOverlap: true,
                    formatter: function(date) {
                        return monthly ? date.slice(0, 7).replace("-", "/") :
                            date.slice(5).replace("-", "/");
                    }
                }
            },
            yAxis: {
                type: "value",
                min: 0,
                minInterval: 1,
                name: "核时",
                nameLocation: "middle",
                nameGap: 48,
                nameTextStyle: {color: "#cdd3e4"},
                splitLine: {lineStyle: {color: "rgba(151, 168, 215, 0.21)"}},
                axisLine: {show: true, lineStyle: {color: "#7784a1"}},
                axisLabel: {color: "#cdd3e4", formatter: formatCoreHours}
            },
            series: [series]
        };
    }

    function drawCharts() {
        if (!data || content.hidden || plots.hidden || !segmentElement.clientWidth) return;
        if (!charts) {
            var chartConfig = {devicePixelRatio: Math.min(window.devicePixelRatio || 1, 2)};
            charts = [echarts.init(segmentElement, null, chartConfig), echarts.init(cumulativeElement, null, chartConfig)];
            echarts.connect(charts);
        } else {
            charts.forEach(function(chart) { chart.resize(); });
        }
        if (drawnData !== data) {
            charts[0].setOption(chartOptions(false), true);
            charts[1].setOption(chartOptions(true), true);
            drawnData = data;
        }
    }

    presets.forEach(function(button) {
        button.addEventListener("click", function() {
            if (button.dataset.usagePreset === "all" && scope.preset !== "all") {
                scope.start = "";
                scope.end = "";
            }
            scope.preset = button.dataset.usagePreset;
            load();
        });
    });
    sortButtons.forEach(function(button) {
        button.addEventListener("click", function() {
            var key = button.dataset.usageSort;
            var direction = sort && sort.key === key ? -sort.direction : key === "user" ? 1 : -1;
            sort = {key: key, direction: direction};
            sortButtons.forEach(function(control) {
                var active = control === button;
                var header = control.closest("th");
                var icon = "arrow-down-up";
                if (active) {
                    header.setAttribute("aria-sort", direction > 0 ? "ascending" : "descending");
                    icon = direction > 0 ? "arrow-up" : "arrow-down";
                } else {
                    header.removeAttribute("aria-sort");
                }
                control.querySelector("i").className = "bi bi-" + icon;
            });
            renderUsers();
        });
    });
    dateButton.addEventListener("show.bs.dropdown", function() {
        startInput.value = scope.start;
        endInput.value = scope.end;
        endInput.setCustomValidity("");
    });
    dateForm.addEventListener("input", function() { endInput.setCustomValidity(""); });
    dateForm.addEventListener("submit", function(event) {
        event.preventDefault();
        if (endInput.valueAsNumber < startInput.valueAsNumber) {
            endInput.setCustomValidity("结束日期不能早于开始日期。");
            endInput.reportValidity();
            return;
        }
        scope.preset = null;
        scope.start = startInput.value;
        scope.end = endInput.value;
        bootstrap.Dropdown.getOrCreateInstance(dateButton).hide();
        dateButton.focus();
        load();
    });
    granularity.addEventListener("change", load);
    retry.addEventListener("click", load);
    usersBody.addEventListener("click", function(event) {
        var row = event.target.closest("tr[data-usage-user]");
        if (!row || row.dataset.usageUser === selectedUser) return;
        setRowSelected(usersBody.querySelector(".is-selected"), false);
        selectedUser = row.dataset.usageUser;
        setRowSelected(row, true);
        renderSelectedUser();
    });
    details.addEventListener("toggle", function() { if (details.open) renderDataTable(); });
    if (window.echarts) new ResizeObserver(drawCharts).observe(segmentElement);
    tab.addEventListener("hide.bs.tab", function() {
        if (request) {
            request.abort();
            request = null;
        }
    });

    return {activate: load, refresh: load};
})();
