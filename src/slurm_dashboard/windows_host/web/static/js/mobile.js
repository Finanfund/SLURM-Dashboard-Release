/* Responsive presentation only. Reuses the existing data, actions and permissions. */
var DashboardMobile = (function() {
    "use strict";
    var media = window.matchMedia("(max-width: 767px)");
    var expanded = new Set();
    var rowSequence = 0;
    var primaryLabels = ["ID", "名称", "用户", "状态", "PID", "CPU%", "MEM%", "内存"];
    var sortState = {
        jobsBody: ["jobSortCol", "jobSortAsc"],
        historyBody: ["historySortCol", "historySortAsc"],
        loginNodeProcesses: ["loginSortCol", "loginSortAsc"]
    };

    function decorateRows(body) {
        if (!body || !media.matches) return;
        var table = body.closest("table");
        table.classList.add("mobile-card-table");
        var headings = Array.from(table.querySelectorAll("thead th:not(.d-none)"));
        Array.from(body.rows).forEach(function(row) {
            if (row.querySelector("[colspan]") || row.querySelector(".mobile-card-toggle")) return;
            var cells = Array.from(row.cells);
            var key = body.id + ":" + (row.dataset.mobileKey || row.dataset.jobId);
            var rowId = "mobileRow_" + (++rowSequence);
            var detailsIds = [];
            row.classList.add("mobile-data-row");
            row.classList.toggle("mobile-row-open", expanded.has(key));
            cells.forEach(function(cell, index) {
                var label = headings[index] ? headings[index].textContent.trim() : "";
                cell.dataset.label = label;
                cell.classList.toggle("mobile-secondary", primaryLabels.indexOf(label) < 0);
                if (cell.classList.contains("mobile-secondary")) {
                    cell.id = rowId + "_" + index;
                    detailsIds.push(cell.id);
                }
                cell.classList.toggle("mobile-wide", ["名称", "命令", "操作"].indexOf(label) >= 0);
                if (cell.title && (label === "名称" || label === "命令")) {
                    var short = document.createElement("span");
                    short.className = "mobile-short-value";
                    while (cell.firstChild) short.appendChild(cell.firstChild);
                    cell.appendChild(short);
                    var full = document.createElement("span");
                    full.className = "mobile-full-value";
                    full.textContent = cell.title;
                    cell.appendChild(full);
                }
            });
            var toggleCell = row.insertCell();
            toggleCell.className = "mobile-card-toggle";
            var toggle = document.createElement("button");
            toggle.type = "button";
            toggle.className = "btn btn-sm";
            toggle.setAttribute("aria-controls", detailsIds.join(" "));
            function sync() {
                var open = row.classList.contains("mobile-row-open");
                var text = document.createElement("span");
                text.className = "mobile-detail-label";
                text.textContent = open ? "收起详情与操作" : "详情与操作";
                var icon = document.createElement("i");
                icon.className = "bi " + (open ? "bi-chevron-up" : "bi-chevron-down");
                icon.setAttribute("aria-hidden", "true");
                toggle.replaceChildren(text, icon);
                toggle.setAttribute("aria-expanded", String(open));
            }
            toggle.addEventListener("click", function(event) {
                event.stopPropagation();
                if (row.classList.toggle("mobile-row-open")) {
                    // A bounded view-state cache, never persisted to desktop settings.
                    if (expanded.size >= 100) expanded.delete(expanded.values().next().value);
                    expanded.add(key);
                } else expanded.delete(key);
                sync();
            });
            sync();
            toggleCell.appendChild(toggle);
        });
        var sort = document.getElementById("mobileSort_" + body.id);
        if (sort && sortState[body.id]) {
            var fields = sortState[body.id];
            var selected = Array.from(sort.options).find(function(option) {
                return option.dataset.field === String(S[fields[0]]);
            });
            if (selected) sort.value = selected.value;
            var direction = document.getElementById("mobileDirection_" + body.id);
            direction.textContent = S[fields[1]] ? "升序 ↑" : "降序 ↓";
        }
    }

    function addSort(body) {
        var headers = Array.from(body.closest("table").querySelectorAll("th.sortable"));
        var bar = document.createElement("div");
        bar.className = "mobile-only mobile-sort";
        var label = document.createElement("label");
        label.textContent = "排序";
        var select = document.createElement("select");
        select.className = "form-select form-select-sm";
        select.id = label.htmlFor = "mobileSort_" + body.id;
        headers.forEach(function(header, i) {
            var option = document.createElement("option");
            option.value = String(i);
            option.textContent = header.textContent.trim();
            var field = (header.getAttribute("onclick") || "").match(/'([^']+)'/);
            option.dataset.field = field ? field[1] : "";
            select.appendChild(option);
        });
        select.addEventListener("change", function() { headers[Number(select.value)].click(); });
        var direction = document.createElement("button");
        direction.type = "button";
        direction.className = "btn btn-sm btn-outline-secondary";
        direction.id = "mobileDirection_" + body.id;
        direction.setAttribute("aria-label", "切换排序方向");
        direction.addEventListener("click", function() { headers[Number(select.value)].click(); });
        bar.append(label, select, direction);
        body.closest(".tab-scroll-area").before(bar);
        decorateRows(body);
    }

    function decorateFiles(body) {
        if (!body || !media.matches) return;
        var headers = Array.from(document.querySelectorAll("#fileTableHead th"));
        Array.from(body.rows).forEach(function(row) {
            if (!row.classList.contains("file-row") || row.querySelector(".mobile-file-menu")) return;
            Array.from(row.cells).forEach(function(cell, index) {
                var key = headers[index] && headers[index].dataset.fileCol;
                if (key) cell.dataset.mobileFileCol = key;
                if (key === "select") {
                    var checkbox = cell.querySelector("input");
                    if (checkbox) {
                        var label = document.createElement("label");
                        label.className = "mobile-selection-label";
                        label.appendChild(checkbox);
                        // Let the label activate its checkbox exactly once; the label's
                        // initial click must neither select twice nor open the row.
                        label.addEventListener("click", function(event) {
                            if (event.target === label) event.stopPropagation();
                        });
                        cell.appendChild(label);
                    }
                }
            });
            // Keep touch multi-selection available without rewriting desktop preferences.
            if (!row.querySelector(".file-select-checkbox")) {
                var selectCell = row.insertCell();
                selectCell.className = "mobile-only mobile-selection-fallback file-cell file-cell-select";
                var checkbox = document.createElement("input");
                checkbox.type = "checkbox";
                checkbox.className = "form-check-input file-select-checkbox";
                checkbox.dataset.action = "select-entry";
                checkbox.setAttribute("aria-label", "选择 " + row.dataset.name);
                checkbox.checked = FILE_MANAGER.isSelected(fileItemFromRow(row));
                var label = document.createElement("label");
                label.appendChild(checkbox);
                label.addEventListener("click", function(event) {
                    if (event.target.tagName === "LABEL") event.stopPropagation();
                });
                selectCell.appendChild(label);
            }
            var cell = row.insertCell();
            cell.className = "mobile-only mobile-file-menu";
            var button = document.createElement("button");
            button.type = "button";
            button.className = "btn btn-sm btn-outline-secondary";
            button.setAttribute("aria-label", "文件操作：" + row.dataset.name);
            button.innerHTML = '<i class="bi bi-three-dots" aria-hidden="true"></i>';
            button.addEventListener("click", function(event) {
                showFileContextMenu(event, fileItemFromRow(row));
                var menu = document.getElementById("fileContextMenu");
                var info = Array.from(row.cells).filter(function(cell) {
                    return ["size", "mtime", "owner", "perm", "ext"].indexOf(cell.dataset.mobileFileCol) >= 0;
                }).map(function(cell) {
                    var heading = headers.find(function(header) { return header.dataset.fileCol === cell.dataset.mobileFileCol; });
                    return (heading ? heading.textContent.trim() + ": " : "") + cell.textContent.trim();
                });
                var summary = document.createElement("div");
                summary.className = "px-2 py-2 small text-muted";
                summary.style.overflowWrap = "anywhere";
                summary.textContent = row.dataset.name + " · " + info.join(" · ");
                menu.prepend(summary);
                contextMenuButton(menu, "关闭菜单", "bi bi-x-lg", function() { menu.classList.add("d-none"); }, false);
                menu.lastElementChild.classList.add("mobile-menu-close");
                menu.prepend(menu.lastElementChild);
            });
            cell.appendChild(button);
        });
        syncFileControls();
    }

    function visibleFileItems() {
        return (S._fileRenderedEntries || []).map(function(entry) {
            return fileEntryItem(entry, fileEntryPathForLocation(entry, S._fileRenderedLocation), entry.target || S.fileTarget);
        });
    }

    function syncFileControls(items) {
        if (!media.matches) return;
        var select = document.getElementById("mobileFileSort");
        if (select) select.value = S.fileSortCol;
        var direction = document.getElementById("mobileFileDirection");
        if (direction) direction.textContent = S.fileSortAsc ? "升序 ↑" : "降序 ↓";
        var button = document.getElementById("mobileFileSelectAll");
        items = items || visibleFileItems();
        if (button) {
            var all = items.length > 0 && items.every(function(item) { return FILE_MANAGER.isSelected(item); });
            button.textContent = all ? "取消全选" : "全选";
            button.setAttribute("aria-pressed", String(all));
            button.disabled = !items.length;
        }
    }

    function clearMobileRows() {
        document.querySelectorAll(".mobile-card-toggle,.mobile-file-menu,.mobile-selection-fallback").forEach(function(el) { el.remove(); });
        document.querySelectorAll(".mobile-data-row").forEach(function(row) {
            row.classList.remove("mobile-data-row", "mobile-row-open");
            Array.from(row.cells).forEach(function(cell) {
                cell.classList.remove("mobile-secondary", "mobile-wide");
                delete cell.dataset.label;
                if (cell.id.indexOf("mobileRow_") === 0) cell.removeAttribute("id");
                var short = cell.querySelector(".mobile-short-value");
                var full = cell.querySelector(".mobile-full-value");
                if (full) full.remove();
                if (short) short.replaceWith.apply(short, Array.from(short.childNodes));
            });
        });
        document.querySelectorAll(".mobile-selection-label").forEach(function(label) { label.replaceWith(label.firstChild); });
    }

    document.addEventListener("DOMContentLoaded", function() {
        var tools = document.getElementById("navbarTools");
        var trigger = document.getElementById("mobileToolsToggle");
        function closeTools() {
            tools.classList.remove("mobile-open");
            trigger.setAttribute("aria-expanded", "false");
        }
        trigger.addEventListener("click", function() {
            trigger.setAttribute("aria-expanded", String(tools.classList.toggle("mobile-open")));
        });
        document.querySelectorAll("[data-mobile-toggle]").forEach(function(button) {
            button.addEventListener("click", function() {
                var panel = document.getElementById(button.dataset.mobileToggle);
                button.setAttribute("aria-expanded", String(panel.classList.toggle("mobile-open")));
            });
        });
        var icons = {
            cluster: "bi-grid", jobs: "bi-list-task", history: "bi-clock-history",
            usage: "bi-bar-chart-line", files: "bi-folder2", loginnode: "bi-activity"
        };
        document.querySelectorAll("#mainTabs .nav-link").forEach(function(link) {
            var icon = document.createElement("i");
            icon.className = "mobile-only mobile-nav-icon bi " + icons[link.dataset.tab];
            icon.setAttribute("aria-hidden", "true");
            link.prepend(icon);
            link.addEventListener("shown.bs.tab", function() {
                document.getElementById("mobilePageTitle").textContent = link.textContent.trim();
                closeTools();
            });
        });
        Object.keys(sortState).forEach(function(id) { addSort(document.getElementById(id)); });
        document.getElementById("mobileFileSelectAll").addEventListener("click", function() {
            var items = visibleFileItems();
            if (items.length && items.every(function(item) { return FILE_MANAGER.isSelected(item); })) FILE_MANAGER.clearSelection();
            else FILE_MANAGER.selectAll(items);
        });
        document.addEventListener("keydown", function(event) { if (event.key === "Escape") closeTools(); });
        media.addEventListener("change", function() {
            closeTools();
            if (media.matches) {
                Object.keys(sortState).forEach(function(id) { decorateRows(document.getElementById(id)); });
                decorateFiles(document.getElementById("filesBody"));
            } else clearMobileRows();
        });
    });
    return {isPhone: function() { return media.matches; }, decorateRows: decorateRows, decorateFiles: decorateFiles, syncFileControls: syncFileControls};
})();
