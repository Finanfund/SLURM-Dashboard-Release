(function(global) {
    "use strict";

    function pathKey(path) {
        var value = String(path || "/").replace(/\\/g, "/");
        if (/^[A-Za-z]:\/?$/.test(value)) return value.charAt(0).toUpperCase() + ":/";
        value = value.replace(/\/+$/, "");
        return value || "/";
    }

    function itemKey(item) {
        return String(item && item.target || "mgmt") + "\u0000" + pathKey(item && item.path);
    }

    function cloneItem(item) {
        return {
            target: String(item && item.target || "mgmt"),
            path: pathKey(item && item.path),
            name: String(item && item.name || ""),
            type: item && item.type === "dir" ? "dir" : "file",
            can_read: !item || item.can_read !== false,
            can_edit: !!(item && item.can_edit),
            can_mutate: !!(item && item.can_mutate)
        };
    }

    function createState(onChange) {
        var selected = Object.create(null);
        var visible = [];
        var anchorKey = "";
        var clipboard = null;

        function notify(reason) {
            if (typeof onChange === "function") onChange(reason || "change");
        }

        function selectedItems() {
            return Object.keys(selected).map(function(key) { return cloneItem(selected[key]); });
        }

        function replaceSelection(items, anchor) {
            selected = Object.create(null);
            (items || []).forEach(function(item) {
                var normalized = cloneItem(item);
                selected[itemKey(normalized)] = normalized;
            });
            anchorKey = anchor ? itemKey(anchor) : ((items || []).length ? itemKey(items[items.length - 1]) : "");
            notify("selection");
        }

        function select(item, options) {
            options = options || {};
            var normalized = cloneItem(item);
            var key = itemKey(normalized);
            var additive = !!options.additive;
            var range = !!options.range;

            if (range && anchorKey) {
                var start = -1;
                var end = -1;
                for (var i = 0; i < visible.length; i++) {
                    var visibleKey = itemKey(visible[i]);
                    if (visibleKey === anchorKey) start = i;
                    if (visibleKey === key) end = i;
                }
                if (start >= 0 && end >= 0) {
                    if (!additive) selected = Object.create(null);
                    var low = Math.min(start, end);
                    var high = Math.max(start, end);
                    for (var j = low; j <= high; j++) {
                        var ranged = cloneItem(visible[j]);
                        selected[itemKey(ranged)] = ranged;
                    }
                    notify("selection");
                    return;
                }
            }

            if (additive) {
                if (selected[key]) {
                    delete selected[key];
                    if (anchorKey === key) {
                        anchorKey = "";
                        for (var visibleIndex = visible.length - 1; visibleIndex >= 0; visibleIndex--) {
                            var candidateKey = itemKey(visible[visibleIndex]);
                            if (selected[candidateKey]) {
                                anchorKey = candidateKey;
                                break;
                            }
                        }
                    }
                } else {
                    selected[key] = normalized;
                    anchorKey = key;
                }
            } else {
                selected = Object.create(null);
                selected[key] = normalized;
                anchorKey = key;
            }
            notify("selection");
        }

        function selectAll(items) {
            replaceSelection(items || visible, (items || visible).slice(-1)[0]);
        }

        function clearSelection(silent) {
            selected = Object.create(null);
            anchorKey = "";
            if (!silent) notify("selection");
        }

        function setVisibleItems(items) {
            visible = (items || []).map(cloneItem);
        }

        function setClipboard(mode, items) {
            if (mode !== "copy" && mode !== "move") throw new Error("Unsupported clipboard mode");
            var normalized = (items || []).map(cloneItem);
            if (!normalized.length) {
                clipboard = null;
            } else {
                clipboard = {
                    mode: mode,
                    target: normalized[0].target,
                    items: normalized,
                    createdAt: Date.now()
                };
            }
            notify("clipboard");
            return getClipboard();
        }

        function getClipboard() {
            if (!clipboard) return null;
            return {
                mode: clipboard.mode,
                target: clipboard.target,
                items: clipboard.items.map(cloneItem),
                createdAt: clipboard.createdAt
            };
        }

        function clearClipboard() {
            clipboard = null;
            notify("clipboard");
        }

        function isSelected(item) {
            return !!selected[itemKey(item)];
        }

        function isMoveSource(item) {
            if (!clipboard || clipboard.mode !== "move") return false;
            var key = itemKey(item);
            return clipboard.items.some(function(source) { return itemKey(source) === key; });
        }

        return {
            itemKey: itemKey,
            cloneItem: cloneItem,
            selectedItems: selectedItems,
            replaceSelection: replaceSelection,
            select: select,
            selectAll: selectAll,
            clearSelection: clearSelection,
            setVisibleItems: setVisibleItems,
            setClipboard: setClipboard,
            getClipboard: getClipboard,
            clearClipboard: clearClipboard,
            isSelected: isSelected,
            isMoveSource: isMoveSource
        };
    }

    global.DashboardFileManager = {
        createState: createState,
        itemKey: itemKey
    };
})(window);
