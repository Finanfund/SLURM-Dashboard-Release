#!/usr/bin/env bash
set -u

detail=${1:-0}
sort_by=${2:-cpu_pct}
limit=${3:-50}
exclude_root=${4:-1}
proc_root=${DASHBOARD_PROC_ROOT:-/proc}
ps_bin=${DASHBOARD_PS_BIN:-ps}

[[ "$detail" == "1" ]] || detail=0
[[ "$exclude_root" == "0" ]] || exclude_root=1
case "$limit" in ''|*[!0-9]*) limit=50;; esac
(( limit <= 500 )) || limit=500

case "$sort_by" in
    cpu_pct) ps_sort="-pcpu,-pid" ;;
    rss_kb) ps_sort="-rss,-pid" ;;
    mem_pct) ps_sort="-pmem,-pid" ;;
    elapsed) ps_sort="-etimes,-pid" ;;
    pid) ps_sort="-pid" ;;
    *) sort_by="cpu_pct"; ps_sort="-pcpu,-pid" ;;
esac

raw_file=$(mktemp /tmp/dashboard_login_probe_raw.XXXXXX) || exit 1
selected_file=$(mktemp /tmp/dashboard_login_probe_selected.XXXXXX) || {
    rm -f "$raw_file"
    exit 1
}
cleanup() { rm -f "$raw_file" "$selected_file"; }
trap cleanup EXIT INT TERM

"$ps_bin" -eo user:32,pid,stat,etime,etimes,pcpu,pmem,rss,comm \
    --sort="$ps_sort" --no-headers 2>/dev/null > "$raw_file" || true

read -r process_count root_process_count < <(
    awk '{total += 1; if ($1 == "root") root += 1} END {print total + 0, root + 0}' "$raw_file"
)
if (( exclude_root )); then
    eligible_count=$((process_count - root_process_count))
else
    eligible_count=$process_count
fi

awk -v exclude_root="$exclude_root" -v limit="$limit" '
    exclude_root && $1 == "root" {next}
    {print; selected += 1}
    limit > 0 && selected >= limit {exit}
' "$raw_file" > "$selected_file"

echo __HOSTNAME__
hostname 2>/dev/null || uname -n 2>/dev/null || true
echo __LOADAVG__
cat /proc/loadavg 2>/dev/null || true
echo __CPUS__
getconf _NPROCESSORS_ONLN 2>/dev/null || nproc 2>/dev/null || echo 0
echo __MEMINFO__
grep -E '^(MemTotal|MemFree|MemAvailable):' /proc/meminfo 2>/dev/null || true
echo __UPTIME__
cat /proc/uptime 2>/dev/null || true
echo __WHO__
who 2>/dev/null | wc -l
echo __COMMAND_DETAIL__
printf '%s\n' "$detail"
echo __PROCESS_SORT__
printf '%s\n' "$sort_by"
echo __PROCESS_LIMIT__
printf '%s\n' "$limit"
echo __EXCLUDE_ROOT__
printf '%s\n' "$exclude_root"
echo __PROCESS_COUNT__
printf '%s\n' "$eligible_count"
echo __ROOT_PROCESS_COUNT__
printf '%s\n' "$root_process_count"
echo __PS__
cat "$selected_file"

echo __START_TICKS__
while read -r _user pid _rest; do
    [[ "$pid" =~ ^[0-9]+$ ]] || continue
    stat_line=""
    { IFS= read -r stat_line < "$proc_root/$pid/stat"; } 2>/dev/null || continue
    rest=${stat_line##*) }
    read -r -a fields <<< "$rest"
    [[ "${#fields[@]}" -gt 19 && "${fields[19]}" =~ ^[0-9]+$ ]] || continue
    printf '%s %s\n' "$pid" "${fields[19]}"
done < "$selected_file"

echo __CMDLINES__
if (( detail )); then
    while read -r _user pid _rest; do
        [[ "$pid" =~ ^[0-9]+$ && -r "$proc_root/$pid/cmdline" ]] || continue
        printf '%s\t' "$pid"
        tr '\000\t\r\n' '    ' < "$proc_root/$pid/cmdline" 2>/dev/null | head -c 8192 || true
        printf '\n'
    done < "$selected_file"
fi
