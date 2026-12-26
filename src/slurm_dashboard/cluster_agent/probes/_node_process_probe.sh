#!/bin/bash
echo __HOSTNAME__
hostname 2>/dev/null || uname -n 2>/dev/null || true
echo __LOADAVG__
cat /proc/loadavg 2>/dev/null || true
echo __CPUS__
getconf _NPROCESSORS_ONLN 2>/dev/null || nproc 2>/dev/null || echo 0
echo __MEMINFO__
grep -E "^(MemTotal|MemFree|MemAvailable):" /proc/meminfo 2>/dev/null || true
echo __UPTIME__
cat /proc/uptime 2>/dev/null || true

limit="${DASHBOARD_NODE_PROC_LIMIT:-100}"
case "$limit" in ''|*[!0-9]*) limit=100;; esac
sort_by="${DASHBOARD_NODE_PROC_SORT:-cpu_pct}"
exclude_root="${DASHBOARD_NODE_PROC_EXCLUDE_ROOT:-1}"
case "$sort_by" in cpu_pct|rss_kb|mem_pct|elapsed|pid) ;; *) sort_by=cpu_pct;; esac
[ "$exclude_root" = "0" ] || exclude_root=1

pairs=$(mktemp /tmp/dashboard_node_proc.XXXXXX 2>/dev/null || true)
[ -n "$pairs" ] || exit 0
process_count=0
root_process_count=0
eligible_count=0
selected=""

host_short=$(hostname -s 2>/dev/null || hostname 2>/dev/null || true)
for ctl in freezer cpuset cpuacct cpu,cpuacct memory devices; do
  base="/sys/fs/cgroup/${ctl}/slurm_${host_short}"
  [ -d "$base" ] || continue
  find "$base" -path "*/job_*/*" -type f \( -name cgroup.procs -o -name tasks \) 2>/dev/null | while read -r t; do
    [ -r "$t" ] || continue
    rest=${t#*/job_}
    jid=${rest%%/*}
    case "$jid" in ''|*[!0-9]*) continue;; esac
    while read -r pid; do
      case "$pid" in ''|*[!0-9]*) continue;; esac
      [ -d "/proc/$pid" ] || continue
      printf '%s %s\n' "$pid" "$jid" >> "$pairs"
    done < "$t"
  done
done

if [ -s "$pairs" ]; then
  pairs_unique="${pairs}.u"
  candidates="${pairs}.candidates"
  ranked="${pairs}.ranked"
  selected="${pairs}.selected"
  : > "$candidates"
  awk '!seen[$1]++ {print}' "$pairs" > "$pairs_unique"

  declare -A job_by_pid
  pid_csv=""
  while read -r pid jid; do
    job_by_pid["$pid"]="$jid"
    pid_csv="${pid_csv:+$pid_csv,}$pid"
  done < "$pairs_unique"

  if [ -n "$pid_csv" ]; then
    while read -r pid user state elapsed etimes cpu_pct mem_pct rss_kb cmd; do
      [ -n "${job_by_pid[$pid]:-}" ] || continue
      printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
        "${job_by_pid[$pid]}" "$pid" "$user" "$state" "$elapsed" "$etimes" \
        "$cpu_pct" "$mem_pct" "$rss_kb" "$cmd"
    done < <(ps -p "$pid_csv" -o pid=,user:32=,stat=,etime=,etimes=,pcpu=,pmem=,rss=,comm= --no-headers 2>/dev/null) > "$candidates"
  fi

  process_count=$(awk 'END {print NR + 0}' "$candidates")
  root_process_count=$(awk -F $'\t' '$3 == "root" {count += 1} END {print count + 0}' "$candidates")
  if [ "$exclude_root" = "1" ]; then
    eligible_count=$((process_count - root_process_count))
    awk -F $'\t' '$3 != "root"' "$candidates" > "${candidates}.eligible"
  else
    eligible_count=$process_count
    cp "$candidates" "${candidates}.eligible"
  fi

  case "$sort_by" in
    rss_kb) sort_key=9 ;;
    mem_pct) sort_key=8 ;;
    elapsed) sort_key=6 ;;
    pid) sort_key=2 ;;
    *) sort_key=7 ;;
  esac
  LC_ALL=C sort -t $'\t' -k"${sort_key}","${sort_key}"nr -k2,2nr "${candidates}.eligible" > "$ranked"
  if [ "$limit" -gt 0 ]; then
    awk -v limit="$limit" 'NR <= limit' "$ranked" > "$selected"
  else
    cp "$ranked" "$selected"
  fi

  rm -f "$pairs_unique" "$candidates" "${candidates}.eligible" "$ranked"
fi

echo __PROCESS_COUNT__
printf '%s\n' "$eligible_count"
echo __ROOT_PROCESS_COUNT__
printf '%s\n' "$root_process_count"
echo __PS__

if [ -n "$selected" ] && [ -f "$selected" ]; then
  while IFS=$'\t' read -r jid pid user state elapsed etimes cpu_pct mem_pct rss_kb cmd; do
    if [ "${DASHBOARD_NODE_PROC_DETAIL:-0}" = "1" ] && [ -r "/proc/$pid/cmdline" ]; then
      detail_cmd=$(tr '\000\t\r\n' '    ' < "/proc/$pid/cmdline" 2>/dev/null | head -c 4096)
      [ -n "$detail_cmd" ] && cmd="$detail_cmd"
    fi
    printf 'PROC\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
      "$jid" "$pid" "$user" "$state" "$elapsed" "$etimes" \
      "$cpu_pct" "$mem_pct" "$rss_kb" "$cmd"
  done < "$selected"
  rm -f "$selected"
fi
rm -f "$pairs"
