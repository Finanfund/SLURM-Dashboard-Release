#!/bin/bash
extract_slurm_job_id() {
  local path="${1%/}"
  local rest jid
  case "$path" in
    */job_[0-9]*|*/job_[0-9]*/*)
      rest="${path#*/job_}"
      jid="${rest%%/*}"
      case "$jid" in
        # Slurm heterogeneous/array cgroups may include + or _ suffixes.
        ''|[!0-9]*) return 1 ;;
      esac
      printf '%s\n' "$jid"
      return 0
      ;;
  esac
  return 1
}

if [ "${1:-}" = "--extract-job-id" ]; then
  [ "$#" -eq 2 ] || exit 2
  extract_slurm_job_id "$2"
  exit $?
fi

head -1 /proc/stat
echo ===SEP===
grep -E "^(MemTotal|MemFree|MemAvailable|Buffers|Cached:)" /proc/meminfo
echo ===SEP===
remote_mono_ns=$(awk '{printf "%.0f\n", $1 * 1000000000}' /proc/uptime 2>/dev/null)
case "$remote_mono_ns" in
  ''|*[!0-9]*) remote_mono_ns=0 ;;
esac
echo "MONO_NS:${remote_mono_ns}"
for d in /sys/fs/cgroup/cpuacct/slurm_$(hostname -s)/uid_*/job_*/; do
  [ -d "$d" ] || continue
  jid=$(basename "$d"); jid=${jid#job_}
  cpu=$(cat "${d}cpuacct.usage" 2>/dev/null || echo -1)
  memd=${d/cpuacct/memory}
  mem=$(cat "${memd}memory.usage_in_bytes" 2>/dev/null || echo -1)
  rss=-1
  file_cache=-1
  if [ -r "${memd}memory.stat" ]; then
    while read -r key value _; do
      case "$key" in
        total_rss) rss=$value ;;
        total_cache) file_cache=$value ;;
      esac
    done < "${memd}memory.stat"
  fi
  echo "JOB:${jid}:${cpu}:${mem}:${rss}:${file_cache}"
done
echo ===SEP===
if [ "${DASHBOARD_GPU_MONITOR:-1}" = "1" ] && command -v nvidia-smi >/dev/null 2>&1; then
  nvidia-smi --query-gpu=index,name,uuid,utilization.gpu,memory.used,memory.total --format=csv,noheader,nounits 2>/dev/null | sed "s/^/GPU:/"
  nvidia-smi --query-compute-apps=pid,gpu_uuid,used_memory --format=csv,noheader,nounits 2>/dev/null | sed "s/^/GPUPROC:/"

  declare -A seen_gpu_tasks=()
  while IFS= read -r -d '' task_file; do
    jid=$(extract_slurm_job_id "$task_file") || continue
    while IFS= read -r pid; do
      case "$pid" in
        ''|*[!0-9]*) continue ;;
      esac
      key="${jid}:${pid}"
      [ -n "${seen_gpu_tasks[$key]:-}" ] && continue
      seen_gpu_tasks[$key]=1
      echo "GPUTASK:${jid}:${pid}"
    done < "$task_file"
  done < <(
    for root in /sys/fs/cgroup/cpuacct/slurm_* \
      /sys/fs/cgroup/system.slice/slurmstepd.scope \
      /sys/fs/cgroup/slurm /sys/fs/cgroup/slurm_*; do
      [ -d "$root" ] || continue
      find "$root" -type f \( -name tasks -o -name cgroup.procs \) -path '*/job_*/*' -print0 2>/dev/null
    done
  )
fi
