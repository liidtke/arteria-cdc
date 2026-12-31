#!/usr/bin/env bash
# Sample CPU, memory, I/O and thread counts from Podman container cgroup v2 paths.
#
# Usage:
#   sample-cgroup.sh [--duration SEC] [--interval-ms MS] [--output CSV] CONTAINER...
#
# For every container the cgroup v2 directory is resolved from the container's init PID:
#   podman inspect --format '{{.State.Pid}}' CONTAINER -> /proc/<pid>/cgroup
# Samples are written as CSV to --output (default: stdout, use "-" for stdout).
# A duration of 0 (the default) samples until SIGTERM/SIGINT.
set -euo pipefail

usage() {
  cat <<'EOF'
Usage: sample-cgroup.sh [OPTIONS] CONTAINER...

Sample cgroup v2 CPU, memory, I/O and thread counters for one or more Podman containers.

Options:
  --duration SEC      Stop after SEC seconds (default: 0, run until signalled)
  --interval-ms MS    Sampling interval in milliseconds (default: 200)
  --output CSV        Write CSV to CSV, or "-" for stdout (default: "-")
  -h, --help          Show this help

Output columns:
  timestamp_ms,container,cpu_usec,cpu_usec_delta,cpu_user_usec,cpu_system_usec,
  rss_bytes,threads,memory_current_bytes,memory_peak_bytes,anon_bytes,file_bytes,
  io_rbytes,io_wbytes
EOF
}

die() {
  echo "sample-cgroup: $*" >&2
  exit 2
}

is_uint() {
  [[ "${1:-}" =~ ^[0-9]+$ ]]
}

validate_duration() {
  [[ "${1:-}" =~ ^[0-9]+([.][0-9]+)?$ ]] || die "--duration must be a non-negative number of seconds (0 = until signalled)"
}

INTERVAL_MS=200
DURATION_SEC=""
OUTPUT="-"
CONTAINERS=()

while (($# > 0)); do
  case "$1" in
    --duration)
      (($# >= 2)) || die "--duration requires a value"
      DURATION_SEC="$2"
      shift 2
      ;;
    --interval-ms)
      (($# >= 2)) || die "--interval-ms requires a value"
      INTERVAL_MS="$2"
      is_uint "$INTERVAL_MS" && ((INTERVAL_MS > 0)) || die "--interval-ms must be a positive integer"
      shift 2
      ;;
    --output)
      (($# >= 2)) || die "--output requires a path or '-'"
      OUTPUT="$2"
      [[ -n "$OUTPUT" ]] || die "--output cannot be empty"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    --)
      shift
      CONTAINERS+=("$@")
      break
      ;;
    -*)
      die "unknown option: $1 (see --help)"
      ;;
    *)
      CONTAINERS+=("$1")
      shift
      ;;
  esac
done

((${#CONTAINERS[@]} > 0)) || die "at least one CONTAINER is required (see --help)"
command -v podman >/dev/null 2>&1 || die "podman not found in PATH"
[[ -e /sys/fs/cgroup/cgroup.controllers ]] || die "cgroup v2 is not mounted at /sys/fs/cgroup"

DURATION_MS=0
if [[ -n "$DURATION_SEC" ]]; then
  validate_duration "$DURATION_SEC"
  DURATION_MS="$(awk -v s="$DURATION_SEC" 'BEGIN { printf "%.0f", s * 1000 }')"
fi

now_ms() {
  date +%s%3N
}

# Resolve a container's cgroup v2 directory from its init PID's /proc/<pid>/cgroup.
resolve_cgroup() {
  local container="$1" pid cg line
  pid="$(podman inspect --format '{{.State.Pid}}' "$container" 2>/dev/null)" || return 1
  [[ "$pid" =~ ^[0-9]+$ ]] && ((pid > 0)) || return 1
  [[ -r "/proc/${pid}/cgroup" ]] || return 1
  cg=""
  while IFS= read -r line; do
    if [[ "$line" == 0::* ]]; then
      cg="${line#0::}"
      break
    fi
  done < "/proc/${pid}/cgroup"
  [[ -n "$cg" ]] || return 1
  local dir="/sys/fs/cgroup${cg}"
  [[ "$dir" != "/" ]] && dir="${dir%/}"
  [[ -f "$dir/cpu.stat" && -r "$dir/cgroup.procs" ]] || return 1
  printf '%s' "$dir"
}

declare -A CGROUP_DIR=()
declare -A LAST_CPU=()
for container in "${CONTAINERS[@]}"; do
  dir="$(resolve_cgroup "$container")" || die "cannot resolve cgroup v2 path for container '$container' (is it running?)"
  CGROUP_DIR["$container"]="$dir"
done

if [[ "$OUTPUT" == "-" ]]; then
  exec 3>&1
else
  out_dir="$(dirname -- "$OUTPUT")"
  if [[ -n "$out_dir" && "$out_dir" != "." && ! -d "$out_dir" ]]; then
    mkdir -p -- "$out_dir" || die "cannot create output directory: $out_dir"
  fi
  exec 3>"$OUTPUT" || die "cannot open output file: $OUTPUT"
fi

printf '%s\n' 'timestamp_ms,container,cpu_usec,cpu_usec_delta,cpu_user_usec,cpu_system_usec,rss_bytes,threads,memory_current_bytes,memory_peak_bytes,anon_bytes,file_bytes,io_rbytes,io_wbytes' >&3

# Reads one sample for a container and writes a CSV row to fd 3.
sample_container() {
  local container="$1" ts="$2" dir="${CGROUP_DIR[$container]}"
  if [[ ! -f "$dir/cpu.stat" ]]; then
    local new_dir
    new_dir="$(resolve_cgroup "$container")" || return 1
    CGROUP_DIR["$container"]="$new_dir"
    dir="$new_dir"
  fi

  local key val line token
  local cpu_usec=0 cpu_user_usec=0 cpu_system_usec=0
  while read -r key val _; do
    case "$key" in
      usage_usec) cpu_usec="$val" ;;
      user_usec) cpu_user_usec="$val" ;;
      system_usec) cpu_system_usec="$val" ;;
    esac
  done < "$dir/cpu.stat"

  local prev="${LAST_CPU[$container]:-}"
  local cpu_delta=0
  if [[ -n "$prev" && "$cpu_usec" =~ ^[0-9]+$ && "$prev" =~ ^[0-9]+$ ]] && ((cpu_usec >= prev)); then
    cpu_delta=$((cpu_usec - prev))
  fi
  LAST_CPU["$container"]="$cpu_usec"

  local memory_current=0 memory_peak=0 anon=0 file=0
  [[ -r "$dir/memory.current" ]] && memory_current="$(<"$dir/memory.current")"
  [[ -r "$dir/memory.peak" ]] && memory_peak="$(<"$dir/memory.peak")"
  if [[ -r "$dir/memory.stat" ]]; then
    while read -r key val _; do
      case "$key" in
        anon) anon="$val" ;;
        file) file="$val" ;;
      esac
    done < "$dir/memory.stat"
  fi

  local io_rbytes=0 io_wbytes=0
  if [[ -r "$dir/io.stat" ]]; then
    while read -r line; do
      [[ -n "$line" ]] || continue
      for token in $line; do
        case "$token" in
          rbytes=*) val="${token#rbytes=}"; [[ "$val" =~ ^[0-9]+$ ]] && io_rbytes=$((io_rbytes + val)) ;;
          wbytes=*) val="${token#wbytes=}"; [[ "$val" =~ ^[0-9]+$ ]] && io_wbytes=$((io_wbytes + val)) ;;
        esac
      done
    done < "$dir/io.stat"
  fi

  local rss_bytes=0 threads=0 pid status line_val
  while read -r pid; do
    [[ "$pid" =~ ^[0-9]+$ ]] || continue
    status="/proc/${pid}/status"
    [[ -r "$status" ]] || continue
    while IFS= read -r line; do
      case "$line" in
        VmRSS:*)
          line_val="${line#VmRSS:}"
          line_val="${line_val%%kB*}"
          line_val="${line_val//[[:space:]]/}"
          [[ "$line_val" =~ ^[0-9]+$ ]] && rss_bytes=$((rss_bytes + line_val * 1024))
          ;;
        Threads:*)
          line_val="${line#Threads:}"
          line_val="${line_val//[[:space:]]/}"
          [[ "$line_val" =~ ^[0-9]+$ ]] && threads=$((threads + line_val))
          ;;
      esac
    done < "$status"
  done < "$dir/cgroup.procs"

  printf '%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s\n' \
    "$ts" "$container" "${cpu_usec:-0}" "$cpu_delta" "${cpu_user_usec:-0}" "${cpu_system_usec:-0}" \
    "$rss_bytes" "$threads" "${memory_current:-0}" "${memory_peak:-0}" \
    "${anon:-0}" "${file:-0}" "$io_rbytes" "$io_wbytes" >&3
}

STOP=0
SLEEP_PID=""
on_signal() {
  STOP=1
  if [[ -n "$SLEEP_PID" ]]; then
    kill "$SLEEP_PID" 2>/dev/null || true
  fi
}
trap on_signal INT TERM

START_MS="$(now_ms)"
DEADLINE_MS=0
if ((DURATION_MS > 0)); then
  DEADLINE_MS=$((START_MS + DURATION_MS))
fi

while ((STOP == 0)); do
  ts="$(now_ms)"
  for container in "${CONTAINERS[@]}"; do
    if ! sample_container "$container" "$ts"; then
      echo "sample-cgroup: cgroup for container '$container' became unavailable" >&2
      exit 1
    fi
  done

  ((STOP == 0)) || break
  if ((DURATION_MS > 0)); then
    now="$(now_ms)"
    remaining=$((DEADLINE_MS - now))
    ((remaining > 0)) || break
    sleep_ms=$((remaining < INTERVAL_MS ? remaining : INTERVAL_MS))
  else
    sleep_ms=$INTERVAL_MS
  fi

  sleep_s="$(awk -v ms="$sleep_ms" 'BEGIN { printf "%.3f", ms / 1000 }')"
  sleep "$sleep_s" &
  SLEEP_PID=$!
  wait "$SLEEP_PID" 2>/dev/null || true
  SLEEP_PID=""
done

exec 3>&-
exit 0
