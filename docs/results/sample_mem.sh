#!/usr/bin/env bash
# Sample each running twin container's cgroup memory every INTERVAL seconds until STOP_FILE exists.
# Columns: ISO time, container, memory.current (incl. page cache), anon (process memory, what an
# OOM kill is about), file (page cache), oom_kill count. Bytes. One line per container per tick.
# Usage: sample_mem.sh OUT.csv STOP_FILE [INTERVAL]
set -u
out=$1 stop=$2 interval=${3:-5}
echo "time,container,current,anon,file,oom_kill" > "$out"
while [ ! -e "$stop" ]; do
  now=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  for c in $(docker ps --format '{{.Names}}'); do
    docker exec "$c" sh -c '
      cur=$(cat /sys/fs/cgroup/memory.current)
      anon=$(awk "/^anon /{print \$2}" /sys/fs/cgroup/memory.stat)
      file=$(awk "/^file /{print \$2}" /sys/fs/cgroup/memory.stat)
      oom=$(awk "/^oom_kill /{print \$2}" /sys/fs/cgroup/memory.events)
      echo "$cur,$anon,$file,$oom"' 2>/dev/null | sed "s/^/$now,$c,/" >> "$out" &
  done
  wait
  sleep "$interval"
done
