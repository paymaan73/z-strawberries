#!/bin/bash
# Samples RSS (MB) and CPU (%) of a process once per second: sample.sh PID > file
while kill -0 "$1" 2>/dev/null; do
  ps -o rss=,%cpu= -p "$1" | awk -v t="$(date +%H:%M:%S)" '{printf "%s rss_mb=%d cpu=%s\n", t, $1/1024, $2}'
  sleep 1
done
