#!/usr/bin/env bash
# Start a 3-node cluster on localhost, write with the bench for 20s, kill -9 the leader at 7s and
# restart it at 13s, then check every acknowledged write is still readable.
set -euo pipefail
cd "$(dirname "$0")/.."
go build -o bin/raftkv ./cmd/raftkv
go build -o bin/bench ./cmd/bench
RAFT=0=127.0.0.1:7000,1=127.0.0.1:7001,2=127.0.0.1:7002
HTTP=0=127.0.0.1:8000,1=127.0.0.1:8001,2=127.0.0.1:8002
rm -rf data && mkdir -p data logs
start() { bin/raftkv -id "$1" -raft $RAFT -http $HTTP -data "data/$1" >"logs/$1.log" 2>&1 & echo $! >"data/$1.pid"; }
for i in 0 1 2; do start $i; done
trap 'for i in 0 1 2; do kill $(cat data/$i.pid) 2>/dev/null || true; done' EXIT
sleep 2
leader=$(curl -s 127.0.0.1:8000/status | sed -E 's/.*"leader":([0-9-]+).*/\1/')
echo "leader is node $leader"
bin/bench -duration 20s &
bench=$!
sleep 7
echo "kill -9 leader (node $leader)"
kill -9 "$(cat data/$leader.pid)"
sleep 6
echo "restart node $leader"
start "$leader"
wait $bench
