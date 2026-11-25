# raftkv

A replicated key-value store in Go, built on a from-scratch implementation of the Raft consensus algorithm (no Raft library).

- **Raft:** leader election with randomized timeouts, log replication, commitment by majority (current-term entries only, per section 5.4.2), and fast log backtracking on conflicts.
- **Durability:** the term and vote are replaced atomically (temp file, fsync, rename). The log is an append-only file of length-prefixed records with one fsync per batch. A record torn by a crash is dropped on restart.
- **Key-value layer:** every operation, reads included, goes through the log, so reads are linearizable. A client id and sequence number make a retried write apply exactly once.
- **Network:** peers talk `net/rpc` over TCP with per-call timeouts and redial. Clients use HTTP, and followers redirect them to the leader with a 307.

## Results

`scripts/failover.sh` runs 3 nodes on one laptop with 16 concurrent writers for 20 s. It kills the leader with `kill -9` at 7 s and restarts it at 13 s:

| | |
|---|---|
| Acknowledged writes | 6,033 (301/s) |
| Latency p50 / p99 | 53 ms / 84 ms (one fsync per write on macOS) |
| Longest gap with no acknowledged write (failover) | 575 ms |
| Acknowledged writes lost | **0** of 6,033, read back after the run |

## Tests

`go test -race ./...` runs the following:

| Test | What it checks |
|---|---|
| ElectsOneLeader | one leader per term, and a stable leader with no failures |
| ReelectsAfterLeaderIsCutOff | a new leader is elected; the old one steps down when it rejoins |
| ReplicatesAndMinorityCannotCommit | a 2-of-5 partition commits nothing; its uncommitted entry is overwritten after healing |
| RestartKeepsCommittedEntries | all nodes crash and restart from disk with the log intact |
| Churn | an unreliable network (10% drops, delays) plus random partitions and crashes. Every applied index is checked across nodes as it happens, and all 5 nodes must agree at the end |
| FileStorage… | append, conflict truncation, reload, torn-tail recovery |
| RetriedWriteAppliesOnce | a late duplicate write does not roll a value back |

## Run

```
go build -o bin/raftkv ./cmd/raftkv
bin/raftkv -id 0 -raft 0=127.0.0.1:7000,1=127.0.0.1:7001,2=127.0.0.1:7002 \
           -http 0=127.0.0.1:8000,1=127.0.0.1:8001,2=127.0.0.1:8002 -data data/0
curl -L -X PUT --data hello 127.0.0.1:8001/kv/greeting   # any node; -L follows the redirect
curl -L 127.0.0.1:8000/kv/greeting
```

## Not implemented

Snapshots and log compaction (the log grows without bound), cluster membership changes, and lease-based reads (reads pay a full log round trip).
