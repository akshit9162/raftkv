// Command raftkv runs one node of a replicated key-value store.
//
//	raftkv -id 0 -raft 0=127.0.0.1:7000,1=127.0.0.1:7001,2=127.0.0.1:7002 \
//	       -http 0=127.0.0.1:8000,1=127.0.0.1:8001,2=127.0.0.1:8002 -data ./data
package main

import (
	"flag"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/akshit9162/raftkv/kv"
	"github.com/akshit9162/raftkv/raft"
)

func parse(s string) map[int]string {
	out := map[int]string{}
	for _, part := range strings.Split(s, ",") {
		id, addr, ok := strings.Cut(part, "=")
		n, err := strconv.Atoi(id)
		if !ok || err != nil {
			log.Fatalf("bad address list entry %q: want id=host:port", part)
		}
		out[n] = addr
	}
	return out
}

func main() {
	id := flag.Int("id", 0, "this node's id")
	raftAddrs := flag.String("raft", "", "id=host:port for every node's Raft port")
	httpAddrs := flag.String("http", "", "id=host:port for every node's HTTP port")
	dir := flag.String("data", "data", "directory for this node's Raft state")
	flag.Parse()

	peers, web := parse(*raftAddrs), parse(*httpAddrs)
	var others []int
	for p := range peers {
		if p != *id {
			others = append(others, p)
		}
	}
	if err := os.MkdirAll(*dir, 0o755); err != nil {
		log.Fatal(err)
	}
	store, err := raft.NewFileStorage(*dir)
	if err != nil {
		log.Fatal(err)
	}
	apply := make(chan raft.Applied, 1024)
	net := &raft.TCPNet{Addrs: peers, Timeout: 200 * time.Millisecond}
	node := raft.New(*id, others, net, store, raft.DefaultConfig, apply)
	if _, err := raft.Serve(node, peers[*id]); err != nil {
		log.Fatal(err)
	}
	kvs := kv.New(node, apply)
	log.Printf("node %d: raft on %s, http on %s", *id, peers[*id], web[*id])
	log.Fatal(http.ListenAndServe(web[*id], &kv.Handler{Store: kvs, HTTP: web, Timeout: 3 * time.Second}))
}
