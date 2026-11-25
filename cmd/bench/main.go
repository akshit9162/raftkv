// Command bench drives a raftkv cluster with concurrent writers and reports throughput, latency
// percentiles, failed requests, and the longest stretch with no successful write (the failover gap
// when a leader is killed mid-run). After the run it reads back every acknowledged write.
//
//	bench -nodes 127.0.0.1:8000,127.0.0.1:8001,127.0.0.1:8002 -clients 16 -duration 20s
package main

import (
	"bytes"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

func main() {
	nodes := strings.Split(*flag.String("nodes", "127.0.0.1:8000,127.0.0.1:8001,127.0.0.1:8002", "HTTP addresses"), ",")
	clients := flag.Int("clients", 16, "concurrent writers")
	dur := flag.Duration("duration", 20*time.Second, "how long to write")
	flag.Parse()
	nodes = strings.Split(flag.Lookup("nodes").Value.String(), ",")

	hc := &http.Client{Timeout: 4 * time.Second}
	var mu sync.Mutex
	var lat []time.Duration
	acked := map[string]string{}
	failed := 0
	lastOK := time.Now()
	maxGap := time.Duration(0)
	start := time.Now()
	var wg sync.WaitGroup
	for c := range *clients {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			for i := 0; time.Since(start) < *dur; i++ {
				key, val := fmt.Sprintf("k%d-%d", c, i), fmt.Sprintf("v%d", i)
				t0 := time.Now()
				ok := false
				for _, n := range rotate(nodes, c+i) { // any node; followers redirect to the leader
					req, _ := http.NewRequest(http.MethodPut, "http://"+n+"/kv/"+key, bytes.NewReader([]byte(val)))
					req.Header.Set("X-Client-Id", fmt.Sprintf("bench-%d", c))
					req.Header.Set("X-Seq", fmt.Sprint(i+1))
					resp, err := hc.Do(req)
					if err == nil {
						io.Copy(io.Discard, resp.Body)
						resp.Body.Close()
						if resp.StatusCode == http.StatusNoContent {
							ok = true
							break
						}
					}
				}
				now := time.Now()
				mu.Lock()
				if ok {
					lat = append(lat, now.Sub(t0))
					acked[key] = val
					if g := now.Sub(lastOK); g > maxGap {
						maxGap = g
					}
					lastOK = now
				} else {
					failed++
				}
				mu.Unlock()
				if !ok {
					time.Sleep(50 * time.Millisecond)
				}
			}
		}(c)
	}
	wg.Wait()
	elapsed := time.Since(start)
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	pct := func(p float64) time.Duration {
		if len(lat) == 0 {
			return 0
		}
		return lat[int(p*float64(len(lat)-1))]
	}
	fmt.Printf("writes acked %d in %s: %.0f/s; p50 %s, p99 %s; failed attempts %d; longest gap without an ack %s\n",
		len(lat), elapsed.Round(time.Millisecond), float64(len(lat))/elapsed.Seconds(),
		pct(0.5).Round(time.Microsecond), pct(0.99).Round(time.Microsecond), failed, maxGap.Round(time.Millisecond))

	// Every acknowledged write must be readable afterwards (linearizable reads go through the log).
	lost := 0
	for k, v := range acked {
		got := ""
		for _, n := range nodes {
			resp, err := hc.Get("http://" + n + "/kv/" + k)
			if err != nil {
				continue
			}
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				got = string(b)
				break
			}
		}
		if got != v {
			lost++
		}
	}
	fmt.Printf("read back %d acknowledged writes: %d lost\n", len(acked), lost)
	if lost > 0 {
		log.Fatal("acknowledged writes were lost")
	}
}

func rotate(xs []string, k int) []string {
	k %= len(xs)
	return append(append([]string{}, xs[k:]...), xs[:k]...)
}
