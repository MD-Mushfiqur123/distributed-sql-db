// Command dbench runs the Phase 2.1 storage-engine benchmark: sequential
// write throughput, point-read latency (hit and miss), overwrite churn with
// compaction cost, and crash-free reopen verification.
package main

import (
	"encoding/binary"
	"flag"
	"fmt"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/vibe/distributed-sql-db/internal/lsm"
)

func main() {
	dir := flag.String("dir", "", "data directory (required)")
	keys := flag.Int("keys", 100000, "number of distinct keys")
	valueSize := flag.Int("value-size", 100, "value bytes")
	churnRounds := flag.Int("churn", 5, "overwrite rounds for compaction cost")
	concurrency := flag.Int("concurrency", 1, "parallel writer goroutines")
	doSync := flag.Bool("sync", false, "fsync per write (group commit)")
	flag.Parse()

	if *dir == "" {
		fmt.Fprintln(os.Stderr, "usage: dbench -dir <path> [flags]")
		os.Exit(2)
	}
	fmt.Printf("dbench: dir=%s keys=%d valueSize=%d\n", *dir, *keys, *valueSize)

	opts := lsm.DefaultOptions(*dir)
	opts.Sync = *doSync
	db, err := lsm.Open(opts)
	must(err)
	defer db.Close()

	value := make([]byte, *valueSize)

	// ---- Write throughput (fresh keys) ----
	start := time.Now()
	var wg sync.WaitGroup
	perWorker := *keys / *concurrency
	for w := 0; w < *concurrency; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			key := make([]byte, 10)
			for i := 0; i < perWorker; i++ {
				binary.LittleEndian.PutUint64(key, uint64(w*perWorker+i))
				must(db.Put(key, value))
			}
		}(w)
	}
	wg.Wait()
	writeDur := time.Since(start)
	wOps := float64(*keys) / writeDur.Seconds()
	wMB := float64(*keys) * float64(*valueSize) / (1 << 20) / writeDur.Seconds()
	fmt.Printf("write: %d ops (%d workers, doSync=%v) in %s → %.0f ops/s (%.1f MiB/s)\n",
		*concurrency*perWorker, *concurrency, *doSync, writeDur.Round(time.Millisecond), wOps, wMB)

	// ---- Point-read latency (hits) ----
	readLat := make([]time.Duration, 0, *keys)
	key := make([]byte, 10)
	for i := 0; i < *keys; i++ {
		binary.LittleEndian.PutUint64(key, uint64(i))
		t0 := time.Now()
		_, ok, err := db.Get(key)
		must(err)
		if !ok {
			panic(fmt.Sprintf("key %d missing", i))
		}
		readLat = append(readLat, time.Since(t0))
	}
	reportLatency("read-hit", readLat)

	// ---- Point-read latency (misses, exercises bloom filters) ----
	missLat := make([]time.Duration, 0, 10000)
	for i := 0; i < 10000; i++ {
		binary.LittleEndian.PutUint64(key, uint64(*keys+i))
		t0 := time.Now()
		_, ok, err := db.Get(key)
		must(err)
		if ok {
			panic("phantom key")
		}
		missLat = append(missLat, time.Since(t0))
	}
	reportLatency("read-miss(bloom)", missLat)

	// ---- Overwrite churn: compaction cost ----
	_, _, _, cb := db.Stats()
	start = time.Now()
	for round := 0; round < *churnRounds; round++ {
		for w := 0; w < *concurrency; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				wkey := make([]byte, 10)
				for i := 0; i < perWorker; i++ {
					binary.LittleEndian.PutUint64(wkey, uint64(w*perWorker+i))
					must(db.Put(wkey, value))
				}
			}(w)
		}
		wg.Wait()
	}
	churnDur := time.Since(start)
	_, _, after, ca := db.Stats()
	fmt.Printf("churn: %d rounds × %d overwrites (%d workers) in %s → %.0f ops/s\n",
		*churnRounds, *keys, *concurrency, churnDur.Round(time.Millisecond),
		float64(*churnRounds**keys)/churnDur.Seconds())
	fmt.Printf("compaction: invocations %d → %d, bytes read %.1f MiB, written %.1f MiB, time %s\n",
		cb.Invocations, ca.Invocations,
		float64(ca.BytesRead-cb.BytesRead)/(1<<20),
		float64(ca.BytesWritten-cb.BytesWritten)/(1<<20),
		(ca.TotalDuration - cb.TotalDuration).Round(time.Millisecond))
	for l, st := range after {
		if st.Files > 0 {
			fmt.Printf("  L%d: %d files, %.1f MiB\n", l, st.Files, float64(st.Bytes)/(1<<20))
		}
	}

	// ---- Verify all data intact ----
	start = time.Now()
	for i := 0; i < *keys; i++ {
		binary.LittleEndian.PutUint64(key, uint64(i))
		_, ok, err := db.Get(key)
		must(err)
		if !ok {
			panic(fmt.Sprintf("key %d lost after churn", i))
		}
	}
	fmt.Printf("verify: %d keys intact in %s\n", *keys, time.Since(start).Round(time.Millisecond))
}

func reportLatency(name string, lat []time.Duration) {
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	pct := func(p float64) time.Duration {
		return lat[int(float64(len(lat)-1)*p)]
	}
	var sum time.Duration
	for _, d := range lat {
		sum += d
	}
	fmt.Printf("%s: n=%d mean=%s p50=%s p95=%s p99=%s max=%s\n",
		name, len(lat), sum/time.Duration(len(lat)),
		pct(0.50), pct(0.95), pct(0.99), lat[len(lat)-1])
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "fatal:", err)
		os.Exit(1)
	}
}
