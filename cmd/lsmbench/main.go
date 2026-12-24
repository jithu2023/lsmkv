// Command lsmbench measures the engine and prints a markdown report.
package main

import (
	"errors"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"runtime"
	"sort"
	"sync"
	"time"

	"github.com/jithu2023/lsmkv/lsm"
)

var (
	n        = flag.Int("n", 200000, "number of keys")
	valueLen = flag.Int("value", 100, "value size in bytes")
	syncN    = flag.Int("sync", 2000, "number of fsync'd writes")
)

func key(i int) []byte { return []byte(fmt.Sprintf("user:%012d", i)) }

func main() {
	flag.Parse()
	val := make([]byte, *valueLen)
	rand.New(rand.NewSource(1)).Read(val)

	fmt.Printf("## lsmbench: %d keys, 17 B keys, %d B values, %s/%s, %d CPUs\n\n", *n, *valueLen, runtime.GOOS, runtime.GOARCH, runtime.NumCPU())
	fmt.Println("| Workload | Result |")
	fmt.Println("|---|---|")

	dir := tmp()
	defer os.RemoveAll(dir)
	db, err := lsm.Open(dir, lsm.Options{})
	check(err)

	// Random-order fill: the classic LSM strength, every write is sequential IO.
	order := rand.New(rand.NewSource(2)).Perm(*n)
	start := time.Now()
	for _, i := range order {
		check(db.Put(key(i), val))
	}
	check(db.Flush())
	el := time.Since(start)
	fmt.Printf("| fill random (WAL to OS, no fsync) | %s writes/s, %.1f MB/s |\n", rate(*n, el), float64(*n*(16+*valueLen))/el.Seconds()/1e6)
	check(db.WaitForCompactions())

	// Random point reads, single goroutine, with latency percentiles.
	rng := rand.New(rand.NewSource(3))
	lat := make([]time.Duration, 0, *n/2)
	start = time.Now()
	for j := 0; j < *n/2; j++ {
		t0 := time.Now()
		_, err := db.Get(key(rng.Intn(*n)))
		check(err)
		lat = append(lat, time.Since(t0))
	}
	el = time.Since(start)
	sort.Slice(lat, func(a, b int) bool { return lat[a] < lat[b] })
	fmt.Printf("| read random, 1 goroutine | %s reads/s, p50 %s, p99 %s |\n", rate(len(lat), el), us(lat[len(lat)/2]), us(lat[len(lat)*99/100]))

	// Parallel reads: the tree is read under a short lock, then files are read
	// without it, so reads scale across cores.
	workers := runtime.NumCPU()
	per := *n / 2 / workers
	var wg sync.WaitGroup
	start = time.Now()
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(10 + w)))
			for j := 0; j < per; j++ {
				_, err := db.Get(key(r.Intn(*n)))
				check(err)
			}
		}(w)
	}
	wg.Wait()
	fmt.Printf("| read random, %d goroutines | %s reads/s |\n", workers, rate(per*workers, time.Since(start)))

	// Range scans of 100 keys.
	start = time.Now()
	scans := 2000
	for j := 0; j < scans; j++ {
		from := rng.Intn(*n - 100)
		c := 0
		check(db.Scan(key(from), nil, func(k, v []byte) bool { c++; return c < 100 }))
	}
	fmt.Printf("| range scan, 100 keys each | %s scans/s |\n", rate(scans, time.Since(start)))

	s := db.Stats()
	fmt.Printf("| tree after fill | levels %v, %d flushes, %d compactions, write amplification %.2fx |\n", s.TablesPerLevel, s.Flushes, s.Compactions, s.WriteAmplification)
	check(db.Close())

	// Bloom filters: look up keys that do not exist, with and without filters,
	// and count how many data blocks had to be read from disk.
	for _, bits := range []int{10, -1} {
		d := tmp()
		db, err := lsm.Open(d, lsm.Options{BloomBitsPerKey: bits})
		check(err)
		for i := 0; i < *n; i += 2 { // even keys only, so odd keys are missing but in range
			check(db.Put(key(i), val))
		}
		check(db.Flush())
		check(db.WaitForCompactions())
		before := db.Stats().BlockReads
		lookups := *n / 4
		start := time.Now()
		for j := 0; j < lookups; j++ {
			if _, err := db.Get(key(2*rng.Intn(*n/2) + 1)); !errors.Is(err, lsm.ErrNotFound) {
				check(fmt.Errorf("expected not found, got %v", err))
			}
		}
		el := time.Since(start)
		reads := float64(db.Stats().BlockReads-before) / float64(lookups)
		label := "with bloom filters (10 bits/key)"
		if bits < 0 {
			label = "without bloom filters"
		}
		fmt.Printf("| missing-key lookups %s | %s lookups/s, %.3f disk block reads per lookup |\n", label, rate(lookups, el), reads)
		check(db.Close())
		os.RemoveAll(d)
	}

	// Durable writes: each Put waits for fsync.
	d := tmp()
	db, err = lsm.Open(d, lsm.Options{SyncWrites: true})
	check(err)
	start = time.Now()
	for i := 0; i < *syncN; i++ {
		check(db.Put(key(i), val))
	}
	fmt.Printf("| write with fsync per write | %s writes/s (bound by the disk's fsync latency) |\n", rate(*syncN, time.Since(start)))
	check(db.Close())
	os.RemoveAll(d)

	// Atomic batches amortise the fsync.
	d = tmp()
	db, err = lsm.Open(d, lsm.Options{SyncWrites: true})
	check(err)
	start = time.Now()
	var b lsm.Batch
	for i := 0; i < *syncN*50; i++ {
		b.Put(key(i), val)
		if b.Len() == 100 {
			check(db.Write(&b))
			b.Reset()
		}
	}
	fmt.Printf("| write with fsync, batches of 100 | %s writes/s |\n", rate(*syncN*50, time.Since(start)))
	check(db.Close())
	os.RemoveAll(d)
}

func tmp() string {
	d, err := os.MkdirTemp("", "lsmbench")
	check(err)
	return d
}

func rate(ops int, d time.Duration) string {
	r := float64(ops) / d.Seconds()
	switch {
	case r >= 1e6:
		return fmt.Sprintf("%.2fM", r/1e6)
	case r >= 1e3:
		return fmt.Sprintf("%.0fk", r/1e3)
	}
	return fmt.Sprintf("%.0f", r)
}

func us(d time.Duration) string { return fmt.Sprintf("%.1f µs", float64(d.Nanoseconds())/1e3) }

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
