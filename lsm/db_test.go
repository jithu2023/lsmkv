package lsm

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
)

// tiny options force flushes and multi-level compactions with little data.
func tiny() Options {
	return Options{MemtableSize: 4 << 10, BlockSize: 512, L0CompactionTrigger: 3, TargetFileSize: 8 << 10, BaseLevelSize: 32 << 10}
}

func mustOpen(t *testing.T, dir string, opts Options) *DB {
	t.Helper()
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func key(i int) []byte { return []byte(fmt.Sprintf("key-%08d", i)) }
func value(i int) []byte {
	return []byte(fmt.Sprintf("value-%d-%s", i, bytes.Repeat([]byte{'x'}, i%50)))
}

func TestPutGetDelete(t *testing.T) {
	db := mustOpen(t, t.TempDir(), Options{})
	defer db.Close()
	if _, err := db.Get([]byte("missing")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing key: got %v", err)
	}
	must(t, db.Put([]byte("a"), []byte("1")))
	must(t, db.Put([]byte("a"), []byte("2")))
	expect(t, db, "a", "2")
	must(t, db.Delete([]byte("a")))
	if _, err := db.Get([]byte("a")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted key: got %v", err)
	}
	if err := db.Put(nil, []byte("x")); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("empty key: got %v", err)
	}
}

func TestBatchIsAtomicAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir, Options{})
	var b Batch
	b.Put([]byte("from"), []byte("90"))
	b.Put([]byte("to"), []byte("10"))
	b.Delete([]byte("pending"))
	must(t, db.Write(&b))
	must(t, db.Close())

	db = mustOpen(t, dir, Options{})
	defer db.Close()
	expect(t, db, "from", "90")
	expect(t, db, "to", "10")
}

// TestModel runs thousands of random operations against the engine and a plain
// map, with tiny sizes so data moves through flushes and compactions into
// several levels, reopening the DB along the way. Every Get and every full Scan
// must agree with the map.
func TestModel(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir, tiny())
	model := map[string]string{}
	rng := rand.New(rand.NewSource(42))
	const keys = 2000
	for op := 0; op < 30000; op++ {
		k := key(rng.Intn(keys))
		switch r := rng.Intn(100); {
		case r < 60:
			v := value(rng.Intn(1 << 20))
			must(t, db.Put(k, v))
			model[string(k)] = string(v)
		case r < 75:
			must(t, db.Delete(k))
			delete(model, string(k))
		case r < 99:
			got, err := db.Get(k)
			want, ok := model[string(k)]
			if ok && (err != nil || string(got) != want) {
				t.Fatalf("op %d: Get(%s) = %q, %v; want %q", op, k, got, err, want)
			}
			if !ok && !errors.Is(err, ErrNotFound) {
				t.Fatalf("op %d: Get(%s) = %q, %v; want not found", op, k, got, err)
			}
		default:
			must(t, db.Close())
			db = mustOpen(t, dir, tiny())
		}
		if op%5000 == 4999 {
			checkScan(t, db, model)
		}
	}
	must(t, db.WaitForCompactions())
	checkScan(t, db, model)
	s := db.Stats()
	if s.TablesPerLevel[1]+s.TablesPerLevel[2] == 0 {
		t.Fatalf("expected data to reach deeper levels, got %+v", s.TablesPerLevel)
	}
	t.Logf("levels %v, flushes %d, compactions %d, write amplification %.2f", s.TablesPerLevel, s.Flushes, s.Compactions, s.WriteAmplification)
	must(t, db.Close())
}

func checkScan(t *testing.T, db *DB, model map[string]string) {
	t.Helper()
	var want []string
	for k := range model {
		want = append(want, k)
	}
	sort.Strings(want)
	var got []string
	must(t, db.Scan(nil, nil, func(k, v []byte) bool {
		if model[string(k)] != string(v) {
			t.Fatalf("scan: %s = %q, want %q", k, v, model[string(k)])
		}
		got = append(got, string(k))
		return true
	}))
	if len(got) != len(want) {
		t.Fatalf("scan returned %d keys, want %d", len(got), len(want))
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("scan order: position %d is %s, want %s", i, got[i], want[i])
		}
	}
}

func TestScanRange(t *testing.T) {
	db := mustOpen(t, t.TempDir(), tiny())
	defer db.Close()
	for i := 0; i < 1000; i++ {
		must(t, db.Put(key(i), value(i)))
	}
	must(t, db.Delete(key(150)))
	var got []string
	must(t, db.Scan(key(100), key(200), func(k, v []byte) bool {
		got = append(got, string(k))
		return true
	}))
	if len(got) != 99 || got[0] != string(key(100)) || got[len(got)-1] != string(key(199)) {
		t.Fatalf("range scan: %d keys, first %s last %s", len(got), got[0], got[len(got)-1])
	}
	n := 0
	must(t, db.Scan(nil, nil, func(k, v []byte) bool { n++; return n < 10 }))
	if n != 10 {
		t.Fatalf("early stop: callback ran %d times", n)
	}
}

func TestTornWALTailIsIgnored(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir, Options{SyncWrites: true})
	for i := 0; i < 100; i++ {
		must(t, db.Put(key(i), value(i)))
	}
	// Simulate a crash mid-write: copy the live log aside before Close flushes
	// anything, then append half a record to it.
	logs, _ := filepath.Glob(filepath.Join(dir, "*.log"))
	data, err := os.ReadFile(logs[0])
	must(t, err)
	db.mu.Lock()
	db.closed = true // stop the engine without a clean shutdown
	db.cond.Broadcast()
	db.mu.Unlock()
	<-db.bgDone
	db.lock.Close()
	for _, l := range logs {
		os.Remove(l)
	}
	torn := append(data, 0x12, 0x34, 0x56, 0x78, 0xff, 0x00, 0x00, 0x00, 'g', 'a', 'r')
	must(t, os.WriteFile(logs[0], torn, 0o644))

	db = mustOpen(t, dir, Options{})
	defer db.Close()
	for i := 0; i < 100; i++ {
		expect(t, db, string(key(i)), string(value(i)))
	}
}

func TestCorruptTableIsDetected(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir, Options{})
	for i := 0; i < 500; i++ {
		must(t, db.Put(key(i), value(i)))
	}
	must(t, db.Flush())
	must(t, db.Close())

	tables, _ := filepath.Glob(filepath.Join(dir, "*.sst"))
	f, err := os.OpenFile(tables[0], os.O_RDWR, 0)
	must(t, err)
	_, err = f.WriteAt([]byte{0xde, 0xad}, 100) // inside the first data block
	must(t, err)
	f.Close()

	db = mustOpen(t, dir, Options{})
	defer db.Close()
	if _, err := db.Get(key(1)); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected ErrCorrupt reading a damaged block, got %v", err)
	}
}

func TestBloomFilterSkipsTables(t *testing.T) {
	db := mustOpen(t, t.TempDir(), Options{})
	defer db.Close()
	for i := 0; i < 20000; i++ {
		must(t, db.Put(key(i), value(i)))
	}
	must(t, db.Flush())
	before := db.Stats()
	for i := 20000; i < 30000; i++ {
		if _, err := db.Get(key(i)); !errors.Is(err, ErrNotFound) {
			t.Fatal(err)
		}
	}
	// Missing keys inside the table's key range must mostly be answered by the
	// bloom filter without touching disk. 10 bits/key gives about 1% false
	// positives.
	for i := 0; i < 10000; i++ {
		db.Get([]byte(fmt.Sprintf("key-%08d-missing", i)))
	}
	after := db.Stats()
	skips := after.BloomSkips - before.BloomSkips
	fp := after.BloomFalsePositives - before.BloomFalsePositives
	if skips < 9500 {
		t.Fatalf("bloom filter skipped only %d of 10000 in-range lookups", skips)
	}
	t.Logf("in-range missing keys: %d skipped by bloom, %d false positives (%.2f%%)", skips, fp, float64(fp)/100)
}

func TestConcurrentReadersAndWriters(t *testing.T) {
	db := mustOpen(t, t.TempDir(), tiny())
	defer db.Close()
	const writers, perWriter = 8, 2000
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				if err := db.Put(key(w*perWriter+i), value(i)); err != nil {
					t.Error(err)
					return
				}
			}
		}(w)
	}
	stop := make(chan struct{})
	var readers sync.WaitGroup
	for r := 0; r < 4; r++ {
		readers.Add(1)
		go func(r int) {
			defer readers.Done()
			rng := rand.New(rand.NewSource(int64(r)))
			for {
				select {
				case <-stop:
					return
				default:
				}
				k := rng.Intn(writers * perWriter)
				if v, err := db.Get(key(k)); err == nil && !bytes.Equal(v, value(k%perWriter)) {
					t.Errorf("read torn value for %d", k)
					return
				}
				if rng.Intn(50) == 0 {
					prev := []byte(nil)
					db.Scan(nil, nil, func(k, v []byte) bool {
						if prev != nil && bytes.Compare(prev, k) >= 0 {
							t.Errorf("scan out of order: %s then %s", prev, k)
						}
						prev = k
						return true
					})
				}
			}
		}(r)
	}
	wg.Wait()
	close(stop)
	readers.Wait()
	must(t, db.WaitForCompactions())
	for i := 0; i < writers*perWriter; i++ {
		expect(t, db, string(key(i)), string(value(i%perWriter)))
	}
}

func TestDeletedKeysStayDeletedThroughCompaction(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir, tiny())
	for i := 0; i < 3000; i++ {
		must(t, db.Put(key(i), value(i)))
	}
	must(t, db.Flush())
	must(t, db.WaitForCompactions())
	for i := 0; i < 3000; i += 2 {
		must(t, db.Delete(key(i)))
	}
	// Push the tombstones down through the levels with unrelated writes.
	for i := 3000; i < 9000; i++ {
		must(t, db.Put(key(i), value(i)))
	}
	must(t, db.Flush())
	must(t, db.WaitForCompactions())
	must(t, db.Close())
	db = mustOpen(t, dir, tiny())
	defer db.Close()
	for i := 0; i < 3000; i++ {
		_, err := db.Get(key(i))
		if i%2 == 0 && !errors.Is(err, ErrNotFound) {
			t.Fatalf("deleted key %d came back: %v", i, err)
		}
		if i%2 == 1 && err != nil {
			t.Fatalf("live key %d lost: %v", i, err)
		}
	}
}

func TestSecondOpenIsRefused(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir, Options{})
	defer db.Close()
	if _, err := Open(dir, Options{}); err == nil {
		t.Fatal("a second Open of the same directory must fail")
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func expect(t *testing.T, db *DB, k, want string) {
	t.Helper()
	got, err := db.Get([]byte(k))
	if err != nil || string(got) != want {
		t.Fatalf("Get(%s) = %q, %v; want %q", k, got, err, want)
	}
}
