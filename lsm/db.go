package lsm

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
)

// Stats are cumulative counters, safe to read while the DB is running.
type Stats struct {
	Writes              atomic.Int64
	Gets                atomic.Int64
	UserBytes           atomic.Int64 // key+value bytes written by callers
	FlushBytes          atomic.Int64 // bytes written by memtable flushes
	CompactionBytes     atomic.Int64 // bytes written by compactions
	Flushes             atomic.Int64
	Compactions         atomic.Int64
	BlockReads          atomic.Int64 // data blocks read from disk
	BloomSkips          atomic.Int64 // table lookups skipped by a bloom filter
	BloomFalsePositives atomic.Int64 // bloom said maybe, the block said no
	WriteStalls         atomic.Int64 // writes that waited for a flush
}

// StatsSnapshot is a point-in-time copy of Stats plus the shape of the tree.
type StatsSnapshot struct {
	Writes, Gets, UserBytes, FlushBytes, CompactionBytes int64
	Flushes, Compactions, BlockReads, BloomSkips         int64
	BloomFalsePositives, WriteStalls                     int64
	TablesPerLevel                                       []int
	BytesPerLevel                                        []int64
	WriteAmplification                                   float64
}

// DB is an LSM-tree key-value store. All methods are safe for concurrent use.
type DB struct {
	dir  string
	opts Options
	lock *os.File

	mu        sync.Mutex
	cond      *sync.Cond
	mem       *skiplist
	wal       *walWriter
	walNum    uint64
	imm       *skiplist
	immWALNum uint64
	levels    [numLevels][]*table // L0 newest first; L1+ sorted by key, non-overlapping
	compactAt [numLevels][]byte   // round-robin compaction pointer per level
	closed    bool
	bgErr     error
	bgDone    chan struct{}

	nextFile atomic.Uint64
	stats    Stats
}

// Open opens or creates a database in dir, replaying any write-ahead log left
// by a previous crash.
func Open(dir string, opts Options) (*DB, error) {
	opts = opts.withDefaults()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(dir, "LOCK"), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, fmt.Errorf("lsm: %s is in use by another process: %w", dir, err)
	}
	db := &DB{dir: dir, opts: opts, lock: lock, bgDone: make(chan struct{})}
	db.cond = sync.NewCond(&db.mu)
	if err := db.recover(); err != nil {
		db.releaseTables()
		lock.Close()
		return nil, err
	}
	go db.background()
	return db, nil
}

func (db *DB) recover() error {
	man, err := loadManifest(db.dir)
	if err != nil {
		return err
	}
	db.nextFile.Store(man.NextFile)
	live := map[uint64]bool{}
	for level, metas := range man.Levels {
		for _, m := range metas {
			t, err := openTable(tablePath(db.dir, m.Num), m, &db.stats)
			if err != nil {
				return err
			}
			db.levels[level] = append(db.levels[level], t)
			live[m.Num] = true
		}
	}

	// Remove files a crash left behind: tables written but never added to the
	// manifest, and a half-written manifest.
	entries, err := os.ReadDir(db.dir)
	if err != nil {
		return err
	}
	var logs []uint64
	for _, e := range entries {
		name := e.Name()
		num, _ := strconv.ParseUint(strings.TrimSuffix(strings.TrimSuffix(name, ".sst"), ".log"), 10, 64)
		switch {
		case strings.HasSuffix(name, ".sst") && !live[num]:
			os.Remove(filepath.Join(db.dir, name))
		case strings.HasSuffix(name, ".log"):
			logs = append(logs, num)
		case name == "MANIFEST.tmp":
			os.Remove(filepath.Join(db.dir, name))
		}
	}

	// Replay every surviving log into one memtable and flush it, so the new
	// session starts with an empty log.
	sort.Slice(logs, func(i, j int) bool { return logs[i] < logs[j] })
	mem := newSkiplist()
	for _, num := range logs {
		err := replayWAL(walPath(db.dir, num), func(payload []byte) error {
			return decodeBatch(payload, func(kind byte, key, value []byte) error {
				mem.set(key, value, kind == kindDelete)
				return nil
			})
		})
		if err != nil {
			return err
		}
	}
	if mem.count > 0 {
		t, err := db.writeTable(mem.iter(nil), false, &db.stats.FlushBytes)
		if err != nil {
			return err
		}
		db.levels[0] = append([]*table{t}, db.levels[0]...)
		db.stats.Flushes.Add(1)
	}
	db.mem = mem
	if mem.count > 0 {
		db.mem = newSkiplist()
	}
	if err := db.newWAL(); err != nil {
		return err
	}
	for _, num := range logs {
		os.Remove(walPath(db.dir, num))
	}
	return nil
}

// newWAL starts a fresh log and records the allocation in the manifest.
func (db *DB) newWAL() error {
	num := db.nextFile.Add(1) - 1
	w, err := createWAL(walPath(db.dir, num), db.opts.SyncWrites)
	if err != nil {
		return err
	}
	db.wal, db.walNum = w, num
	return db.saveManifest()
}

func (db *DB) saveManifest() error {
	man := &manifest{NextFile: db.nextFile.Load(), Levels: make([][]tableMeta, numLevels)}
	for level, tables := range db.levels {
		for _, t := range tables {
			man.Levels[level] = append(man.Levels[level], t.meta)
		}
	}
	return man.save(db.dir)
}

// Put sets key to value.
func (db *DB) Put(key, value []byte) error {
	var b Batch
	b.Put(key, value)
	return db.Write(&b)
}

// Delete removes key. Deleting a missing key is not an error.
func (db *DB) Delete(key []byte) error {
	var b Batch
	b.Delete(key)
	return db.Write(&b)
}

// Write applies a batch atomically.
func (db *DB) Write(b *Batch) error {
	if b.count == 0 {
		return nil
	}
	if err := b.validate(); err != nil {
		return err
	}
	data := append([]byte(nil), b.data...) // the memtable keeps slices of this
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.makeRoomForWrite(); err != nil {
		return err
	}
	if err := db.wal.append(data); err != nil {
		db.bgErr = err
		return err
	}
	var user int64
	_ = decodeBatch(data, func(kind byte, key, value []byte) error {
		db.mem.set(key, value, kind == kindDelete)
		user += int64(len(key) + len(value))
		return nil
	})
	db.stats.Writes.Add(int64(b.count))
	db.stats.UserBytes.Add(user)
	return nil
}

// makeRoomForWrite rotates a full memtable to the background flusher. If the
// previous one is still being flushed, the writer waits: that backpressure is
// what keeps memory bounded when writes outrun the disk.
func (db *DB) makeRoomForWrite() error {
	stalled := false
	for {
		switch {
		case db.closed:
			return ErrClosed
		case db.bgErr != nil:
			return db.bgErr
		case db.mem.size < db.opts.MemtableSize:
			return nil
		case db.imm != nil:
			if !stalled {
				db.stats.WriteStalls.Add(1)
				stalled = true
			}
			db.cond.Wait()
		default:
			if err := db.wal.close(); err != nil {
				return err
			}
			db.imm, db.immWALNum = db.mem, db.walNum
			db.mem = newSkiplist()
			if err := db.newWAL(); err != nil {
				return err
			}
			db.cond.Broadcast()
		}
	}
}

// Get returns the value for key, or ErrNotFound.
func (db *DB) Get(key []byte) ([]byte, error) {
	if len(key) == 0 {
		return nil, ErrEmptyKey
	}
	db.stats.Gets.Add(1)
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return nil, ErrClosed
	}
	for _, mem := range []*skiplist{db.mem, db.imm} {
		if mem == nil {
			continue
		}
		if v, tomb, ok := mem.get(key); ok {
			db.mu.Unlock()
			if tomb {
				return nil, ErrNotFound
			}
			return append([]byte(nil), v...), nil
		}
	}
	// L0 files overlap, so check all of them, newest first. Deeper levels are
	// sorted and non-overlapping, so at most one file per level can match.
	var candidates []*table
	candidates = append(candidates, db.levels[0]...)
	for level := 1; level < numLevels; level++ {
		tables := db.levels[level]
		i := sort.Search(len(tables), func(i int) bool { return bytes.Compare(tables[i].meta.Largest, key) >= 0 })
		if i < len(tables) && bytes.Compare(tables[i].meta.Smallest, key) <= 0 {
			candidates = append(candidates, tables[i])
		}
	}
	for _, t := range candidates {
		t.ref()
	}
	db.mu.Unlock()
	defer func() {
		for _, t := range candidates {
			t.unref()
		}
	}()
	for _, t := range candidates {
		v, tomb, ok, err := t.get(key)
		if err != nil {
			return nil, err
		}
		if ok {
			if tomb {
				return nil, ErrNotFound
			}
			return v, nil
		}
	}
	return nil, ErrNotFound
}

// Scan calls fn for each live key in [start, end) in order, until fn returns
// false. A nil start or end means unbounded. The memtable part of the range is
// copied under the lock, so Scan sees a consistent view without blocking
// writers for the duration of the scan.
func (db *DB) Scan(start, end []byte, fn func(key, value []byte) bool) error {
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return ErrClosed
	}
	inRange := func(k []byte) bool { return end == nil || bytes.Compare(k, end) < 0 }
	memCopy := newSkiplist()
	for it := db.mem.iter(start); it.Next() && inRange(it.Key()); {
		memCopy.set(it.Key(), it.Value(), it.Tombstone())
	}
	iters := []internalIter{memCopy.iter(start)}
	if db.imm != nil {
		iters = append(iters, db.imm.iter(start))
	}
	var tables []*table
	for level := 0; level < numLevels; level++ {
		for _, t := range db.levels[level] {
			if (end == nil || bytes.Compare(t.meta.Smallest, end) < 0) && (start == nil || bytes.Compare(t.meta.Largest, start) >= 0) {
				t.ref()
				tables = append(tables, t)
				iters = append(iters, t.iter(start))
			}
		}
	}
	db.mu.Unlock()
	defer func() {
		for _, t := range tables {
			t.unref()
		}
	}()
	m := newMergeIter(iters)
	for m.Next() {
		if !inRange(m.Key()) {
			break
		}
		if m.Tombstone() {
			continue
		}
		if !fn(append([]byte(nil), m.Key()...), append([]byte(nil), m.Value()...)) {
			return nil
		}
	}
	return m.Err()
}

// Stats returns a snapshot of the engine's counters and tree shape.
func (db *DB) Stats() StatsSnapshot {
	s := &db.stats
	snap := StatsSnapshot{
		Writes: s.Writes.Load(), Gets: s.Gets.Load(), UserBytes: s.UserBytes.Load(),
		FlushBytes: s.FlushBytes.Load(), CompactionBytes: s.CompactionBytes.Load(),
		Flushes: s.Flushes.Load(), Compactions: s.Compactions.Load(), BlockReads: s.BlockReads.Load(),
		BloomSkips: s.BloomSkips.Load(), BloomFalsePositives: s.BloomFalsePositives.Load(),
		WriteStalls: s.WriteStalls.Load(),
	}
	db.mu.Lock()
	for _, tables := range db.levels {
		var size int64
		for _, t := range tables {
			size += t.meta.Size
		}
		snap.TablesPerLevel = append(snap.TablesPerLevel, len(tables))
		snap.BytesPerLevel = append(snap.BytesPerLevel, size)
	}
	db.mu.Unlock()
	if snap.UserBytes > 0 {
		snap.WriteAmplification = float64(snap.FlushBytes+snap.CompactionBytes) / float64(snap.UserBytes)
	}
	return snap
}

// Flush forces the current memtable to disk and waits for it. Mostly useful
// in tests and benchmarks.
func (db *DB) Flush() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	for db.imm != nil && db.bgErr == nil && !db.closed {
		db.cond.Wait()
	}
	if db.closed {
		return ErrClosed
	}
	if db.bgErr != nil {
		return db.bgErr
	}
	if db.mem.count == 0 {
		return nil
	}
	if err := db.wal.close(); err != nil {
		return err
	}
	db.imm, db.immWALNum = db.mem, db.walNum
	db.mem = newSkiplist()
	if err := db.newWAL(); err != nil {
		return err
	}
	db.cond.Broadcast()
	for db.imm != nil && db.bgErr == nil {
		db.cond.Wait()
	}
	return db.bgErr
}

// WaitForCompactions blocks until no compaction is pending.
func (db *DB) WaitForCompactions() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	for (db.imm != nil || db.pickCompaction() != nil) && db.bgErr == nil && !db.closed {
		db.cond.Wait()
	}
	return db.bgErr
}

// Close flushes pending work, syncs the log and releases the directory.
func (db *DB) Close() error {
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return ErrClosed
	}
	db.closed = true
	db.cond.Broadcast()
	db.mu.Unlock()
	<-db.bgDone

	db.mu.Lock()
	defer db.mu.Unlock()
	err := db.wal.close()
	db.releaseTables()
	if cerr := db.lock.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = db.bgErr
	}
	return err
}

func (db *DB) releaseTables() {
	for level := range db.levels {
		for _, t := range db.levels[level] {
			t.unref()
		}
		db.levels[level] = nil
	}
}

// writeTable streams an iterator into new SSTables. For flushes it writes a
// single table; compactions pass split=true to cut tables at TargetFileSize.
func (db *DB) writeTables(it internalIter, split, dropTombstones bool, counter *atomic.Int64) ([]*table, error) {
	var out []*table
	var w *tableWriter
	finish := func() error {
		meta, err := w.finish()
		w = nil
		if err != nil {
			return err
		}
		counter.Add(meta.Size)
		t, err := openTable(tablePath(db.dir, meta.Num), meta, &db.stats)
		if err != nil {
			return err
		}
		out = append(out, t)
		return nil
	}
	fail := func(err error) ([]*table, error) {
		if w != nil {
			w.abort()
		}
		for _, t := range out {
			t.remove.Store(true)
			t.unref()
		}
		return nil, err
	}
	for it.Next() {
		if dropTombstones && it.Tombstone() {
			continue
		}
		if w == nil {
			num := db.nextFile.Add(1) - 1
			var err error
			if w, err = newTableWriter(tablePath(db.dir, num), num, db.opts); err != nil {
				return fail(err)
			}
		}
		if err := w.add(it.Key(), it.Value(), it.Tombstone()); err != nil {
			return fail(err)
		}
		if split && w.size() >= int64(db.opts.TargetFileSize) {
			if err := finish(); err != nil {
				return fail(err)
			}
		}
	}
	if err := it.Err(); err != nil {
		return fail(err)
	}
	if w != nil {
		if err := finish(); err != nil {
			return fail(err)
		}
	}
	return out, nil
}

func (db *DB) writeTable(it internalIter, dropTombstones bool, counter *atomic.Int64) (*table, error) {
	tables, err := db.writeTables(it, false, dropTombstones, counter)
	if err != nil {
		return nil, err
	}
	if len(tables) == 0 {
		return nil, errors.New("lsm: flush produced no table")
	}
	return tables[0], nil
}
