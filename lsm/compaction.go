package lsm

import (
	"bytes"
	"os"
	"sort"
)

type compaction struct {
	level   int      // inputs come from level and level+1
	inputs  []*table // from level, newest first for L0
	overlap []*table // from level+1, sorted by key
}

func (c *compaction) all() []*table { return append(append([]*table(nil), c.inputs...), c.overlap...) }

func keyRange(tables []*table) (lo, hi []byte) {
	for _, t := range tables {
		if lo == nil || bytes.Compare(t.meta.Smallest, lo) < 0 {
			lo = t.meta.Smallest
		}
		if hi == nil || bytes.Compare(t.meta.Largest, hi) > 0 {
			hi = t.meta.Largest
		}
	}
	return lo, hi
}

func overlapping(tables []*table, lo, hi []byte) []*table {
	var out []*table
	for _, t := range tables {
		if bytes.Compare(t.meta.Largest, lo) >= 0 && bytes.Compare(t.meta.Smallest, hi) <= 0 {
			out = append(out, t)
		}
	}
	return out
}

func levelBytes(tables []*table) int64 {
	var n int64
	for _, t := range tables {
		n += t.meta.Size
	}
	return n
}

// pickCompaction chooses the next compaction, or nil. Caller holds db.mu.
//
// L0 is compacted when it has too many files, because every L0 file must be
// checked on a read. Deeper levels are compacted when they exceed their size
// budget (10x per level), one file at a time, round-robin across the key space.
func (db *DB) pickCompaction() *compaction {
	if len(db.levels[0]) >= db.opts.L0CompactionTrigger {
		lo, hi := keyRange(db.levels[0])
		return &compaction{level: 0, inputs: append([]*table(nil), db.levels[0]...), overlap: overlapping(db.levels[1], lo, hi)}
	}
	for level := 1; level < numLevels-1; level++ {
		if levelBytes(db.levels[level]) <= db.opts.maxBytesForLevel(level) {
			continue
		}
		tables := db.levels[level]
		pick := tables[0]
		if ptr := db.compactAt[level]; ptr != nil {
			i := sort.Search(len(tables), func(i int) bool { return bytes.Compare(tables[i].meta.Smallest, ptr) > 0 })
			if i < len(tables) {
				pick = tables[i]
			}
		}
		return &compaction{level: level, inputs: []*table{pick}, overlap: overlapping(db.levels[level+1], pick.meta.Smallest, pick.meta.Largest)}
	}
	return nil
}

// background flushes immutable memtables and runs compactions, one job at a
// time, until the DB is closed. A pending flush always goes first so writers
// are never stalled behind a long compaction for longer than one job.
func (db *DB) background() {
	defer close(db.bgDone)
	db.mu.Lock()
	defer db.mu.Unlock()
	for {
		for !db.closed && db.imm == nil && db.pickCompaction() == nil && db.bgErr == nil {
			db.cond.Wait()
		}
		if db.bgErr != nil {
			return
		}
		var err error
		switch {
		case db.imm != nil:
			err = db.flushImmutable()
		case db.closed:
			return
		default:
			if c := db.pickCompaction(); c != nil {
				err = db.runCompaction(c)
			}
		}
		if err != nil {
			db.bgErr = err
		}
		db.cond.Broadcast()
	}
}

// flushImmutable writes the frozen memtable to a new L0 table. Called with
// db.mu held; the lock is released during the disk write.
func (db *DB) flushImmutable() error {
	imm, walNum := db.imm, db.immWALNum
	db.mu.Unlock()
	t, err := db.writeTable(imm.iter(nil), false, &db.stats.FlushBytes)
	db.mu.Lock()
	if err != nil {
		return err
	}
	db.levels[0] = append([]*table{t}, db.levels[0]...)
	if err := db.saveManifest(); err != nil {
		return err
	}
	// The data is now in a durable table recorded in the manifest, so the log
	// that protected it can go.
	os.Remove(walPath(db.dir, walNum))
	db.imm = nil
	db.stats.Flushes.Add(1)
	return nil
}

// runCompaction merges the inputs into level+1. Called with db.mu held; the
// lock is released while merging. Inputs cannot change underneath us because
// only this goroutine edits levels other than prepending to L0.
func (db *DB) runCompaction(c *compaction) error {
	out := c.level + 1
	lo, hi := keyRange(c.all())
	// Tombstones can be dropped only if no deeper level could still hold an
	// older value for one of these keys; otherwise that value would reappear.
	drop := true
	for level := out + 1; level < numLevels; level++ {
		if len(overlapping(db.levels[level], lo, hi)) > 0 {
			drop = false
			break
		}
	}
	inputs := c.all()
	for _, t := range inputs {
		t.ref()
	}
	db.mu.Unlock()

	iters := make([]internalIter, 0, len(inputs))
	for _, t := range inputs { // L0 newest first, then the next level
		iters = append(iters, t.iter(nil))
	}
	outputs, err := db.writeTables(newMergeIter(iters), true, drop, &db.stats.CompactionBytes)

	db.mu.Lock()
	for _, t := range inputs {
		t.unref()
	}
	if err != nil {
		return err
	}

	gone := map[*table]bool{}
	for _, t := range inputs {
		gone[t] = true
	}
	var src []*table
	for _, t := range db.levels[c.level] {
		if !gone[t] { // L0 may have gained new files during the merge
			src = append(src, t)
		}
	}
	db.levels[c.level] = src
	var dst []*table
	for _, t := range db.levels[out] {
		if !gone[t] {
			dst = append(dst, t)
		}
	}
	dst = append(dst, outputs...)
	sort.Slice(dst, func(i, j int) bool { return bytes.Compare(dst[i].meta.Smallest, dst[j].meta.Smallest) < 0 })
	db.levels[out] = dst
	if c.level > 0 {
		db.compactAt[c.level] = append([]byte(nil), c.inputs[0].meta.Largest...)
	}
	if err := db.saveManifest(); err != nil {
		return err
	}
	for _, t := range inputs {
		t.remove.Store(true)
		t.unref() // drop the version's reference; the file goes when readers finish
	}
	db.stats.Compactions.Add(1)
	return nil
}
