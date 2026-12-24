// Package lsm is a small log-structured merge-tree key-value store.
//
// Writes go to a write-ahead log and an in-memory skiplist. Full memtables are
// flushed to immutable sorted files (SSTables) on disk, and a background
// compactor merges those files into levels so reads stay cheap.
package lsm

import "errors"

// Options controls the engine. Zero values fall back to the defaults below.
type Options struct {
	// SyncWrites fsyncs the write-ahead log before a write returns, so an
	// acknowledged write survives power loss, not just a process crash.
	SyncWrites bool

	MemtableSize        int // bytes in the memtable before it is flushed (default 4 MiB)
	BlockSize           int // target size of an SSTable data block (default 4 KiB)
	BloomBitsPerKey     int // bloom filter bits per key; negative disables filters (default 10)
	L0CompactionTrigger int // number of L0 files that triggers a compaction into L1 (default 4)
	TargetFileSize      int // SSTables written by compaction are split at this size (default 2 MiB)
	BaseLevelSize       int // max bytes in L1; each deeper level is 10x larger (default 10 MiB)
}

const numLevels = 7

func (o Options) withDefaults() Options {
	if o.MemtableSize <= 0 {
		o.MemtableSize = 4 << 20
	}
	if o.BlockSize <= 0 {
		o.BlockSize = 4 << 10
	}
	if o.BloomBitsPerKey == 0 {
		o.BloomBitsPerKey = 10
	}
	if o.L0CompactionTrigger <= 0 {
		o.L0CompactionTrigger = 4
	}
	if o.TargetFileSize <= 0 {
		o.TargetFileSize = 2 << 20
	}
	if o.BaseLevelSize <= 0 {
		o.BaseLevelSize = 10 << 20
	}
	return o
}

func (o Options) maxBytesForLevel(level int) int64 {
	size := int64(o.BaseLevelSize)
	for i := 1; i < level; i++ {
		size *= 10
	}
	return size
}

var (
	// ErrNotFound is returned by Get when the key does not exist.
	ErrNotFound = errors.New("lsm: key not found")
	// ErrClosed is returned when the database has been closed.
	ErrClosed = errors.New("lsm: database closed")
	// ErrCorrupt is returned when on-disk data fails its checksum.
	ErrCorrupt = errors.New("lsm: corrupt data")
	// ErrEmptyKey is returned for zero-length keys.
	ErrEmptyKey = errors.New("lsm: empty key")
)
