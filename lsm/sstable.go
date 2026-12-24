package lsm

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"sort"
	"sync/atomic"
)

// SSTable layout (all integers little endian):
//
//	data block 0 | crc32
//	...
//	data block N | crc32
//	index block  | crc32   one entry per data block: last key, offset, length
//	bloom block  | crc32   filter over every key in the table
//	footer (48 bytes): indexOff, indexLen, bloomOff, bloomLen, entryCount, magic
//
// Entries inside a data block are: kind (1 byte) | uvarint keyLen |
// uvarint valueLen | key | value, sorted by key with no duplicates.

const (
	footerSize = 48
	tableMagic = 0x6c736d6b765f7631 // "lsmkv_v1"
)

type tableMeta struct {
	Num      uint64 `json:"num"`
	Smallest []byte `json:"smallest"`
	Largest  []byte `json:"largest"`
	Size     int64  `json:"size"`
	Count    uint64 `json:"count"`
}

type tableWriter struct {
	f          *os.File
	off        int64
	block      []byte
	blockLast  []byte
	index      []byte
	hashes     [][2]uint32
	blockSize  int
	bitsPerKey int
	meta       tableMeta
}

func newTableWriter(path string, num uint64, opts Options) (*tableWriter, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	return &tableWriter{f: f, blockSize: opts.BlockSize, bitsPerKey: opts.BloomBitsPerKey, meta: tableMeta{Num: num}}, nil
}

func (w *tableWriter) add(key, value []byte, tombstone bool) error {
	if w.meta.Count == 0 {
		w.meta.Smallest = append([]byte(nil), key...)
	}
	kind := kindPut
	if tombstone {
		kind, value = kindDelete, nil
	}
	w.block = append(w.block, kind)
	w.block = putUvarint(w.block, uint64(len(key)))
	w.block = putUvarint(w.block, uint64(len(value)))
	w.block = append(w.block, key...)
	w.block = append(w.block, value...)
	w.blockLast = append(w.blockLast[:0], key...)
	h1, h2 := bloomHash(key)
	w.hashes = append(w.hashes, [2]uint32{h1, h2})
	w.meta.Count++
	if len(w.block) >= w.blockSize {
		return w.flushBlock()
	}
	return nil
}

// writeChunk writes b followed by its checksum and returns its offset.
func (w *tableWriter) writeChunk(b []byte) (int64, error) {
	off := w.off
	var crc [4]byte
	binary.LittleEndian.PutUint32(crc[:], crc32.Checksum(b, crcTable))
	if _, err := w.f.Write(b); err != nil {
		return 0, err
	}
	if _, err := w.f.Write(crc[:]); err != nil {
		return 0, err
	}
	w.off += int64(len(b)) + 4
	return off, nil
}

func (w *tableWriter) flushBlock() error {
	if len(w.block) == 0 {
		return nil
	}
	off, err := w.writeChunk(w.block)
	if err != nil {
		return err
	}
	w.index = putUvarint(w.index, uint64(len(w.blockLast)))
	w.index = append(w.index, w.blockLast...)
	w.index = putUvarint(w.index, uint64(off))
	w.index = putUvarint(w.index, uint64(len(w.block)))
	w.meta.Largest = append(w.meta.Largest[:0], w.blockLast...)
	w.block = w.block[:0]
	return nil
}

func (w *tableWriter) size() int64 { return w.off + int64(len(w.block)) }

func (w *tableWriter) finish() (tableMeta, error) {
	if err := w.flushBlock(); err != nil {
		w.f.Close()
		return tableMeta{}, err
	}
	indexOff, err := w.writeChunk(w.index)
	if err != nil {
		w.f.Close()
		return tableMeta{}, err
	}
	bloom := buildBloom(w.hashes, w.bitsPerKey)
	bloomOff, err := w.writeChunk(bloom)
	if err != nil {
		w.f.Close()
		return tableMeta{}, err
	}
	var footer [footerSize]byte
	binary.LittleEndian.PutUint64(footer[0:], uint64(indexOff))
	binary.LittleEndian.PutUint64(footer[8:], uint64(len(w.index)))
	binary.LittleEndian.PutUint64(footer[16:], uint64(bloomOff))
	binary.LittleEndian.PutUint64(footer[24:], uint64(len(bloom)))
	binary.LittleEndian.PutUint64(footer[32:], w.meta.Count)
	binary.LittleEndian.PutUint64(footer[40:], tableMagic)
	if _, err := w.f.Write(footer[:]); err != nil {
		w.f.Close()
		return tableMeta{}, err
	}
	w.off += footerSize
	if err := w.f.Sync(); err != nil {
		w.f.Close()
		return tableMeta{}, err
	}
	w.meta.Size = w.off
	return w.meta, w.f.Close()
}

func (w *tableWriter) abort() {
	name := w.f.Name()
	w.f.Close()
	os.Remove(name)
}

// table is an open, immutable SSTable. Its index and bloom filter live in
// memory; data blocks are read from disk on demand.
type table struct {
	meta   tableMeta
	f      *os.File
	index  []indexEntry
	bloom  *bloomFilter
	stats  *Stats
	refs   atomic.Int32
	remove atomic.Bool // delete the file when the last reference goes away
}

type indexEntry struct {
	lastKey []byte
	off     int64
	length  int
}

func openTable(path string, meta tableMeta, stats *Stats) (*table, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	t := &table{meta: meta, f: f, stats: stats}
	if err := t.load(); err != nil {
		f.Close()
		return nil, fmt.Errorf("table %06d: %w", meta.Num, err)
	}
	t.refs.Store(1)
	return t, nil
}

func (t *table) readChunk(off int64, n int) ([]byte, error) {
	buf := make([]byte, n+4)
	if _, err := t.f.ReadAt(buf, off); err != nil {
		return nil, err
	}
	if crc32.Checksum(buf[:n], crcTable) != binary.LittleEndian.Uint32(buf[n:]) {
		return nil, fmt.Errorf("%w: checksum mismatch at offset %d", ErrCorrupt, off)
	}
	return buf[:n], nil
}

func (t *table) load() error {
	st, err := t.f.Stat()
	if err != nil {
		return err
	}
	if st.Size() < footerSize {
		return fmt.Errorf("%w: file too small", ErrCorrupt)
	}
	var footer [footerSize]byte
	if _, err := t.f.ReadAt(footer[:], st.Size()-footerSize); err != nil {
		return err
	}
	if binary.LittleEndian.Uint64(footer[40:]) != tableMagic {
		return fmt.Errorf("%w: bad magic", ErrCorrupt)
	}
	indexOff := int64(binary.LittleEndian.Uint64(footer[0:]))
	indexLen := int(binary.LittleEndian.Uint64(footer[8:]))
	bloomOff := int64(binary.LittleEndian.Uint64(footer[16:]))
	bloomLen := int(binary.LittleEndian.Uint64(footer[24:]))
	idx, err := t.readChunk(indexOff, indexLen)
	if err != nil {
		return err
	}
	for len(idx) > 0 {
		klen, n := binary.Uvarint(idx)
		if n <= 0 || uint64(len(idx)-n) < klen {
			return fmt.Errorf("%w: bad index", ErrCorrupt)
		}
		key := idx[n : n+int(klen)]
		idx = idx[n+int(klen):]
		off, n1 := binary.Uvarint(idx)
		if n1 <= 0 {
			return fmt.Errorf("%w: bad index", ErrCorrupt)
		}
		idx = idx[n1:]
		length, n2 := binary.Uvarint(idx)
		if n2 <= 0 {
			return fmt.Errorf("%w: bad index", ErrCorrupt)
		}
		idx = idx[n2:]
		t.index = append(t.index, indexEntry{lastKey: key, off: int64(off), length: int(length)})
	}
	if bloomLen > 0 {
		b, err := t.readChunk(bloomOff, bloomLen)
		if err != nil {
			return err
		}
		t.bloom = decodeBloom(b)
	}
	return nil
}

func (t *table) ref() { t.refs.Add(1) }

func (t *table) unref() {
	if t.refs.Add(-1) == 0 {
		name := t.f.Name()
		t.f.Close()
		if t.remove.Load() {
			os.Remove(name)
		}
	}
}

// blockFor returns the index of the first block whose last key is >= key.
func (t *table) blockFor(key []byte) int {
	return sort.Search(len(t.index), func(i int) bool { return bytes.Compare(t.index[i].lastKey, key) >= 0 })
}

func (t *table) get(key []byte) (value []byte, tombstone, found bool, err error) {
	if bytes.Compare(key, t.meta.Smallest) < 0 || bytes.Compare(key, t.meta.Largest) > 0 {
		return nil, false, false, nil
	}
	if !t.bloom.mayContain(key) {
		t.stats.BloomSkips.Add(1)
		return nil, false, false, nil
	}
	i := t.blockFor(key)
	if i == len(t.index) {
		return nil, false, false, nil
	}
	block, err := t.readChunk(t.index[i].off, t.index[i].length)
	if err != nil {
		return nil, false, false, err
	}
	t.stats.BlockReads.Add(1)
	err = scanBlock(block, func(k, v []byte, tomb bool) bool {
		switch bytes.Compare(k, key) {
		case 0:
			value, tombstone, found = append([]byte(nil), v...), tomb, true
			return false
		case 1:
			return false
		}
		return true
	})
	if err == nil && !found {
		t.stats.BloomFalsePositives.Add(1)
	}
	return value, tombstone, found, err
}

func scanBlock(block []byte, fn func(key, value []byte, tombstone bool) bool) error {
	for len(block) > 0 {
		kind := block[0]
		block = block[1:]
		klen, n := binary.Uvarint(block)
		if n <= 0 {
			return fmt.Errorf("%w: bad entry", ErrCorrupt)
		}
		block = block[n:]
		vlen, n := binary.Uvarint(block)
		if n <= 0 || uint64(len(block)-n) < klen+vlen {
			return fmt.Errorf("%w: bad entry", ErrCorrupt)
		}
		block = block[n:]
		if !fn(block[:klen], block[klen:klen+vlen], kind == kindDelete) {
			return nil
		}
		block = block[klen+vlen:]
	}
	return nil
}

// tableIter walks a table in key order starting at the first key >= start.
type tableIter struct {
	t       *table
	block   int
	entries []blockEntry
	pos     int
	start   []byte
	err     error
}

type blockEntry struct {
	key, value []byte
	tombstone  bool
}

func (t *table) iter(start []byte) *tableIter {
	it := &tableIter{t: t, start: start, pos: -1}
	if start != nil {
		it.block = t.blockFor(start)
	}
	it.loadBlock()
	return it
}

func (it *tableIter) loadBlock() {
	it.entries, it.pos = it.entries[:0], -1
	if it.block >= len(it.t.index) {
		return
	}
	e := it.t.index[it.block]
	block, err := it.t.readChunk(e.off, e.length)
	if err != nil {
		it.err = err
		return
	}
	it.t.stats.BlockReads.Add(1)
	it.err = scanBlock(block, func(k, v []byte, tomb bool) bool {
		if it.start == nil || bytes.Compare(k, it.start) >= 0 {
			it.entries = append(it.entries, blockEntry{k, v, tomb})
		}
		return true
	})
}

func (it *tableIter) Next() bool {
	for it.err == nil {
		if it.pos+1 < len(it.entries) {
			it.pos++
			return true
		}
		it.block++
		if it.block >= len(it.t.index) {
			return false
		}
		it.loadBlock()
	}
	return false
}

func (it *tableIter) Key() []byte     { return it.entries[it.pos].key }
func (it *tableIter) Value() []byte   { return it.entries[it.pos].value }
func (it *tableIter) Tombstone() bool { return it.entries[it.pos].tombstone }
func (it *tableIter) Err() error      { return it.err }
func (it *tableIter) Close() error    { return nil }
