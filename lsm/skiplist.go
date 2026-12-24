package lsm

import (
	"bytes"
	"math/rand"
)

const maxHeight = 12

// skiplist is the memtable: a sorted map from key to the latest value or
// tombstone. It is not safe for concurrent use; the DB mutex guards writes and
// a frozen (immutable) skiplist is only ever read.
type skiplist struct {
	head   *slNode
	height int
	rnd    *rand.Rand
	size   int // approximate bytes used, drives flushing
	count  int
}

type slNode struct {
	key       []byte
	value     []byte
	tombstone bool
	next      [maxHeight]*slNode
}

func newSkiplist() *skiplist {
	return &skiplist{head: &slNode{}, height: 1, rnd: rand.New(rand.NewSource(1))}
}

func (s *skiplist) randomHeight() int {
	h := 1
	for h < maxHeight && s.rnd.Intn(4) == 0 {
		h++
	}
	return h
}

// findGE returns the first node with key >= key, filling prev with the last
// node before it on every level when prev is non-nil.
func (s *skiplist) findGE(key []byte, prev *[maxHeight]*slNode) *slNode {
	x := s.head
	for level := s.height - 1; level >= 0; level-- {
		for n := x.next[level]; n != nil && bytes.Compare(n.key, key) < 0; n = x.next[level] {
			x = n
		}
		if prev != nil {
			prev[level] = x
		}
	}
	return x.next[0]
}

func (s *skiplist) set(key, value []byte, tombstone bool) {
	var prev [maxHeight]*slNode
	n := s.findGE(key, &prev)
	if n != nil && bytes.Equal(n.key, key) {
		s.size += len(value) - len(n.value)
		n.value, n.tombstone = value, tombstone
		return
	}
	h := s.randomHeight()
	if h > s.height {
		for level := s.height; level < h; level++ {
			prev[level] = s.head
		}
		s.height = h
	}
	node := &slNode{key: key, value: value, tombstone: tombstone}
	for level := 0; level < h; level++ {
		node.next[level] = prev[level].next[level]
		prev[level].next[level] = node
	}
	s.size += len(key) + len(value) + 16 + 8*h
	s.count++
}

// get reports the value for key; found is false if the memtable knows nothing
// about the key, and tombstone is true if the key was deleted.
func (s *skiplist) get(key []byte) (value []byte, tombstone, found bool) {
	n := s.findGE(key, nil)
	if n != nil && bytes.Equal(n.key, key) {
		return n.value, n.tombstone, true
	}
	return nil, false, false
}

func (s *skiplist) iter(start []byte) *memIter {
	var n *slNode
	if start == nil {
		n = s.head.next[0]
	} else {
		n = s.findGE(start, nil)
	}
	return &memIter{next: n}
}

type memIter struct {
	next, cur *slNode
}

func (it *memIter) Next() bool {
	if it.next == nil {
		it.cur = nil
		return false
	}
	it.cur, it.next = it.next, it.next.next[0]
	return true
}
func (it *memIter) Key() []byte     { return it.cur.key }
func (it *memIter) Value() []byte   { return it.cur.value }
func (it *memIter) Tombstone() bool { return it.cur.tombstone }
func (it *memIter) Err() error      { return nil }
func (it *memIter) Close() error    { return nil }
