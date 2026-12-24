package lsm

import (
	"bytes"
	"container/heap"
)

type internalIter interface {
	Next() bool
	Key() []byte
	Value() []byte
	Tombstone() bool
	Err() error
	Close() error
}

// mergeIter merges sorted iterators into one sorted stream. When several
// sources hold the same key, the one with the lowest index wins (sources are
// passed newest first), and the older versions are skipped.
type mergeIter struct {
	h   iterHeap
	cur *heapItem
	err error
}

type heapItem struct {
	it   internalIter
	prio int
}

type iterHeap []*heapItem

func (h iterHeap) Len() int { return len(h) }
func (h iterHeap) Less(i, j int) bool {
	c := bytes.Compare(h[i].it.Key(), h[j].it.Key())
	if c != 0 {
		return c < 0
	}
	return h[i].prio < h[j].prio
}
func (h iterHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *iterHeap) Push(x any)   { *h = append(*h, x.(*heapItem)) }
func (h *iterHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

func newMergeIter(iters []internalIter) *mergeIter {
	m := &mergeIter{}
	for i, it := range iters {
		if it.Next() {
			m.h = append(m.h, &heapItem{it: it, prio: i})
		} else if err := it.Err(); err != nil && m.err == nil {
			m.err = err
		}
	}
	heap.Init(&m.h)
	return m
}

func (m *mergeIter) advance(item *heapItem) {
	if item.it.Next() {
		heap.Push(&m.h, item)
	} else if err := item.it.Err(); err != nil && m.err == nil {
		m.err = err
	}
}

func (m *mergeIter) Next() bool {
	if m.cur != nil {
		// Skip older versions of the key we just returned.
		key := append([]byte(nil), m.cur.it.Key()...)
		m.advance(m.cur)
		m.cur = nil
		for m.h.Len() > 0 && bytes.Equal(m.h[0].it.Key(), key) {
			m.advance(heap.Pop(&m.h).(*heapItem))
		}
	}
	if m.err != nil || m.h.Len() == 0 {
		return false
	}
	m.cur = heap.Pop(&m.h).(*heapItem)
	return true
}

func (m *mergeIter) Key() []byte     { return m.cur.it.Key() }
func (m *mergeIter) Value() []byte   { return m.cur.it.Value() }
func (m *mergeIter) Tombstone() bool { return m.cur.it.Tombstone() }
func (m *mergeIter) Err() error      { return m.err }
func (m *mergeIter) Close() error    { return nil }
