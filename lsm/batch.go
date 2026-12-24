package lsm

import (
	"encoding/binary"
	"fmt"
)

const (
	kindPut    byte = 1
	kindDelete byte = 2
)

// Batch groups writes that are applied atomically: one WAL record, all or
// nothing after a crash.
type Batch struct {
	data  []byte
	count int
}

// Put adds a set operation to the batch.
func (b *Batch) Put(key, value []byte) {
	b.data = append(b.data, kindPut)
	b.data = putUvarint(b.data, uint64(len(key)))
	b.data = putUvarint(b.data, uint64(len(value)))
	b.data = append(b.data, key...)
	b.data = append(b.data, value...)
	b.count++
}

// Delete adds a delete operation to the batch.
func (b *Batch) Delete(key []byte) {
	b.data = append(b.data, kindDelete)
	b.data = putUvarint(b.data, uint64(len(key)))
	b.data = putUvarint(b.data, 0)
	b.data = append(b.data, key...)
	b.count++
}

// Len reports the number of operations in the batch.
func (b *Batch) Len() int { return b.count }

// Reset empties the batch for reuse.
func (b *Batch) Reset() { b.data, b.count = b.data[:0], 0 }

func (b *Batch) validate() error {
	return decodeBatch(b.data, func(kind byte, key, value []byte) error {
		if len(key) == 0 {
			return ErrEmptyKey
		}
		return nil
	})
}

// decodeBatch walks an encoded batch. key and value alias data.
func decodeBatch(data []byte, fn func(kind byte, key, value []byte) error) error {
	for len(data) > 0 {
		kind := data[0]
		data = data[1:]
		klen, n := binary.Uvarint(data)
		if n <= 0 {
			return fmt.Errorf("%w: bad batch key length", ErrCorrupt)
		}
		data = data[n:]
		vlen, n := binary.Uvarint(data)
		if n <= 0 {
			return fmt.Errorf("%w: bad batch value length", ErrCorrupt)
		}
		data = data[n:]
		if uint64(len(data)) < klen+vlen || (kind != kindPut && kind != kindDelete) {
			return fmt.Errorf("%w: truncated batch", ErrCorrupt)
		}
		key, value := data[:klen], data[klen:klen+vlen]
		data = data[klen+vlen:]
		if err := fn(kind, key, value); err != nil {
			return err
		}
	}
	return nil
}
