package lsm

import (
	"encoding/binary"
	"hash/fnv"
	"math"
)

// bloomFilter is a standard bloom filter using double hashing: the i-th probe
// is h1 + i*h2, both halves of one 64-bit FNV-1a hash. It answers "definitely
// not here" or "maybe here", which lets Get skip SSTables without a disk read.
type bloomFilter struct {
	bits []byte
	k    uint32
}

func bloomHash(key []byte) (uint32, uint32) {
	h := fnv.New64a()
	h.Write(key)
	sum := h.Sum64()
	return uint32(sum), uint32(sum>>32) | 1
}

// buildBloom encodes a filter for the given key hashes as k (1 byte) + bit array.
func buildBloom(hashes [][2]uint32, bitsPerKey int) []byte {
	if bitsPerKey <= 0 {
		return nil
	}
	nbits := len(hashes) * bitsPerKey
	if nbits < 64 {
		nbits = 64
	}
	nbytes := (nbits + 7) / 8
	nbits = nbytes * 8
	k := uint32(math.Round(float64(bitsPerKey) * math.Ln2))
	if k < 1 {
		k = 1
	}
	if k > 30 {
		k = 30
	}
	out := make([]byte, nbytes+1)
	bits := out[:nbytes]
	for _, h := range hashes {
		h1, h2 := h[0], h[1]
		for i := uint32(0); i < k; i++ {
			pos := (h1 + i*h2) % uint32(nbits)
			bits[pos/8] |= 1 << (pos % 8)
		}
	}
	out[nbytes] = byte(k)
	return out
}

func decodeBloom(b []byte) *bloomFilter {
	if len(b) < 2 {
		return nil
	}
	return &bloomFilter{bits: b[:len(b)-1], k: uint32(b[len(b)-1])}
}

func (f *bloomFilter) mayContain(key []byte) bool {
	if f == nil {
		return true
	}
	h1, h2 := bloomHash(key)
	nbits := uint32(len(f.bits) * 8)
	for i := uint32(0); i < f.k; i++ {
		pos := (h1 + i*h2) % nbits
		if f.bits[pos/8]&(1<<(pos%8)) == 0 {
			return false
		}
	}
	return true
}

// putUvarint appends v to b.
func putUvarint(b []byte, v uint64) []byte {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], v)
	return append(b, tmp[:n]...)
}
