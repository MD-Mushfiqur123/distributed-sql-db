// Package bloom implements a space-efficient probabilistic membership
// structure used to avoid disk reads for absent keys (Bloom, 1970), with the
// double-hashing scheme of Kirsch & Mitzenmacher (2006).
package bloom

import (
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"math"
)

// Filter is a serialized bloom filter. It is immutable once created.
type Filter struct {
	bits []byte
	k    uint8
}

// New allocates a filter sized for n keys at the given target false-positive
// rate (0 < fpr < 1).
func New(n int, fpr float64) *Filter {
	if n < 1 {
		n = 1
	}
	m := int(math.Ceil(-float64(n) * math.Log(fpr) / (math.Log(2) * math.Log(2))))
	if m < 64 {
		m = 64
	}
	k := int(math.Round(float64(m) / float64(n) * math.Log(2)))
	if k < 1 {
		k = 1
	}
	if k > 30 {
		k = 30
	}
	return &Filter{bits: make([]byte, (m+7)/8), k: uint8(k)}
}

func h1h2(key []byte) (uint64, uint64) {
	h := fnv.New64a()
	h.Write(key)
	s := h.Sum64()
	return s, s>>32 | 1
}

// Add inserts a key.
func (f *Filter) Add(key []byte) {
	h1, h2 := h1h2(key)
	m := uint64(len(f.bits)) * 8
	for i := uint32(0); i < uint32(f.k); i++ {
		pos := (h1 + uint64(i)*h2) % m
		f.bits[pos/8] |= 1 << (pos % 8)
	}
}

// MayContain reports whether key might be present. False positives are
// possible at rate <= fpr; false negatives never are.
func (f *Filter) MayContain(key []byte) bool {
	h1, h2 := h1h2(key)
	m := uint64(len(f.bits)) * 8
	for i := uint32(0); i < uint32(f.k); i++ {
		pos := (h1 + uint64(i)*h2) % m
		if f.bits[pos/8]&(1<<(pos%8)) == 0 {
			return false
		}
	}
	return true
}

// Encode appends k and the bit array, little-endian, in a self-describing
// envelope: [1B k][4B bitlen][bits].
func (f *Filter) Encode() []byte {
	out := make([]byte, 5+len(f.bits))
	out[0] = f.k
	binary.LittleEndian.PutUint32(out[1:5], uint32(len(f.bits)))
	copy(out[5:], f.bits)
	return out
}

// Decode parses a filter produced by Encode.
func Decode(b []byte) (*Filter, error) {
	if len(b) < 5 {
		return nil, fmt.Errorf("bloom: short filter %d bytes", len(b))
	}
	k := b[0]
	n := binary.LittleEndian.Uint32(b[1:5])
	if int(n) != len(b)-5 {
		return nil, fmt.Errorf("bloom: bitlen %d != payload %d", n, len(b)-5)
	}
	return &Filter{bits: b[5:], k: k}, nil
}
