// Package id implements 160-bit Kademlia node identifiers and XOR-metric
// distance operations.
package id

import (
	"crypto/rand"
	"encoding/binary"
	"math/bits"
)

// ID is a 160-bit node/key identifier. The zero value is a valid ID.
type ID [20]byte

// Bits is the identifier width in bits.
const Bits = 160

func (a ID) Less(b ID) bool {
	for i := 0; i < 20; i++ {
		if a[i] != b[i] {
			return a[i] < b[i]
		}
	}
	return false
}

func (a ID) Equal(b ID) bool { return a == b }

func (a ID) IsZero() bool { return a == ID{} }

// Xor returns a XOR b.
func (a ID) Xor(b ID) ID {
	var d ID
	for i := range d {
		d[i] = a[i] ^ b[i]
	}
	return d
}

// BitLen returns the number of bits needed to represent a, i.e. the position
// of its highest set bit + 1 (0 for the zero ID).
func (a ID) BitLen() int {
	for i := 0; i < 20; i++ {
		if a[i] != 0 {
			return 8*(19-i) + bits.Len8(a[i])
		}
	}
	return 0
}

// Distance returns the XOR distance from a to b.
func (a ID) Distance(b ID) ID { return a.Xor(b) }

// CmpDistance compares d1 = a^x and d2 = a^y without materializing both:
// returns -1 if x is closer to a than y, +1 if farther, 0 if equal.
func (a ID) CmpDistance(x, y ID) int {
	d := a.Xor(x)
	e := a.Xor(y)
	l1, l2 := d.BitLen(), e.BitLen()
	if l1 != l2 {
		if l1 < l2 {
			return -1
		}
		return 1
	}
	for i := 0; i < 20; i++ {
		if d[i] != e[i] {
			if d[i] < e[i] {
				return -1
			}
			return 1
		}
	}
	return 0
}

// BucketIndex returns the index of the k-bucket that holds nodes at XOR
// distance [2^i, 2^(i+1)) from self. It equals BitLen(distance)-1 and is in
// [0,159]. The zero distance (self) returns -1.
func (self ID) BucketIndex(other ID) int {
	d := self.Xor(other)
	return d.BitLen() - 1
}

// PrefixMask returns an ID whose top n bits are taken from a and the rest are
// zero. Used for bucket-range computations.
func (a ID) PrefixMask(n int) ID {
	var m ID
	full := n / 8
	copy(m[:], a[:full])
	if rem := n % 8; rem > 0 && full < 20 {
		m[full] = a[full] & (0xFF << (8 - rem))
	}
	return m
}

// SetBit returns a copy of a with bit position p counted from the MSB set
// (p in [0,159]); all lower bits cleared. Used to build random IDs inside a
// bucket range.
func SetBit(prefix ID, p int) ID {
	out := prefix
	byteIdx := p / 8
	bitIdx := uint(p % 8)
	mask := byte(1) << (7 - bitIdx)
	if byteIdx < len(out) {
		clearLower := byte(0xFF) >> (bitIdx + 1)
		out[byteIdx] = (out[byteIdx] | mask) &^ clearLower
	}
	for i := byteIdx + 1; i < len(out); i++ {
		out[i] = 0
	}
	return out
}

// RandomInBucket returns a uniformly random ID lying in self's bucket i,
// i.e. with XOR distance from self in [2^i, 2^(i+1)). rng must yield
// non-negative uint64s.
func RandomInBucket(self ID, i int, nextUint64 func() uint64) ID {
	// The distance must have exactly its highest bit at position i.
	// Equivalently: share the top (159-i) prefix bits with self... no:
	// distance has bitlen i+1 => ids differ somewhere within the first
	// (i+1) bits from the MSB and agree on the remaining (159-i) bits.
	shared := 159 - i // number of leading bits identical to self
	prefix := self.PrefixMask(shared)
	// Fill the remaining bits randomly.
	out := prefix
	for b := shared; b < Bits; b += 64 {
		w := nextUint64()
		for k := 0; k < 64 && b+k < Bits; k++ {
			pos := b + k
			byteIdx := pos / 8
			bitIdx := uint(pos % 8)
			if w&(1<<(63-k)) != 0 {
				out[byteIdx] |= 1 << (7 - bitIdx)
			}
		}
	}
	// Ensure the first differing bit is exactly at position `shared`
	// (distance bitlen = i+1). Flip bit `shared` relative to self.
	bs := shared / 8
	bb := uint(shared % 8)
	flip := byte(1) << (7 - bb)
	out[bs] = (out[bs] & ^flip) | (self[bs] & flip) ^ flip
	return out
}

// Random returns a cryptographically random ID (used for key generation).
func Random() ID {
	var b ID
	if _, err := rand.Read(b[:]); err != nil {
		panic("id: entropy unavailable: " + err.Error())
	}
	return b
}

// FromUint64 builds an ID with v in its low 64 bits (testing helper).
func FromUint64(v uint64) ID {
	var b ID
	binary.BigEndian.PutUint64(b[12:], v)
	return b
}
