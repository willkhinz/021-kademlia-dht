package id

import (
	"math/rand"
	"testing"
)

func TestBucketIndexBasics(t *testing.T) {
	d := FromUint64(1<<63 | 1)
	if got := d.BitLen(); got != 64 {
		t.Fatalf("bitlen low u64: %d", got)
	}
	// distance self ^ other where both share high bits
	a := FromUint64(0xFFFFFFFFFFFFFFFF)
	b := FromUint64(0x7FFFFFFFFFFFFFFF)
	if got := a.BucketIndex(b); got != 63 {
		t.Fatalf("bucket index: got %d want 63", got)
	}
	if got := a.BucketIndex(a); got != -1 {
		t.Fatalf("self bucket index: got %d", got)
	}
}

func TestRandomInBucketProperty(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	next := func() uint64 { return rng.Uint64() }
	for trial := 0; trial < 20000; trial++ {
		var self, other ID
		rng.Read(self[:])
		i := rng.Intn(160)
		other = RandomInBucket(self, i, next)
		idx := self.BucketIndex(other)
		if idx != i {
			t.Fatalf("trial %d: bucket %d, want %d", trial, idx, i)
		}
		if other.Equal(self) {
			t.Fatal("generated own ID")
		}
	}
}

func TestCmpDistanceMatchesXorCompare(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	var base ID
	rng.Read(base[:])
	for i := 0; i < 50000; i++ {
		var x, y ID
		rng.Read(x[:])
		rng.Read(y[:])
		got := base.CmpDistance(x, y)
		dx := base.Xor(x)
		dy := base.Xor(y)
		var want int
		switch {
		case dx.Less(dy):
			want = -1
		case dy.Less(dx):
			want = 1
		}
		if got != want {
			t.Fatalf("cmp mismatch")
		}
	}
}

func TestPrefixMaskAndSetBit(t *testing.T) {
	var a ID
	for i := range a {
		a[i] = 0xAB
	}
	m := a.PrefixMask(11) // 1011 1011 101 -> first byte 0xAB, second 1010 0000
	if m[0] != 0xAB || m[1] != 0xA0 || m[2] != 0 {
		t.Fatalf("prefix mask wrong: %x %x %x", m[0], m[1], m[2])
	}
	b := SetBit(ID{}, 8)
	if b[0] != 0 || b[1] != 0x80 {
		t.Fatalf("setbit wrong: %x %x", b[0], b[1])
	}
	if b.BitLen() != 152 {
		t.Fatalf("bitlen %d", b.BitLen())
	}
}
