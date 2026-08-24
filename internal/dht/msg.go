package dht

import (
	"math/rand/v2"

	"kad/internal/id"
	"kad/internal/sim"
)

// MsgKind enumerates Kademlia RPCs and replies.
type MsgKind uint8

const (
	MsgPing MsgKind = iota
	MsgPong
	MsgStore
	MsgStoreOK
	MsgFindNode
	MsgFindNodeOK
	MsgFindValue
	MsgFindValueOK
	MsgFindValueMiss
)

func (k MsgKind) String() string {
	switch k {
	case MsgPing:
		return "PING"
	case MsgPong:
		return "PONG"
	case MsgStore:
		return "STORE"
	case MsgStoreOK:
		return "STORE_OK"
	case MsgFindNode:
		return "FIND_NODE"
	case MsgFindNodeOK:
		return "FIND_NODE_OK"
	case MsgFindValue:
		return "FIND_VALUE"
	case MsgFindValueOK:
		return "FIND_VALUE_OK"
	case MsgFindValueMiss:
		return "FIND_VALUE_MISS"
	}
	return "?"
}

// IsRequest reports whether kind initiates a round trip.
func (k MsgKind) IsRequest() bool {
	switch k {
	case MsgPing, MsgStore, MsgFindNode, MsgFindValue:
		return true
	}
	return false
}

// Msg is a single datagram-sized protocol message.
type Msg struct {
	Kind     MsgKind
	From     Contact
	Key      id.ID
	Value    []byte
	TTL      int64 // nanoseconds; requested lifetime for STORE
	Contacts []Contact
}

// Config holds tunable protocol parameters.
type Config struct {
	K     int
	Alpha int
	Beta  int // parallel STORE batch size

	RPCTimeout    sim.Duration // per-RPC retransmission deadline
	MaxLookupRPCs int          // hard cap per lookup

	BucketRefresh   sim.Duration // refresh lookups for stale buckets
	SelfLookupEvery sim.Duration // periodic self-lookup period
	Seeds           []Contact    // bootstrap seed contacts (public)

	OriginRepublish sim.Duration // originator republish period
	CacheRefresh    sim.Duration // holder cache-refresh/re-store period
	StoreGC         sim.Duration // local expiry sweep period

	JitterFrac float64 // +/- fraction applied to periodic timers
}

// DefaultConfig returns the protocol defaults used throughout the benches.
func DefaultConfig() Config {
	return Config{
		K:               DefaultK,
		Alpha:           DefaultAlpha,
		Beta:            DefaultBeta,
		RPCTimeout:      600 * sim.Millisecond,
		MaxLookupRPCs:   256,
		OriginRepublish: 30 * sim.Minute,
		CacheRefresh:    2 * sim.Hour,
		StoreGC:         1 * sim.Minute,
		JitterFrac:      0.1,
		BucketRefresh:   1 * sim.Hour,
		SelfLookupEvery: 15 * sim.Minute,
	}
}

// Env abstracts the simulated universe around nodes (network + scheduler).
type Env interface {
	// SendRequest transmits req asynchronously; complete is invoked exactly
	// once later (possibly with nil if the request was dropped / peer dead).
	SendRequest(from *Node, to Contact, req *Msg, complete func(*Msg))
	// After schedules fn to run after delay d of simulated time.
	After(d int64, fn func())
	// Now returns current simulated time in ns.
	Now() int64
	// Go spawns a fiber.
	Go(body func(fb *sim.Fiber))
	// Rng returns the deterministic RNG (scheduler-thread use only).
	Rng() *rand.Rand
}
