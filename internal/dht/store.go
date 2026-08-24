package dht

import "kad/internal/id"

// StoreEntry is a stored (key, value) with expiry.
type StoreEntry struct {
	Value      []byte
	Expire     int64 // absolute sim time ns
	Publisher  id.ID
	FromOrigin bool // received from originator vs cache-refresh re-store
}

// Store is a node's local key/value table with TTL semantics. Expiry is
// enforced lazily on read and by the owning node's periodic GC sweep.
type Store struct {
	m      map[id.ID]*StoreEntry
	env    Env
	StatsN uint64 // stores accepted
	GCdN   uint64 // entries expired
}

func NewStore(env Env) *Store {
	return &Store{m: make(map[id.ID]*StoreEntry), env: env}
}

func (s *Store) Len() int { return len(s.m) }

// Put inserts or refreshes a value with expiry now+ttlNs.
func (s *Store) Put(key id.ID, value []byte, ttlNs int64, pub id.ID, fromOrigin bool) {
	s.m[key] = &StoreEntry{
		Value:      value,
		Expire:     s.env.Now() + ttlNs,
		Publisher:  pub,
		FromOrigin: fromOrigin,
	}
	s.StatsN++
}

// Get returns the live entry or nil (lazy expiry).
func (s *Store) Get(key id.ID) *StoreEntry {
	e, ok := s.m[key]
	if !ok {
		return nil
	}
	if s.env.Now() >= e.Expire {
		delete(s.m, key)
		return nil
	}
	return e
}

// Has reports whether a live entry exists.
func (s *Store) Has(key id.ID) bool { return s.Get(key) != nil }

// Drop removes a key unconditionally.
func (s *Store) Drop(key id.ID) { delete(s.m, key) }

// GC deletes expired entries; returns count removed.
func (s *Store) GC() int {
	now := s.env.Now()
	n := 0
	for k, e := range s.m {
		if now >= e.Expire {
			delete(s.m, k)
			n++
		}
	}
	s.GCdN += uint64(n)
	return n
}

// Keys returns all keys with live entries (deterministic order).
func (s *Store) Keys(out []id.ID) []id.ID {
	out = out[:0]
	now := s.env.Now()
	for k, e := range s.m {
		if now < e.Expire {
			out = append(out, k)
		}
	}
	sortIDs(out)
	return out
}

func sortIDs(a []id.ID) {
	for i := 1; i < len(a); i++ {
		for j := i; j > 0 && a[j].Less(a[j-1]); j-- {
			a[j], a[j-1] = a[j-1], a[j]
		}
	}
}
