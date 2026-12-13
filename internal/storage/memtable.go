package storage

import (
	"bytes"
	"math/rand"
	"sync"
)

const (
	maxSkipLevel = 16
	skipProb     = 0.25
)

type EntryKind uint8

const (
	EntryPut       EntryKind = 1
	EntryTombstone EntryKind = 2
)

type Entry struct {
	Key       []byte
	Value     []byte
	Kind      EntryKind
	ExpiresAt int64 //  no TTL
	Seq       uint64
}

func (e Entry) IsExpired(nowNano int64) bool {
	return e.ExpiresAt > 0 && nowNano >= e.ExpiresAt
}

type skipNode struct {
	entry Entry
	tower []*skipNode
}

// Memtable is a concurrency-safe skip-list-backed in-memory write buffer.
type Memtable struct {
	mu      sync.RWMutex
	head    *skipNode
	level   int
	size    int64
	count   int
	minSeq  uint64
	maxSeq  uint64
	rng     *rand.Rand
	filter  *BloomFilter
	flushed bool
}

func NewMemtable() *Memtable {
	head := &skipNode{
		tower: make([]*skipNode, maxSkipLevel),
	}
	return &Memtable{
		head:   head,
		level:  1,
		rng:    rand.New(rand.NewSource(1)),
		filter: NewBloomFilter(4096, 0.01),
	}
}

func (m *Memtable) randomLevel() int {
	lvl := 1
	for lvl < maxSkipLevel && m.rng.Float64() < skipProb {
		lvl++
	}
	return lvl
}

func (m *Memtable) Put(e Entry) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()

	keyCopy := make([]byte, len(e.Key))
	copy(keyCopy, e.Key)
	var valCopy []byte
	if e.Value != nil {
		valCopy = make([]byte, len(e.Value))
		copy(valCopy, e.Value)
	}
	stored := Entry{
		Key:       keyCopy,
		Value:     valCopy,
		Kind:      e.Kind,
		ExpiresAt: e.ExpiresAt,
		Seq:       e.Seq,
	}

	if m.minSeq == 0 || stored.Seq < m.minSeq {
		m.minSeq = stored.Seq
	}
	if stored.Seq > m.maxSeq {
		m.maxSeq = stored.Seq
	}

	var update [maxSkipLevel]*skipNode
	curr := m.head
	for i := m.level - 1; i >= 0; i-- {
		for curr.tower[i] != nil && bytes.Compare(curr.tower[i].entry.Key, stored.Key) < 0 {
			curr = curr.tower[i]
		}
		update[i] = curr
	}

	next := curr.tower[0]
	if next != nil && bytes.Equal(next.entry.Key, stored.Key) {
		oldBytes := int64(len(next.entry.Key) + len(next.entry.Value) + 16)
		newBytes := int64(len(stored.Key) + len(stored.Value) + 16)
		next.entry = stored
		m.size += newBytes - oldBytes
		m.filter.Add(stored.Key)
		return m.size
	}

	lvl := m.randomLevel()
	if lvl > m.level {
		for i := m.level; i < lvl; i++ {
			update[i] = m.head
		}
		m.level = lvl
	}

	node := &skipNode{
		entry: stored,
		tower: make([]*skipNode, lvl),
	}
	for i := 0; i < lvl; i++ {
		node.tower[i] = update[i].tower[i]
		update[i].tower[i] = node
	}

	m.size += int64(len(stored.Key) + len(stored.Value) + 32)
	m.count++
	m.filter.Add(stored.Key)
	return m.size
}

func (m *Memtable) Get(key []byte) (Entry, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if m.filter != nil && !m.filter.MayContain(key) {
		return Entry{}, false
	}

	curr := m.head
	for i := m.level - 1; i >= 0; i-- {
		for curr.tower[i] != nil && bytes.Compare(curr.tower[i].entry.Key, key) < 0 {
			curr = curr.tower[i]
		}
	}

	next := curr.tower[0]
	if next != nil && bytes.Equal(next.entry.Key, key) {
		cp := Entry{
			Key:       append([]byte(nil), next.entry.Key...),
			Value:     append([]byte(nil), next.entry.Value...),
			Kind:      next.entry.Kind,
			ExpiresAt: next.entry.ExpiresAt,
			Seq:       next.entry.Seq,
		}
		return cp, true
	}
	return Entry{}, false
}

func (m *Memtable) Entries() []Entry {
	m.mu.RLock()
	defer m.mu.RUnlock()

	out := make([]Entry, 0, m.count)
	curr := m.head.tower[0]
	for curr != nil {
		out = append(out, Entry{
			Key:       append([]byte(nil), curr.entry.Key...),
			Value:     append([]byte(nil), curr.entry.Value...),
			Kind:      curr.entry.Kind,
			ExpiresAt: curr.entry.ExpiresAt,
			Seq:       curr.entry.Seq,
		})
		curr = curr.tower[0]
	}
	return out
}

func (m *Memtable) Size() int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.size
}

func (m *Memtable) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.count
}

func (m *Memtable) MaxSeq() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.maxSeq
}
