// Package version provides version vectors and vector clocks.
package version

import (
	"bytes"
	"encoding/json"
	"sort"
	"time"
)

type Order int

const (
	Equal Order = iota
	Before
	After
	Concurrent
)

type Entry struct {
	NodeID  string `json:"node_id"`
	Counter uint64 `json:"counter"`
}

// VectorClock tracks causal history across replica nodes.
type VectorClock map[string]uint64

func NewVectorClock() VectorClock {
	return make(VectorClock)
}

func FromEntries(entries []Entry) VectorClock {
	vc := make(VectorClock, len(entries))
	for _, e := range entries {
		if e.NodeID == "" || e.Counter == 0 {
			continue
		}
		if e.Counter > vc[e.NodeID] {
			vc[e.NodeID] = e.Counter
		}
	}
	return vc
}

func (vc VectorClock) Entries() []Entry {
	if len(vc) == 0 {
		return nil
	}
	keys := make([]string, 0, len(vc))
	for k, v := range vc {
		if v > 0 {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	out := make([]Entry, len(keys))
	for i, k := range keys {
		out[i] = Entry{NodeID: k, Counter: vc[k]}
	}
	return out
}

func (vc VectorClock) Clone() VectorClock {
	cp := make(VectorClock, len(vc))
	for k, v := range vc {
		cp[k] = v
	}
	return cp
}

func (vc VectorClock) Increment(nodeID string) VectorClock {
	next := vc.Clone()
	if nodeID != "" {
		next[nodeID]++
	}
	return next
}

func (vc VectorClock) Merge(other VectorClock) VectorClock {
	merged := vc.Clone()
	for k, v := range other {
		if v > merged[k] {
			merged[k] = v
		}
	}
	return merged
}

// Compare determines causal ordering between vc and other.
func (vc VectorClock) Compare(other VectorClock) Order {
	var vcGreater, otherGreater bool

	for k, v := range vc {
		if v == 0 {
			continue
		}
		ov := other[k]
		if v > ov {
			vcGreater = true
		} else if v < ov {
			otherGreater = true
		}
	}

	for k, ov := range other {
		if ov == 0 {
			continue
		}
		if _, exists := vc[k]; !exists {
			otherGreater = true
		}
	}

	switch {
	case !vcGreater && !otherGreater:
		return Equal
	case vcGreater && !otherGreater:
		return After
	case !vcGreater && otherGreater:
		return Before
	default:
		return Concurrent
	}
}

// VersionedValue represents a single causal branch of a key's value.
type VersionedValue struct {
	Value     []byte      `json:"value,omitempty"`
	Tombstone bool        `json:"tombstone,omitempty"`
	Clock     VectorClock `json:"clock"`
	Timestamp int64       `json:"timestamp"`
	ExpiresAt int64       `json:"expires_at,omitempty"`
}

func (v VersionedValue) IsExpired(nowNano int64) bool {
	return v.ExpiresAt > 0 && nowNano >= v.ExpiresAt
}

// Reconcile collapses causally dominated versions while preserving concurrent siblings.
func Reconcile(versions []VersionedValue, nowNano int64) []VersionedValue {
	live := make([]VersionedValue, 0, len(versions))
	for _, v := range versions {
		if v.IsExpired(nowNano) {
			continue
		}
		live = append(live, v)
	}
	if len(live) <= 1 {
		return live
	}

	var survivors []VersionedValue
	for i, cand := range live {
		dominated := false
		for j, other := range live {
			if i == j {
				continue
			}
			ord := cand.Clock.Compare(other.Clock)
			if ord == Before {
				dominated = true
				break
			}
			if ord == Equal && j < i && bytes.Equal(cand.Value, other.Value) && cand.Tombstone == other.Tombstone {
				dominated = true
				break
			}
		}
		if !dominated {
			survivors = append(survivors, cand)
		}
	}

	sort.Slice(survivors, func(i, j int) bool {
		if survivors[i].Timestamp != survivors[j].Timestamp {
			return survivors[i].Timestamp > survivors[j].Timestamp
		}
		return bytes.Compare(survivors[i].Value, survivors[j].Value) < 0
	})
	return survivors
}

// EncodeSiblingSet serializes a slice of VersionedValues for storage engine persistence.
func EncodeSiblingSet(versions []VersionedValue) ([]byte, error) {
	return json.Marshal(versions)
}

// DecodeSiblingSet deserializes stored VersionedValues, falling back to a single LWW entry
// if raw bytes were written directly without sibling envelope framing.
func DecodeSiblingSet(raw []byte) ([]VersionedValue, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var out []VersionedValue
	if err := json.Unmarshal(raw, &out); err != nil {
		return []VersionedValue{{
			Value:     bytes.Clone(raw),
			Clock:     NewVectorClock(),
			Timestamp: time.Now().UnixNano(),
		}}, nil
	}
	return out, nil
}
