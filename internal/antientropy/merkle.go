// Package antientropy provides Merkle-tree based data comparison.
package antientropy

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sort"

	"github.com/cespare/xxhash/v2"
	"github.com/codercollo/termite/internal/version"
)

type Entry struct {
	Key     []byte
	Version version.VersionedValue
}

type Digest struct {
	Level uint32 `json:"level"`
	Index uint32 `json:"index"`
	Hash  uint64 `json:"hash"`
}

type Node struct {
	Level uint32
	Index uint32
	Hash  uint64
	Left  *Node
	Right *Node
}

// Tree is a fixed-depth binary Merkle tree over a sorted key range.
type Tree struct {
	Depth      uint32
	RangeStart []byte
	RangeEnd   []byte
	Root       *Node
	buckets    [][]Entry
}

// BuildTree partitions sorted entries into 2^depth buckets and constructs a binary Merkle tree.
func BuildTree(depth uint32, rangeStart, rangeEnd []byte, entries []Entry) *Tree {
	if depth == 0 {
		depth = 4
	}
	if depth > 16 {
		depth = 16
	}

	numLeaves := 1 << depth
	buckets := make([][]Entry, numLeaves)

	sorted := make([]Entry, len(entries))
	copy(sorted, entries)
	sort.Slice(sorted, func(i, j int) bool {
		return bytes.Compare(sorted[i].Key, sorted[j].Key) < 0
	})

	for _, e := range sorted {
		if len(rangeStart) > 0 && bytes.Compare(e.Key, rangeStart) < 0 {
			continue
		}
		if len(rangeEnd) > 0 && bytes.Compare(e.Key, rangeEnd) >= 0 {
			continue
		}
		idx := int(xxhash.Sum64(e.Key) % uint64(numLeaves))
		buckets[idx] = append(buckets[idx], e)
	}

	leaves := make([]*Node, numLeaves)
	for i := 0; i < numLeaves; i++ {
		leaves[i] = &Node{
			Level: depth,
			Index: uint32(i),
			Hash:  hashBucket(buckets[i]),
		}
	}

	root := buildParentLevel(leaves, depth)

	return &Tree{
		Depth:      depth,
		RangeStart: append([]byte(nil), rangeStart...),
		RangeEnd:   append([]byte(nil), rangeEnd...),
		Root:       root,
		buckets:    buckets,
	}
}

func buildParentLevel(children []*Node, level uint32) *Node {
	if len(children) == 1 {
		return children[0]
	}
	parentLevel := level - 1
	parents := make([]*Node, len(children)/2)
	for i := 0; i < len(parents); i++ {
		left := children[2*i]
		right := children[2*i+1]
		parents[i] = &Node{
			Level: parentLevel,
			Index: uint32(i),
			Hash:  hashPair(left.Hash, right.Hash),
			Left:  left,
			Right: right,
		}
	}
	return buildParentLevel(parents, parentLevel)
}

func hashBucket(entries []Entry) uint64 {
	if len(entries) == 0 {
		return 0
	}
	h := xxhash.New()
	var buf [8]byte
	for _, e := range entries {
		binary.LittleEndian.PutUint64(buf[:], uint64(len(e.Key)))
		_, _ = h.Write(buf[:])
		_, _ = h.Write(e.Key)

		encoded, err := version.EncodeSiblingSet([]version.VersionedValue{e.Version})
		if err != nil {
			encoded = e.Version.Value
		}
		binary.LittleEndian.PutUint64(buf[:], uint64(len(encoded)))
		_, _ = h.Write(buf[:])
		_, _ = h.Write(encoded)
	}
	return h.Sum64()
}

func hashPair(left, right uint64) uint64 {
	h := xxhash.New()
	var buf [16]byte
	binary.LittleEndian.PutUint64(buf[:8], left)
	binary.LittleEndian.PutUint64(buf[8:], right)
	_, _ = h.Write(buf[:])
	return h.Sum64()
}

func (t *Tree) RootHash() uint64 {
	if t == nil || t.Root == nil {
		return 0
	}
	return t.Root.Hash
}

func (t *Tree) Digests() []Digest {
	if t == nil || t.Root == nil {
		return nil
	}
	var out []Digest
	var walk func(n *Node)
	walk = func(n *Node) {
		if n == nil {
			return
		}
		out = append(out, Digest{
			Level: n.Level,
			Index: n.Index,
			Hash:  n.Hash,
		})
		walk(n.Left)
		walk(n.Right)
	}
	walk(t.Root)
	return out
}

// Diff returns bucket indices whose hashes differ between local and remote trees.
func (t *Tree) Diff(remoteDigests []Digest) []int {
	if t == nil || t.Root == nil {
		return nil
	}
	remoteMap := make(map[string]uint64, len(remoteDigests))
	for _, d := range remoteDigests {
		remoteMap[digestKey(d.Level, d.Index)] = d.Hash
	}

	var divergentBuckets []int
	var compare func(n *Node)
	compare = func(n *Node) {
		if n == nil {
			return
		}
		rHash, ok := remoteMap[digestKey(n.Level, n.Index)]
		if ok && rHash == n.Hash {
			return
		}
		if n.Left == nil && n.Right == nil {
			divergentBuckets = append(divergentBuckets, int(n.Index))
			return
		}
		compare(n.Left)
		compare(n.Right)
	}
	compare(t.Root)
	sort.Ints(divergentBuckets)
	return divergentBuckets
}

func digestKey(level, index uint32) string {
	return fmt.Sprintf("%d:%d", level, index)
}

func (t *Tree) BucketEntries(bucketIdx int) []Entry {
	if t == nil || bucketIdx < 0 || bucketIdx >= len(t.buckets) {
		return nil
	}
	out := make([]Entry, len(t.buckets[bucketIdx]))
	copy(out, t.buckets[bucketIdx])
	return out
}
