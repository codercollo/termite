// Package ring implements consistent hashing.
package ring

import (
	"encoding/binary"
	"sort"
	"sync"

	"github.com/cespare/xxhash/v2"
)

const defaultVNodesPerNode = 128

// Node represents a physical storage node in the consistent hash ring.
type Node struct {
	ID   string
	Addr string
	Zone string
}

type vnode struct {
	token  uint64
	nodeID string
}

// Ring implements a thread-safe consistent hash ring with virtual nodes
// and rack/zone-aware replica preference lists.
type Ring struct {
	mu            sync.RWMutex
	vnodesPerNode int
	nodes         map[string]Node
	vnodes        []vnode
}

func New(vnodesPerNode int) *Ring {
	if vnodesPerNode <= 0 {
		vnodesPerNode = defaultVNodesPerNode
	}
	return &Ring{
		vnodesPerNode: vnodesPerNode,
		nodes:         make(map[string]Node),
	}
}

func (r *Ring) AddNode(n Node) {
	if n.ID == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	r.nodes[n.ID] = n
	r.rebuildLocked()
}

func (r *Ring) RemoveNode(nodeID string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.nodes[nodeID]; !exists {
		return
	}
	delete(r.nodes, nodeID)
	r.rebuildLocked()
}

func (r *Ring) Nodes() []Node {
	r.mu.RLock()
	defer r.mu.RUnlock()

	out := make([]Node, 0, len(r.nodes))
	for _, n := range r.nodes {
		out = append(out, n)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

func (r *Ring) GetNode(nodeID string) (Node, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	n, ok := r.nodes[nodeID]
	return n, ok
}

// HashKey maps an arbitrary key to a 64-bit ring position.
func HashKey(key []byte) uint64 {
	return xxhash.Sum64(key)
}

// PreferenceList returns up to rf distinct physical nodes responsible for key.
// When distinct zones are available, it prioritizes nodes in separate zones first
// before falling back to additional nodes in already-selected zones.
func (r *Ring) PreferenceList(key []byte, rf int) []Node {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if rf <= 0 || len(r.nodes) == 0 || len(r.vnodes) == 0 {
		return nil
	}
	if rf > len(r.nodes) {
		rf = len(r.nodes)
	}

	token := HashKey(key)
	start := sort.Search(len(r.vnodes), func(i int) bool {
		return r.vnodes[i].token >= token
	})
	if start == len(r.vnodes) {
		start = 0
	}

	selected := make([]Node, 0, rf)
	seenNode := make(map[string]bool, rf)
	seenZone := make(map[string]bool, rf)
	deferred := make([]Node, 0, len(r.nodes))

	total := len(r.vnodes)
	for i := 0; i < total && len(selected) < rf; i++ {
		vn := r.vnodes[(start+i)%total]
		if seenNode[vn.nodeID] {
			continue
		}
		seenNode[vn.nodeID] = true
		node := r.nodes[vn.nodeID]

		if node.Zone != "" && seenZone[node.Zone] {
			deferred = append(deferred, node)
			continue
		}
		if node.Zone != "" {
			seenZone[node.Zone] = true
		}
		selected = append(selected, node)
	}

	for _, node := range deferred {
		if len(selected) >= rf {
			break
		}
		selected = append(selected, node)
	}

	return selected
}

func (r *Ring) rebuildLocked() {
	r.vnodes = make([]vnode, 0, len(r.nodes)*r.vnodesPerNode)
	var idxBuf [4]byte

	for id := range r.nodes {
		idBytes := []byte(id)
		for i := 0; i < r.vnodesPerNode; i++ {
			binary.BigEndian.PutUint32(idxBuf[:], uint32(i))
			d := xxhash.New()
			_, _ = d.Write(idBytes)
			_, _ = d.Write([]byte{0x00})
			_, _ = d.Write(idxBuf[:])
			r.vnodes = append(r.vnodes, vnode{
				token:  d.Sum64(),
				nodeID: id,
			})
		}
	}

	sort.Slice(r.vnodes, func(i, j int) bool {
		if r.vnodes[i].token == r.vnodes[j].token {
			return r.vnodes[i].nodeID < r.vnodes[j].nodeID
		}
		return r.vnodes[i].token < r.vnodes[j].token
	})
}
