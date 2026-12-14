package cluster_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/codercollo/termite"
	"github.com/codercollo/termite/internal/cluster"
	"github.com/codercollo/termite/internal/ring"
	"github.com/codercollo/termite/internal/server"
	"github.com/codercollo/termite/internal/storage"
	"github.com/codercollo/termite/internal/version"
	"github.com/stretchr/testify/require"
)

type memClusterNode struct {
	node   ring.Node
	engine *storage.Engine
	coord  *cluster.Coordinator
	gossip *cluster.Gossip
	alive  bool
	mu     sync.RWMutex
}

type meshRPC struct {
	mu    sync.RWMutex
	nodes map[string]*memClusterNode
}

func (m *meshRPC) isAlive(nodeID string) bool {
	m.mu.RLock()
	n, ok := m.nodes[nodeID]
	m.mu.RUnlock()
	if !ok {
		return false
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.alive
}

func (m *meshRPC) ReplicatePut(ctx context.Context, target ring.Node, key []byte, val version.VersionedValue) error {
	m.mu.RLock()
	peer, ok := m.nodes[target.ID]
	m.mu.RUnlock()
	if !ok || !m.isAlive(target.ID) {
		return termite.ErrUnavailable
	}
	return peer.coord.LocalApply(ctx, key, val)
}

func (m *meshRPC) ReplicateGet(ctx context.Context, target ring.Node, key []byte) ([]version.VersionedValue, error) {
	m.mu.RLock()
	peer, ok := m.nodes[target.ID]
	m.mu.RUnlock()
	if !ok || !m.isAlive(target.ID) {
		return nil, termite.ErrUnavailable
	}
	return peer.coord.LocalGet(ctx, key)
}

func TestQuorumReadWriteAndFailureTolerance(t *testing.T) {
	ctx := context.Background()
	r := ring.New(32)
	mesh := &meshRPC{nodes: make(map[string]*memClusterNode)}

	specs := []ring.Node{
		{ID: "n1", Addr: "127.0.0.1:9001", Zone: "z1"},
		{ID: "n2", Addr: "127.0.0.1:9002", Zone: "z2"},
		{ID: "n3", Addr: "127.0.0.1:9003", Zone: "z3"},
	}
	for _, s := range specs {
		r.AddNode(s)
	}

	for _, s := range specs {
		eng, err := storage.OpenEngine(storage.EngineConfig{Dir: t.TempDir()})
		require.NoError(t, err)
		defer eng.Close()

		coord := cluster.NewCoordinator(cluster.CoordinatorConfig{
			NodeID:        s.ID,
			Zone:          s.Zone,
			ReplicaFactor: 3,
			WriteQuorum:   2,
			ReadQuorum:    2,
			SloppyQuorum:  false,
			OpTimeout:     time.Second,
		}, r, eng, mesh, nil, mesh.isAlive)

		mesh.nodes[s.ID] = &memClusterNode{
			node:   s,
			engine: eng,
			coord:  coord,
			alive:  true,
		}
	}

	n1 := mesh.nodes["n1"]
	clk, err := n1.coord.Put(ctx, []byte("order:100"), []byte("paid"), 0, nil)
	require.NoError(t, err)
	require.NotEmpty(t, clk)

	// Take down 1 node out of 3: W=2 and R=2 still succeed
	mesh.nodes["n3"].mu.Lock()
	mesh.nodes["n3"].alive = false
	mesh.nodes["n3"].mu.Unlock()

	items, _, err := n1.coord.Get(ctx, []byte("order:100"))
	require.NoError(t, err)
	require.Len(t, items, 1)
	require.Equal(t, []byte("paid"), items[0].Value)

	// Take down a 2nd node: only 1 node alive (< quorum of 2) -> ErrUnavailable
	mesh.nodes["n2"].mu.Lock()
	mesh.nodes["n2"].alive = false
	mesh.nodes["n2"].mu.Unlock()

	_, err = n1.coord.Put(ctx, []byte("order:101"), []byte("pending"), 0, nil)
	require.ErrorIs(t, err, termite.ErrUnavailable)
}

func TestGossipMembershipAndHintedHandoff(t *testing.T) {
	ctx := context.Background()
	r1 := ring.New(16)
	r2 := ring.New(16)

	n1 := ring.Node{ID: "node-1", Addr: "127.0.0.1:9101", Zone: "az-1"}
	n2 := ring.Node{ID: "node-2", Addr: "127.0.0.1:9102", Zone: "az-2"}

	var g1, g2 *cluster.Gossip
	g1 = cluster.NewGossip(cluster.GossipConfig{
		LocalNode:    n1,
		Seeds:        []ring.Node{n2},
		GossipPeriod: 50 * time.Millisecond,
		DeadAfter:    250 * time.Millisecond,
	}, r1, func(_ context.Context, _ cluster.Member, snap []cluster.Member) ([]cluster.Member, error) {
		if g2 == nil {
			return nil, nil
		}
		g2.Merge(snap)
		return g2.Members(), nil
	})

	g2 = cluster.NewGossip(cluster.GossipConfig{
		LocalNode:    n2,
		Seeds:        []ring.Node{n1},
		GossipPeriod: 50 * time.Millisecond,
		DeadAfter:    250 * time.Millisecond,
	}, r2, func(_ context.Context, _ cluster.Member, snap []cluster.Member) ([]cluster.Member, error) {
		g1.Merge(snap)
		return g1.Members(), nil
	})

	g1.Tick(ctx)
	g2.Tick(ctx)
	require.True(t, g1.IsAlive("node-2"))
	require.True(t, g2.IsAlive("node-1"))

	// Hinted handoff queue and replay
	store := cluster.NewHintedHandoffStore(100, time.Minute)
	ok := store.Enqueue("node-2", []byte("k:1"), version.VersionedValue{
		Value:     []byte("v:1"),
		Clock:     version.NewVectorClock().Increment("node-1"),
		Timestamp: time.Now().UnixNano(),
	})
	require.True(t, ok)
	require.Equal(t, 1, store.PendingCount("node-2"))

	var replayed []string
	count, err := store.ReplayTarget(ctx, "node-2", func(_ context.Context, _ string, k []byte, _ version.VersionedValue) error {
		replayed = append(replayed, string(k))
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 1, count)
	require.Equal(t, []string{"k:1"}, replayed)
	require.Equal(t, 0, store.PendingCount("node-2"))

	// Ensure server package types compile cleanly alongside cluster
	var _ server.ClockEntry
}
