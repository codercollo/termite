package client_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/codercollo/termite"
	"github.com/codercollo/termite/client"
	"github.com/codercollo/termite/internal/cluster"
	"github.com/codercollo/termite/internal/config"
	"github.com/codercollo/termite/internal/ring"
	"github.com/codercollo/termite/internal/server"
	"github.com/codercollo/termite/internal/storage"
	"github.com/codercollo/termite/internal/version"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

type e2eNode struct {
	id         string
	httpAddr   string
	ring       *ring.Ring
	engine     *storage.Engine
	coord      *cluster.Coordinator
	gossip     *cluster.Gossip
	server     *server.Server
	alive      bool
	mu         sync.RWMutex
	cancelFunc context.CancelFunc
	doneCh     chan error
}

func (n *e2eNode) isAlive() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.alive
}

func (n *e2eNode) setAlive(v bool) {
	n.mu.Lock()
	n.alive = v
	n.mu.Unlock()
}

type e2eMesh struct {
	mu    sync.RWMutex
	nodes map[string]*e2eNode
	hc    *http.Client
}

func (m *e2eMesh) get(id string) (*e2eNode, bool) {
	m.mu.RLock()
	n, ok := m.nodes[id]
	m.mu.RUnlock()
	return n, ok
}

func (m *e2eMesh) set(id string, n *e2eNode) {
	m.mu.Lock()
	m.nodes[id] = n
	m.mu.Unlock()
}

func (m *e2eMesh) snapshotNodes() []*e2eNode {
	m.mu.RLock()
	out := make([]*e2eNode, 0, len(m.nodes))
	for _, nd := range m.nodes {
		out = append(out, nd)
	}
	m.mu.RUnlock()
	return out
}

func (m *e2eMesh) Put(ctx context.Context, key, value []byte, ttl time.Duration, clk []server.ClockEntry) ([]server.ClockEntry, error) {
	n1, ok := m.get("node-1")
	if !ok {
		return nil, termite.ErrUnavailable
	}
	return n1.coord.Put(ctx, key, value, ttl, clk)
}

func (m *e2eMesh) Get(ctx context.Context, key []byte) ([]server.VersionedItem, []server.ClockEntry, error) {
	n1, ok := m.get("node-1")
	if !ok {
		return nil, nil, termite.ErrUnavailable
	}
	return n1.coord.Get(ctx, key)
}

func (m *e2eMesh) Delete(ctx context.Context, key []byte, clk []server.ClockEntry) ([]server.ClockEntry, error) {
	n1, ok := m.get("node-1")
	if !ok {
		return nil, termite.ErrUnavailable
	}
	return n1.coord.Delete(ctx, key, clk)
}

func (m *e2eMesh) PutIfAbsent(ctx context.Context, key, value []byte, ttl time.Duration) (bool, error) {
	n1, ok := m.get("node-1")
	if !ok {
		return false, termite.ErrUnavailable
	}
	if _, exists, err := n1.engine.Get(ctx, key); err != nil {
		return false, err
	} else if exists {
		return false, nil
	}
	_, err := n1.coord.Put(ctx, key, value, ttl, nil)
	return err == nil, err
}

func (m *e2eMesh) ClusterStatus(ctx context.Context) server.ClusterInfo {
	n1, ok := m.get("node-1")
	if !ok {
		return server.ClusterInfo{}
	}
	return n1.coord.ClusterStatus(ctx)
}

func (m *e2eMesh) ReplicatePut(ctx context.Context, target ring.Node, key []byte, val version.VersionedValue) error {
	peer, ok := m.get(target.ID)
	if !ok || !peer.isAlive() {
		return termite.ErrUnavailable
	}
	return peer.coord.LocalApply(ctx, key, val)
}

func (m *e2eMesh) ReplicateGet(ctx context.Context, target ring.Node, key []byte) ([]version.VersionedValue, error) {
	peer, ok := m.get(target.ID)
	if !ok || !peer.isAlive() {
		return nil, termite.ErrUnavailable
	}
	return peer.coord.LocalGet(ctx, key)
}

func (m *e2eMesh) HandleReplicatePut(ctx context.Context, key []byte, rec version.VersionedValue) error {
	n1, ok := m.get("node-1")
	if !ok {
		return termite.ErrUnavailable
	}
	return n1.coord.LocalApply(ctx, key, rec)
}

func (m *e2eMesh) HandleReplicateGet(ctx context.Context, key []byte) ([]version.VersionedValue, error) {
	n1, ok := m.get("node-1")
	if !ok {
		return nil, termite.ErrUnavailable
	}
	return n1.coord.LocalGet(ctx, key)
}

func (m *e2eMesh) HandleGossip(_ context.Context, _ string, peers []server.GossipPeerInfo) ([]server.GossipPeerInfo, error) {
	n1, ok := m.get("node-1")
	if !ok {
		return nil, nil
	}
	var inc []cluster.Member
	for _, p := range peers {
		inc = append(inc, cluster.Member{
			NodeID:    p.NodeID,
			Addr:      p.Addr,
			Zone:      p.Zone,
			Heartbeat: p.Heartbeat,
			Status:    cluster.MemberStatus(p.Status),
		})
	}
	n1.gossip.Merge(inc)
	ms := n1.gossip.Members()
	out := make([]server.GossipPeerInfo, len(ms))
	for i, x := range ms {
		out[i] = server.GossipPeerInfo{
			NodeID:    x.NodeID,
			Addr:      x.Addr,
			Zone:      x.Zone,
			Heartbeat: x.Heartbeat,
			Status:    string(x.Status),
		}
	}
	return out, nil
}

func (m *e2eMesh) HandleSyncAntiEntropy(_ context.Context, _, _ []byte) ([]server.AntiEntropyKV, error) {
	return nil, nil
}

func freeLocalAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func TestEndToEndClusterClientAndNodeFailover(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	mesh := &e2eMesh{
		nodes: make(map[string]*e2eNode),
		hc:    &http.Client{Timeout: 2 * time.Second},
	}

	specs := []struct {
		id   string
		zone string
	}{
		{id: "node-1", zone: "zone-a"},
		{id: "node-2", zone: "zone-b"},
		{id: "node-3", zone: "zone-c"},
	}

	var ringNodes []ring.Node
	for _, s := range specs {
		ringNodes = append(ringNodes, ring.Node{
			ID:   s.id,
			Addr: freeLocalAddr(t),
			Zone: s.zone,
		})
	}

	logger := zerolog.Nop()

	for _, rn := range ringNodes {
		r := ring.New(24)
		for _, all := range ringNodes {
			r.AddNode(all)
		}

		eng, err := storage.OpenEngine(storage.EngineConfig{Dir: t.TempDir()})
		require.NoError(t, err)
		defer func() { _ = eng.Close() }()

		n := &e2eNode{
			id:       rn.ID,
			httpAddr: rn.Addr,
			ring:     r,
			engine:   eng,
			alive:    true,
			doneCh:   make(chan error, 1),
		}

		n.gossip = cluster.NewGossip(cluster.GossipConfig{
			LocalNode:    rn,
			Seeds:        ringNodes,
			GossipPeriod: 50 * time.Millisecond,
			DeadAfter:    250 * time.Millisecond,
		}, r, func(gCtx context.Context, peer cluster.Member, snap []cluster.Member) ([]cluster.Member, error) {
			if !n.isAlive() {
				return nil, termite.ErrUnavailable
			}
			targetNode, ok := mesh.get(peer.NodeID)
			if !ok || !targetNode.isAlive() {
				return nil, termite.ErrUnavailable
			}
			peersPayload := make([]server.GossipPeerInfo, len(snap))
			for i, m := range snap {
				peersPayload[i] = server.GossipPeerInfo{
					NodeID:    m.NodeID,
					Addr:      m.Addr,
					Zone:      m.Zone,
					Heartbeat: m.Heartbeat,
					Status:    string(m.Status),
				}
			}
			body, _ := json.Marshal(map[string]any{
				"sender_id": n.id,
				"peers":     peersPayload,
			})
			req, err := http.NewRequestWithContext(gCtx, http.MethodPost, "http://"+targetNode.httpAddr+"/internal/v1/gossip", bytes.NewReader(body))
			if err != nil {
				return nil, err
			}
			req.Header.Set("Content-Type", "application/json")
			resp, err := mesh.hc.Do(req)
			if err != nil {
				return nil, err
			}
			defer resp.Body.Close()
			var res struct {
				Peers []server.GossipPeerInfo `json:"peers"`
			}
			if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
				return nil, err
			}
			out := make([]cluster.Member, len(res.Peers))
			for i, p := range res.Peers {
				out[i] = cluster.Member{
					NodeID:    p.NodeID,
					Addr:      p.Addr,
					Zone:      p.Zone,
					Heartbeat: p.Heartbeat,
					Status:    cluster.MemberStatus(p.Status),
				}
			}
			return out, nil
		})

		n.coord = cluster.NewCoordinator(cluster.CoordinatorConfig{
			NodeID:        rn.ID,
			Zone:          rn.Zone,
			ReplicaFactor: 3,
			WriteQuorum:   2,
			ReadQuorum:    2,
			OpTimeout:     time.Second,
		}, r, eng, mesh, nil, func(targetID string) bool {
			peer, ok := mesh.get(targetID)
			return ok && peer.isAlive()
		})

		cfg := config.Config{
			NodeID:          rn.ID,
			HTTPAddr:        rn.Addr,
			GRPCAddr:        freeLocalAddr(t),
			ShutdownTimeout: time.Second,
			WriteQuorum:     2,
			ReadQuorum:      2,
		}

		srv, err := server.New(cfg, mesh, logger)
		require.NoError(t, err)
		srv.SetInternalBackend(mesh)
		n.server = srv

		nodeCtx, nodeCancel := context.WithCancel(ctx)
		n.cancelFunc = nodeCancel
		mesh.set(rn.ID, n)

		go func(nd *e2eNode) {
			go nd.gossip.Run(nodeCtx)
			nd.doneCh <- nd.server.Start(nodeCtx)
		}(n)
	}

	defer func() {
		for _, nd := range mesh.snapshotNodes() {
			nd.cancelFunc()
			<-nd.doneCh
		}
	}()

	n1, ok := mesh.get("node-1")
	require.True(t, ok)

	require.Eventually(t, func() bool {
		resp, err := mesh.hc.Get(fmt.Sprintf("http://%s/healthz", n1.httpAddr))
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 3*time.Second, 25*time.Millisecond)

	cli, err := client.New("http://" + n1.httpAddr)
	require.NoError(t, err)

	require.NoError(t, cli.Put(ctx, "session:42", []byte("active")))
	res1, err := cli.Get(ctx, "session:42")
	require.NoError(t, err)
	require.NotEmpty(t, res1.Values)
	require.Equal(t, []byte("active"), res1.Values[0].Value)

	// Bring down node-3: cluster remains healthy with 2 of 3 replicas
	n3, ok := mesh.get("node-3")
	require.True(t, ok)
	n3.setAlive(false)

	res2, err := cli.Get(ctx, "session:42")
	require.NoError(t, err)
	require.NotEmpty(t, res2.Values)
	require.Equal(t, []byte("active"), res2.Values[0].Value)

	// Bring down node-2 as well: quorum lost (1 alive < 2)
	n2, ok := mesh.get("node-2")
	require.True(t, ok)
	n2.setAlive(false)

	errLost := cli.Put(ctx, "session:43", []byte("blocked"))
	require.Error(t, errLost)
}
