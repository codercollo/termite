package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/codercollo/termite"
	"github.com/codercollo/termite/internal/antientropy"
	"github.com/codercollo/termite/internal/cluster"
	"github.com/codercollo/termite/internal/config"
	"github.com/codercollo/termite/internal/ring"
	"github.com/codercollo/termite/internal/server"
	"github.com/codercollo/termite/internal/storage"
	"github.com/codercollo/termite/internal/version"
)

type clusterBackend struct {
	localEngine *storage.Engine
	coord       *cluster.Coordinator
	gossip      *cluster.Gossip
	syncMgr     *antientropy.Manager
	ring        *ring.Ring
	httpClient  *http.Client
}

func (b *clusterBackend) Put(ctx context.Context, key, value []byte, ttl time.Duration, clock []server.ClockEntry) ([]server.ClockEntry, error) {
	if b.coord != nil {
		return b.coord.Put(ctx, key, value, ttl, clock)
	}
	if err := b.localEngine.Put(ctx, key, value, ttl); err != nil {
		return nil, err
	}
	return clock, nil
}

func (b *clusterBackend) Get(ctx context.Context, key []byte) ([]server.VersionedItem, []server.ClockEntry, error) {
	if b.coord != nil {
		return b.coord.Get(ctx, key)
	}
	val, ok, err := b.localEngine.Get(ctx, key)
	if err != nil {
		return nil, nil, err
	}
	if !ok {
		return nil, nil, termite.ErrKeyNotFound
	}
	return []server.VersionedItem{{
		Value:     val,
		Timestamp: time.Now().UnixNano(),
	}}, nil, nil
}

func (b *clusterBackend) Delete(ctx context.Context, key []byte, clock []server.ClockEntry) ([]server.ClockEntry, error) {
	if b.coord != nil {
		return b.coord.Delete(ctx, key, clock)
	}
	if err := b.localEngine.Delete(ctx, key); err != nil {
		return nil, err
	}
	return clock, nil
}

func (b *clusterBackend) PutIfAbsent(ctx context.Context, key, value []byte, ttl time.Duration) (bool, error) {
	if b.localEngine == nil {
		return false, termite.ErrUnavailable
	}
	if _, ok, err := b.localEngine.Get(ctx, key); err != nil {
		return false, err
	} else if ok {
		return false, nil
	}
	return true, b.localEngine.Put(ctx, key, value, ttl)
}

func (b *clusterBackend) ClusterStatus(ctx context.Context) server.ClusterInfo {
	if b.coord != nil {
		return b.coord.ClusterStatus(ctx)
	}
	return server.ClusterInfo{
		NodeID:        "standalone",
		ReplicaFactor: 1,
		WriteQuorum:   1,
		ReadQuorum:    1,
	}
}

func (b *clusterBackend) HandleReplicatePut(ctx context.Context, key []byte, rec version.VersionedValue) error {
	if b.coord != nil {
		return b.coord.LocalApply(ctx, key, rec)
	}
	return b.localEngine.Put(ctx, key, rec.Value, 0)
}

func (b *clusterBackend) HandleReplicateGet(ctx context.Context, key []byte) ([]version.VersionedValue, error) {
	if b.coord != nil {
		return b.coord.LocalGet(ctx, key)
	}
	val, ok, err := b.localEngine.Get(ctx, key)
	if err != nil || !ok {
		return nil, err
	}
	return []version.VersionedValue{{Value: val, Timestamp: time.Now().UnixNano()}}, nil
}

func (b *clusterBackend) HandleGossip(_ context.Context, _ string, peers []server.GossipPeerInfo) ([]server.GossipPeerInfo, error) {
	if b.gossip != nil {
		incoming := make([]cluster.Member, 0, len(peers))
		for _, p := range peers {
			incoming = append(incoming, cluster.Member{
				NodeID:    p.NodeID,
				Addr:      p.Addr,
				Zone:      p.Zone,
				Heartbeat: p.Heartbeat,
				Status:    cluster.MemberStatus(p.Status),
			})
		}
		b.gossip.Merge(incoming)
	}
	return b.localPeerInfos(), nil
}

func (b *clusterBackend) HandleSyncAntiEntropy(_ context.Context, _, _ []byte) ([]server.AntiEntropyKV, error) {
	return nil, nil
}

func (b *clusterBackend) localPeerInfos() []server.GossipPeerInfo {
	if b.gossip == nil {
		return nil
	}
	ms := b.gossip.Members()
	out := make([]server.GossipPeerInfo, len(ms))
	for i, m := range ms {
		out[i] = server.GossipPeerInfo{
			NodeID:    m.NodeID,
			Addr:      m.Addr,
			Zone:      m.Zone,
			Heartbeat: m.Heartbeat,
			Status:    string(m.Status),
		}
	}
	return out
}

func (b *clusterBackend) ReplicatePut(ctx context.Context, node ring.Node, key []byte, val version.VersionedValue) error {
	body, err := json.Marshal(map[string]any{
		"key":    key,
		"record": val,
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+node.Addr+"/internal/v1/replicate/put", strings.NewReader(string(body)))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := b.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("replicate put status %d", resp.StatusCode)
	}
	return nil
}

func (b *clusterBackend) ReplicateGet(ctx context.Context, node ring.Node, key []byte) ([]version.VersionedValue, error) {
	body, err := json.Marshal(map[string]any{"key": key})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+node.Addr+"/internal/v1/replicate/get", strings.NewReader(string(body)))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := b.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("replicate get status %d", resp.StatusCode)
	}
	var out struct {
		Records []version.VersionedValue `json:"records"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return out.Records, nil
}

func parseSeeds(raw string) []ring.Node {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	var nodes []ring.Node
	for i, p := range parts {
		addr := strings.TrimSpace(p)
		if addr == "" {
			continue
		}
		nodes = append(nodes, ring.Node{
			ID:   fmt.Sprintf("seed-%d-%s", i+1, addr),
			Addr: addr,
			Zone: "default",
		})
	}
	return nodes
}

func main() {
	cfgPath := ""
	if len(os.Args) > 1 {
		cfgPath = os.Args[1]
	}

	cfg, err := config.Load(cfgPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "config error: %v\n", err)
		os.Exit(1)
	}

	logger := server.NewLogger(cfg.LogLevel, os.Stdout)

	eng, err := storage.OpenEngine(storage.EngineConfig{
		Dir: cfg.DataDir,
	})
	if err != nil {
		logger.Fatal().Err(err).Msg("failed to open storage engine")
	}
	defer func() { _ = eng.Close() }()

	r := ring.New(32)
	backend := &clusterBackend{
		localEngine: eng,
		ring:        r,
		httpClient:  &http.Client{Timeout: 2 * time.Second},
	}

	seeds := parseSeeds(os.Getenv("TERMITE_SEEDS"))
	gossipPeriod := 500 * time.Millisecond

	gossip := cluster.NewGossip(cluster.GossipConfig{
		LocalNode: ring.Node{
			ID:   cfg.NodeID,
			Addr: cfg.HTTPAddr,
			Zone: cfg.Zone,
		},
		Seeds:        seeds,
		GossipPeriod: gossipPeriod,
		DeadAfter:    gossipPeriod * 6,
	}, r, func(ctx context.Context, peer cluster.Member, snap []cluster.Member) ([]cluster.Member, error) {
		payloadPeers := make([]server.GossipPeerInfo, len(snap))
		for i, m := range snap {
			payloadPeers[i] = server.GossipPeerInfo{
				NodeID:    m.NodeID,
				Addr:      m.Addr,
				Zone:      m.Zone,
				Heartbeat: m.Heartbeat,
				Status:    string(m.Status),
			}
		}
		raw, err := json.Marshal(map[string]any{
			"sender_id": cfg.NodeID,
			"peers":     payloadPeers,
		})
		if err != nil {
			return nil, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+peer.Addr+"/internal/v1/gossip", strings.NewReader(string(raw)))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := backend.httpClient.Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		var decoded struct {
			Peers []server.GossipPeerInfo `json:"peers"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&decoded); err != nil {
			return nil, err
		}
		out := make([]cluster.Member, len(decoded.Peers))
		for i, p := range decoded.Peers {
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

	coord := cluster.NewCoordinator(cluster.CoordinatorConfig{
		NodeID:       cfg.NodeID,
		Zone:         cfg.Zone,
		WriteQuorum:  cfg.WriteQuorum,
		ReadQuorum:   cfg.ReadQuorum,
		SloppyQuorum: true,
		OpTimeout:    2 * time.Second,
	}, r, eng, backend, nil, gossip.IsAlive)

	backend.gossip = gossip
	backend.coord = coord

	srv, err := server.New(cfg, backend, logger)
	if err != nil {
		logger.Fatal().Err(err).Msg("failed to initialize server")
	}
	srv.SetInternalBackend(backend)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go gossip.Run(ctx)

	if err := srv.Start(ctx); err != nil {
		logger.Fatal().Err(err).Msg("server stopped with error")
	}
}
