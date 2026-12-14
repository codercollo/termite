// Sync coordinates anti-entropy synchronization between nodes.
package antientropy

import (
	"context"
	"sync"
	"time"

	"github.com/codercollo/termite/internal/ring"
	"github.com/codercollo/termite/internal/version"
)

// KeyRangeScanner enumerates local entries within [rangeStart, rangeEnd).
type KeyRangeScanner interface {
	ScanRange(ctx context.Context, rangeStart, rangeEnd []byte) ([]Entry, error)
}

// PeerSyncClient exchanges Merkle digests and divergent key-value versions with a replica peer.
type PeerSyncClient interface {
	FetchDigests(ctx context.Context, peer ring.Node, depth uint32, rangeStart, rangeEnd []byte) ([]Digest, error)
	FetchEntries(ctx context.Context, peer ring.Node, rangeStart, rangeEnd []byte, bucketIndices []int) ([]Entry, error)
	PushEntry(ctx context.Context, peer ring.Node, entry Entry) error
}

// Applier reconciles and persists repaired entries into the local store.
type Applier interface {
	ApplyVersioned(ctx context.Context, key []byte, val version.VersionedValue) error
}

type SyncConfig struct {
	Depth     uint32
	Interval  time.Duration
	OpTimeout time.Duration
}

type SyncReport struct {
	PeerID           string
	DivergentBuckets int
	FetchedFromPeer  int
	PushedToPeer     int
	Errors           int
}

// Manager coordinates periodic and on-demand Merkle anti-entropy repairs across peers.
type Manager struct {
	mu      sync.Mutex
	cfg     SyncConfig
	scanner KeyRangeScanner
	client  PeerSyncClient
	applier Applier
}

func NewManager(cfg SyncConfig, scanner KeyRangeScanner, client PeerSyncClient, applier Applier) *Manager {
	if cfg.Depth == 0 {
		cfg.Depth = 4
	}
	if cfg.Interval <= 0 {
		cfg.Interval = 30 * time.Second
	}
	if cfg.OpTimeout <= 0 {
		cfg.OpTimeout = 5 * time.Second
	}
	return &Manager{
		cfg:     cfg,
		scanner: scanner,
		client:  client,
		applier: applier,
	}
}

func (m *Manager) Run(ctx context.Context, peersFn func() []ring.Node, rangeFn func(peer ring.Node) ([]byte, []byte)) {
	ticker := time.NewTicker(m.cfg.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if peersFn == nil || rangeFn == nil {
				continue
			}
			for _, p := range peersFn() {
				start, end := rangeFn(p)
				_, _ = m.SyncWithPeer(ctx, p, start, end)
			}
		}
	}
}

func (m *Manager) SyncWithPeer(ctx context.Context, peer ring.Node, rangeStart, rangeEnd []byte) (SyncReport, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	report := SyncReport{PeerID: peer.ID}
	if m.scanner == nil || m.client == nil {
		return report, nil
	}

	opCtx, cancel := context.WithTimeout(ctx, m.cfg.OpTimeout)
	defer cancel()

	localEntries, err := m.scanner.ScanRange(opCtx, rangeStart, rangeEnd)
	if err != nil {
		report.Errors++
		return report, err
	}

	localTree := BuildTree(m.cfg.Depth, rangeStart, rangeEnd, localEntries)
	remoteDigests, err := m.client.FetchDigests(opCtx, peer, m.cfg.Depth, rangeStart, rangeEnd)
	if err != nil {
		report.Errors++
		return report, err
	}

	divergent := localTree.Diff(remoteDigests)
	report.DivergentBuckets = len(divergent)
	if len(divergent) == 0 {
		return report, nil
	}

	remoteEntries, err := m.client.FetchEntries(opCtx, peer, rangeStart, rangeEnd, divergent)
	if err != nil {
		report.Errors++
		return report, err
	}

	remoteByKey := make(map[string]Entry, len(remoteEntries))
	for _, re := range remoteEntries {
		remoteByKey[string(re.Key)] = re
		if m.applier != nil {
			if err := m.applier.ApplyVersioned(opCtx, re.Key, re.Version); err != nil {
				report.Errors++
			} else {
				report.FetchedFromPeer++
			}
		}
	}

	for _, bIdx := range divergent {
		for _, le := range localTree.BucketEntries(bIdx) {
			if _, exists := remoteByKey[string(le.Key)]; !exists {
				if err := m.client.PushEntry(opCtx, peer, le); err != nil {
					report.Errors++
				} else {
					report.PushedToPeer++
				}
			}
		}
	}

	return report, nil
}
