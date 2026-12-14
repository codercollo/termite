package cluster

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/codercollo/termite"
	"github.com/codercollo/termite/internal/ring"
	"github.com/codercollo/termite/internal/server"
	"github.com/codercollo/termite/internal/storage"
	"github.com/codercollo/termite/internal/version"
)

// ReplicaClient defines node-to-node replication RPC operations.
type ReplicaClient interface {
	ReplicatePut(ctx context.Context, node ring.Node, key []byte, val version.VersionedValue) error
	ReplicateGet(ctx context.Context, node ring.Node, key []byte) ([]version.VersionedValue, error)
}

type CoordinatorConfig struct {
	NodeID        string
	Zone          string
	ReplicaFactor int
	WriteQuorum   int
	ReadQuorum    int
	SloppyQuorum  bool
	OpTimeout     time.Duration
}

type replicaReply struct {
	node     ring.Node
	versions []version.VersionedValue
	err      error
}

// Coordinator routes reads and writes across preference-list replicas with tunable quorum,
// vector-clock conflict tracking, hinted handoff, and asynchronous read repair.
type Coordinator struct {
	cfg     CoordinatorConfig
	ring    *ring.Ring
	engine  *storage.Engine
	rpc     ReplicaClient
	handoff *HintedHandoffStore
	isAlive func(nodeID string) bool
	nowFn   func() time.Time
}

func NewCoordinator(
	cfg CoordinatorConfig,
	r *ring.Ring,
	eng *storage.Engine,
	rpc ReplicaClient,
	handoff *HintedHandoffStore,
	isAlive func(nodeID string) bool,
) *Coordinator {
	if cfg.ReplicaFactor <= 0 {
		cfg.ReplicaFactor = 3
	}
	if cfg.WriteQuorum <= 0 {
		cfg.WriteQuorum = 2
	}
	if cfg.ReadQuorum <= 0 {
		cfg.ReadQuorum = 2
	}
	if cfg.OpTimeout <= 0 {
		cfg.OpTimeout = 2 * time.Second
	}
	if handoff == nil {
		handoff = NewHintedHandoffStore(10000, 24*time.Hour)
	}
	if isAlive == nil {
		isAlive = func(string) bool { return true }
	}
	return &Coordinator{
		cfg:     cfg,
		ring:    r,
		engine:  eng,
		rpc:     rpc,
		handoff: handoff,
		isAlive: isAlive,
		nowFn:   time.Now,
	}
}

func (c *Coordinator) Handoff() *HintedHandoffStore {
	return c.handoff
}

func (c *Coordinator) Put(ctx context.Context, key, value []byte, ttl time.Duration, ctxClock []server.ClockEntry) ([]server.ClockEntry, error) {
	return c.write(ctx, key, value, false, ttl, ctxClock)
}

func (c *Coordinator) Delete(ctx context.Context, key []byte, ctxClock []server.ClockEntry) ([]server.ClockEntry, error) {
	return c.write(ctx, key, nil, true, 0, ctxClock)
}

func (c *Coordinator) write(ctx context.Context, key, value []byte, tombstone bool, ttl time.Duration, ctxClock []server.ClockEntry) ([]server.ClockEntry, error) {
	baseClock := toVectorClock(ctxClock)
	if len(baseClock) == 0 {
		if existing, err := c.LocalGet(ctx, key); err == nil {
			for _, v := range existing {
				baseClock = baseClock.Merge(v.Clock)
			}
		}
	}

	nextClock := baseClock.Increment(c.cfg.NodeID)
	now := c.nowFn().UnixNano()
	var expiresAt int64
	if ttl > 0 {
		expiresAt = now + ttl.Nanoseconds()
	}

	verVal := version.VersionedValue{
		Value:     append([]byte(nil), value...),
		Tombstone: tombstone,
		Clock:     nextClock,
		Timestamp: now,
		ExpiresAt: expiresAt,
	}

	allNodes := c.ring.Nodes()
	prefs := c.ring.PreferenceList(key, len(allNodes))
	if len(prefs) == 0 {
		return nil, termite.ErrUnavailable
	}

	primaryRF := c.cfg.ReplicaFactor
	if primaryRF > len(prefs) {
		primaryRF = len(prefs)
	}
	primaries := prefs[:primaryRF]
	fallbacks := prefs[primaryRF:]

	var targets []ring.Node
	var hintedFor []ring.Node

	for _, n := range primaries {
		if n.ID == c.cfg.NodeID || c.isAlive(n.ID) {
			targets = append(targets, n)
		} else {
			hintedFor = append(hintedFor, n)
		}
	}

	if c.cfg.SloppyQuorum && len(targets) < primaryRF {
		for _, fb := range fallbacks {
			if len(targets) >= primaryRF {
				break
			}
			if fb.ID == c.cfg.NodeID || c.isAlive(fb.ID) {
				targets = append(targets, fb)
			}
		}
	}

	if len(targets) < c.cfg.WriteQuorum {
		return nil, termite.ErrUnavailable
	}

	opCtx, cancel := context.WithTimeout(ctx, c.cfg.OpTimeout)
	defer cancel()

	var (
		mu   sync.Mutex
		acks int
	)
	done := make(chan struct{})
	var once sync.Once

	var wg sync.WaitGroup
	for _, target := range targets {
		wg.Add(1)
		go func(n ring.Node) {
			defer wg.Done()
			var err error
			if n.ID == c.cfg.NodeID {
				err = c.LocalApply(opCtx, key, verVal)
			} else if c.rpc != nil {
				err = c.rpc.ReplicatePut(opCtx, n, key, verVal)
			} else {
				err = fmt.Errorf("no replica rpc client configured")
			}

			if err == nil {
				mu.Lock()
				acks++
				if acks >= c.cfg.WriteQuorum {
					once.Do(func() { close(done) })
				}
				mu.Unlock()
			} else {
				c.handoff.Enqueue(n.ID, key, verVal)
			}
		}(target)
	}

	for _, offline := range hintedFor {
		c.handoff.Enqueue(offline.ID, key, verVal)
	}

	select {
	case <-done:
		return fromVectorClock(nextClock), nil
	case <-opCtx.Done():
		mu.Lock()
		finalAcks := acks
		mu.Unlock()
		if finalAcks >= c.cfg.WriteQuorum {
			return fromVectorClock(nextClock), nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, termite.ErrWriteTimeout
	}
}

func (c *Coordinator) Get(ctx context.Context, key []byte) ([]server.VersionedItem, []server.ClockEntry, error) {
	prefs := c.ring.PreferenceList(key, c.cfg.ReplicaFactor)
	if len(prefs) == 0 {
		return nil, nil, termite.ErrUnavailable
	}

	opCtx, cancel := context.WithTimeout(ctx, c.cfg.OpTimeout)
	defer cancel()

	repliesCh := make(chan replicaReply, len(prefs))
	for _, n := range prefs {
		go func(target ring.Node) {
			if target.ID == c.cfg.NodeID {
				vers, err := c.LocalGet(opCtx, key)
				repliesCh <- replicaReply{node: target, versions: vers, err: err}
				return
			}
			if !c.isAlive(target.ID) || c.rpc == nil {
				repliesCh <- replicaReply{node: target, err: termite.ErrUnavailable}
				return
			}
			vers, err := c.rpc.ReplicateGet(opCtx, target, key)
			repliesCh <- replicaReply{node: target, versions: vers, err: err}
		}(n)
	}

	var successful []replicaReply
	var allVersions []version.VersionedValue

	for i := 0; i < len(prefs); i++ {
		select {
		case rep := <-repliesCh:
			if rep.err == nil {
				successful = append(successful, rep)
				allVersions = append(allVersions, rep.versions...)
			}
		case <-opCtx.Done():
			i = len(prefs)
		}
		if len(successful) >= c.cfg.ReadQuorum {
			break
		}
	}

	if len(successful) < c.cfg.ReadQuorum {
		return nil, nil, termite.ErrUnavailable
	}

	now := c.nowFn().UnixNano()
	reconciled := version.Reconcile(allVersions, now)

	// Trigger asynchronous read-repair for any replica lagging behind reconciled state
	if len(reconciled) > 0 && c.rpc != nil {
		go c.triggerReadRepair(key, successful, reconciled)
	}

	mergedClock := version.NewVectorClock()
	var items []server.VersionedItem
	for _, v := range reconciled {
		mergedClock = mergedClock.Merge(v.Clock)
		if v.Tombstone {
			continue
		}
		items = append(items, server.VersionedItem{
			Value:     v.Value,
			Context:   fromVectorClock(v.Clock),
			Timestamp: v.Timestamp,
		})
	}

	if len(items) == 0 {
		return nil, fromVectorClock(mergedClock), termite.ErrKeyNotFound
	}
	return items, fromVectorClock(mergedClock), nil
}

func (c *Coordinator) triggerReadRepair(key []byte, replies []replicaReply, latest []version.VersionedValue) {
	ctx, cancel := context.WithTimeout(context.Background(), c.cfg.OpTimeout)
	defer cancel()

	for _, rep := range replies {
		needsRepair := false
		for _, want := range latest {
			found := false
			for _, have := range rep.versions {
				if have.Clock.Compare(want.Clock) == version.Equal || have.Clock.Compare(want.Clock) == version.After {
					found = true
					break
				}
			}
			if !found {
				needsRepair = true
				break
			}
		}
		if !needsRepair {
			continue
		}
		for _, want := range latest {
			if rep.node.ID == c.cfg.NodeID {
				_ = c.LocalApply(ctx, key, want)
			} else {
				_ = c.rpc.ReplicatePut(ctx, rep.node, key, want)
			}
		}
	}
}

// LocalApply merges an incoming VersionedValue into the local storage engine.
func (c *Coordinator) LocalApply(ctx context.Context, key []byte, incoming version.VersionedValue) error {
	now := c.nowFn().UnixNano()
	existing, _ := c.LocalGet(ctx, key)
	merged := version.Reconcile(append(existing, incoming), now)
	encoded, err := version.EncodeSiblingSet(merged)
	if err != nil {
		return err
	}
	var ttl time.Duration
	if incoming.ExpiresAt > now {
		ttl = time.Duration(incoming.ExpiresAt - now)
	}
	return c.engine.Put(ctx, key, encoded, ttl)
}

// LocalGet retrieves and decodes local sibling versions for key.
func (c *Coordinator) LocalGet(ctx context.Context, key []byte) ([]version.VersionedValue, error) {
	raw, ok, err := c.engine.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}
	vers, err := version.DecodeSiblingSet(raw)
	if err != nil {
		return nil, err
	}
	return version.Reconcile(vers, c.nowFn().UnixNano()), nil
}

func (c *Coordinator) ClusterStatus(_ context.Context) server.ClusterInfo {
	nodes := c.ring.Nodes()
	statuses := make([]server.NodeStatus, len(nodes))
	for i, n := range nodes {
		state := "alive"
		if !c.isAlive(n.ID) {
			state = "dead"
		}
		statuses[i] = server.NodeStatus{
			NodeID: n.ID,
			Addr:   n.Addr,
			Zone:   n.Zone,
			State:  state,
		}
	}
	return server.ClusterInfo{
		NodeID:        c.cfg.NodeID,
		ReplicaFactor: c.cfg.ReplicaFactor,
		WriteQuorum:   c.cfg.WriteQuorum,
		ReadQuorum:    c.cfg.ReadQuorum,
		Nodes:         statuses,
	}
}

func toVectorClock(entries []server.ClockEntry) version.VectorClock {
	if len(entries) == 0 {
		return version.NewVectorClock()
	}
	vc := make(version.VectorClock, len(entries))
	for _, e := range entries {
		vc[e.NodeID] = e.Counter
	}
	return vc
}

func fromVectorClock(vc version.VectorClock) []server.ClockEntry {
	entries := vc.Entries()
	out := make([]server.ClockEntry, len(entries))
	for i, e := range entries {
		out[i] = server.ClockEntry{NodeID: e.NodeID, Counter: e.Counter}
	}
	return out
}
