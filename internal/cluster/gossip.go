// Gossip implements cluster membership and failure detection.
package cluster

import (
	"context"
	"math/rand"
	"sort"
	"sync"
	"time"

	"github.com/codercollo/termite/internal/ring"
)

type MemberStatus string

const (
	StatusAlive MemberStatus = "alive"
	StatusDead  MemberStatus = "dead"
)

// Member represents a cluster node's membership state tracked via gossip.
type Member struct {
	NodeID      string       `json:"node_id"`
	Addr        string       `json:"addr"`
	Zone        string       `json:"zone"`
	Heartbeat   uint64       `json:"heartbeat"`
	Status      MemberStatus `json:"status"`
	UpdatedAt   time.Time    `json:"updated_at"`
	lastSeenMon time.Time
}

type GossipConfig struct {
	LocalNode    ring.Node
	Seeds        []ring.Node
	GossipPeriod time.Duration
	SuspectAfter time.Duration
	DeadAfter    time.Duration
	Fanout       int
}

// GossipSender exchanges membership tables with a peer node.
type GossipSender func(ctx context.Context, peer Member, localSnapshot []Member) ([]Member, error)

// Gossip manages cluster membership heartbeats, SWIM-style failure detection,
// and consistent hash ring synchronization.
type Gossip struct {
	mu      sync.RWMutex
	cfg     GossipConfig
	ring    *ring.Ring
	members map[string]*Member
	sender  GossipSender
	nowFn   func() time.Time
	rng     *rand.Rand
	onJoin  func(nodeID string)
}

func NewGossip(cfg GossipConfig, r *ring.Ring, sender GossipSender) *Gossip {
	if cfg.GossipPeriod <= 0 {
		cfg.GossipPeriod = 500 * time.Millisecond
	}
	if cfg.SuspectAfter <= 0 {
		cfg.SuspectAfter = 2 * time.Second
	}
	if cfg.DeadAfter <= 0 {
		cfg.DeadAfter = 5 * time.Second
	}
	if cfg.Fanout <= 0 {
		cfg.Fanout = 2
	}

	now := time.Now()
	g := &Gossip{
		cfg:     cfg,
		ring:    r,
		members: make(map[string]*Member),
		sender:  sender,
		nowFn:   time.Now,
		rng:     rand.New(rand.NewSource(now.UnixNano())),
	}

	if cfg.LocalNode.ID != "" {
		g.members[cfg.LocalNode.ID] = &Member{
			NodeID:      cfg.LocalNode.ID,
			Addr:        cfg.LocalNode.Addr,
			Zone:        cfg.LocalNode.Zone,
			Heartbeat:   1,
			Status:      StatusAlive,
			UpdatedAt:   now,
			lastSeenMon: now,
		}
		if r != nil {
			r.AddNode(cfg.LocalNode)
		}
	}

	for _, seed := range cfg.Seeds {
		if seed.ID == "" || seed.ID == cfg.LocalNode.ID {
			continue
		}
		g.members[seed.ID] = &Member{
			NodeID:      seed.ID,
			Addr:        seed.Addr,
			Zone:        seed.Zone,
			Heartbeat:   0,
			Status:      StatusAlive,
			UpdatedAt:   now,
			lastSeenMon: now,
		}
		if r != nil {
			r.AddNode(seed)
		}
	}

	return g
}

func (g *Gossip) SetOnNodeAlive(fn func(nodeID string)) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.onJoin = fn
}

func (g *Gossip) Run(ctx context.Context) {
	ticker := time.NewTicker(g.cfg.GossipPeriod)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			g.Tick(ctx)
		}
	}
}

func (g *Gossip) Tick(ctx context.Context) {
	now := g.nowFn()
	peers := g.advanceLocalAndSelectPeers(now)

	for _, peer := range peers {
		if g.sender == nil {
			continue
		}
		snap := g.Members()
		remote, err := g.sender(ctx, peer, snap)
		if err == nil {
			g.Merge(remote)
		}
	}

	g.EvaluateFailures(now)
}

func (g *Gossip) advanceLocalAndSelectPeers(now time.Time) []Member {
	g.mu.Lock()
	defer g.mu.Unlock()

	if local, ok := g.members[g.cfg.LocalNode.ID]; ok {
		local.Heartbeat++
		local.Status = StatusAlive
		local.UpdatedAt = now
		local.lastSeenMon = now
	}

	var candidates []Member
	for id, m := range g.members {
		if id == g.cfg.LocalNode.ID || m.Status == StatusDead {
			continue
		}
		candidates = append(candidates, *m)
	}
	if len(candidates) == 0 {
		return nil
	}

	g.rng.Shuffle(len(candidates), func(i, j int) {
		candidates[i], candidates[j] = candidates[j], candidates[i]
	})
	if len(candidates) > g.cfg.Fanout {
		candidates = candidates[:g.cfg.Fanout]
	}
	return candidates
}

// Merge integrates incoming peer membership states using higher heartbeat numbers.
func (g *Gossip) Merge(incoming []Member) {
	now := g.nowFn()

	g.mu.Lock()
	var newlyAlive []string
	for _, inc := range incoming {
		if inc.NodeID == "" {
			continue
		}
		if inc.NodeID == g.cfg.LocalNode.ID {
			if local, ok := g.members[inc.NodeID]; ok && inc.Heartbeat >= local.Heartbeat {
				local.Heartbeat = inc.Heartbeat + 1
				local.UpdatedAt = now
				local.lastSeenMon = now
			}
			continue
		}

		cur, exists := g.members[inc.NodeID]
		if !exists {
			wasDead := inc.Status == StatusDead
			m := &Member{
				NodeID:      inc.NodeID,
				Addr:        inc.Addr,
				Zone:        inc.Zone,
				Heartbeat:   inc.Heartbeat,
				Status:      inc.Status,
				UpdatedAt:   now,
				lastSeenMon: now,
			}
			if m.Status == "" {
				m.Status = StatusAlive
			}
			g.members[inc.NodeID] = m
			if g.ring != nil && m.Status == StatusAlive {
				g.ring.AddNode(ring.Node{ID: m.NodeID, Addr: m.Addr, Zone: m.Zone})
			}
			if !wasDead && m.Status == StatusAlive {
				newlyAlive = append(newlyAlive, m.NodeID)
			}
			continue
		}

		if inc.Heartbeat > cur.Heartbeat {
			prevStatus := cur.Status
			cur.Heartbeat = inc.Heartbeat
			if inc.Addr != "" {
				cur.Addr = inc.Addr
			}
			if inc.Zone != "" {
				cur.Zone = inc.Zone
			}
			cur.Status = StatusAlive
			cur.UpdatedAt = now
			cur.lastSeenMon = now
			if g.ring != nil {
				g.ring.AddNode(ring.Node{ID: cur.NodeID, Addr: cur.Addr, Zone: cur.Zone})
			}
			if prevStatus != StatusAlive {
				newlyAlive = append(newlyAlive, cur.NodeID)
			}
		}
	}
	cb := g.onJoin
	g.mu.Unlock()

	if cb != nil {
		for _, id := range newlyAlive {
			cb(id)
		}
	}
}

// EvaluateFailures marks stale peers as dead and removes dead nodes from the active hash ring.
func (g *Gossip) EvaluateFailures(now time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()

	for id, m := range g.members {
		if id == g.cfg.LocalNode.ID {
			continue
		}
		elapsed := now.Sub(m.lastSeenMon)
		if elapsed >= g.cfg.DeadAfter && m.Status != StatusDead {
			m.Status = StatusDead
			m.UpdatedAt = now
			if g.ring != nil {
				g.ring.RemoveNode(id)
			}
		}
	}
}

func (g *Gossip) IsAlive(nodeID string) bool {
	if nodeID == g.cfg.LocalNode.ID {
		return true
	}
	g.mu.RLock()
	defer g.mu.RUnlock()

	m, ok := g.members[nodeID]
	return ok && m.Status == StatusAlive
}

func (g *Gossip) Members() []Member {
	g.mu.RLock()
	defer g.mu.RUnlock()

	out := make([]Member, 0, len(g.members))
	for _, m := range g.members {
		out = append(out, *m)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].NodeID < out[j].NodeID
	})
	return out
}
