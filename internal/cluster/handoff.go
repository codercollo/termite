// Handoff manages hinted handoff for temporarily unavailable nodes.
package cluster

import (
	"context"
	"sync"
	"time"

	"github.com/codercollo/termite/internal/version"
)

// Hint represents a write held temporarily on behalf of an unreachable target replica.
type Hint struct {
	TargetNodeID string
	Key          []byte
	Value        version.VersionedValue
	CreatedAt    time.Time
}

// HintDeliverer replays a queued hint to its target replica when that node recovers.
type HintDeliverer func(ctx context.Context, targetNodeID string, key []byte, val version.VersionedValue) error

// HintedHandoffStore buffers writes intended for temporarily offline nodes and replays them on recovery.
type HintedHandoffStore struct {
	mu         sync.Mutex
	hints      map[string][]Hint
	maxPerNode int
	maxAge     time.Duration
	nowFn      func() time.Time
}

func NewHintedHandoffStore(maxPerNode int, maxAge time.Duration) *HintedHandoffStore {
	if maxPerNode <= 0 {
		maxPerNode = 10000
	}
	if maxAge <= 0 {
		maxAge = 24 * time.Hour
	}
	return &HintedHandoffStore{
		hints:      make(map[string][]Hint),
		maxPerNode: maxPerNode,
		maxAge:     maxAge,
		nowFn:      time.Now,
	}
}

func (h *HintedHandoffStore) Enqueue(targetNodeID string, key []byte, val version.VersionedValue) bool {
	if targetNodeID == "" {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()

	queue := h.hints[targetNodeID]
	if len(queue) >= h.maxPerNode {
		return false
	}
	cpKey := append([]byte(nil), key...)
	h.hints[targetNodeID] = append(queue, Hint{
		TargetNodeID: targetNodeID,
		Key:          cpKey,
		Value:        val,
		CreatedAt:    h.nowFn(),
	})
	return true
}

func (h *HintedHandoffStore) PendingCount(targetNodeID string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.hints[targetNodeID])
}

// ReplayTarget delivers all unexpired hints queued for targetNodeID and retains any failed ones.
func (h *HintedHandoffStore) ReplayTarget(ctx context.Context, targetNodeID string, deliver HintDeliverer) (int, error) {
	if deliver == nil {
		return 0, nil
	}

	h.mu.Lock()
	queued := append([]Hint(nil), h.hints[targetNodeID]...)
	delete(h.hints, targetNodeID)
	h.mu.Unlock()

	if len(queued) == 0 {
		return 0, nil
	}

	now := h.nowFn()
	delivered := 0
	var remaining []Hint

	for i, item := range queued {
		if now.Sub(item.CreatedAt) > h.maxAge {
			continue
		}
		if err := deliver(ctx, targetNodeID, item.Key, item.Value); err != nil {
			remaining = append(remaining, queued[i:]...)
			h.mu.Lock()
			h.hints[targetNodeID] = append(remaining, h.hints[targetNodeID]...)
			h.mu.Unlock()
			return delivered, err
		}
		delivered++
	}

	return delivered, nil
}
