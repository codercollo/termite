// Rebalance moves partitions when cluster membership changes.
package cluster

import (
	"bytes"
	"context"
	"fmt"

	"github.com/codercollo/termite/internal/ring"
)

// LocalEntry represents a stored record eligible for partition ownership checks.
type LocalEntry struct {
	Key   []byte
	Value []byte
}

// KeyScanner iterates over locally persisted keys during rebalance.
type KeyScanner interface {
	ScanKeys(ctx context.Context, fn func(entry LocalEntry) error) error
}

// RebalanceTransfer sends keys whose updated preference list includes targetNodeID.
type RebalanceTransfer func(ctx context.Context, target ring.Node, batch []LocalEntry) error

// Rebalancer streams keys that now belong to newly joined or reassigned replicas.
type Rebalancer struct {
	localNodeID   string
	replicaFactor int
	ring          *ring.Ring
	scanner       KeyScanner
	transfer      RebalanceTransfer
	batchSize     int
}

func NewRebalancer(localNodeID string, rf int, r *ring.Ring, scanner KeyScanner, transfer RebalanceTransfer) *Rebalancer {
	if rf <= 0 {
		rf = 3
	}
	return &Rebalancer{
		localNodeID:   localNodeID,
		replicaFactor: rf,
		ring:          r,
		scanner:       scanner,
		transfer:      transfer,
		batchSize:     128,
	}
}

// Rebalance scans local keys against the current ring topology and pushes batches
// to any newly responsible replica nodes.
func (rb *Rebalancer) Rebalance(ctx context.Context) (int, error) {
	if rb.ring == nil || rb.scanner == nil || rb.transfer == nil {
		return 0, nil
	}

	pending := make(map[string][]LocalEntry)
	targets := make(map[string]ring.Node)
	transferred := 0

	flushTarget := func(nodeID string) error {
		batch := pending[nodeID]
		if len(batch) == 0 {
			return nil
		}
		if err := rb.transfer(ctx, targets[nodeID], batch); err != nil {
			return fmt.Errorf("rebalance transfer to %s: %w", nodeID, err)
		}
		transferred += len(batch)
		pending[nodeID] = pending[nodeID][:0]
		return nil
	}

	err := rb.scanner.ScanKeys(ctx, func(entry LocalEntry) error {
		prefs := rb.ring.PreferenceList(entry.Key, rb.replicaFactor)
		for _, dest := range prefs {
			if dest.ID == rb.localNodeID {
				continue
			}
			targets[dest.ID] = dest
			cp := LocalEntry{
				Key:   bytes.Clone(entry.Key),
				Value: bytes.Clone(entry.Value),
			}
			pending[dest.ID] = append(pending[dest.ID], cp)
			if len(pending[dest.ID]) >= rb.batchSize {
				if err := flushTarget(dest.ID); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return transferred, err
	}

	for nodeID := range pending {
		if err := flushTarget(nodeID); err != nil {
			return transferred, err
		}
	}

	return transferred, nil
}
