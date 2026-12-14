package antientropy_test

import (
	"context"
	"testing"
	"time"

	"github.com/codercollo/termite/internal/antientropy"
	"github.com/codercollo/termite/internal/ring"
	"github.com/codercollo/termite/internal/version"
	"github.com/stretchr/testify/require"
)

type sliceScanner struct {
	entries []antientropy.Entry
}

func (s *sliceScanner) ScanRange(_ context.Context, _, _ []byte) ([]antientropy.Entry, error) {
	return s.entries, nil
}

type mockSyncPeer struct {
	remoteTree *antientropy.Tree
	pushed     []antientropy.Entry
}

func (p *mockSyncPeer) FetchDigests(_ context.Context, _ ring.Node, _ uint32, _, _ []byte) ([]antientropy.Digest, error) {
	return p.remoteTree.Digests(), nil
}

func (p *mockSyncPeer) FetchEntries(_ context.Context, _ ring.Node, _, _ []byte, bucketIndices []int) ([]antientropy.Entry, error) {
	var out []antientropy.Entry
	for _, idx := range bucketIndices {
		out = append(out, p.remoteTree.BucketEntries(idx)...)
	}
	return out, nil
}

func (p *mockSyncPeer) PushEntry(_ context.Context, _ ring.Node, entry antientropy.Entry) error {
	p.pushed = append(p.pushed, entry)
	return nil
}

type sliceApplier struct {
	applied []antientropy.Entry
}

func (a *sliceApplier) ApplyVersioned(_ context.Context, key []byte, val version.VersionedValue) error {
	a.applied = append(a.applied, antientropy.Entry{Key: key, Version: val})
	return nil
}

func TestMerkleTreeIdenticalAndDivergentDiff(t *testing.T) {
	now := time.Now().UnixNano()
	clk := version.NewVectorClock().Increment("n1")

	baseEntries := []antientropy.Entry{
		{Key: []byte("user:1"), Version: version.VersionedValue{Value: []byte("alice"), Clock: clk, Timestamp: now}},
		{Key: []byte("user:2"), Version: version.VersionedValue{Value: []byte("bob"), Clock: clk, Timestamp: now}},
	}

	t1 := antientropy.BuildTree(3, nil, nil, baseEntries)
	t2 := antientropy.BuildTree(3, nil, nil, baseEntries)
	require.Equal(t, t1.RootHash(), t2.RootHash())
	require.Empty(t, t1.Diff(t2.Digests()))

	divergentEntries := []antientropy.Entry{
		{Key: []byte("user:1"), Version: version.VersionedValue{Value: []byte("alice"), Clock: clk, Timestamp: now}},
		{Key: []byte("user:2"), Version: version.VersionedValue{Value: []byte("bob-updated"), Clock: clk.Increment("n2"), Timestamp: now + 50}},
	}
	t3 := antientropy.BuildTree(3, nil, nil, divergentEntries)
	require.NotEqual(t, t1.RootHash(), t3.RootHash())
	diff := t1.Diff(t3.Digests())
	require.NotEmpty(t, diff)
}

func TestAntiEntropySyncRepairsBothDirections(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UnixNano()
	clk := version.NewVectorClock().Increment("n1")

	localEntries := []antientropy.Entry{
		{Key: []byte("k-local-only"), Version: version.VersionedValue{Value: []byte("v1"), Clock: clk, Timestamp: now}},
		{Key: []byte("k-shared"), Version: version.VersionedValue{Value: []byte("v-shared"), Clock: clk, Timestamp: now}},
	}
	remoteEntries := []antientropy.Entry{
		{Key: []byte("k-remote-only"), Version: version.VersionedValue{Value: []byte("v2"), Clock: clk.Increment("n2"), Timestamp: now + 10}},
		{Key: []byte("k-shared"), Version: version.VersionedValue{Value: []byte("v-shared"), Clock: clk, Timestamp: now}},
	}

	remoteTree := antientropy.BuildTree(3, nil, nil, remoteEntries)
	scanner := &sliceScanner{entries: localEntries}
	peerClient := &mockSyncPeer{remoteTree: remoteTree}
	applier := &sliceApplier{}

	mgr := antientropy.NewManager(antientropy.SyncConfig{
		Depth:     3,
		Interval:  time.Second,
		OpTimeout: time.Second,
	}, scanner, peerClient, applier)

	rep, err := mgr.SyncWithPeer(ctx, ring.Node{ID: "peer-2"}, nil, nil)
	require.NoError(t, err)
	require.Greater(t, rep.DivergentBuckets, 0)
	require.NotEmpty(t, applier.applied)
	require.NotEmpty(t, peerClient.pushed)
}
