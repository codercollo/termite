package version_test

import (
	"testing"
	"time"

	"github.com/codercollo/termite/internal/version"
	"github.com/stretchr/testify/require"
)

func TestVectorClockCausalComparisonAndMerge(t *testing.T) {
	c1 := version.NewVectorClock().Increment("node-1")
	c2 := c1.Increment("node-1")

	require.Equal(t, version.Before, c1.Compare(c2))
	require.Equal(t, version.After, c2.Compare(c1))
	require.Equal(t, version.Equal, c2.Compare(c2.Clone()))

	// Concurrent branches from c1
	branchA := c1.Increment("node-2")
	branchB := c1.Increment("node-3")
	require.Equal(t, version.Concurrent, branchA.Compare(branchB))
	require.Equal(t, version.Concurrent, branchB.Compare(branchA))

	merged := branchA.Merge(branchB).Increment("node-1")
	require.Equal(t, version.After, merged.Compare(branchA))
	require.Equal(t, version.After, merged.Compare(branchB))
}

func TestReconcilePreservesSiblingsAndDropsDominated(t *testing.T) {
	now := time.Now().UnixNano()
	base := version.NewVectorClock().Increment("n1")
	sib1 := version.VersionedValue{
		Value:     []byte("cart-A"),
		Clock:     base.Increment("n2"),
		Timestamp: now,
	}
	sib2 := version.VersionedValue{
		Value:     []byte("cart-B"),
		Clock:     base.Increment("n3"),
		Timestamp: now + 10,
	}
	stale := version.VersionedValue{
		Value:     []byte("cart-old"),
		Clock:     base,
		Timestamp: now - 10,
	}

	res := version.Reconcile([]version.VersionedValue{stale, sib1, sib2}, now+100)
	require.Len(t, res, 2)

	// Causal resolution merges both clocks and supersedes both siblings
	resolved := version.VersionedValue{
		Value:     []byte("cart-AB"),
		Clock:     sib1.Clock.Merge(sib2.Clock).Increment("n1"),
		Timestamp: now + 20,
	}
	final := version.Reconcile(append(res, resolved), now+100)
	require.Len(t, final, 1)
	require.Equal(t, []byte("cart-AB"), final[0].Value)
}
