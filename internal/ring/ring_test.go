package ring_test

import (
	"fmt"
	"testing"

	"github.com/codercollo/termite/internal/ring"
	"github.com/stretchr/testify/require"
)

func TestRingUniformityAndMinimalMovement(t *testing.T) {
	r := ring.New(128)
	initialNodes := []ring.Node{
		{ID: "node-1", Addr: "10.0.0.1:9090", Zone: "zone-a"},
		{ID: "node-2", Addr: "10.0.0.2:9090", Zone: "zone-b"},
		{ID: "node-3", Addr: "10.0.0.3:9090", Zone: "zone-c"},
		{ID: "node-4", Addr: "10.0.0.4:9090", Zone: "zone-a"},
		{ID: "node-5", Addr: "10.0.0.5:9090", Zone: "zone-b"},
	}
	for _, n := range initialNodes {
		r.AddNode(n)
	}

	const totalKeys = 10000
	counts := make(map[string]int, len(initialNodes))
	beforePrimary := make([]string, totalKeys)

	for i := 0; i < totalKeys; i++ {
		k := []byte(fmt.Sprintf("key:%d", i))
		prefs := r.PreferenceList(k, 3)
		require.Len(t, prefs, 3)

		// Verify no duplicate physical nodes
		seen := make(map[string]bool, 3)
		for _, p := range prefs {
			require.False(t, seen[p.ID])
			seen[p.ID] = true
		}

		beforePrimary[i] = prefs[0].ID
		counts[prefs[0].ID]++
	}

	// Uniformity check: ideal share is 20% (2000 keys); verify each node stays within [14%, 26%]
	for _, n := range initialNodes {
		require.InDelta(t, 2000, counts[n.ID], 600)
	}

	// Add 6th node; ideal key movement is ~1/6 (16.7%), assert <= 25%
	r.AddNode(ring.Node{ID: "node-6", Addr: "10.0.0.6:9090", Zone: "zone-c"})

	moved := 0
	for i := 0; i < totalKeys; i++ {
		k := []byte(fmt.Sprintf("key:%d", i))
		prefs := r.PreferenceList(k, 3)
		if prefs[0].ID != beforePrimary[i] {
			moved++
		}
	}
	moveRatio := float64(moved) / float64(totalKeys)
	require.Less(t, moveRatio, 0.25)
}

func TestRingZoneAwareness(t *testing.T) {
	r := ring.New(64)
	r.AddNode(ring.Node{ID: "n1", Zone: "az-1"})
	r.AddNode(ring.Node{ID: "n2", Zone: "az-1"})
	r.AddNode(ring.Node{ID: "n3", Zone: "az-1"})
	r.AddNode(ring.Node{ID: "n4", Zone: "az-2"})
	r.AddNode(ring.Node{ID: "n5", Zone: "az-3"})

	for i := 0; i < 200; i++ {
		prefs := r.PreferenceList([]byte(fmt.Sprintf("item:%d", i)), 3)
		require.Len(t, prefs, 3)

		zones := map[string]bool{}
		for _, p := range prefs {
			zones[p.Zone] = true
		}
		require.Len(t, zones, 3)
	}
}
