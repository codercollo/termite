// Compaction merges SSTables.
package storage

import (
	"bytes"
	"fmt"
	"path/filepath"
	"sort"
	"sync"
)

const (
	defaultMinCompactionTables = 4
	sizeTierRatio              = 2.0
)

type Compactor struct {
	mu        sync.Mutex
	engine    *Engine
	minTables int
}

func NewCompactor(engine *Engine, minTables int) *Compactor {
	if minTables < 2 {
		minTables = defaultMinCompactionTables
	}
	return &Compactor{
		engine:    engine,
		minTables: minTables,
	}
}

// Compact selects a size-tiered group of SSTables, merges keys (keeping newest seq),
// drops overwritten versions and expired tombstones, and atomically replaces the tables.
func (c *Compactor) Compact() (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	snap := c.engine.manifest.Snapshot()
	if len(snap.SSTables) < c.minTables {
		return false, nil
	}

	candidates := selectSizeTier(snap.SSTables, c.minTables)
	if len(candidates) < c.minTables {
		return false, nil
	}

	candSet := make(map[uint64]bool, len(candidates))
	for _, m := range candidates {
		candSet[m.ID] = true
	}

	var kept []SSTableMeta
	for _, m := range snap.SSTables {
		if !candSet[m.ID] {
			kept = append(kept, m)
		}
	}

	// Open candidate readers in oldest -> newest order so newer entries overwrite older ones.
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].ID < candidates[j].ID
	})

	merged := make(map[string]Entry)
	for _, m := range candidates {
		r, err := OpenSSTable(m.ID, filepath.Join(c.engine.dir, m.FileName))
		if err != nil {
			return false, fmt.Errorf("compact open %s: %w", m.FileName, err)
		}
		entries, scanErr := r.ScanAll()
		_ = r.Close()
		if scanErr != nil {
			return false, fmt.Errorf("compact scan %s: %w", m.FileName, scanErr)
		}
		for _, ent := range entries {
			k := string(ent.Key)
			if prev, exists := merged[k]; !exists || ent.Seq >= prev.Seq {
				merged[k] = ent
			}
		}
	}

	now := c.engine.nowFn().UnixNano()
	canDropTombstones := len(kept) == 0 // safe to purge tombstones when compacting down to base tier

	finalEntries := make([]Entry, 0, len(merged))
	for _, ent := range merged {
		if ent.IsExpired(now) {
			if ent.Kind == EntryTombstone && !canDropTombstones {
				finalEntries = append(finalEntries, ent)
			}
			continue
		}
		if ent.Kind == EntryTombstone && canDropTombstones && ent.IsExpired(now) {
			continue
		}
		finalEntries = append(finalEntries, ent)
	}

	sort.Slice(finalEntries, func(i, j int) bool {
		return bytes.Compare(finalEntries[i].Key, finalEntries[j].Key) < 0
	})

	var newID uint64
	if err := c.engine.manifest.Update(func(d *ManifestData) {
		if d.NextSSTID == 0 {
			d.NextSSTID = 1
		}
		newID = d.NextSSTID
		d.NextSSTID++
	}); err != nil {
		return false, err
	}

	newFileName := fmt.Sprintf("sst-%06d.sst", newID)
	newPath := filepath.Join(c.engine.dir, newFileName)

	newMeta, err := WriteSSTable(newPath, newID, finalEntries, 0.01)
	if err != nil {
		return false, err
	}

	if err := c.engine.ReplaceSSTables(kept, newMeta); err != nil {
		return false, err
	}
	return true, nil
}

func selectSizeTier(tables []SSTableMeta, minTables int) []SSTableMeta {
	sorted := append([]SSTableMeta(nil), tables...)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].Size < sorted[j].Size
	})

	for i := 0; i <= len(sorted)-minTables; i++ {
		base := sorted[i].Size
		if base <= 0 {
			base = 1
		}
		group := []SSTableMeta{sorted[i]}
		for j := i + 1; j < len(sorted); j++ {
			if float64(sorted[j].Size) <= float64(base)*sizeTierRatio {
				group = append(group, sorted[j])
			}
		}
		if len(group) >= minTables {
			return group
		}
	}
	return nil
}
