// Engine is the storage engine implementation.
package storage

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type Engine struct {
	mu         sync.RWMutex
	flushMu    sync.Mutex
	dir        string
	flushBytes int64
	tombstone  time.Duration
	batchMax   int
	batchWait  time.Duration
	manifest   *Manifest
	wal        *WAL
	active     *Memtable
	immutable  *Memtable
	sstables   []*SSTableReader // newest first
	closed     bool
	nowFn      func() time.Time
}

type EngineConfig struct {
	Dir                string
	MemtableFlushBytes int64
	TombstoneTTL       time.Duration
	SyncBatchMaxBytes  int
	SyncBatchInterval  time.Duration
	NowFn              func() time.Time
}

func OpenEngine(cfg EngineConfig) (*Engine, error) {
	if cfg.MemtableFlushBytes <= 0 {
		cfg.MemtableFlushBytes = 4 * 1024 * 1024
	}
	if cfg.TombstoneTTL <= 0 {
		cfg.TombstoneTTL = 7 * 24 * time.Hour
	}
	if cfg.NowFn == nil {
		cfg.NowFn = time.Now
	}
	if err := os.MkdirAll(cfg.Dir, 0o700); err != nil {
		return nil, fmt.Errorf("engine mkdir: %w", err)
	}

	manifest, err := OpenManifest(cfg.Dir)
	if err != nil {
		return nil, err
	}
	snap := manifest.Snapshot()

	var readers []*SSTableReader
	for i := len(snap.SSTables) - 1; i >= 0; i-- {
		meta := snap.SSTables[i]
		p := filepath.Join(cfg.Dir, meta.FileName)
		r, err := OpenSSTable(meta.ID, p)
		if err != nil {
			for _, openR := range readers {
				_ = openR.Close()
			}
			return nil, fmt.Errorf("engine open sstable %s: %w", meta.FileName, err)
		}
		readers = append(readers, r)
	}

	walSeq := snap.NextWALSeq
	if walSeq == 0 {
		walSeq = 1
	}

	mem := NewMemtable()
	var maxRecoveredSeq uint64
	if snap.ActiveWAL != "" {
		walPath := filepath.Join(cfg.Dir, snap.ActiveWAL)
		recs, maxSeq, err := ReplayWAL(walPath)
		if err != nil {
			for _, openR := range readers {
				_ = openR.Close()
			}
			return nil, err
		}
		maxRecoveredSeq = maxSeq
		for _, rec := range recs {
			kind := EntryPut
			if rec.Kind == RecordDelete {
				kind = EntryTombstone
			}
			mem.Put(Entry{
				Key:       rec.Key,
				Value:     rec.Value,
				Kind:      kind,
				ExpiresAt: rec.ExpiresAt,
				Seq:       rec.Seq,
			})
		}
		_ = os.Remove(walPath)
	}

	nextSeq := maxRecoveredSeq
	if walSeq > nextSeq {
		nextSeq = walSeq
	}

	wal, err := OpenWAL(cfg.Dir, nextSeq, cfg.SyncBatchMaxBytes, cfg.SyncBatchInterval)
	if err != nil {
		for _, openR := range readers {
			_ = openR.Close()
		}
		return nil, err
	}

	activeWALName := filepath.Base(wal.Path())
	if err := manifest.Update(func(d *ManifestData) {
		d.ActiveWAL = activeWALName
		if d.NextWALSeq < nextSeq {
			d.NextWALSeq = nextSeq
		}
	}); err != nil {
		_ = wal.Close()
		for _, openR := range readers {
			_ = openR.Close()
		}
		return nil, err
	}

	return &Engine{
		dir:        cfg.Dir,
		flushBytes: cfg.MemtableFlushBytes,
		tombstone:  cfg.TombstoneTTL,
		batchMax:   cfg.SyncBatchMaxBytes,
		batchWait:  cfg.SyncBatchInterval,
		manifest:   manifest,
		wal:        wal,
		active:     mem,
		sstables:   readers,
		nowFn:      cfg.NowFn,
	}, nil
}

func (e *Engine) Put(_ context.Context, key, val []byte, ttl time.Duration) error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return fmt.Errorf("engine closed")
	}
	wal := e.wal
	e.mu.Unlock()

	var expiresAt int64
	if ttl > 0 {
		expiresAt = e.nowFn().Add(ttl).UnixNano()
	}

	if err := wal.Append(WALRecord{
		Kind:      RecordPut,
		ExpiresAt: expiresAt,
		Key:       key,
		Value:     val,
	}); err != nil {
		return err
	}

	return e.applyToMemtable(Entry{
		Key:       key,
		Value:     val,
		Kind:      EntryPut,
		ExpiresAt: expiresAt,
		Seq:       wal.Seq(),
	})
}

func (e *Engine) Delete(_ context.Context, key []byte) error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return fmt.Errorf("engine closed")
	}
	wal := e.wal
	expiresAt := e.nowFn().Add(e.tombstone).UnixNano()
	e.mu.Unlock()

	if err := wal.Append(WALRecord{
		Kind:      RecordDelete,
		ExpiresAt: expiresAt,
		Key:       key,
	}); err != nil {
		return err
	}

	return e.applyToMemtable(Entry{
		Key:       key,
		Kind:      EntryTombstone,
		ExpiresAt: expiresAt,
		Seq:       wal.Seq(),
	})
}

func (e *Engine) PutIfAbsent(ctx context.Context, key, val []byte, ttl time.Duration) (bool, error) {
	e.flushMu.Lock()
	defer e.flushMu.Unlock()

	if _, ok, err := e.Get(ctx, key); err != nil {
		return false, err
	} else if ok {
		return false, nil
	}

	if err := e.Put(ctx, key, val, ttl); err != nil {
		return false, err
	}
	return true, nil
}

func (e *Engine) applyToMemtable(ent Entry) error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return fmt.Errorf("engine closed")
	}
	sz := e.active.Put(ent)
	needFlush := sz >= e.flushBytes
	e.mu.Unlock()

	if needFlush {
		return e.Flush()
	}
	return nil
}

func (e *Engine) Get(_ context.Context, key []byte) ([]byte, bool, error) {
	now := e.nowFn().UnixNano()

	e.mu.RLock()
	if e.closed {
		e.mu.RUnlock()
		return nil, false, fmt.Errorf("engine closed")
	}
	active := e.active
	imm := e.immutable
	ssts := append([]*SSTableReader(nil), e.sstables...)
	e.mu.RUnlock()

	if ent, ok := active.Get(key); ok {
		if ent.Kind == EntryTombstone || ent.IsExpired(now) {
			return nil, false, nil
		}
		return append([]byte(nil), ent.Value...), true, nil
	}

	if imm != nil {
		if ent, ok := imm.Get(key); ok {
			if ent.Kind == EntryTombstone || ent.IsExpired(now) {
				return nil, false, nil
			}
			return append([]byte(nil), ent.Value...), true, nil
		}
	}

	for _, r := range ssts {
		ent, ok, err := r.Get(key)
		if err != nil {
			return nil, false, err
		}
		if ok {
			if ent.Kind == EntryTombstone || ent.IsExpired(now) {
				return nil, false, nil
			}
			return append([]byte(nil), ent.Value...), true, nil
		}
	}

	return nil, false, nil
}

func (e *Engine) Flush() error {
	e.flushMu.Lock()
	defer e.flushMu.Unlock()

	e.mu.Lock()
	if e.closed || e.active.Len() == 0 {
		e.mu.Unlock()
		return nil
	}
	oldWAL := e.wal
	e.immutable = e.active
	e.active = NewMemtable()

	nextSeq := oldWAL.Seq() + 1
	newWAL, err := OpenWAL(e.dir, nextSeq, e.batchMax, e.batchWait)
	if err != nil {
		e.active = e.immutable
		e.immutable = nil
		e.mu.Unlock()
		return err
	}
	e.wal = newWAL
	e.mu.Unlock()

	if err := oldWAL.Close(); err != nil {
		return err
	}

	entries := e.immutable.Entries()
	snap := e.manifest.Snapshot()
	sstID := snap.NextSSTID
	if sstID == 0 {
		sstID = 1
	}
	sstPath := filepath.Join(e.dir, fmt.Sprintf("sst-%06d.sst", sstID))

	meta, err := WriteSSTable(sstPath, sstID, entries, 0.01)
	if err != nil {
		return err
	}

	reader, err := OpenSSTable(sstID, sstPath)
	if err != nil {
		return err
	}

	newWALName := filepath.Base(newWAL.Path())
	if err := e.manifest.Update(func(d *ManifestData) {
		d.SSTables = append(d.SSTables, meta)
		d.NextSSTID = sstID + 1
		d.ActiveWAL = newWALName
		if d.NextWALSeq < nextSeq {
			d.NextWALSeq = nextSeq
		}
	}); err != nil {
		_ = reader.Close()
		return err
	}

	e.mu.Lock()
	e.sstables = append([]*SSTableReader{reader}, e.sstables...)
	e.immutable = nil
	e.mu.Unlock()

	_ = os.Remove(oldWAL.Path())
	return nil
}

func (e *Engine) ReplaceSSTables(kept []SSTableMeta, newMeta SSTableMeta) error {
	e.flushMu.Lock()
	defer e.flushMu.Unlock()

	newReader, err := OpenSSTable(newMeta.ID, filepath.Join(e.dir, newMeta.FileName))
	if err != nil {
		return err
	}

	keptSet := make(map[uint64]SSTableMeta, len(kept))
	for _, m := range kept {
		keptSet[m.ID] = m
	}

	e.mu.RLock()
	oldReaders := append([]*SSTableReader(nil), e.sstables...)
	e.mu.RUnlock()

	var removedPaths []string
	var removedReaders []*SSTableReader
	var nextReaders []*SSTableReader

	// Rebuild newest-first list: new compacted table is newest among compacted set
	insertedNew := false
	for _, r := range oldReaders {
		if _, ok := keptSet[r.id]; ok {
			nextReaders = append(nextReaders, r)
		} else {
			if !insertedNew {
				nextReaders = append(nextReaders, newReader)
				insertedNew = true
			}
			removedPaths = append(removedPaths, r.path)
			removedReaders = append(removedReaders, r)
		}
	}
	if !insertedNew {
		nextReaders = append([]*SSTableReader{newReader}, nextReaders...)
	}

	if err := e.manifest.Update(func(d *ManifestData) {
		var updated []SSTableMeta
		added := false
		for _, m := range d.SSTables {
			if _, ok := keptSet[m.ID]; ok {
				updated = append(updated, m)
			} else if !added {
				updated = append(updated, newMeta)
				added = true
			}
		}
		if !added {
			updated = append(updated, newMeta)
		}
		d.SSTables = updated
	}); err != nil {
		_ = newReader.Close()
		return err
	}

	e.mu.Lock()
	e.sstables = nextReaders
	e.mu.Unlock()

	for _, r := range removedReaders {
		_ = r.Close()
	}
	for _, p := range removedPaths {
		if !bytes.Equal([]byte(p), []byte(filepath.Join(e.dir, newMeta.FileName))) {
			_ = os.Remove(p)
		}
	}
	return nil
}

func (e *Engine) SSTablesSnapshot() []*SSTableReader {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]*SSTableReader, len(e.sstables))
	copy(out, e.sstables)
	return out
}

func (e *Engine) Close() error {
	e.flushMu.Lock()
	defer e.flushMu.Unlock()

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.closed = true
	wal := e.wal
	ssts := append([]*SSTableReader(nil), e.sstables...)
	e.mu.Unlock()

	var firstErr error
	if wal != nil {
		if err := wal.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	for _, r := range ssts {
		if err := r.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
