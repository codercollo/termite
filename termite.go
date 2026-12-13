// Package termite provides a distributed key-value store.
package termite

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/codercollo/termite/internal/storage"
)

type PutOption func(*putConfig)

type putConfig struct {
	ttl time.Duration
}

func WithTTL(d time.Duration) PutOption {
	return func(c *putConfig) {
		if d > 0 {
			c.ttl = d
		}
	}
}

// DB is an embedded key-value store backed by a WAL, skip-list memtable, and SSTables.
type DB struct {
	opts   Options
	engine *storage.Engine
	closed atomic.Bool
}

func Open(dataDir string, opts ...Option) (*DB, error) {
	cfg := DefaultOptions(dataDir)
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	eng, err := storage.OpenEngine(storage.EngineConfig{
		Dir:                cfg.DataDir,
		MemtableFlushBytes: cfg.MemtableFlushBytes,
		TombstoneTTL:       cfg.TombstoneTTL,
		SyncBatchMaxBytes:  cfg.SyncBatchMaxBytes,
		SyncBatchInterval:  cfg.SyncBatchInterval,
	})
	if err != nil {
		return nil, WrapError("open", err)
	}

	return &DB{
		opts:   cfg,
		engine: eng,
	}, nil
}

func (db *DB) validateKeyVal(key, val []byte, checkVal bool) error {
	if db.closed.Load() {
		return ErrClosed
	}
	if len(key) == 0 {
		return ErrKeyEmpty
	}
	if len(key) > db.opts.MaxKeyBytes {
		return ErrKeyTooLarge
	}
	if checkVal && len(key)+len(val) > db.opts.MaxEntryBytes {
		return ErrEntryTooLarge
	}
	return nil
}

func (db *DB) Put(ctx context.Context, key, val []byte, opts ...PutOption) error {
	var pcfg putConfig
	for _, o := range opts {
		if o != nil {
			o(&pcfg)
		}
	}
	if err := db.validateKeyVal(key, val, true); err != nil {
		return WrapError("put", err)
	}
	if err := db.engine.Put(ctx, key, val, pcfg.ttl); err != nil {
		return WrapError("put", err)
	}
	return nil
}

func (db *DB) Get(ctx context.Context, key []byte) ([]byte, error) {
	if db.closed.Load() {
		return nil, WrapError("get", ErrClosed)
	}
	if len(key) == 0 {
		return nil, WrapError("get", ErrKeyEmpty)
	}
	if len(key) > db.opts.MaxKeyBytes {
		return nil, WrapError("get", ErrKeyTooLarge)
	}

	val, ok, err := db.engine.Get(ctx, key)
	if err != nil {
		return nil, WrapError("get", err)
	}
	if !ok {
		return nil, WrapError("get", ErrKeyNotFound)
	}
	return val, nil
}

func (db *DB) Delete(ctx context.Context, key []byte) error {
	if db.closed.Load() {
		return WrapError("delete", ErrClosed)
	}
	if len(key) == 0 {
		return WrapError("delete", ErrKeyEmpty)
	}
	if len(key) > db.opts.MaxKeyBytes {
		return WrapError("delete", ErrKeyTooLarge)
	}
	if err := db.engine.Delete(ctx, key); err != nil {
		return WrapError("delete", err)
	}
	return nil
}

func (db *DB) PutIfAbsent(ctx context.Context, key, val []byte, opts ...PutOption) error {
	var pcfg putConfig
	for _, o := range opts {
		if o != nil {
			o(&pcfg)
		}
	}
	if err := db.validateKeyVal(key, val, true); err != nil {
		return WrapError("put_if_absent", err)
	}
	inserted, err := db.engine.PutIfAbsent(ctx, key, val, pcfg.ttl)
	if err != nil {
		return WrapError("put_if_absent", err)
	}
	if !inserted {
		return WrapError("put_if_absent", ErrKeyExists)
	}
	return nil
}

func (db *DB) Close() error {
	if !db.closed.CompareAndSwap(false, true) {
		return nil
	}
	if err := db.engine.Close(); err != nil {
		return WrapError("close", err)
	}
	return nil
}
