package termite

import (
	"log/slog"
	"time"
)

const (
	DefaultMaxKeyBytes          = 1024
	DefaultMaxEntryBytes        = 10 * 1024
	DefaultMemtableFlushBytes   = 4 * 1024 * 1024
	DefaultTombstoneTTL         = 7 * 24 * time.Hour
	DefaultWALSyncBatchInterval = 2 * time.Millisecond
	DefaultWALSyncBatchMaxBytes = 256 * 1024
)

type Options struct {
	DataDir            string
	MaxKeyBytes        int
	MaxEntryBytes      int
	MemtableFlushBytes int64
	TombstoneTTL       time.Duration
	SyncBatchInterval  time.Duration
	SyncBatchMaxBytes  int
	Logger             *slog.Logger
}

type Option func(*Options)

func DefaultOptions(dataDir string) Options {
	return Options{
		DataDir:            dataDir,
		MaxKeyBytes:        DefaultMaxKeyBytes,
		MaxEntryBytes:      DefaultMaxEntryBytes,
		MemtableFlushBytes: DefaultMemtableFlushBytes,
		TombstoneTTL:       DefaultTombstoneTTL,
		SyncBatchInterval:  DefaultWALSyncBatchInterval,
		SyncBatchMaxBytes:  DefaultWALSyncBatchMaxBytes,
		Logger:             slog.Default(),
	}
}

func WithMaxKeyBytes(n int) Option {
	return func(o *Options) {
		if n > 0 {
			o.MaxKeyBytes = n
		}
	}
}

func WithMaxEntryBytes(n int) Option {
	return func(o *Options) {
		if n > 0 {
			o.MaxEntryBytes = n
		}
	}
}

func WithMemtableFlushBytes(n int64) Option {
	return func(o *Options) {
		if n > 0 {
			o.MemtableFlushBytes = n
		}
	}
}

func WithTombstoneTTL(d time.Duration) Option {
	return func(o *Options) {
		if d > 0 {
			o.TombstoneTTL = d
		}
	}
}

func WithLogger(l *slog.Logger) Option {
	return func(o *Options) {
		if l != nil {
			o.Logger = l
		}
	}
}
