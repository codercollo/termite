package storage

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
)

type SSTableMeta struct {
	ID       uint64 `json:"id"`
	FileName string `json:"file_name"`
	MinKey   []byte `json:"min_key,omitempty"`
	MaxKey   []byte `json:"max_key,omitempty"`
	Size     int64  `json:"size"`
}

type ManifestData struct {
	Version    uint64        `json:"version"`
	NextWALSeq uint64        `json:"next_wal_seq"`
	NextSSTID  uint64        `json:"next_sst_id"`
	ActiveWAL  string        `json:"active_wal"`
	SSTables   []SSTableMeta `json:"sstables"`
}

type Manifest struct {
	mu   sync.Mutex
	path string
	data ManifestData
}

func OpenManifest(dir string) (*Manifest, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("manifest mkdir: %w", err)
	}
	path := filepath.Join(dir, "MANIFEST")
	m := &Manifest{
		path: path,
		data: ManifestData{
			Version:    1,
			NextWALSeq: 1,
			NextSSTID:  1,
			SSTables:   make([]SSTableMeta, 0),
		},
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			if err := m.persistLocked(); err != nil {
				return nil, err
			}
			return m, nil
		}
		return nil, fmt.Errorf("manifest read: %w", err)
	}

	if err := json.Unmarshal(raw, &m.data); err != nil {
		return nil, fmt.Errorf("manifest decode: %w", err)
	}
	return m, nil
}

func (m *Manifest) Snapshot() ManifestData {
	m.mu.Lock()
	defer m.mu.Unlock()

	cp := m.data
	cp.SSTables = make([]SSTableMeta, len(m.data.SSTables))
	copy(cp.SSTables, m.data.SSTables)
	return cp
}

func (m *Manifest) Update(fn func(*ManifestData)) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	fn(&m.data)
	m.data.Version++
	return m.persistLocked()
}

func (m *Manifest) persistLocked() error {
	payload, err := json.MarshalIndent(m.data, "", "  ")
	if err != nil {
		return fmt.Errorf("manifest marshal: %w", err)
	}

	tmpPath := fmt.Sprintf("%s.tmp.%d", m.path, m.data.Version)
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("manifest open tmp: %w", err)
	}

	if _, err := f.Write(payload); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("manifest write tmp: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("manifest sync tmp: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("manifest close tmp: %w", err)
	}
	if err := os.Rename(tmpPath, m.path); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("manifest rename: %w", err)
	}
	return syncDir(filepath.Dir(m.path))
}

func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
