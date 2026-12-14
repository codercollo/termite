package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/codercollo/termite"
	"github.com/codercollo/termite/internal/storage"
)

const (
	maxKeyBytes   = 1024
	maxEntryBytes = 10 * 1024
)

type KVBackend interface {
	Put(ctx context.Context, key, value []byte, ttl time.Duration, ctxClock []ClockEntry) ([]ClockEntry, error)
	Get(ctx context.Context, key []byte) ([]VersionedItem, []ClockEntry, error)
	Delete(ctx context.Context, key []byte, ctxClock []ClockEntry) ([]ClockEntry, error)
	ClusterStatus(ctx context.Context) ClusterInfo
}

type ClockEntry struct {
	NodeID  string `json:"node_id"`
	Counter uint64 `json:"counter"`
}

type VersionedItem struct {
	Value     []byte       `json:"value"`
	Context   []ClockEntry `json:"context,omitempty"`
	Timestamp int64        `json:"timestamp_unix_nano"`
}

type NodeStatus struct {
	NodeID    string `json:"node_id"`
	Addr      string `json:"addr"`
	Zone      string `json:"zone"`
	State     string `json:"state"`
	Heartbeat uint64 `json:"heartbeat"`
}

type ClusterInfo struct {
	NodeID        string       `json:"node_id"`
	ReplicaFactor int          `json:"replica_factor"`
	WriteQuorum   int          `json:"write_quorum"`
	ReadQuorum    int          `json:"read_quorum"`
	Nodes         []NodeStatus `json:"nodes"`
}

// LocalKVBackend adapts a standalone storage.Engine to KVBackend until cluster coordinator attaches.
type LocalKVBackend struct {
	NodeID string
	Engine *storage.Engine
}

func (b *LocalKVBackend) Put(ctx context.Context, key, value []byte, ttl time.Duration, ctxClock []ClockEntry) ([]ClockEntry, error) {
	if err := b.Engine.Put(ctx, key, value, ttl); err != nil {
		return nil, err
	}
	return incrementClock(ctxClock, b.NodeID), nil
}

func (b *LocalKVBackend) Get(ctx context.Context, key []byte) ([]VersionedItem, []ClockEntry, error) {
	val, ok, err := b.Engine.Get(ctx, key)
	if err != nil {
		return nil, nil, err
	}
	if !ok {
		return nil, nil, termite.ErrKeyNotFound
	}
	clk := []ClockEntry{{NodeID: b.NodeID, Counter: 1}}
	return []VersionedItem{{
		Value:     val,
		Context:   clk,
		Timestamp: time.Now().UnixNano(),
	}}, clk, nil
}

func (b *LocalKVBackend) Delete(ctx context.Context, key []byte, ctxClock []ClockEntry) ([]ClockEntry, error) {
	if err := b.Engine.Delete(ctx, key); err != nil {
		return nil, err
	}
	return incrementClock(ctxClock, b.NodeID), nil
}

func (b *LocalKVBackend) ClusterStatus(_ context.Context) ClusterInfo {
	return ClusterInfo{
		NodeID:        b.NodeID,
		ReplicaFactor: 1,
		WriteQuorum:   1,
		ReadQuorum:    1,
		Nodes: []NodeStatus{{
			NodeID: b.NodeID,
			State:  "alive",
		}},
	}
}

func incrementClock(clk []ClockEntry, nodeID string) []ClockEntry {
	out := append([]ClockEntry(nil), clk...)
	for i := range out {
		if out[i].NodeID == nodeID {
			out[i].Counter++
			return out
		}
	}
	return append(out, ClockEntry{NodeID: nodeID, Counter: 1})
}

type restPutBody struct {
	Value   string       `json:"value"`
	TTLMs   int64        `json:"ttl_ms,omitempty"`
	Context []ClockEntry `json:"context,omitempty"`
}

type restGetResponse struct {
	Values  []restVersionedValue `json:"values"`
	Context []ClockEntry         `json:"context,omitempty"`
}

type restVersionedValue struct {
	Value     string       `json:"value"`
	Context   []ClockEntry `json:"context,omitempty"`
	Timestamp int64        `json:"timestamp_unix_nano"`
}

func (s *Server) registerRESTRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})

	mux.HandleFunc("/v1/cluster", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
			return
		}
		info := s.backend.ClusterStatus(r.Context())
		writeJSON(w, http.StatusOK, info)
	})

	mux.HandleFunc("/v1/kv/", func(w http.ResponseWriter, r *http.Request) {
		rawKey := strings.TrimPrefix(r.URL.Path, "/v1/kv/")
		if rawKey == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "key required"})
			return
		}
		key, err := base64.URLEncoding.DecodeString(rawKey)
		if err != nil {
			key, err = base64.RawURLEncoding.DecodeString(rawKey)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "key must be url-safe base64"})
				return
			}
		}
		if len(key) > maxKeyBytes {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": termite.ErrKeyTooLarge.Error()})
			return
		}

		switch r.Method {
		case http.MethodGet:
			items, ctxClk, err := s.backend.Get(r.Context(), key)
			if err != nil {
				mapBackendErr(w, err)
				return
			}
			vals := make([]restVersionedValue, len(items))
			for i, it := range items {
				vals[i] = restVersionedValue{
					Value:     base64.StdEncoding.EncodeToString(it.Value),
					Context:   it.Context,
					Timestamp: it.Timestamp,
				}
			}
			writeJSON(w, http.StatusOK, restGetResponse{Values: vals, Context: ctxClk})

		case http.MethodPut:
			r.Body = http.MaxBytesReader(w, r.Body, maxEntryBytes*2)
			bodyBytes, err := io.ReadAll(r.Body)
			if err != nil {
				writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "request too large"})
				return
			}
			var payload restPutBody
			if err := json.Unmarshal(bodyBytes, &payload); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
				return
			}
			val, err := base64.StdEncoding.DecodeString(payload.Value)
			if err != nil {
				val = []byte(payload.Value)
			}
			if len(key)+len(val) > maxEntryBytes {
				writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": termite.ErrEntryTooLarge.Error()})
				return
			}
			ttl := time.Duration(payload.TTLMs) * time.Millisecond
			nextCtx, err := s.backend.Put(r.Context(), key, val, ttl, payload.Context)
			if err != nil {
				mapBackendErr(w, err)
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"context": nextCtx})

		case http.MethodDelete:
			nextCtx, err := s.backend.Delete(r.Context(), key, nil)
			if err != nil {
				mapBackendErr(w, err)
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"context": nextCtx})

		default:
			http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
		}
	})
}

func mapBackendErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, termite.ErrKeyNotFound):
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
	case errors.Is(err, termite.ErrUnavailable):
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
	case errors.Is(err, termite.ErrWriteTimeout):
		writeJSON(w, http.StatusGatewayTimeout, map[string]string{"error": err.Error()})
	default:
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
	}
}

func writeJSON(w http.ResponseWriter, statusCode int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(v)
}
