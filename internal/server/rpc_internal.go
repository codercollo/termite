// Internal node-to-node RPC handlers.
package server

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/codercollo/termite/internal/ring"
	"github.com/codercollo/termite/internal/version"
)

// ClusterInternalBackend exposes node-to-node replication, gossip, and anti-entropy handlers.
type ClusterInternalBackend interface {
	HandleReplicatePut(ctx context.Context, key []byte, rec version.VersionedValue) error
	HandleReplicateGet(ctx context.Context, key []byte) ([]version.VersionedValue, error)
	HandleGossip(ctx context.Context, senderID string, peers []GossipPeerInfo) ([]GossipPeerInfo, error)
	HandleSyncAntiEntropy(ctx context.Context, rangeStart, rangeEnd []byte) ([]AntiEntropyKV, error)
}

type GossipPeerInfo struct {
	NodeID    string `json:"node_id"`
	Addr      string `json:"addr"`
	Zone      string `json:"zone"`
	Heartbeat uint64 `json:"heartbeat"`
	Status    string `json:"status"`
}

type AntiEntropyKV struct {
	Key   []byte                 `json:"key"`
	Value version.VersionedValue `json:"value"`
}

func (s *Server) SetInternalBackend(ib ClusterInternalBackend) {
	s.internal = ib
}

func (s *Server) registerInternalRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/internal/v1/gossip", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
			return
		}
		if s.internal == nil {
			http.Error(w, `{"error":"internal backend unavailable"}`, http.StatusServiceUnavailable)
			return
		}
		var req struct {
			SenderID string           `json:"sender_id"`
			Peers    []GossipPeerInfo `json:"peers"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
			return
		}
		peers, err := s.internal.HandleGossip(r.Context(), req.SenderID, req.Peers)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"peers": peers})
	})

	mux.HandleFunc("/internal/v1/replicate/put", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
			return
		}
		if s.internal == nil {
			http.Error(w, `{"error":"internal backend unavailable"}`, http.StatusServiceUnavailable)
			return
		}
		var req struct {
			Key    []byte                 `json:"key"`
			Record version.VersionedValue `json:"record"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
			return
		}
		if err := s.internal.HandleReplicatePut(r.Context(), req.Key, req.Record); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	mux.HandleFunc("/internal/v1/replicate/get", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
			return
		}
		if s.internal == nil {
			http.Error(w, `{"error":"internal backend unavailable"}`, http.StatusServiceUnavailable)
			return
		}
		var req struct {
			Key []byte `json:"key"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
			return
		}
		recs, err := s.internal.HandleReplicateGet(r.Context(), req.Key)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"records": recs})
	})

	mux.HandleFunc("/internal/v1/antientropy/sync", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
			return
		}
		if s.internal == nil {
			http.Error(w, `{"error":"internal backend unavailable"}`, http.StatusServiceUnavailable)
			return
		}
		var req struct {
			RangeStart []byte `json:"range_start"`
			RangeEnd   []byte `json:"range_end"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
			return
		}
		kvs, err := s.internal.HandleSyncAntiEntropy(r.Context(), req.RangeStart, req.RangeEnd)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"items": kvs})
	})
}

// Ensure ring import stays valid if extended with topology helpers.
var _ = ring.Node{}
var _ = time.Second
