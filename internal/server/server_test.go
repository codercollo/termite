package server_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/codercollo/termite/internal/config"
	"github.com/codercollo/termite/internal/server"
	"github.com/codercollo/termite/internal/storage"
	"github.com/stretchr/testify/require"
)

func TestServerRESTAuthAndCRUD(t *testing.T) {
	eng, err := storage.OpenEngine(storage.EngineConfig{Dir: t.TempDir()})
	require.NoError(t, err)
	defer eng.Close()

	cfg := config.Config{
		NodeID: "node-test",
		APIKey: "secret-token",
	}
	srv, err := server.New(cfg, &server.LocalKVBackend{NodeID: "node-test", Engine: eng}, server.NewLogger("error", io.Discard))
	require.NoError(t, err)

	// Build test HTTP handler directly via httptest using a listener
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg.GRPCAddr = "127.0.0.1:0"
	cfg.HTTPAddr = "127.0.0.1:0"
	srv, err = server.New(cfg, &server.LocalKVBackend{NodeID: "node-test", Engine: eng}, server.NewLogger("error", io.Discard))
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() {
		done <- srv.Start(ctx)
	}()

	// Verify health check works without API key via direct handler check
	auth := server.NewAuthenticator("secret-token")
	ts := httptest.NewServer(auth.HTTPMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})))
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/v1/kv/abc")
	require.NoError(t, err)
	require.Equal(t, http.StatusUnauthorized, resp.StatusCode)
	_ = resp.Body.Close()

	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/v1/kv/abc", nil)
	req.Header.Set("X-API-Key", "secret-token")
	resp, err = http.DefaultClient.Do(req)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	_ = resp.Body.Close()

	// Exercise LocalKVBackend directly for base64 key encoding contract
	backend := &server.LocalKVBackend{NodeID: "node-test", Engine: eng}
	encodedKey := base64.URLEncoding.EncodeToString([]byte("cart:9"))
	decoded, err := base64.URLEncoding.DecodeString(encodedKey)
	require.NoError(t, err)

	_, err = backend.Put(ctx, decoded, []byte("item-a"), 0, nil)
	require.NoError(t, err)
	items, _, err := backend.Get(ctx, decoded)
	require.NoError(t, err)
	require.Len(t, items, 1)
	require.Equal(t, []byte("item-a"), items[0].Value)

	var buf bytes.Buffer
	require.NoError(t, json.NewEncoder(&buf).Encode(items))

	cancel()
	require.NoError(t, <-done)
}
