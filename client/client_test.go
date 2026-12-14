package client_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/codercollo/termite/client"
	"github.com/stretchr/testify/require"
)

func TestClientPutGetDeleteAndContext(t *testing.T) {
	var mu sync.Mutex
	store := make(map[string][]byte)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "test-key", r.Header.Get("X-API-Key"))

		if r.URL.Path == "/v1/cluster" {
			_ = json.NewEncoder(w).Encode(client.ClusterStatus{
				NodeID:        "node-1",
				ReplicaFactor: 3,
				WriteQuorum:   2,
				ReadQuorum:    2,
			})
			return
		}

		rawKey := r.URL.Path[len("/v1/kv/"):]
		keyBytes, err := base64.URLEncoding.DecodeString(rawKey)
		require.NoError(t, err)
		k := string(keyBytes)

		mu.Lock()
		defer mu.Unlock()

		switch r.Method {
		case http.MethodPut:
			var body struct {
				Value   string              `json:"value"`
				Context []client.ClockEntry `json:"context"`
			}
			require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			val, err := base64.StdEncoding.DecodeString(body.Value)
			require.NoError(t, err)
			store[k] = val
			_ = json.NewEncoder(w).Encode(map[string]any{"context": body.Context})

		case http.MethodGet:
			val, ok := store[k]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			clk := []client.ClockEntry{{NodeID: "node-1", Counter: 1}}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"values": []map[string]any{{
					"value":   base64.StdEncoding.EncodeToString(val),
					"context": clk,
				}},
				"context": clk,
			})

		case http.MethodDelete:
			delete(store, k)
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer ts.Close()

	c, err := client.New(ts.URL, client.WithAPIKey("test-key"))
	require.NoError(t, err)

	ctx := context.Background()
	require.NoError(t, c.Put(ctx, "cart:9", []byte("initial")))

	res, err := c.Get(ctx, "cart:9")
	require.NoError(t, err)
	require.Len(t, res.Values, 1)
	require.Equal(t, []byte("initial"), res.Values[0].Value)

	require.NoError(t, c.Put(ctx, "cart:9", []byte("merged"), client.WithContext(res.Context)))
	res2, err := c.Get(ctx, "cart:9")
	require.NoError(t, err)
	require.Equal(t, []byte("merged"), res2.Values[0].Value)

	st, err := c.ClusterStatus(ctx)
	require.NoError(t, err)
	require.Equal(t, 3, st.ReplicaFactor)

	require.NoError(t, c.Delete(ctx, "cart:9"))
	_, err = c.Get(ctx, "cart:9")
	require.Error(t, err)
}
