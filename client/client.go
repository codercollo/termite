package client

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

type ClockEntry struct {
	NodeID  string `json:"node_id"`
	Counter uint64 `json:"counter"`
}

type VersionedValue struct {
	Value     []byte
	Context   []ClockEntry
	Timestamp int64
}

type GetResult struct {
	Values  []VersionedValue
	Context []ClockEntry
}

type NodeStatus struct {
	NodeID    string `json:"node_id"`
	Addr      string `json:"addr"`
	Zone      string `json:"zone"`
	State     string `json:"state"`
	Heartbeat uint64 `json:"heartbeat"`
}

type ClusterStatus struct {
	NodeID        string       `json:"node_id"`
	ReplicaFactor int          `json:"replica_factor"`
	WriteQuorum   int          `json:"write_quorum"`
	ReadQuorum    int          `json:"read_quorum"`
	Nodes         []NodeStatus `json:"nodes"`
}

type Option func(*Client)

type PutOption func(*putParams)

type putParams struct {
	ttl     time.Duration
	context []ClockEntry
}

func WithAPIKey(key string) Option {
	return func(c *Client) {
		c.apiKey = strings.TrimSpace(key)
	}
}

func WithHTTPClient(hc *http.Client) Option {
	return func(c *Client) {
		if hc != nil {
			c.httpClient = hc
		}
	}
}

func WithContext(ctxClock []ClockEntry) PutOption {
	return func(p *putParams) {
		p.context = append([]ClockEntry(nil), ctxClock...)
	}
}

func WithTTL(d time.Duration) PutOption {
	return func(p *putParams) {
		if d > 0 {
			p.ttl = d
		}
	}
}

type Client struct {
	baseURL    string
	apiKey     string
	httpClient *http.Client
}

func New(addr string, opts ...Option) (*Client, error) {
	if strings.TrimSpace(addr) == "" {
		return nil, fmt.Errorf("client: address required")
	}
	base := addr
	if !strings.HasPrefix(base, "http://") && !strings.HasPrefix(base, "https://") {
		base = "http://" + base
	}
	base = strings.TrimRight(base, "/")

	c := &Client{
		baseURL: base,
		httpClient: &http.Client{
			Timeout: 5 * time.Second,
		},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	return c, nil
}

func (c *Client) Put(ctx context.Context, key string, value []byte, opts ...PutOption) error {
	var params putParams
	for _, o := range opts {
		if o != nil {
			o(&params)
		}
	}

	body := map[string]any{
		"value":   base64.StdEncoding.EncodeToString(value),
		"context": params.context,
	}
	if params.ttl > 0 {
		body["ttl_ms"] = params.ttl.Milliseconds()
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}

	encodedKey := base64.URLEncoding.EncodeToString([]byte(key))
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.baseURL+"/v1/kv/"+encodedKey, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.apiKey != "" {
		req.Header.Set("X-API-Key", c.apiKey)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("client put (%d): %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	return nil
}

func (c *Client) Get(ctx context.Context, key string) (GetResult, error) {
	encodedKey := base64.URLEncoding.EncodeToString([]byte(key))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/v1/kv/"+encodedKey, nil)
	if err != nil {
		return GetResult{}, err
	}
	if c.apiKey != "" {
		req.Header.Set("X-API-Key", c.apiKey)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return GetResult{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(resp.Body)
		return GetResult{}, fmt.Errorf("client get (%d): %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}

	var wire struct {
		Values []struct {
			Value     string       `json:"value"`
			Context   []ClockEntry `json:"context"`
			Timestamp int64        `json:"timestamp_unix_nano"`
		} `json:"values"`
		Context []ClockEntry `json:"context"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&wire); err != nil {
		return GetResult{}, err
	}

	res := GetResult{
		Values:  make([]VersionedValue, len(wire.Values)),
		Context: wire.Context,
	}
	for i, v := range wire.Values {
		decoded, err := base64.StdEncoding.DecodeString(v.Value)
		if err != nil {
			decoded = []byte(v.Value)
		}
		res.Values[i] = VersionedValue{
			Value:     decoded,
			Context:   v.Context,
			Timestamp: v.Timestamp,
		}
	}
	return res, nil
}

func (c *Client) Delete(ctx context.Context, key string) error {
	encodedKey := base64.URLEncoding.EncodeToString([]byte(key))
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, c.baseURL+"/v1/kv/"+encodedKey, nil)
	if err != nil {
		return err
	}
	if c.apiKey != "" {
		req.Header.Set("X-API-Key", c.apiKey)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("client delete (%d): %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	return nil
}

func (c *Client) ClusterStatus(ctx context.Context) (ClusterStatus, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/v1/cluster", nil)
	if err != nil {
		return ClusterStatus{}, err
	}
	if c.apiKey != "" {
		req.Header.Set("X-API-Key", c.apiKey)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return ClusterStatus{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(resp.Body)
		return ClusterStatus{}, fmt.Errorf("client cluster status (%d): %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}

	var st ClusterStatus
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return ClusterStatus{}, err
	}
	return st, nil
}
