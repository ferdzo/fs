package storage

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	peerTimestampHeader           = "X-FS-Peer-Timestamp"
	peerSignatureHeader           = "X-FS-Peer-Signature"
	peerModTimeHeader             = "X-FS-Shard-ModTime"
	maxPeerClockSkew              = 5 * time.Minute
	maxPeerFrameBytes             = maxChunkSize + erasureHeaderSize + 1024
	maxPeerControlRespBytes int64 = 64 << 10
	maxPeerChunkListBytes   int64 = 64 << 20
)

// ErrEmptyClusterSecret is returned when constructing a peer server or client
// without a non-empty shared cluster secret.
var ErrEmptyClusterSecret = errors.New("cluster secret is required")

var emptySHA256Hex = func() string {
	sum := sha256.Sum256(nil)
	return hex.EncodeToString(sum[:])
}()

// PeerServerOptions configures NewPeerShardHandler.
type PeerServerOptions struct {
	ClusterSecret string
	now           func() time.Time
}

// PeerClientOptions configures NewHTTPPeerTarget.
type PeerClientOptions struct {
	ClusterSecret string
	Timeout       time.Duration
	TLSConfig     *tls.Config
	HTTPClient    *http.Client
	now           func() time.Time
}

type peerSlotPrepareRequest struct {
	Slot         int `json:"slot"`
	DataShards   int `json:"dataShards"`
	ParityShards int `json:"parityShards"`
}

type peerChunksResponse struct {
	Chunks []string `json:"chunks"`
}

type peerTempCleanupRequest struct {
	OlderThanUnixNano int64 `json:"olderThanUnixNano"`
}

type peerTempCleanupResponse struct {
	Removed int `json:"removed"`
}

// HTTPPeerTarget implements ShardTarget against a remote node exposing
// NewPeerShardHandler over HTTP/2 or HTTP/1.1.
type HTTPPeerTarget struct {
	baseURL string
	secret  string
	client  *http.Client
	now     func() time.Time
}

// NewPeerShardHandler returns an http.Handler serving /_peer/v1/* endpoints
// backed by local. Requires a non-nil local target and non-empty
// opts.ClusterSecret; every mutating or read endpoint except
// GET /_peer/v1/healthz enforces HMAC-SHA256 signatures with a 5-minute window.
func NewPeerShardHandler(local *LocalShardTarget, opts PeerServerOptions) (http.Handler, error) {
	if local == nil {
		return nil, errors.New("local shard target is required")
	}
	if strings.TrimSpace(opts.ClusterSecret) == "" {
		return nil, ErrEmptyClusterSecret
	}
	nowFn := opts.now
	if nowFn == nil {
		nowFn = time.Now
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /_peer/v1/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	mux.HandleFunc("POST /_peer/v1/slot", func(w http.ResponseWriter, r *http.Request) {
		body, ok := readAndVerifyPeerBody(w, r, 64<<10, opts.ClusterSecret, nowFn())
		if !ok {
			return
		}
		var req peerSlotPrepareRequest
		if err := json.Unmarshal(body, &req); err != nil {
			http.Error(w, "invalid json body", http.StatusBadRequest)
			return
		}
		if req.Slot < 0 || req.DataShards < 1 || req.ParityShards < 1 || req.Slot >= req.DataShards+req.ParityShards {
			http.Error(w, "invalid slot geometry", http.StatusBadRequest)
			return
		}
		if err := local.PrepareSlot(r.Context(), req.Slot, req.DataShards, req.ParityShards); err != nil {
			if errors.Is(err, ErrSlotMismatch) {
				http.Error(w, err.Error(), http.StatusConflict)
				return
			}
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	mux.HandleFunc("PUT /_peer/v1/shards/{chunkID}/{slot}", func(w http.ResponseWriter, r *http.Request) {
		body, ok := readAndVerifyPeerBody(w, r, maxPeerFrameBytes, opts.ClusterSecret, nowFn())
		if !ok {
			return
		}
		chunkID, slot, valid := parsePeerShardPathVars(r)
		if !valid {
			http.Error(w, "invalid chunkID or slot", http.StatusBadRequest)
			return
		}
		hdr, _, err := decodeAndVerifyShardFrame(body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if int(hdr.ShardIndex) != slot {
			http.Error(w, fmt.Sprintf("frame shard index %d does not match path slot %d", hdr.ShardIndex, slot), http.StatusBadRequest)
			return
		}
		if err := local.PutShard(r.Context(), chunkID, slot, body); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	mux.HandleFunc("GET /_peer/v1/shards/{chunkID}/{slot}", func(w http.ResponseWriter, r *http.Request) {
		if !verifyPeerRequest(w, r, emptySHA256Hex, opts.ClusterSecret, nowFn()) {
			return
		}
		chunkID, slot, valid := parsePeerShardPathVars(r)
		if !valid {
			http.Error(w, "invalid chunkID or slot", http.StatusBadRequest)
			return
		}
		data, err := local.GetShard(r.Context(), chunkID, slot)
		if err != nil {
			if errors.Is(err, ErrShardNotFound) {
				http.Error(w, err.Error(), http.StatusNotFound)
				return
			}
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
	})

	mux.HandleFunc("HEAD /_peer/v1/shards/{chunkID}/{slot}", func(w http.ResponseWriter, r *http.Request) {
		if !verifyPeerRequest(w, r, emptySHA256Hex, opts.ClusterSecret, nowFn()) {
			return
		}
		chunkID, slot, valid := parsePeerShardPathVars(r)
		if !valid {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mt, exists, err := local.StatShard(r.Context(), chunkID, slot)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if !exists {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set(peerModTimeHeader, strconv.FormatInt(mt.UnixNano(), 10))
		w.WriteHeader(http.StatusOK)
	})

	mux.HandleFunc("DELETE /_peer/v1/shards/{chunkID}/{slot}", func(w http.ResponseWriter, r *http.Request) {
		if !verifyPeerRequest(w, r, emptySHA256Hex, opts.ClusterSecret, nowFn()) {
			return
		}
		chunkID, slot, valid := parsePeerShardPathVars(r)
		if !valid {
			http.Error(w, "invalid chunkID or slot", http.StatusBadRequest)
			return
		}
		if err := local.DeleteShard(r.Context(), chunkID, slot); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})

	mux.HandleFunc("GET /_peer/v1/chunks", func(w http.ResponseWriter, r *http.Request) {
		if !verifyPeerRequest(w, r, emptySHA256Hex, opts.ClusterSecret, nowFn()) {
			return
		}
		chunks, err := local.ListChunks(r.Context())
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(peerChunksResponse{Chunks: chunks})
	})

	mux.HandleFunc("POST /_peer/v1/temp-cleanup", func(w http.ResponseWriter, r *http.Request) {
		body, ok := readAndVerifyPeerBody(w, r, 64<<10, opts.ClusterSecret, nowFn())
		if !ok {
			return
		}
		var req peerTempCleanupRequest
		if err := json.Unmarshal(body, &req); err != nil {
			http.Error(w, "invalid json body", http.StatusBadRequest)
			return
		}
		removed, err := local.RemoveStaleTempFiles(r.Context(), time.Unix(0, req.OlderThanUnixNano))
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(peerTempCleanupResponse{Removed: removed})
	})

	return mux, nil
}

func parsePeerShardPathVars(r *http.Request) (string, int, bool) {
	chunkID := r.PathValue("chunkID")
	slotRaw := r.PathValue("slot")
	if !isValidChunkID(chunkID) {
		return "", 0, false
	}
	slot, err := strconv.Atoi(slotRaw)
	if err != nil || slot < 0 || slot > 254 {
		return "", 0, false
	}
	return chunkID, slot, true
}

func readAndVerifyPeerBody(w http.ResponseWriter, r *http.Request, maxBytes int64, secret string, now time.Time) ([]byte, bool) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "request body read failed", http.StatusBadRequest)
		return nil, false
	}
	sum := sha256.Sum256(body)
	if !verifyPeerRequest(w, r, hex.EncodeToString(sum[:]), secret, now) {
		return nil, false
	}
	return body, true
}

func verifyPeerRequest(w http.ResponseWriter, r *http.Request, bodySHA256Hex, secret string, now time.Time) bool {
	if strings.TrimSpace(secret) == "" {
		http.Error(w, "peer authentication not configured", http.StatusUnauthorized)
		return false
	}
	tsRaw := strings.TrimSpace(r.Header.Get(peerTimestampHeader))
	sigHex := strings.TrimSpace(r.Header.Get(peerSignatureHeader))
	if tsRaw == "" || sigHex == "" {
		http.Error(w, "missing peer signature", http.StatusUnauthorized)
		return false
	}
	tsUnix, err := strconv.ParseInt(tsRaw, 10, 64)
	if err != nil {
		http.Error(w, "invalid peer timestamp", http.StatusUnauthorized)
		return false
	}
	skew := now.Sub(time.Unix(tsUnix, 0))
	if skew > maxPeerClockSkew || skew < -maxPeerClockSkew {
		http.Error(w, "peer timestamp expired", http.StatusUnauthorized)
		return false
	}
	providedSig, err := hex.DecodeString(sigHex)
	if err != nil {
		http.Error(w, "invalid peer signature", http.StatusUnauthorized)
		return false
	}
	expectedSig := computePeerHMAC(secret, r.Method, r.URL.Path, tsRaw, bodySHA256Hex)
	if !hmac.Equal(providedSig, expectedSig) {
		http.Error(w, "peer signature mismatch", http.StatusUnauthorized)
		return false
	}
	return true
}

func computePeerHMAC(secret, method, path, tsRaw, bodySHA256Hex string) []byte {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(method))
	mac.Write([]byte{'\n'})
	mac.Write([]byte(path))
	mac.Write([]byte{'\n'})
	mac.Write([]byte(tsRaw))
	mac.Write([]byte{'\n'})
	mac.Write([]byte(bodySHA256Hex))
	return mac.Sum(nil)
}

func signPeerRequest(req *http.Request, body []byte, secret string, now time.Time) {
	sum := sha256.Sum256(body)
	tsRaw := strconv.FormatInt(now.Unix(), 10)
	sig := hex.EncodeToString(computePeerHMAC(secret, req.Method, req.URL.Path, tsRaw, hex.EncodeToString(sum[:])))
	req.Header.Set(peerTimestampHeader, tsRaw)
	req.Header.Set(peerSignatureHeader, sig)
}

// NewHTTPPeerTarget constructs a ShardTarget communicating with a remote node
// serving NewPeerShardHandler at baseURL. Requires a non-empty ClusterSecret.
func NewHTTPPeerTarget(baseURL string, opts PeerClientOptions) (*HTTPPeerTarget, error) {
	if strings.TrimSpace(opts.ClusterSecret) == "" {
		return nil, ErrEmptyClusterSecret
	}
	trimmed := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	parsed, err := url.Parse(trimmed)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, fmt.Errorf("invalid peer base URL %q", baseURL)
	}

	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = defaultRequestTimeout
	}
	client := opts.HTTPClient
	if client == nil {
		tr := &http.Transport{
			MaxIdleConns:        64,
			MaxIdleConnsPerHost: 32,
			IdleConnTimeout:     90 * time.Second,
			ForceAttemptHTTP2:   true,
			TLSClientConfig:     opts.TLSConfig,
		}
		client = &http.Client{
			Timeout:   timeout,
			Transport: tr,
		}
	}
	nowFn := opts.now
	if nowFn == nil {
		nowFn = time.Now
	}

	return &HTTPPeerTarget{
		baseURL: trimmed,
		secret:  opts.ClusterSecret,
		client:  client,
		now:     nowFn,
	}, nil
}

func (p *HTTPPeerTarget) ID() string {
	return p.baseURL
}

func isStaleConnErr(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, syscall.ECONNRESET)
}

func (p *HTTPPeerTarget) do(ctx context.Context, method, path string, body []byte, contentType string, maxRespBytes int64) (*http.Response, []byte, error) {
	// All peer shard RPCs are idempotent. Retry once if an idle keep-alive
	// connection was closed/reset by a restarting peer on the same host:port.
	for attempt := range 2 {
		var bodyReader io.Reader
		if body != nil {
			bodyReader = bytes.NewReader(body)
		}
		req, err := http.NewRequestWithContext(ctx, method, p.baseURL+path, bodyReader)
		if err != nil {
			return nil, nil, err
		}
		if body != nil {
			req.ContentLength = int64(len(body))
		}
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		signPeerRequest(req, body, p.secret, p.now())

		resp, err := p.client.Do(req)
		if err != nil {
			if attempt == 0 && ctx.Err() == nil && isStaleConnErr(err) {
				continue
			}
			return nil, nil, err
		}

		respBody, readErr := io.ReadAll(io.LimitReader(resp.Body, maxRespBytes+1))
		_ = resp.Body.Close()
		if readErr != nil {
			return resp, nil, readErr
		}
		if int64(len(respBody)) > maxRespBytes {
			return resp, nil, fmt.Errorf("peer %s response exceeded limit of %d bytes", p.baseURL, maxRespBytes)
		}
		return resp, respBody, nil
	}
	return nil, nil, errors.New("unreachable")
}

func (p *HTTPPeerTarget) PrepareSlot(ctx context.Context, slot, dataShards, parityShards int) error {
	payload, err := json.Marshal(peerSlotPrepareRequest{
		Slot:         slot,
		DataShards:   dataShards,
		ParityShards: parityShards,
	})
	if err != nil {
		return err
	}
	resp, body, err := p.do(ctx, http.MethodPost, "/_peer/v1/slot", payload, "application/json", maxPeerControlRespBytes)
	if err != nil {
		return err
	}
	if resp.StatusCode == http.StatusConflict {
		return fmt.Errorf("%w: remote %s: %s", ErrSlotMismatch, p.baseURL, strings.TrimSpace(string(body)))
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("peer %s prepare slot status %d: %s", p.baseURL, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

func (p *HTTPPeerTarget) PutShard(ctx context.Context, chunkID string, slot int, frame []byte) error {
	path := fmt.Sprintf("/_peer/v1/shards/%s/%d", chunkID, slot)
	resp, body, err := p.do(ctx, http.MethodPut, path, frame, "application/octet-stream", maxPeerControlRespBytes)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("peer %s put shard status %d: %s", p.baseURL, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

func (p *HTTPPeerTarget) GetShard(ctx context.Context, chunkID string, slot int) ([]byte, error) {
	path := fmt.Sprintf("/_peer/v1/shards/%s/%d", chunkID, slot)
	resp, body, err := p.do(ctx, http.MethodGet, path, nil, "", maxPeerFrameBytes)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusNotFound {
		return nil, ErrShardNotFound
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("peer %s get shard status %d: %s", p.baseURL, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return body, nil
}

func (p *HTTPPeerTarget) StatShard(ctx context.Context, chunkID string, slot int) (time.Time, bool, error) {
	path := fmt.Sprintf("/_peer/v1/shards/%s/%d", chunkID, slot)
	resp, _, err := p.do(ctx, http.MethodHead, path, nil, "", maxPeerControlRespBytes)
	if err != nil {
		return time.Time{}, false, err
	}
	if resp.StatusCode == http.StatusNotFound {
		return time.Time{}, false, nil
	}
	if resp.StatusCode != http.StatusOK {
		return time.Time{}, false, fmt.Errorf("peer %s stat shard status %d", p.baseURL, resp.StatusCode)
	}
	if raw := strings.TrimSpace(resp.Header.Get(peerModTimeHeader)); raw != "" {
		if ns, parseErr := strconv.ParseInt(raw, 10, 64); parseErr == nil {
			return time.Unix(0, ns), true, nil
		}
	}
	return time.Now(), true, nil
}

func (p *HTTPPeerTarget) DeleteShard(ctx context.Context, chunkID string, slot int) error {
	path := fmt.Sprintf("/_peer/v1/shards/%s/%d", chunkID, slot)
	resp, body, err := p.do(ctx, http.MethodDelete, path, nil, "", maxPeerControlRespBytes)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNotFound {
		return fmt.Errorf("peer %s delete shard status %d: %s", p.baseURL, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

func (p *HTTPPeerTarget) ListChunks(ctx context.Context) ([]string, error) {
	resp, body, err := p.do(ctx, http.MethodGet, "/_peer/v1/chunks", nil, "", maxPeerChunkListBytes)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("peer %s list chunks status %d: %s", p.baseURL, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var out peerChunksResponse
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, err
	}
	return out.Chunks, nil
}

func (p *HTTPPeerTarget) RemoveStaleTempFiles(ctx context.Context, olderThan time.Time) (int, error) {
	payload, err := json.Marshal(peerTempCleanupRequest{OlderThanUnixNano: olderThan.UnixNano()})
	if err != nil {
		return 0, err
	}
	resp, body, err := p.do(ctx, http.MethodPost, "/_peer/v1/temp-cleanup", payload, "application/json", maxPeerControlRespBytes)
	if err != nil {
		return 0, err
	}
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("peer %s temp cleanup status %d: %s", p.baseURL, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var out peerTempCleanupResponse
	if err := json.Unmarshal(body, &out); err != nil {
		return 0, err
	}
	return out.Removed, nil
}
