package api

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"fs/logging"
	"fs/metadata"
	"fs/service"
	"fs/storage"
)

func TestS3HandlerSlowPeerMultiChunkLatency(t *testing.T) {
	const (
		secret     = "s3-slow-peer-secret"
		chunkSize  = 1024
		chunkCount = 8
	)

	stopSlowPeer := make(chan struct{})
	targets := make([]storage.ShardTarget, 6)
	for i := range targets {
		lt, err := storage.NewLocalShardTarget(t.TempDir())
		if err != nil {
			t.Fatalf("NewLocalShardTarget(%d): %v", i, err)
		}
		inner, err := storage.NewPeerShardHandler(lt, storage.PeerServerOptions{ClusterSecret: secret})
		if err != nil {
			t.Fatalf("NewPeerShardHandler(%d): %v", i, err)
		}
		handler := inner
		if i == 0 {
			handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/_peer/v1/slot" && r.URL.Path != "/_peer/v1/healthz" {
					select {
					case <-time.After(2 * time.Second):
					case <-stopSlowPeer:
						return
					case <-r.Context().Done():
						return
					}
				}
				inner.ServeHTTP(w, r)
			})
		}

		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("net.Listen(%d): %v", i, err)
		}
		srv := &http.Server{Handler: handler}
		go func(s *http.Server, l net.Listener) {
			_ = s.Serve(l)
		}(srv, ln)
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = srv.Shutdown(ctx)
			_ = ln.Close()
		})

		pt, err := storage.NewHTTPPeerTarget("http://"+ln.Addr().String(), storage.PeerClientOptions{
			ClusterSecret: secret,
			Timeout:       3 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewHTTPPeerTarget(%d): %v", i, err)
		}
		targets[i] = pt
	}
	t.Cleanup(func() { close(stopSlowPeer) })

	es, err := storage.NewErasureStore(storage.ErasureConfig{
		Targets:        targets,
		DataShards:     4,
		ParityShards:   2,
		ChunkSize:      chunkSize,
		AutoHeal:       true,
		RequestTimeout: 300 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewErasureStore: %v", err)
	}

	md, err := metadata.NewMetadataHandler(t.TempDir() + "/metadata.db")
	if err != nil {
		t.Fatalf("NewMetadataHandler: %v", err)
	}
	svc := service.NewObjectService(md, es, time.Hour, 0)
	t.Cleanup(func() { _ = svc.Close() })
	if err := svc.CreateBucket("slow-s3"); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	apiHandler := NewHandler(svc, logger, logging.Config{}, nil, false)
	apiHandler.setupRoutes()
	s3Srv := httptest.NewServer(apiHandler.router)
	t.Cleanup(s3Srv.Close)

	payload := make([]byte, chunkCount*chunkSize)
	for i := range payload {
		payload[i] = byte((i*41 + i/chunkSize*19) & 0xff)
	}

	httpClient := &http.Client{Timeout: 5 * time.Second}

	// 1. S3 PUT 8-chunk object.
	putReq, err := http.NewRequest(http.MethodPut, s3Srv.URL+"/slow-s3/eight.bin", bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("NewRequest PUT: %v", err)
	}
	putStart := time.Now()
	putResp, err := httpClient.Do(putReq)
	if err != nil {
		t.Fatalf("S3 PUT: %v", err)
	}
	_, _ = io.Copy(io.Discard, putResp.Body)
	_ = putResp.Body.Close()
	putElapsed := time.Since(putStart)
	if putResp.StatusCode != http.StatusOK {
		t.Fatalf("S3 PUT status = %d, want 200", putResp.StatusCode)
	}
	if putElapsed >= 1200*time.Millisecond {
		t.Fatalf("S3 8-chunk PUT took %v with 300ms RequestTimeout (expected well under 1.2s)", putElapsed)
	}

	// 2. S3 GET 8-chunk object (exercises service.go:372 StatChunk preflight + AutoHeal=true).
	getStart := time.Now()
	getResp, err := httpClient.Get(s3Srv.URL + "/slow-s3/eight.bin")
	if err != nil {
		t.Fatalf("S3 GET: %v", err)
	}
	got, readErr := io.ReadAll(getResp.Body)
	_ = getResp.Body.Close()
	getElapsed := time.Since(getStart)
	if readErr != nil || getResp.StatusCode != http.StatusOK {
		t.Fatalf("S3 GET status=%d readErr=%v", getResp.StatusCode, readErr)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("S3 GET payload mismatch with stalled peer 0")
	}
	if getElapsed >= 1200*time.Millisecond {
		t.Fatalf("S3 8-chunk GET took %v with 300ms RequestTimeout (expected well under 1.2s)", getElapsed)
	}

	// 3. S3 Range GET across all 8 chunks (exercises service.go:497 StatChunk preflight + AutoHeal=true).
	rangeReq, err := http.NewRequest(http.MethodGet, s3Srv.URL+"/slow-s3/eight.bin", nil)
	if err != nil {
		t.Fatalf("NewRequest Range GET: %v", err)
	}
	rangeReq.Header.Set("Range", "bytes=0-8191")
	rangeStart := time.Now()
	rangeResp, err := httpClient.Do(rangeReq)
	if err != nil {
		t.Fatalf("S3 Range GET: %v", err)
	}
	rangeGot, rangeReadErr := io.ReadAll(rangeResp.Body)
	_ = rangeResp.Body.Close()
	rangeElapsed := time.Since(rangeStart)
	if rangeReadErr != nil || rangeResp.StatusCode != http.StatusPartialContent {
		t.Fatalf("S3 Range GET status=%d err=%v", rangeResp.StatusCode, rangeReadErr)
	}
	if !bytes.Equal(rangeGot, payload) {
		t.Fatal("S3 Range GET payload mismatch with stalled peer 0")
	}
	if rangeElapsed >= 1200*time.Millisecond {
		t.Fatalf("S3 8-chunk Range GET took %v with 300ms RequestTimeout (expected well under 1.2s)", rangeElapsed)
	}

	t.Logf("S3 8-chunk slow-peer latencies (AutoHeal=true, RequestTimeout=300ms): PUT=%v GET=%v RangeGET=%v",
		putElapsed, getElapsed, rangeElapsed)
}
