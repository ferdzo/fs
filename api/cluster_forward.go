package api

import (
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"time"
)

const (
	clusterForwardedHopsHeader = "X-FS-Forwarded-Hops"
	clusterForwardedByHeader   = "X-FS-Forwarded-By"
)

// LeaderResolver reports whether this node is currently the Raft leader and,
// when it is not, the best-known leader's ID and Raft address.
type LeaderResolver interface {
	NodeID() string
	IsLeader() bool
	LeaderInfo() (id string, raftAddr string)
}

// LeaderForwarder transparently reverse-proxies S3 and admin HTTP requests
// received by a Raft follower to the current Raft leader's HTTP endpoint.
type LeaderForwarder struct {
	resolver  LeaderResolver
	peerURLs  map[string]*url.URL
	transport *http.Transport
	logger    *slog.Logger
}

// NewLeaderForwarder constructs a reverse-proxy middleware using peerHTTPURLs
// (mapping Raft node ID -> S3/admin HTTP base URL).
func NewLeaderForwarder(resolver LeaderResolver, peerHTTPURLs map[string]string, logger *slog.Logger) (*LeaderForwarder, error) {
	if resolver == nil {
		return nil, fmt.Errorf("leader resolver is required")
	}
	parsed := make(map[string]*url.URL, len(peerHTTPURLs))
	for id, raw := range peerHTTPURLs {
		u, err := url.Parse(strings.TrimRight(strings.TrimSpace(raw), "/"))
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return nil, fmt.Errorf("invalid peer HTTP URL for %q: %q", id, raw)
		}
		parsed[id] = u
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &LeaderForwarder{
		resolver: resolver,
		peerURLs: parsed,
		transport: &http.Transport{
			MaxIdleConns:        128,
			MaxIdleConnsPerHost: 64,
			IdleConnTimeout:     90 * time.Second,
			DisableCompression:  true,
		},
		logger: logger,
	}, nil
}

// Middleware forwards non-healthz requests to the Raft leader when this node is
// not the leader. It runs before S3 auth so SigV4 headers and streaming bodies
// are forwarded unmodified to the leader.
func (f *LeaderForwarder) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" || f.resolver.IsLeader() {
			next.ServeHTTP(w, r)
			return
		}

		// Loop guard: never forward a request that was already forwarded once.
		if r.Header.Get(clusterForwardedHopsHeader) != "" {
			f.writeUnavailable(w, r, "forwarded request landed on non-leader")
			return
		}

		leaderID, _ := f.resolver.LeaderInfo()
		if leaderID == "" || leaderID == f.resolver.NodeID() {
			f.writeUnavailable(w, r, "no raft leader currently elected")
			return
		}
		targetURL := f.peerURLs[leaderID]
		if targetURL == nil {
			f.writeUnavailable(w, r, "unknown raft leader HTTP endpoint")
			return
		}

		proxy := &httputil.ReverseProxy{
			Transport:     f.transport,
			FlushInterval: -1,
			Rewrite: func(pr *httputil.ProxyRequest) {
				pr.SetURL(targetURL)
				// Preserve original Host header so AWS SigV4 signatures remain
				// valid when verified on the leader.
				pr.Out.Host = pr.In.Host
				pr.Out.Header.Set(clusterForwardedHopsHeader, "1")
				pr.Out.Header.Set(clusterForwardedByHeader, f.resolver.NodeID())
			},
			ErrorHandler: func(rw http.ResponseWriter, req *http.Request, err error) {
				f.logger.Warn("cluster_leader_forward_failed",
					"leader_id", leaderID,
					"leader_url", targetURL.String(),
					"method", req.Method,
					"path", req.URL.Path,
					"error", err,
				)
				f.writeUnavailable(rw, req, "failed to forward request to raft leader")
			},
		}
		proxy.ServeHTTP(w, r)
	})
}

func (f *LeaderForwarder) writeUnavailable(w http.ResponseWriter, r *http.Request, reason string) {
	w.Header().Set("Retry-After", "1")
	if strings.HasPrefix(r.URL.Path, "/_admin/") {
		writeAdminError(w, r, http.StatusServiceUnavailable, "ServiceUnavailable", reason)
		return
	}
	writeS3Error(w, r, s3ErrServiceUnavailable, r.URL.Path)
}
