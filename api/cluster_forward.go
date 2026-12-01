package api

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	clusterForwardedHopsHeader = "X-FS-Forwarded-Hops"
	clusterForwardedByHeader   = "X-FS-Forwarded-By"
	clusterClientIPHeader      = "X-FS-Client-IP"
	clusterForwardTSHeader     = "X-FS-Forward-TS"
	clusterForwardSigHeader    = "X-FS-Forward-Sig"

	defaultForwardDialTimeout           = 5 * time.Second
	defaultForwardResponseHeaderTimeout = 30 * time.Second
	forwardClientIPSkew                 = 60 * time.Second
)

// LeaderResolver reports whether this node is currently the Raft leader and,
// when it is not, the best-known leader's ID and Raft address.
type LeaderResolver interface {
	NodeID() string
	IsLeader() bool
	LeaderInfo() (id string, raftAddr string)
}

// LeaderForwarderOptions configures timeouts and peer authentication for
// LeaderForwarder.
//
// ResponseHeaderTimeout bounds how long a follower waits for the leader to
// return response headers after the request body finishes streaming (it does
// not impose a total timeout on streaming uploads). Note that a 503 returned
// after ResponseHeaderTimeout or a leader disconnect does not guarantee the
// leader did not commit the write; clients retrying non-idempotent mutations
// should account for indeterminate outcomes.
type LeaderForwarderOptions struct {
	ClusterSecret         string
	DialTimeout           time.Duration
	ResponseHeaderTimeout time.Duration
	Logger                *slog.Logger
}

// LeaderForwarder transparently reverse-proxies S3 and admin HTTP requests
// received by a Raft follower to the current Raft leader's HTTP endpoint.
type LeaderForwarder struct {
	resolver      LeaderResolver
	peerURLs      map[string]*url.URL
	clusterSecret string
	transport     *http.Transport
	logger        *slog.Logger
	now           func() time.Time
}

// NewLeaderForwarder constructs a reverse-proxy middleware using peerHTTPURLs
// (mapping Raft node ID -> S3/admin HTTP base URL).
func NewLeaderForwarder(resolver LeaderResolver, peerHTTPURLs map[string]string, opts LeaderForwarderOptions) (*LeaderForwarder, error) {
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
	dialTimeout := opts.DialTimeout
	if dialTimeout <= 0 {
		dialTimeout = defaultForwardDialTimeout
	}
	respHeaderTimeout := opts.ResponseHeaderTimeout
	if respHeaderTimeout <= 0 {
		respHeaderTimeout = defaultForwardResponseHeaderTimeout
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &LeaderForwarder{
		resolver:      resolver,
		peerURLs:      parsed,
		clusterSecret: strings.TrimSpace(opts.ClusterSecret),
		transport: &http.Transport{
			DialContext: (&net.Dialer{
				Timeout:   dialTimeout,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			TLSHandshakeTimeout:   dialTimeout,
			ExpectContinueTimeout: dialTimeout,
			ResponseHeaderTimeout: respHeaderTimeout,
			MaxIdleConns:          128,
			MaxIdleConnsPerHost:   64,
			IdleConnTimeout:       90 * time.Second,
			DisableCompression:    true,
		},
		logger: logger,
		now:    time.Now,
	}, nil
}

// RestoreClientIPMiddleware verifies peer-signed forwarded client IP metadata
// and restores r.RemoteAddr before access logging and auth rate limiting run.
// Untrusted or unsigned forwarding headers from direct clients are stripped and
// ignored.
func (f *LeaderForwarder) RestoreClientIPMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		claimedIP := strings.TrimSpace(r.Header.Get(clusterClientIPHeader))
		tsRaw := strings.TrimSpace(r.Header.Get(clusterForwardTSHeader))
		sigHex := strings.TrimSpace(r.Header.Get(clusterForwardSigHeader))

		// Always strip internal client-IP forwarding headers so untrusted
		// values never propagate further.
		r.Header.Del(clusterClientIPHeader)
		r.Header.Del(clusterForwardTSHeader)
		r.Header.Del(clusterForwardSigHeader)

		if claimedIP != "" && f.clusterSecret != "" && verifyForwardedClientIP(f.clusterSecret, claimedIP, tsRaw, sigHex, f.now()) {
			r.RemoteAddr = net.JoinHostPort(claimedIP, "0")
		}
		next.ServeHTTP(w, r)
	})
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
				pr.Out.Header.Del(clusterClientIPHeader)
				pr.Out.Header.Del(clusterForwardTSHeader)
				pr.Out.Header.Del(clusterForwardSigHeader)
				if f.clusterSecret != "" {
					if ip := extractClientIP(pr.In.RemoteAddr); ip != "" {
						tsRaw := strconv.FormatInt(f.now().Unix(), 10)
						sig := signForwardedClientIP(f.clusterSecret, ip, tsRaw)
						pr.Out.Header.Set(clusterClientIPHeader, ip)
						pr.Out.Header.Set(clusterForwardTSHeader, tsRaw)
						pr.Out.Header.Set(clusterForwardSigHeader, sig)
					}
				}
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

func extractClientIP(remoteAddr string) string {
	trimmed := strings.TrimSpace(remoteAddr)
	if trimmed == "" {
		return ""
	}
	if host, _, err := net.SplitHostPort(trimmed); err == nil {
		trimmed = host
	}
	if net.ParseIP(trimmed) == nil {
		return ""
	}
	return trimmed
}

func signForwardedClientIP(secret, ip, tsRaw string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(ip))
	mac.Write([]byte{'\n'})
	mac.Write([]byte(tsRaw))
	return hex.EncodeToString(mac.Sum(nil))
}

func verifyForwardedClientIP(secret, ip, tsRaw, sigHex string, now time.Time) bool {
	if net.ParseIP(ip) == nil || tsRaw == "" || sigHex == "" {
		return false
	}
	ts, err := strconv.ParseInt(tsRaw, 10, 64)
	if err != nil {
		return false
	}
	skew := now.Sub(time.Unix(ts, 0))
	if skew < -forwardClientIPSkew || skew > forwardClientIPSkew {
		return false
	}
	gotSig, err := hex.DecodeString(sigHex)
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(ip))
	mac.Write([]byte{'\n'})
	mac.Write([]byte(tsRaw))
	return hmac.Equal(gotSig, mac.Sum(nil))
}
