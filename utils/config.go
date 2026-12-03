package utils

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"
)

// ClusterPeer describes one node in a multi-node cluster.
type ClusterPeer struct {
	ID       string
	HTTPAddr string // Base S3/admin HTTP URL (e.g. http://10.0.0.1:2600)
	RaftAddr string // Raft TCP address (e.g. 10.0.0.1:2601)
	PeerAddr string // Optional peer shard HTTP base URL; defaults to HTTPAddr
}

// EffectivePeerAddr returns the HTTP base URL used for /_peer/v1/* shard RPCs.
func (p ClusterPeer) EffectivePeerAddr() string {
	if p.PeerAddr != "" {
		return p.PeerAddr
	}
	return p.HTTPAddr
}

type Config struct {
	DataPath                  string
	Address                   string
	Port                      int
	MetricsAddress            string
	MetricsPort               int
	ChunkSize                 int
	MaxObjectUploadBytes      int64
	LogLevel                  string
	LogFormat                 string
	AuditLog                  bool
	BodyReadTimeoutSeconds    int64
	GcInterval                time.Duration
	GcGrace                   time.Duration
	GcEnabled                 bool
	MultipartCleanupRetention time.Duration
	AuthEnabled               bool
	AuthRegion                string
	AuthFailureLimitPerMin    int
	AuthSkew                  time.Duration
	AuthMaxPresign            time.Duration
	AuthMasterKey             string
	AuthBootstrapAccessKey    string
	AuthBootstrapSecretKey    string
	AuthBootstrapPolicy       string
	AdminAPIEnabled           bool
	StorageBackend            string
	ErasurePaths              []string
	ErasureDataShards         int
	ErasureParityShards       int
	ErasureAutoHeal           bool
	ErasureStrictWrite        bool
	ClusterEnabled            bool
	ClusterNodeID             string
	ClusterSecret             string
	ClusterRaftBind           string
	ClusterRaftAdvertise      string
	ClusterPeerBind           string
	ClusterBootstrap          bool
	ClusterPeers              []ClusterPeer
	ClusterPeerTimeout        time.Duration
	ClusterRaftApplyTimeout   time.Duration
	ClusterForwardTimeout     time.Duration
	ClusterHealEnabled        bool
	ClusterHealInterval       time.Duration
	ClusterHealStartupDelay   time.Duration
	ClusterHealWorkers        int
	ClusterHealRateLimit      int
	ClusterHealVerify         bool
}

func NewConfig() *Config {
	_ = godotenv.Load()

	config := &Config{
		DataPath:             sanitizeDataPath(os.Getenv("DATA_PATH")),
		Address:              firstNonEmpty(strings.TrimSpace(os.Getenv("ADDRESS")), "0.0.0.0"),
		Port:                 envIntRange("PORT", 2600, 1, 65535),
		MetricsAddress:       firstNonEmpty(strings.TrimSpace(os.Getenv("METRICS_ADDRESS")), "127.0.0.1"),
		MetricsPort:          envIntRange("METRICS_PORT", 9091, 0, 65535),
		ChunkSize:            envIntRange("CHUNK_SIZE", 8192000, 1, 64*1024*1024),
		MaxObjectUploadBytes: envInt64Range("FS_MAX_OBJECT_UPLOAD_BYTES", 5*1024*1024*1024, 1, 5*1024*1024*1024),
		LogLevel:             strings.ToLower(firstNonEmpty(strings.TrimSpace(os.Getenv("LOG_LEVEL")), "info")),
		LogFormat:            strings.ToLower(firstNonEmpty(strings.TrimSpace(os.Getenv("LOG_FORMAT")), strings.TrimSpace(os.Getenv("LOG_TYPE")), "text")),
		AuditLog:             envBool("AUDIT_LOG", true),
		GcInterval:           gcIntervalFromEnv(),
		GcGrace:              time.Duration(envIntRange("GC_GRACE_SECONDS", 900, 0, 86400)) * time.Second,
		GcEnabled:            envBool("GC_ENABLED", true),
		MultipartCleanupRetention: time.Duration(
			envIntRange("MULTIPART_RETENTION_HOURS", 24, 1, 24*30),
		) * time.Hour,
		AuthEnabled:             envBool("FS_AUTH_ENABLED", false),
		AuthRegion:              firstNonEmpty(strings.TrimSpace(os.Getenv("FS_AUTH_REGION")), "us-east-1"),
		AuthSkew:                time.Duration(envIntRange("FS_AUTH_CLOCK_SKEW_SECONDS", 300, 30, 3600)) * time.Second,
		AuthMaxPresign:          time.Duration(envIntRange("FS_AUTH_MAX_PRESIGN_SECONDS", 86400, 60, 86400)) * time.Second,
		AuthFailureLimitPerMin:  int(envInt64Range("FS_AUTH_FAILURE_LIMIT_PER_MIN", 600, 0, 100000)),
		AuthMasterKey:           strings.TrimSpace(os.Getenv("FS_MASTER_KEY")),
		AuthBootstrapAccessKey:  strings.TrimSpace(os.Getenv("FS_ROOT_USER")),
		AuthBootstrapSecretKey:  strings.TrimSpace(os.Getenv("FS_ROOT_PASSWORD")),
		AuthBootstrapPolicy:     strings.TrimSpace(os.Getenv("FS_ROOT_POLICY_JSON")),
		AdminAPIEnabled:         envBool("ADMIN_API_ENABLED", true),
		BodyReadTimeoutSeconds:  envInt64Range("FS_BODY_READ_TIMEOUT_SECONDS", 60, 0, 86400),
		StorageBackend:          strings.ToLower(firstNonEmpty(strings.TrimSpace(os.Getenv("FS_STORAGE_BACKEND")), defaultStorageBackend(envBool("FS_CLUSTER_ENABLED", false)))),
		ErasurePaths:            parsePathList(os.Getenv("FS_ERASURE_PATHS")),
		ErasureDataShards:       envIntRange("FS_ERASURE_DATA_SHARDS", 4, 1, 254),
		ErasureParityShards:     envIntRange("FS_ERASURE_PARITY_SHARDS", 2, 1, 254),
		ErasureAutoHeal:         envBool("FS_ERASURE_AUTO_HEAL", true),
		ErasureStrictWrite:      envBool("FS_ERASURE_STRICT_WRITE", false),
		ClusterEnabled:          envBool("FS_CLUSTER_ENABLED", false),
		ClusterNodeID:           strings.TrimSpace(os.Getenv("FS_CLUSTER_NODE_ID")),
		ClusterSecret:           strings.TrimSpace(os.Getenv("FS_CLUSTER_SECRET")),
		ClusterRaftBind:         strings.TrimSpace(os.Getenv("FS_CLUSTER_RAFT_BIND")),
		ClusterRaftAdvertise:    strings.TrimSpace(os.Getenv("FS_CLUSTER_RAFT_ADVERTISE")),
		ClusterPeerBind:         strings.TrimSpace(os.Getenv("FS_CLUSTER_PEER_BIND")),
		ClusterBootstrap:        envBool("FS_CLUSTER_BOOTSTRAP", false),
		ClusterPeers:            parseClusterPeers(os.Getenv("FS_CLUSTER_PEERS")),
		ClusterPeerTimeout:      time.Duration(envIntRange("FS_CLUSTER_PEER_TIMEOUT_MS", 5000, 100, 60000)) * time.Millisecond,
		ClusterRaftApplyTimeout: time.Duration(envIntRange("FS_CLUSTER_RAFT_APPLY_TIMEOUT_MS", 10000, 500, 60000)) * time.Millisecond,
		ClusterForwardTimeout:   time.Duration(envIntRange("FS_CLUSTER_FORWARD_TIMEOUT_SECONDS", 30, 1, 3600)) * time.Second,
		ClusterHealEnabled:      envBool("FS_CLUSTER_HEAL_ENABLED", true),
		ClusterHealInterval:     time.Duration(envIntRange("FS_CLUSTER_HEAL_INTERVAL_SECONDS", 300, 1, 86400)) * time.Second,
		ClusterHealStartupDelay: time.Duration(envIntRange("FS_CLUSTER_HEAL_STARTUP_DELAY_SECONDS", 10, 0, 3600)) * time.Second,
		ClusterHealWorkers:      envIntRange("FS_CLUSTER_HEAL_WORKERS", 2, 1, 32),
		ClusterHealRateLimit:    envIntRange("FS_CLUSTER_HEAL_RATE_LIMIT", 20, 0, 10000),
		ClusterHealVerify:       envBool("FS_CLUSTER_HEAL_VERIFY", false),
	}

	if config.LogFormat != "json" && config.LogFormat != "text" {
		config.LogFormat = "text"
	}

	return config

}

func gcIntervalFromEnv() time.Duration {
	if raw := strings.TrimSpace(os.Getenv("GC_INTERVAL_SECONDS")); raw != "" {
		if secs, err := strconv.Atoi(raw); err == nil && secs >= 1 && secs <= 86400 {
			return time.Duration(secs) * time.Second
		}
	}
	return time.Duration(envIntRange("GC_INTERVAL", 10, 1, 60)) * time.Minute
}

func envIntRange(key string, defaultValue, minValue, maxValue int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return defaultValue
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return defaultValue
	}
	if value < minValue || value > maxValue {
		return defaultValue
	}
	return value
}

func envInt64Range(key string, defaultValue, minValue, maxValue int64) int64 {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return defaultValue
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return defaultValue
	}
	if value < minValue || value > maxValue {
		return defaultValue
	}
	return value
}

func envBool(key string, defaultValue bool) bool {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return defaultValue
	}
	value, err := strconv.ParseBool(raw)
	if err != nil {
		return defaultValue
	}
	return value
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func sanitizeDataPath(raw string) string {
	cleaned := strings.TrimSpace(raw)
	if cleaned == "" {
		cleaned = "."
	}
	cleaned = filepath.Clean(cleaned)
	if abs, err := filepath.Abs(cleaned); err == nil {
		return abs
	}
	return cleaned
}

func parsePathList(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		trimmed := strings.TrimSpace(part)
		if trimmed == "" {
			continue
		}
		cleaned := filepath.Clean(trimmed)
		if abs, err := filepath.Abs(cleaned); err == nil {
			cleaned = abs
		}
		out = append(out, cleaned)
	}
	return out
}

func defaultStorageBackend(clusterEnabled bool) string {
	if clusterEnabled {
		return "erasure"
	}
	return "disk"
}

// ParseClusterPeers parses a comma-separated peer list of the form:
//
//	id=http://host:port@raft_host:port[@http://peer_host:port]
//
// Each entry binds a Raft server ID to its S3/admin HTTP base URL, its Raft
// TCP address, and an optional separate peer-shard HTTP base URL.
func ParseClusterPeers(raw string) ([]ClusterPeer, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	entries := strings.Split(trimmed, ",")
	peers := make([]ClusterPeer, 0, len(entries))
	for _, entry := range entries {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		id, rest, ok := strings.Cut(entry, "=")
		id = strings.TrimSpace(id)
		rest = strings.TrimSpace(rest)
		if !ok || id == "" || rest == "" {
			return nil, fmt.Errorf("invalid cluster peer entry %q (expected id=http_url@raft_addr[@peer_url])", entry)
		}
		parts := strings.Split(rest, "@")
		if len(parts) < 2 || len(parts) > 3 {
			return nil, fmt.Errorf("invalid cluster peer %q (expected id=http_url@raft_addr[@peer_url])", entry)
		}
		peer := ClusterPeer{
			ID:       id,
			HTTPAddr: strings.TrimRight(strings.TrimSpace(parts[0]), "/"),
			RaftAddr: strings.TrimSpace(parts[1]),
		}
		if len(parts) == 3 {
			peer.PeerAddr = strings.TrimRight(strings.TrimSpace(parts[2]), "/")
		}
		peers = append(peers, peer)
	}
	return peers, nil
}

func parseClusterPeers(raw string) []ClusterPeer {
	peers, err := ParseClusterPeers(raw)
	if err != nil {
		// Preserve raw invalid state so ValidateCluster reports the parse error
		// instead of silently dropping entries.
		return []ClusterPeer{{ID: "", HTTPAddr: raw}}
	}
	return peers
}

// ValidateCluster validates cluster mode configuration. It is a no-op when
// ClusterEnabled is false.
func (c *Config) ValidateCluster() error {
	if !c.ClusterEnabled {
		return nil
	}
	if strings.TrimSpace(c.ClusterNodeID) == "" {
		return errors.New("FS_CLUSTER_NODE_ID is required when FS_CLUSTER_ENABLED=true")
	}
	if strings.TrimSpace(c.ClusterSecret) == "" {
		return errors.New("FS_CLUSTER_SECRET is required when FS_CLUSTER_ENABLED=true")
	}
	if strings.TrimSpace(c.ClusterRaftBind) == "" {
		return errors.New("FS_CLUSTER_RAFT_BIND is required when FS_CLUSTER_ENABLED=true")
	}
	if _, _, err := net.SplitHostPort(c.ClusterRaftBind); err != nil {
		return fmt.Errorf("invalid FS_CLUSTER_RAFT_BIND %q: %w", c.ClusterRaftBind, err)
	}
	if c.ClusterRaftAdvertise != "" {
		if _, _, err := net.SplitHostPort(c.ClusterRaftAdvertise); err != nil {
			return fmt.Errorf("invalid FS_CLUSTER_RAFT_ADVERTISE %q: %w", c.ClusterRaftAdvertise, err)
		}
	}
	if c.ClusterPeerBind != "" {
		if _, _, err := net.SplitHostPort(c.ClusterPeerBind); err != nil {
			return fmt.Errorf("invalid FS_CLUSTER_PEER_BIND %q: %w", c.ClusterPeerBind, err)
		}
	}
	if c.StorageBackend != "" && c.StorageBackend != "erasure" {
		return fmt.Errorf("cluster mode requires erasure storage backend, got %q", c.StorageBackend)
	}
	if len(c.ClusterPeers) == 0 {
		return errors.New("FS_CLUSTER_PEERS is required when FS_CLUSTER_ENABLED=true")
	}

	seenIDs := make(map[string]struct{}, len(c.ClusterPeers))
	foundSelf := false
	for _, peer := range c.ClusterPeers {
		if peer.ID == "" {
			return fmt.Errorf("invalid FS_CLUSTER_PEERS entry: %q", peer.HTTPAddr)
		}
		if _, dup := seenIDs[peer.ID]; dup {
			return fmt.Errorf("duplicate cluster peer ID %q", peer.ID)
		}
		seenIDs[peer.ID] = struct{}{}
		if err := validateHTTPBaseURL(peer.HTTPAddr); err != nil {
			return fmt.Errorf("cluster peer %q invalid HTTP address: %w", peer.ID, err)
		}
		if _, _, err := net.SplitHostPort(peer.RaftAddr); err != nil {
			return fmt.Errorf("cluster peer %q invalid Raft address %q: %w", peer.ID, peer.RaftAddr, err)
		}
		if peer.PeerAddr != "" {
			if err := validateHTTPBaseURL(peer.PeerAddr); err != nil {
				return fmt.Errorf("cluster peer %q invalid peer shard URL: %w", peer.ID, err)
			}
		}
		if peer.ID == c.ClusterNodeID {
			foundSelf = true
			if c.ClusterPeerBind != "" && peer.PeerAddr == "" {
				return fmt.Errorf("FS_CLUSTER_PEER_BIND requires an explicit peer shard URL (@peer_url) for node %q in FS_CLUSTER_PEERS", c.ClusterNodeID)
			}
		}
	}
	if !foundSelf {
		return fmt.Errorf("FS_CLUSTER_NODE_ID %q must appear in FS_CLUSTER_PEERS", c.ClusterNodeID)
	}

	totalShards := c.ErasureDataShards + c.ErasureParityShards
	if len(c.ClusterPeers) != totalShards {
		return fmt.Errorf("cluster peer count (%d) must equal FS_ERASURE_DATA_SHARDS + FS_ERASURE_PARITY_SHARDS (%d+%d=%d)",
			len(c.ClusterPeers), c.ErasureDataShards, c.ErasureParityShards, totalShards)
	}
	return nil
}

func validateHTTPBaseURL(raw string) error {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return fmt.Errorf("invalid HTTP base URL %q", raw)
	}
	return nil
}
