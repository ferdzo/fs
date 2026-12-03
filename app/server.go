package app

import (
	"context"
	"errors"
	"fmt"
	"fs/api"
	"fs/auth"
	"fs/cluster/healer"
	"fs/cluster/raftmeta"
	"fs/logging"
	"fs/metadata"
	"fs/service"
	"fs/storage"
	"fs/utils"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

func RunServer(ctx context.Context) error {
	return RunServerWithConfig(ctx, utils.NewConfig())
}

// RunServerWithConfig boots an fs server using the provided configuration.
// It is exported so integration tests can start multiple nodes in-process.
func RunServerWithConfig(ctx context.Context, config *utils.Config) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if config == nil {
		config = utils.NewConfig()
	}

	logConfig := logging.ConfigFromValues(config.LogLevel, config.LogFormat, config.AuditLog)
	authConfig := auth.ConfigFromValues(
		config.AuthEnabled,
		config.AuthRegion,
		config.AuthSkew,
		config.AuthMaxPresign,
		config.AuthMasterKey,
		config.AuthBootstrapAccessKey,
		config.AuthBootstrapSecretKey,
		config.AuthBootstrapPolicy,
		config.AuthFailureLimitPerMin,
	)
	logger := logging.NewLogger(logConfig)
	logger.Info("boot",
		"log_level", logConfig.LevelName,
		"log_format", logConfig.Format,
		"audit_log", logConfig.Audit,
		"data_path", config.DataPath,
		"gc_interval_seconds", int(config.GcInterval/time.Second),
		"gc_grace_seconds", int(config.GcGrace/time.Second),
		"multipart_retention_hours", int(config.MultipartCleanupRetention/time.Hour),
		"max_object_upload_bytes", config.MaxObjectUploadBytes,
		"auth_enabled", authConfig.Enabled,
		"auth_region", authConfig.Region,
		"admin_api_enabled", config.AdminAPIEnabled,
		"metrics_address", config.MetricsAddress,
		"metrics_port", config.MetricsPort,
		"storage_backend", config.StorageBackend,
		"cluster_enabled", config.ClusterEnabled,
		"cluster_node_id", config.ClusterNodeID,
	)

	if err := config.ValidateCluster(); err != nil {
		logger.Error("invalid_cluster_config", "error", err)
		return err
	}

	if err := os.MkdirAll(config.DataPath, 0o755); err != nil {
		logger.Error("failed_to_prepare_data_path", "path", config.DataPath, "error", err)
		return err
	}

	var (
		metaStore    service.MetadataStore
		authStore    auth.Store
		raftStore    *raftmeta.RaftMetadataStore
		erasureStore *storage.ErasureStore
		localSlot    int
		blobHandler  service.ChunkStore
		peerHandler  http.Handler
		err          error
	)

	if config.ClusterEnabled {
		raftPeers := make([]raftmeta.PeerConfig, 0, len(config.ClusterPeers))
		for _, p := range config.ClusterPeers {
			raftPeers = append(raftPeers, raftmeta.PeerConfig{
				ID:      p.ID,
				Address: p.RaftAddr,
			})
		}
		raftStore, err = raftmeta.NewRaftMetadataStore(raftmeta.Config{
			NodeID:        config.ClusterNodeID,
			BindAddr:      config.ClusterRaftBind,
			AdvertiseAddr: config.ClusterRaftAdvertise,
			DataDir:       filepath.Join(config.DataPath, "raft"),
			Bootstrap:     config.ClusterBootstrap,
			Peers:         raftPeers,
			ApplyTimeout:  config.ClusterRaftApplyTimeout,
			LogLevel:      strings.ToUpper(strings.TrimSpace(config.LogLevel)),
		})
		if err != nil {
			logger.Error("failed_to_initialize_raft_metadata_store", "error", err)
			return err
		}
		metaStore = raftStore
		authStore = raftStore

		erasureStore, peerHandler, localSlot, err = buildClusterStorage(config)
		if err != nil {
			_ = raftStore.Close()
			logger.Error("failed_to_initialize_cluster_storage", "error", err)
			return err
		}
		blobHandler = erasureStore
	} else {
		dbPath := filepath.Join(config.DataPath, "metadata.db")
		metadataHandler, err := metadata.NewMetadataHandler(dbPath)
		if err != nil {
			logger.Error("failed_to_initialize_metadata_handler", "error", err)
			return err
		}
		metaStore = metadataHandler
		authStore = metadataHandler

		blobHandler, err = buildStandaloneStorage(config, logger)
		if err != nil {
			_ = metadataHandler.Close()
			logger.Error("failed_to_initialize_blob_store", "backend", config.StorageBackend, "error", err)
			return err
		}
	}

	objectService := service.NewObjectService(metaStore, blobHandler, config.MultipartCleanupRetention, config.MaxObjectUploadBytes)
	objectService.SetGCGrace(config.GcGrace)
	authService, err := auth.NewService(authConfig, authStore)
	if err != nil {
		_ = metaStore.Close()
		logger.Error("failed_to_initialize_auth_service", "error", err)
		return err
	}
	if !config.ClusterEnabled {
		if err := authService.EnsureBootstrap(); err != nil {
			_ = metaStore.Close()
			logger.Error("failed_to_ensure_bootstrap_auth_identity", "error", err)
			return err
		}
	}

	handler := api.NewHandler(objectService, logger, logConfig, authService, config.AdminAPIEnabled,
		time.Duration(config.BodyReadTimeoutSeconds)*time.Second)

	if raftStore != nil {
		handler.SetHealthCheck(func() error {
			return raftStore.FaultErr()
		})
		peerHTTPURLs := make(map[string]string, len(config.ClusterPeers))
		for _, peer := range config.ClusterPeers {
			peerHTTPURLs[peer.ID] = peer.HTTPAddr
		}
		forwarder, err := api.NewLeaderForwarder(raftStore, peerHTTPURLs, api.LeaderForwarderOptions{
			ClusterSecret:         config.ClusterSecret,
			ResponseHeaderTimeout: config.ClusterForwardTimeout,
			Logger:                logger,
		})
		if err != nil {
			_ = metaStore.Close()
			logger.Error("failed_to_initialize_leader_forwarder", "error", err)
			return err
		}
		handler.SetLeaderForwarder(forwarder)
		handler.SetClusterStatusProvider(buildClusterStatusProvider(raftStore, config))

		nodeHealer, err := healer.New(raftStore, erasureStore, healer.Config{
			LocalSlot:       localSlot,
			Interval:        config.ClusterHealInterval,
			StartupDelay:    config.ClusterHealStartupDelay,
			Workers:         config.ClusterHealWorkers,
			RateLimitPerSec: float64(config.ClusterHealRateLimit),
			VerifyLocal:     config.ClusterHealVerify,
			Logger:          logger,
		})
		if err != nil {
			_ = metaStore.Close()
			logger.Error("failed_to_initialize_cluster_healer", "error", err)
			return err
		}
		handler.SetClusterHealer(nodeHealer.RunClusterHeal)
		if config.ClusterHealEnabled {
			go nodeHealer.Run(ctx)
		}
	}

	var peerSrv *http.Server
	if peerHandler != nil {
		if config.ClusterPeerBind != "" {
			peerSrv, err = startPeerServer(ctx, config.ClusterPeerBind, peerHandler, logger)
			if err != nil {
				_ = metaStore.Close()
				logger.Error("failed_to_start_peer_server", "address", config.ClusterPeerBind, "error", err)
				return err
			}
			defer func() {
				shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_ = peerSrv.Shutdown(shutdownCtx)
			}()
		} else {
			handler.SetPeerHandler(peerHandler)
		}
	}

	var metricsSrv *api.MetricsServer
	if config.MetricsPort > 0 {
		metricsAddr := net.JoinHostPort(config.MetricsAddress, strconv.Itoa(config.MetricsPort))
		metricsSrv, err = api.StartMetricsServer(ctx, metricsAddr, logger)
		if err != nil {
			_ = metaStore.Close()
			logger.Error("failed_to_start_metrics_server", "address", metricsAddr, "error", err)
			return err
		}
		defer func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = metricsSrv.Shutdown(shutdownCtx)
		}()
	}

	if raftStore != nil && authConfig.Enabled && authConfig.BootstrapAccessKey != "" {
		go ensureClusterAuthBootstrap(ctx, raftStore, authService, logger)
	}

	addr := net.JoinHostPort(config.Address, strconv.Itoa(config.Port))
	if config.GcEnabled {
		if config.ClusterEnabled {
			logger.Warn("cluster_gc_disabled", "reason", "term-fenced cluster GC is not yet enabled")
		} else {
			go objectService.RunGC(ctx, config.GcInterval)
		}
	}

	if err := handler.Start(ctx, addr); err != nil {
		logger.Error("server_stopped_with_error", "error", err)
		return err
	}
	return nil
}

func buildStandaloneStorage(config *utils.Config, logger *slog.Logger) (service.ChunkStore, error) {
	switch strings.ToLower(strings.TrimSpace(config.StorageBackend)) {
	case "", "disk":
		return storage.NewBlobStore(config.DataPath, config.ChunkSize)
	case "erasure":
		logger.Info("erasure_storage_config",
			"data_shards", config.ErasureDataShards,
			"parity_shards", config.ErasureParityShards,
			"paths_count", len(config.ErasurePaths),
			"auto_heal", config.ErasureAutoHeal,
			"strict_write", config.ErasureStrictWrite,
		)
		return storage.NewErasureStore(storage.ErasureConfig{
			Paths:        config.ErasurePaths,
			DataShards:   config.ErasureDataShards,
			ParityShards: config.ErasureParityShards,
			ChunkSize:    config.ChunkSize,
			AutoHeal:     config.ErasureAutoHeal,
			StrictWrite:  config.ErasureStrictWrite,
		})
	default:
		return nil, fmt.Errorf("unsupported FS_STORAGE_BACKEND %q (expected disk or erasure)", config.StorageBackend)
	}
}

func buildClusterStorage(config *utils.Config) (*storage.ErasureStore, http.Handler, int, error) {
	localShardDir := filepath.Join(config.DataPath, "shards")
	if len(config.ErasurePaths) > 0 {
		localShardDir = config.ErasurePaths[0]
	}
	localTarget, err := storage.NewLocalShardTarget(localShardDir)
	if err != nil {
		return nil, nil, -1, fmt.Errorf("init local shard target: %w", err)
	}
	peerHandler, err := storage.NewPeerShardHandler(localTarget, storage.PeerServerOptions{
		ClusterSecret: config.ClusterSecret,
	})
	if err != nil {
		return nil, nil, -1, fmt.Errorf("init peer shard handler: %w", err)
	}

	targets := make([]storage.ShardTarget, len(config.ClusterPeers))
	localSlot := -1
	for i, peer := range config.ClusterPeers {
		if peer.ID == config.ClusterNodeID {
			targets[i] = localTarget
			localSlot = i
			continue
		}
		remote, err := storage.NewHTTPPeerTarget(peer.EffectivePeerAddr(), storage.PeerClientOptions{
			ClusterSecret: config.ClusterSecret,
			Timeout:       config.ClusterPeerTimeout,
		})
		if err != nil {
			return nil, nil, -1, fmt.Errorf("init peer shard target %q: %w", peer.ID, err)
		}
		targets[i] = remote
	}

	store, err := storage.NewErasureStore(storage.ErasureConfig{
		Targets:              targets,
		DataShards:           config.ErasureDataShards,
		ParityShards:         config.ErasureParityShards,
		ChunkSize:            config.ChunkSize,
		AutoHeal:             config.ErasureAutoHeal,
		StrictWrite:          config.ErasureStrictWrite,
		RequestTimeout:       config.ClusterPeerTimeout,
		AllowDegradedStartup: true,
	})
	if err != nil {
		return nil, nil, -1, err
	}
	return store, peerHandler, localSlot, nil
}

func startPeerServer(ctx context.Context, addr string, peerHandler http.Handler, logger *slog.Logger) (*http.Server, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	srv := &http.Server{
		Addr:              addr,
		Handler:           peerHandler,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}
	utils.Go("peer-http-serve", func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("peer_server_error", "address", addr, "error", err)
		}
	})
	logger.Info("peer_server_started", "address", addr)
	return srv, nil
}

func buildClusterStatusProvider(raftStore *raftmeta.RaftMetadataStore, config *utils.Config) func() api.ClusterStatusResponse {
	peerMeta := make(map[string]utils.ClusterPeer, len(config.ClusterPeers))
	for _, p := range config.ClusterPeers {
		peerMeta[p.ID] = p
	}
	return func() api.ClusterStatusResponse {
		leaderID, leaderAddr := raftStore.LeaderInfo()
		resp := api.ClusterStatusResponse{
			Enabled:         true,
			Scope:           "leader",
			NodeID:          raftStore.NodeID(),
			State:           raftStore.State(),
			IsLeader:        raftStore.IsLeader(),
			LeaderID:        leaderID,
			LeaderAddr:      leaderAddr,
			CommitIndex:     raftStore.CommitIndex(),
			AppliedIndex:    raftStore.AppliedIndex(),
			FSMAppliedIndex: raftStore.FSMAppliedIndex(),
			DataShards:      config.ErasureDataShards,
			ParityShards:    config.ErasureParityShards,
		}
		if err := raftStore.FaultErr(); err != nil {
			resp.Fault = err.Error()
		}
		if raftPeers, err := raftStore.Peers(); err == nil {
			resp.Peers = make([]api.ClusterPeerStatus, 0, len(raftPeers))
			for _, rp := range raftPeers {
				ps := api.ClusterPeerStatus{
					ID:       rp.ID,
					RaftAddr: rp.Address,
					IsSelf:   rp.ID == raftStore.NodeID(),
					IsLeader: rp.ID == leaderID,
				}
				if cfgPeer, ok := peerMeta[rp.ID]; ok {
					ps.HTTPAddr = cfgPeer.HTTPAddr
					ps.PeerAddr = cfgPeer.EffectivePeerAddr()
				}
				resp.Peers = append(resp.Peers, ps)
			}
		}
		return resp
	}
}

func ensureClusterAuthBootstrap(ctx context.Context, raftStore *raftmeta.RaftMetadataStore, authService *auth.Service, logger *slog.Logger) {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if raftStore.FaultErr() != nil {
				return
			}
			if !raftStore.IsLeader() {
				continue
			}
			err := authService.EnsureBootstrap()
			if err == nil {
				logger.Info("cluster_auth_bootstrap_ensured")
				return
			}
			if errors.Is(err, raftmeta.ErrNotLeader) {
				continue
			}
			logger.Error("cluster_auth_bootstrap_failed", "error", err)
			return
		}
	}
}
