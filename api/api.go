package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/xml"
	"errors"
	"fmt"
	"fs/auth"
	"fs/cluster/raftmeta"
	"fs/logging"
	"fs/metadata"
	"fs/metrics"
	"fs/models"
	"fs/service"
	"fs/utils"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
)

type Handler struct {
	router    *chi.Mux
	svc       *service.ObjectService
	logger    *slog.Logger
	logConfig logging.Config
	authSvc   *auth.Service
	adminAPI  bool

	bodyReadTimeout time.Duration
	peerHandler     http.Handler
	healthCheck     func() error
	leaderForwarder *LeaderForwarder
	clusterStatus   func() ClusterStatusResponse
	clusterHeal     ClusterHealRunner
}

const (
	maxXMLBodyBytes         int64 = 1 << 20
	maxDeleteObjects              = 1000
	maxObjectKeyBytes             = 1024
	maxAWSChunkedLineBytes        = 8 << 10
	maxAWSChunkedTrailers         = 32
	serverReadHeaderTimeout       = 5 * time.Second
	// serverReadTimeout and serverWriteTimeout are disabled on purpose: both
	// cover the full request/response lifetime including streaming bodies, so a
	// finite value truncates large uploads and downloads mid-flight. Read and
	// idle liveness are still enforced by serverReadHeaderTimeout (header
	// phase) and serverIdleTimeout (between keepalive requests), and concurrent
	// load is bounded by serverMaxConnections.
	serverReadTimeout    = 0
	serverWriteTimeout   = 0
	serverIdleTimeout    = 120 * time.Second
	serverMaxHeaderBytes = 1 << 20
	serverMaxConnections = 1024
)

func NewHandler(svc *service.ObjectService, logger *slog.Logger, logConfig logging.Config, authSvc *auth.Service, adminAPI bool, bodyReadTimeout ...time.Duration) *Handler {
	timeout := time.Minute
	if len(bodyReadTimeout) > 0 && bodyReadTimeout[0] >= 0 {
		timeout = bodyReadTimeout[0]
	}
	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(s3Recoverer)
	if logger == nil {
		logger = slog.Default()
	}

	h := &Handler{
		router:    r,
		svc:       svc,
		logger:    logger,
		logConfig: logConfig,
		authSvc:   authSvc,
		adminAPI:  adminAPI,

		bodyReadTimeout: timeout,
	}
	return h
}

// SetPeerHandler mounts an internal peer shard RPC handler (/_peer/v1/*) on
// the server's HTTP listener outside S3 auth/XML middleware.
func (h *Handler) SetPeerHandler(peerHandler http.Handler) {
	h.peerHandler = peerHandler
}

// SetHealthCheck overrides the default /healthz probe (used in cluster mode so
// healthy Raft followers report 200 without requiring Raft leadership).
func (h *Handler) SetHealthCheck(fn func() error) {
	h.healthCheck = fn
}

// SetLeaderForwarder enables transparent HTTP forwarding from Raft followers
// to the current Raft leader.
func (h *Handler) SetLeaderForwarder(forwarder *LeaderForwarder) {
	h.leaderForwarder = forwarder
}

// SetClusterStatusProvider supplies live cluster status for
// GET /_admin/v1/cluster/status.
func (h *Handler) SetClusterStatusProvider(fn func() ClusterStatusResponse) {
	h.clusterStatus = fn
}

// SetClusterHealer wires POST /_admin/v1/cluster/heal for on-demand cluster
// shard healing.
func (h *Handler) SetClusterHealer(fn ClusterHealRunner) {
	h.clusterHeal = fn
}

// s3Recoverer converts handler panics into S3-style XML InternalError
// responses; plain-text 500s break AWS SDK error parsing.
func s3Recoverer(next http.Handler) http.Handler {
	fn := func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil && rec != http.ErrAbortHandler {
				slog.Error("panic_recovered",
					"panic", fmt.Sprintf("%v", rec),
					"method", r.Method,
					"path", r.URL.Path,
					"request_id", middleware.GetReqID(r.Context()),
				)
				writeS3Error(w, r, s3ErrInternal, r.URL.Path)
			}
		}()
		next.ServeHTTP(w, r)
	}
	return http.HandlerFunc(fn)
}

func (h *Handler) setupRoutes() {
	h.router.Use(bodyReadTimeoutMiddleware(h.bodyReadTimeout))
	if h.leaderForwarder != nil {
		h.router.Use(h.leaderForwarder.RestoreClientIPMiddleware)
	}
	h.router.Use(logging.HTTPMiddleware(h.logger, h.logConfig))
	if h.leaderForwarder != nil {
		h.router.Use(h.leaderForwarder.Middleware)
	}
	h.router.Use(auth.Middleware(h.authSvc, h.logger, h.logConfig.Audit, writeMappedS3Error))

	h.router.Get("/healthz", h.handleHealth)
	h.router.Head("/healthz", h.handleHealth)
	h.router.Get("/", h.handleGetBuckets)
	if h.adminAPI {
		h.registerAdminRoutes()
	}

	h.router.Get("/{bucket}/", h.handleGetBucket)
	h.router.Get("/{bucket}", h.handleGetBucket)
	h.router.Put("/{bucket}", h.handlePutBucket)
	h.router.Put("/{bucket}/", h.handlePutBucket)
	h.router.Post("/{bucket}", h.handlePostBucket)
	h.router.Post("/{bucket}/", h.handlePostBucket)
	h.router.Delete("/{bucket}", h.handleDeleteBucket)
	h.router.Delete("/{bucket}/", h.handleDeleteBucket)
	h.router.Head("/{bucket}", h.handleHeadBucket)
	h.router.Head("/{bucket}/", h.handleHeadBucket)

	h.router.Get("/{bucket}/*", h.handleGetObject)
	h.router.Put("/{bucket}/*", h.handlePutObject)
	h.router.Post("/{bucket}/*", h.handlePostObject)
	h.router.Head("/{bucket}/*", h.handleHeadObject)
	h.router.Delete("/{bucket}/*", h.handleDeleteObject)
}

func (h *Handler) handleHealth(w http.ResponseWriter, r *http.Request) {
	var err error
	if h.healthCheck != nil {
		err = h.healthCheck()
	} else {
		_, err = h.svc.ListBuckets()
	}
	if err != nil {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusServiceUnavailable)
		if r.Method != http.MethodHead {
			_, _ = w.Write([]byte("unhealthy"))
		}
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write([]byte("ok"))
	}
}

func validateObjectKey(key string) *s3APIError {
	if key == "" {
		err := s3ErrInvalidObjectKey
		return &err
	}
	// NUL is the separator used by the key-ordered multipart upload index, so
	// accepting it would make index entries ambiguous to parse.
	if strings.IndexByte(key, 0) >= 0 {
		err := s3ErrInvalidArgument
		return &err
	}
	if len(key) > maxObjectKeyBytes {
		err := s3ErrKeyTooLong
		return &err
	}
	return nil
}

func objectKeyFromRequest(r *http.Request) (string, *s3APIError) {
	rawKey := rawObjectKeyFromRequest(r)
	key, err := normalizeObjectKey(rawKey)
	if err != nil {
		apiErr := s3ErrInvalidArgument
		return "", &apiErr
	}
	if apiErr := validateObjectKey(key); apiErr != nil {
		return "", apiErr
	}
	return key, nil
}

func rawObjectKeyFromRequest(r *http.Request) string {
	if r == nil || r.URL == nil {
		return ""
	}
	bucket := chi.URLParam(r, "bucket")
	if bucket == "" {
		return chi.URLParam(r, "*")
	}
	escapedPath := r.URL.EscapedPath()
	prefix := "/" + bucket + "/"
	if strings.HasPrefix(escapedPath, prefix) {
		return strings.TrimPrefix(escapedPath, prefix)
	}
	return chi.URLParam(r, "*")
}

func normalizeObjectKey(raw string) (string, error) {
	if raw == "" {
		return "", nil
	}
	return url.PathUnescape(raw)
}

func parseCopySource(raw string) (string, string, string, error) {
	raw = strings.TrimSpace(raw)
	raw = strings.TrimPrefix(raw, "/")
	versionID := ""
	if idx := strings.IndexByte(raw, '?'); idx >= 0 {
		query, err := url.ParseQuery(raw[idx+1:])
		if err != nil {
			return "", "", "", errors.New("invalid copy source")
		}
		versionID = strings.TrimSpace(query.Get("versionId"))
		raw = raw[:idx]
	}
	bucket, rawKey, found := strings.Cut(raw, "/")
	if !found || strings.TrimSpace(bucket) == "" || rawKey == "" {
		return "", "", "", errors.New("invalid copy source")
	}
	key, err := normalizeObjectKey(rawKey)
	if err != nil {
		return "", "", "", err
	}
	if apiErr := validateObjectKey(key); apiErr != nil {
		return "", "", "", errors.New(apiErr.Code)
	}
	return bucket, key, versionID, nil
}

func (h *Handler) authorizeCopySource(r *http.Request, bucket, key, versionID string) error {
	action := auth.ActionGetObject
	if strings.TrimSpace(versionID) != "" {
		action = auth.ActionGetObjectVersion
	}
	return h.authorizeObjectAction(r, action, bucket, key)
}

func (h *Handler) authorizeObjectAction(r *http.Request, action auth.Action, bucket, key string) error {
	if h.authSvc == nil || !h.authSvc.Config().Enabled {
		return nil
	}

	authCtx, ok := auth.GetRequestContext(r.Context())
	if !ok || !authCtx.Authenticated {
		return auth.ErrAccessDenied
	}

	return h.authSvc.Authorize(authCtx.AccessKeyID, auth.RequestTarget{
		Action: action,
		Bucket: bucket,
		Key:    key,
	})
}

// authorizeObjectActions authorizes the same action against a bucket for many
// keys. It resolves the caller once and lets the auth service evaluate every
// key against a single policy read, instead of repeating the per-key lookup.
func (h *Handler) authorizeObjectActions(r *http.Request, action auth.Action, bucket string, keys []string) []error {
	errs := make([]error, len(keys))
	if h.authSvc == nil || !h.authSvc.Config().Enabled {
		return errs
	}

	authCtx, ok := auth.GetRequestContext(r.Context())
	if !ok || !authCtx.Authenticated {
		for i := range errs {
			errs[i] = auth.ErrAccessDenied
		}
		return errs
	}

	return h.authSvc.AuthorizeBatch(authCtx.AccessKeyID, action, bucket, keys)
}

func (h *Handler) handleGetObject(w http.ResponseWriter, r *http.Request) {
	bucket := chi.URLParam(r, "bucket")
	key, apiErr := objectKeyFromRequest(r)
	if apiErr != nil {
		writeS3Error(w, r, *apiErr, r.URL.Path)
		return
	}

	if uploadID := r.URL.Query().Get("uploadId"); uploadID != "" {
		h.handleListMultipartParts(w, r, bucket, key, uploadID)
		return
	}

	versionID := versionIDFromRequest(r)

	partNum, hasPartNumber, partErr := parsePartNumberQuery(r)
	if partErr != nil {
		writeS3Error(w, r, *partErr, r.URL.Path)
		return
	}

	rangeHeader := strings.TrimSpace(r.Header.Get("Range"))
	if hasPartNumber {
		if rangeHeader != "" {
			writeS3Error(w, r, s3ErrInvalidArgument, r.URL.Path)
			return
		}
		h.handleGetObjectPart(w, r, bucket, key, versionID, partNum)
		return
	}
	if rangeHeader != "" {
		// Resolve and validate the range before opening the object stream so a
		// suffix or mid-object range never reads the prefix, and an invalid
		// range is rejected with 416 without touching the blob store.
		h.handleGetObjectRange(w, r, bucket, key, versionID, rangeHeader)
		return
	}

	stream, manifest, err := h.svc.GetObjectVersion(bucket, key, versionID)
	if err != nil {
		if errors.Is(err, service.ErrDeleteMarker) {
			h.writeDeleteMarkerResponse(w, r, bucket, key, versionID, versionID != "")
			return
		}
		writeMappedS3Error(w, r, err)
		return
	}
	defer stream.Close()

	setObjectVersionHeaders(w, manifest)
	w.Header().Set("Content-Type", manifest.ContentType)
	w.Header().Set("Content-Length", strconv.FormatInt(manifest.Size, 10))
	w.Header().Set("ETag", `"`+manifest.ETag+`"`)
	w.Header().Set("Last-Modified", time.Unix(manifest.CreatedAt, 0).UTC().Format(http.TimeFormat))
	w.Header().Set("Accept-Ranges", "bytes")
	w.WriteHeader(http.StatusOK)
	if _, err = io.Copy(w, stream); err != nil && !errors.Is(err, context.Canceled) {
		h.logger.Warn("get_object_stream_failed",
			"bucket", bucket,
			"key", key,
			"etag", manifest.ETag,
			"error", err,
		)
	}
}

// handleGetObjectRange serves a single-range GET. It validates the Range header
// against the object size first, then reads only the chunks that cover the
// requested interval.
func (h *Handler) handleGetObjectRange(w http.ResponseWriter, r *http.Request, bucket, key, versionID, rangeHeader string) {
	head, err := h.svc.HeadObjectVersion(bucket, key, versionID)
	if err != nil {
		if errors.Is(err, service.ErrDeleteMarker) {
			h.writeDeleteMarkerResponse(w, r, bucket, key, versionID, versionID != "")
			return
		}
		writeMappedS3Error(w, r, err)
		return
	}

	start, end, err := parseSingleByteRange(rangeHeader, head.Size)
	if err != nil {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", head.Size))
		writeS3Error(w, r, s3ErrInvalidRange, r.URL.Path)
		return
	}
	length := end - start + 1

	stream, manifest, err := h.svc.GetObjectRangeVersion(bucket, key, versionID, start, length)
	if err != nil {
		if errors.Is(err, service.ErrDeleteMarker) {
			h.writeDeleteMarkerResponse(w, r, bucket, key, versionID, versionID != "")
			return
		}
		if errors.Is(err, service.ErrInvalidRange) {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", head.Size))
			writeS3Error(w, r, s3ErrInvalidRange, r.URL.Path)
			return
		}
		writeMappedS3Error(w, r, err)
		return
	}
	defer stream.Close()

	setObjectVersionHeaders(w, manifest)
	w.Header().Set("Content-Type", manifest.ContentType)
	w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, manifest.Size))
	w.Header().Set("ETag", `"`+manifest.ETag+`"`)
	w.Header().Set("Last-Modified", time.Unix(manifest.CreatedAt, 0).UTC().Format(http.TimeFormat))
	w.Header().Set("Accept-Ranges", "bytes")
	w.WriteHeader(http.StatusPartialContent)
	if _, err := io.CopyN(w, stream, length); err != nil && !errors.Is(err, context.Canceled) {
		h.logger.Warn("get_object_range_stream_failed",
			"bucket", bucket,
			"key", key,
			"error", err,
		)
	}
}

func parsePartNumberQuery(r *http.Request) (int, bool, *s3APIError) {
	if !r.URL.Query().Has("partNumber") {
		return 0, false, nil
	}
	raw := strings.TrimSpace(r.URL.Query().Get("partNumber"))
	partNum, err := strconv.Atoi(raw)
	if err != nil || partNum < 1 || partNum > 10000 {
		return 0, true, &s3ErrInvalidArgument
	}
	return partNum, true, nil
}

func resolvePartRange(manifest *models.ObjectManifest, partNum int) (start, length int64, partsCount int, ok bool) {
	if manifest == nil {
		return 0, 0, 0, false
	}
	if len(manifest.PartSizes) > 0 {
		partsCount = len(manifest.PartSizes)
		if partNum < 1 || partNum > partsCount {
			return 0, 0, partsCount, false
		}
		for i := 0; i < partNum-1; i++ {
			start += manifest.PartSizes[i]
		}
		length = manifest.PartSizes[partNum-1]
		if start < 0 || length < 0 || start+length > manifest.Size {
			return 0, 0, partsCount, false
		}
		return start, length, partsCount, true
	}
	if partNum != 1 {
		return 0, 0, 0, false
	}
	return 0, manifest.Size, 0, true
}

func writeObjectPartHeaders(w http.ResponseWriter, manifest *models.ObjectManifest, start, length int64, partsCount int) int {
	if partsCount > 0 {
		w.Header().Set("x-amz-mp-parts-count", strconv.Itoa(partsCount))
	}
	w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
	if length > 0 {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, start+length-1, manifest.Size))
		return http.StatusPartialContent
	}
	return http.StatusOK
}

// handleGetObjectPart serves GET /{bucket}/{key}?partNumber=N by mapping the
// requested part onto its persisted byte interval.
func (h *Handler) handleGetObjectPart(w http.ResponseWriter, r *http.Request, bucket, key, versionID string, partNum int) {
	head, err := h.svc.HeadObjectVersion(bucket, key, versionID)
	if err != nil {
		if errors.Is(err, service.ErrDeleteMarker) {
			h.writeDeleteMarkerResponse(w, r, bucket, key, versionID, versionID != "")
			return
		}
		writeMappedS3Error(w, r, err)
		return
	}

	start, length, partsCount, ok := resolvePartRange(&head, partNum)
	if !ok {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", head.Size))
		writeS3Error(w, r, s3ErrInvalidRange, r.URL.Path)
		return
	}

	stream, manifest, err := h.svc.GetObjectRangeVersion(bucket, key, versionID, start, length)
	if err != nil {
		if errors.Is(err, service.ErrDeleteMarker) {
			h.writeDeleteMarkerResponse(w, r, bucket, key, versionID, versionID != "")
			return
		}
		if errors.Is(err, service.ErrInvalidRange) {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", head.Size))
			writeS3Error(w, r, s3ErrInvalidRange, r.URL.Path)
			return
		}
		writeMappedS3Error(w, r, err)
		return
	}
	defer stream.Close()

	setObjectVersionHeaders(w, manifest)
	w.Header().Set("Content-Type", manifest.ContentType)
	w.Header().Set("ETag", `"`+manifest.ETag+`"`)
	w.Header().Set("Last-Modified", time.Unix(manifest.CreatedAt, 0).UTC().Format(http.TimeFormat))
	w.Header().Set("Accept-Ranges", "bytes")
	status := writeObjectPartHeaders(w, manifest, start, length, partsCount)
	w.WriteHeader(status)
	if length > 0 {
		if _, err := io.CopyN(w, stream, length); err != nil && !errors.Is(err, context.Canceled) {
			h.logger.Warn("get_object_part_stream_failed",
				"bucket", bucket,
				"key", key,
				"part_number", partNum,
				"error", err,
			)
		}
	}
}

func (h *Handler) handlePostObject(w http.ResponseWriter, r *http.Request) {
	bucket := chi.URLParam(r, "bucket")
	key, apiErr := objectKeyFromRequest(r)
	if apiErr != nil {
		writeS3Error(w, r, *apiErr, r.URL.Path)
		return
	}
	defer r.Body.Close()

	if _, ok := r.URL.Query()["uploads"]; ok {
		if err := h.authorizeObjectAction(r, auth.ActionCreateMultipartUpload, bucket, key); err != nil {
			writeMappedS3Error(w, r, err)
			return
		}
		contentType := strings.TrimSpace(r.Header.Get("Content-Type"))
		upload, err := h.svc.CreateMultipartUpload(bucket, key, contentType)
		if err != nil {
			writeMappedS3Error(w, r, err)
			return
		}
		response := models.InitiateMultipartUploadResult{
			Xmlns:    "http://s3.amazonaws.com/doc/2006-03-01/",
			Bucket:   upload.Bucket,
			Key:      upload.Key,
			UploadID: upload.UploadID,
		}
		payload, err := xml.MarshalIndent(response, "", "    ")
		if err != nil {
			writeMappedS3Error(w, r, err)
			return
		}
		w.Header().Set("Content-Type", "application/xml; charset=utf-8")
		w.Header().Set("Content-Length", strconv.Itoa(len(xml.Header)+len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(xml.Header))
		_, _ = w.Write(payload)
		return
	}

	if uploadID := r.URL.Query().Get("uploadId"); uploadID != "" {
		if err := h.authorizeObjectAction(r, auth.ActionCompleteMultipart, bucket, key); err != nil {
			writeMappedS3Error(w, r, err)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxXMLBodyBytes)
		var req models.CompleteMultipartUploadRequest
		if err := decodeBoundedXMLBody(r.Body, &req); err != nil {
			writeBoundedXMLBodyError(w, r, err)
			return
		}
		metrics.Default.ObserveBatchSize(len(req.Parts))

		manifest, err := h.svc.CompleteMultipartUpload(bucket, key, uploadID, req.Parts)
		if err != nil {
			writeMappedS3Error(w, r, err)
			return
		}

		response := models.CompleteMultipartUploadResult{
			Xmlns:    "http://s3.amazonaws.com/doc/2006-03-01/",
			Bucket:   bucket,
			Key:      key,
			ETag:     `"` + manifest.ETag + `"`,
			Location: r.URL.Path,
		}
		payload, err := xml.MarshalIndent(response, "", "    ")
		if err != nil {
			writeMappedS3Error(w, r, err)
			return
		}

		setObjectVersionHeaders(w, manifest)
		w.Header().Set("Content-Type", "application/xml; charset=utf-8")
		w.Header().Set("Content-Length", strconv.Itoa(len(xml.Header)+len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(xml.Header))
		_, _ = w.Write(payload)
		return
	}

	writeS3Error(w, r, s3ErrNotImplemented, r.URL.Path)
}

// hasSignedStreamingPayload reports whether the request declares one of the
// supported SigV4 chunk-signature streaming modes.
func hasSignedStreamingPayload(r *http.Request) bool {
	mode := strings.ToUpper(strings.TrimSpace(r.Header.Get("x-amz-content-sha256")))
	return mode == "STREAMING-AWS4-HMAC-SHA256-PAYLOAD" ||
		mode == "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"
}

func (h *Handler) handlePutObject(w http.ResponseWriter, r *http.Request) {
	bucket := chi.URLParam(r, "bucket")
	key, apiErr := objectKeyFromRequest(r)
	if apiErr != nil {
		writeS3Error(w, r, *apiErr, r.URL.Path)
		return
	}
	defer r.Body.Close()

	uploadID := r.URL.Query().Get("uploadId")
	partNumberRaw := r.URL.Query().Get("partNumber")
	if uploadID != "" || partNumberRaw != "" {
		if uploadID == "" || partNumberRaw == "" {
			writeS3Error(w, r, s3ErrInvalidPart, r.URL.Path)
			return
		}
		if strings.TrimSpace(r.Header.Get("x-amz-copy-source")) != "" {
			writeS3Error(w, r, s3ErrNotImplemented, r.URL.Path)
			return
		}

		partNumber, err := strconv.Atoi(partNumberRaw)
		if err != nil {
			writeS3Error(w, r, s3ErrInvalidPart, r.URL.Path)
			return
		}
		if partNumber < 1 || partNumber > 10000 {
			writeS3Error(w, r, s3ErrInvalidPart, r.URL.Path)
			return
		}

		var decodeStream io.ReadCloser
		bodyReader := selectBodyReader(r, &decodeStream)
		if bodyReader == nil {
			writeS3Error(w, r, s3ErrInvalidArgument, r.URL.Path)
			return
		}
		if decodeStream != nil {
			defer decodeStream.Close()
		}

		verifiedReader, err := wrapChecksumVerifier(r, bodyReader)
		if err != nil {
			writeMappedS3Error(w, r, err)
			return
		}

		etag, err := h.svc.UploadPart(bucket, key, uploadID, partNumber, verifiedReader)
		if err != nil {
			writeMappedS3Error(w, r, err)
			return
		}
		w.Header().Set("ETag", `"`+etag+`"`)
		w.Header().Set("Content-Length", "0")
		w.WriteHeader(http.StatusOK)
		return
	}
	metrics.Default.ObserveBatchSize(1)

	ifNoneMatch := strings.TrimSpace(r.Header.Get("If-None-Match"))
	if ifNoneMatch != "" {
		manifest, err := h.svc.HeadObject(bucket, key)
		if err != nil {
			if !errors.Is(err, metadata.ErrObjectNotFound) && !errors.Is(err, service.ErrDeleteMarker) {
				writeMappedS3Error(w, r, err)
				return
			}
		} else if metadata.IfNoneMatchPreconditionFailed(ifNoneMatch, manifest.ETag) {
			writeS3Error(w, r, s3ErrPreconditionFailed, r.URL.Path)
			return
		}
	}

	if copySourceRaw := strings.TrimSpace(r.Header.Get("x-amz-copy-source")); copySourceRaw != "" {
		srcBucket, srcKey, srcVersionID, err := parseCopySource(copySourceRaw)
		if err != nil {
			writeS3Error(w, r, s3ErrInvalidArgument, r.URL.Path)
			return
		}
		if err := h.authorizeCopySource(r, srcBucket, srcKey, srcVersionID); err != nil {
			writeMappedS3Error(w, r, err)
			return
		}

		manifest, err := h.svc.CopyObjectVersionConditional(srcBucket, srcKey, srcVersionID, bucket, key, ifNoneMatch)
		if err != nil {
			if errors.Is(err, service.ErrDeleteMarker) {
				writeS3Error(w, r, s3ErrInvalidRequest, r.URL.Path)
				return
			}
			writeMappedS3Error(w, r, err)
			return
		}
		if srcVersionID == "" {
			if source, headErr := h.svc.HeadObjectVersion(srcBucket, srcKey, ""); headErr == nil {
				srcVersionID = source.VersionID
			}
		}

		response := models.CopyObjectResult{
			Xmlns:        "http://s3.amazonaws.com/doc/2006-03-01/",
			LastModified: time.Unix(manifest.CreatedAt, 0).UTC().Format("2006-01-02T15:04:05.000Z"),
			ETag:         `"` + manifest.ETag + `"`,
		}
		payload, err := xml.MarshalIndent(response, "", "    ")
		if err != nil {
			writeMappedS3Error(w, r, err)
			return
		}

		w.Header().Set("Content-Type", "application/xml; charset=utf-8")
		w.Header().Set("ETag", `"`+manifest.ETag+`"`)
		if srcVersionID != "" {
			w.Header().Set("x-amz-copy-source-version-id", srcVersionID)
		}
		setObjectVersionHeaders(w, manifest)
		w.Header().Set("Content-Length", strconv.Itoa(len(xml.Header)+len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(xml.Header))
		_, _ = w.Write(payload)
		return
	}

	contentType := r.Header.Get("Content-Type")
	if contentType == "" {
		contentType = "application/octet-stream"
	}

	var decodeStream io.ReadCloser
	bodyReader := selectBodyReader(r, &decodeStream)
	if bodyReader == nil {
		writeS3Error(w, r, s3ErrInvalidArgument, r.URL.Path)
		return
	}
	if decodeStream != nil {
		defer decodeStream.Close()
	}

	verifiedReader, err := wrapChecksumVerifier(r, bodyReader)
	if err != nil {
		writeMappedS3Error(w, r, err)
		return
	}

	manifest, err := h.svc.PutObjectConditional(bucket, key, contentType, ifNoneMatch, verifiedReader)

	if err != nil {
		writeMappedS3Error(w, r, err)
		return
	}

	setObjectVersionHeaders(w, manifest)
	w.Header().Set("ETag", `"`+manifest.ETag+`"`)
	w.Header().Set("Content-Length", "0")

	w.WriteHeader(http.StatusOK)
}

// listPartsResponse mirrors the S3 ListPartsResult shape. It lives in the API
// package because models.ListPartsResult predates pagination support.
type listPartsResponse struct {
	XMLName xml.Name `xml:"ListPartsResult"`
	Xmlns   string   `xml:"xmlns,attr"`

	Bucket   string `xml:"Bucket"`
	Key      string `xml:"Key"`
	UploadID string `xml:"UploadId"`

	PartNumberMarker     int  `xml:"PartNumberMarker"`
	NextPartNumberMarker int  `xml:"NextPartNumberMarker,omitempty"`
	MaxParts             int  `xml:"MaxParts"`
	IsTruncated          bool `xml:"IsTruncated"`

	Parts []models.PartItem `xml:"Part"`
}

func parseListPartsPage(r *http.Request) (int, int, *s3APIError) {
	partNumberMarker := 0
	if raw := strings.TrimSpace(r.URL.Query().Get("part-number-marker")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 0 {
			apiErr := s3ErrInvalidArgument
			return 0, 0, &apiErr
		}
		partNumberMarker = parsed
	}

	maxParts := 1000
	if raw := strings.TrimSpace(r.URL.Query().Get("max-parts")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 0 {
			apiErr := s3ErrInvalidArgument
			return 0, 0, &apiErr
		}
		if parsed > 1000 {
			parsed = 1000
		}
		maxParts = parsed
	}
	return partNumberMarker, maxParts, nil
}

func (h *Handler) handleListMultipartParts(w http.ResponseWriter, r *http.Request, bucket, key, uploadID string) {
	partNumberMarker, maxParts, apiErr := parseListPartsPage(r)
	if apiErr != nil {
		writeS3Error(w, r, *apiErr, r.URL.Path)
		return
	}

	parts, err := h.svc.ListMultipartParts(bucket, key, uploadID)
	if err != nil {
		writeMappedS3Error(w, r, err)
		return
	}

	// Parts arrive in ascending part-number order. Only parts strictly greater
	// than the marker are returned, then the page is capped at max-parts.
	filtered := make([]models.UploadedPart, 0, len(parts))
	for _, part := range parts {
		if part.PartNumber > partNumberMarker {
			filtered = append(filtered, part)
		}
	}

	truncated := false
	nextPartNumberMarker := 0
	if maxParts == 0 {
		// Consistent with max-keys=0 on ListObjects: an explicit zero page is
		// empty and not marked truncated because there is no marker to resume
		// from.
		filtered = nil
	} else if len(filtered) > maxParts {
		filtered = filtered[:maxParts]
		truncated = true
		nextPartNumberMarker = filtered[len(filtered)-1].PartNumber
	}

	response := listPartsResponse{
		Xmlns:                "http://s3.amazonaws.com/doc/2006-03-01/",
		Bucket:               bucket,
		Key:                  key,
		UploadID:             uploadID,
		PartNumberMarker:     partNumberMarker,
		NextPartNumberMarker: nextPartNumberMarker,
		MaxParts:             maxParts,
		IsTruncated:          truncated,
		Parts:                make([]models.PartItem, 0, len(filtered)),
	}
	for _, part := range filtered {
		response.Parts = append(response.Parts, models.PartItem{
			PartNumber:   part.PartNumber,
			LastModified: time.Unix(part.CreatedAt, 0).UTC().Format("2006-01-02T15:04:05.000Z"),
			ETag:         `"` + part.ETag + `"`,
			Size:         part.Size,
		})
	}

	payload, err := xml.MarshalIndent(response, "", "    ")
	if err != nil {
		writeMappedS3Error(w, r, err)
		return
	}

	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(xml.Header)+len(payload)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(xml.Header))
	_, _ = w.Write(payload)
}

// errTrailingXMLContent marks well-formed XML that is followed by data the XML
// grammar does not allow after the document element.
var errTrailingXMLContent = errors.New("trailing content after XML document")

// decodeBoundedXMLBody decodes exactly one XML document from body and then
// consumes the remainder of the stream, allowing only trailing XML whitespace,
// comments, and processing instructions.
//
// Draining to EOF is what lets a payload-hash-verifying body reach its
// integrity check before the caller performs any mutation: the verifier in
// auth only compares the SHA-256 when the underlying reader returns io.EOF,
// and encoding/xml stops reading at the close of the root element. body must
// already be bounded (for example by http.MaxBytesReader) so this drain cannot
// run unbounded.
func decodeBoundedXMLBody(body io.Reader, v any) error {
	decoder := xml.NewDecoder(body)
	if err := decoder.Decode(v); err != nil {
		return err
	}
	for {
		token, err := decoder.Token()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		switch value := token.(type) {
		case xml.CharData:
			if len(bytes.TrimSpace(value)) != 0 {
				return errTrailingXMLContent
			}
		case xml.Comment, xml.ProcInst:
			// Comments and processing instructions are legal in the
			// miscellaneous section after the document element.
		default:
			return errTrailingXMLContent
		}
	}
}

// writeBoundedXMLBodyError maps a decodeBoundedXMLBody failure onto the S3
// error the client should see. Auth integrity failures (payload-hash mismatch
// for a buffered body, or chunk/trailer/decoded-length mismatch while draining
// a signed stream) are routed through mapToS3Error rather than being reported
// as MalformedXML, because the XML itself may be perfectly well-formed.
func writeBoundedXMLBodyError(w http.ResponseWriter, r *http.Request, err error) {
	var maxErr *http.MaxBytesError
	switch {
	case errors.As(err, &maxErr):
		writeS3Error(w, r, s3ErrEntityTooLarge, r.URL.Path)
	case errors.Is(err, auth.ErrSignatureDoesNotMatch),
		errors.Is(err, auth.ErrChunkSignatureMismatch),
		errors.Is(err, auth.ErrDecodedContentLengthMismatch):
		writeMappedS3Error(w, r, err)
	default:
		writeS3Error(w, r, s3ErrMalformedXML, r.URL.Path)
	}
}

// selectBodyReader picks the decoded stream for a PUT: aws-chunked
// unsigned decoder or the raw body. Signed-stream bodies were already
// wrapped by the auth middleware.
func selectBodyReader(r *http.Request, decodeOut *io.ReadCloser) io.Reader {
	if hasUnsupportedAWSChunkedPayload(r) {
		return nil
	}
	if shouldDecodeAWSChunkedPayload(r) {
		ds := newAWSChunkedDecodingReaderWithTrailers(r.Body, declaredChecksumTrailers(r))
		*decodeOut = ds
		return ds
	}
	return r.Body
}

func shouldDecodeAWSChunkedPayload(r *http.Request) bool {
	signingMode := strings.ToLower(r.Header.Get("x-amz-content-sha256"))
	return strings.HasPrefix(signingMode, "streaming-unsigned-payload")
}

func hasUnsupportedAWSChunkedPayload(r *http.Request) bool {
	contentEncoding := strings.ToLower(r.Header.Get("Content-Encoding"))
	if !strings.Contains(contentEncoding, "aws-chunked") {
		return false
	}
	return !shouldDecodeAWSChunkedPayload(r) && !hasSignedStreamingPayload(r)
}

func newAWSChunkedDecodingReader(src io.Reader) io.ReadCloser {
	return newAWSChunkedDecodingReaderWithTrailers(src, nil)
}

func newAWSChunkedDecodingReaderWithTrailers(src io.Reader, declaredTrailers []string) io.ReadCloser {
	probedReader, isAWSChunked := probeAWSChunkedPayload(src)
	if !isAWSChunked {
		return io.NopCloser(probedReader)
	}

	pr, pw := io.Pipe()
	utils.Go("aws-chunked-decode", func() {
		if err := decodeAWSChunkedPayloadWithTrailers(probedReader, pw, declaredTrailers); err != nil {
			_ = pw.CloseWithError(err)
			return
		}
		_ = pw.Close()
	})
	return pr
}

func probeAWSChunkedPayload(src io.Reader) (io.Reader, bool) {
	reader := bufio.NewReaderSize(src, maxAWSChunkedLineBytes)
	headerLine, err := reader.ReadSlice('\n')
	replay := io.MultiReader(bytes.NewReader(headerLine), reader)
	if errors.Is(err, bufio.ErrBufferFull) {
		return replay, true
	}
	if err != nil {
		return replay, false
	}

	line := strings.TrimRight(string(headerLine), "\r\n")
	chunkSizeToken := line
	if idx := strings.IndexByte(chunkSizeToken, ';'); idx >= 0 {
		chunkSizeToken = chunkSizeToken[:idx]
	}
	chunkSizeToken = strings.TrimSpace(chunkSizeToken)
	if chunkSizeToken == "" {
		return replay, false
	}
	size, parseErr := strconv.ParseInt(chunkSizeToken, 16, 64)
	if parseErr != nil || size < 0 {
		return replay, false
	}
	return replay, true
}

func decodeAWSChunkedPayload(src io.Reader, dst io.Writer) error {
	return decodeAWSChunkedPayloadWithTrailers(src, dst, nil)
}

func decodeAWSChunkedPayloadWithTrailers(src io.Reader, dst io.Writer, declaredTrailers []string) error {
	reader := bufio.NewReaderSize(src, maxAWSChunkedLineBytes)
	acc := newChecksumAccumulator()
	sink := io.MultiWriter(dst, acc)
	for {
		headerLine, err := readAWSChunkedLine(reader)
		if err != nil {
			return err
		}
		headerLine = strings.TrimRight(headerLine, "\r\n")
		chunkSizeToken := headerLine
		if idx := strings.IndexByte(chunkSizeToken, ';'); idx >= 0 {
			chunkSizeToken = chunkSizeToken[:idx]
		}
		chunkSizeToken = strings.TrimSpace(chunkSizeToken)
		chunkSize, err := strconv.ParseInt(chunkSizeToken, 16, 64)
		if err != nil {
			return fmt.Errorf("invalid aws-chunked header %q: %w", headerLine, err)
		}
		if chunkSize < 0 {
			return fmt.Errorf("invalid aws-chunked size: %d", chunkSize)
		}
		if chunkSize == 0 {
			trailers := make(map[string]string)
			for count := 0; ; count++ {
				line, err := readAWSChunkedLine(reader)
				if err != nil {
					return err
				}
				if line == "\r\n" || line == "\n" {
					return acc.verifyTrailers(trailers, declaredTrailers)
				}
				if count >= maxAWSChunkedTrailers {
					return service.ErrEntityTooLarge
				}
				trimmed := strings.TrimRight(line, "\r\n")
				if name, val, ok := strings.Cut(trimmed, ":"); ok {
					trailers[strings.ToLower(strings.TrimSpace(name))] = strings.TrimSpace(val)
				}
			}
		}
		if chunkSize > 0 {
			if _, err := io.CopyN(sink, reader, chunkSize); err != nil {
				return err
			}
		}

		crlf := make([]byte, 2)
		if _, err := io.ReadFull(reader, crlf); err != nil {
			return err
		}
		if crlf[0] != '\r' || crlf[1] != '\n' {
			return errors.New("invalid aws-chunked payload terminator")
		}
	}
}

func readAWSChunkedLine(reader *bufio.Reader) (string, error) {
	line, err := reader.ReadSlice('\n')
	if errors.Is(err, bufio.ErrBufferFull) {
		return "", service.ErrEntityTooLarge
	}
	if len(line) > maxAWSChunkedLineBytes {
		return "", service.ErrEntityTooLarge
	}
	return string(line), err
}

func (h *Handler) handlePutBucket(w http.ResponseWriter, r *http.Request) {
	bucket := chi.URLParam(r, "bucket")
	if r.URL.Query().Has("versioning") {
		h.handlePutBucketVersioning(w, r, bucket)
		return
	}
	if err := h.svc.CreateBucket(bucket); err != nil {
		writeMappedS3Error(w, r, err)
		return
	}
	w.Header().Set("Location", "/"+bucket)
	w.WriteHeader(http.StatusOK)
}

func (h *Handler) handleDeleteBucket(w http.ResponseWriter, r *http.Request) {
	bucket := chi.URLParam(r, "bucket")
	if err := h.svc.DeleteBucket(bucket); err != nil {
		writeMappedS3Error(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) handlePostBucket(w http.ResponseWriter, r *http.Request) {
	bucket := chi.URLParam(r, "bucket")
	if _, ok := r.URL.Query()["delete"]; !ok {
		writeS3Error(w, r, s3ErrNotImplemented, r.URL.Path)
		return
	}
	defer r.Body.Close()
	r.Body = http.MaxBytesReader(w, r.Body, maxXMLBodyBytes)

	bodyReader := io.Reader(r.Body)
	var decodeStream io.ReadCloser
	if shouldDecodeAWSChunkedPayload(r) {
		decodeStream = newAWSChunkedDecodingReader(r.Body)
		defer decodeStream.Close()
		bodyReader = decodeStream
	}

	var req models.DeleteObjectsRequest
	if err := decodeBoundedXMLBody(bodyReader, &req); err != nil {
		writeBoundedXMLBodyError(w, r, err)
		return
	}
	if len(req.Objects) > maxDeleteObjects {
		writeS3Error(w, r, s3ErrTooManyDeleteObjects, r.URL.Path)
		return
	}
	metrics.Default.ObserveBatchSize(len(req.Objects))

	specs := make([]metadata.DeleteObjectSpec, 0, len(req.Objects))
	response := models.DeleteObjectsResult{
		Xmlns: "http://s3.amazonaws.com/doc/2006-03-01/",
	}

	// Validate keys first, then authorize all valid keys in batches (splitting
	// unversioned DeleteObject from explicit-version DeleteObjectVersion) so
	// the caller's policy is read at most once per action class. Validation
	// errors keep their original per-object position in the response.
	unversionedKeys := make([]string, 0, len(req.Objects))
	unversionedIndexes := make([]int, 0, len(req.Objects))
	versionedKeys := make([]string, 0)
	versionedIndexes := make([]int, 0)
	for i, obj := range req.Objects {
		if obj.Key == "" || strings.IndexByte(obj.Key, 0) >= 0 || len(obj.Key) > maxObjectKeyBytes {
			continue
		}
		if strings.TrimSpace(obj.VersionID) != "" {
			versionedKeys = append(versionedKeys, obj.Key)
			versionedIndexes = append(versionedIndexes, i)
		} else {
			unversionedKeys = append(unversionedKeys, obj.Key)
			unversionedIndexes = append(unversionedIndexes, i)
		}
	}
	authErrs := make([]error, len(req.Objects))
	if len(unversionedKeys) > 0 {
		batchErrs := h.authorizeObjectActions(r, auth.ActionDeleteObject, bucket, unversionedKeys)
		for i, index := range unversionedIndexes {
			authErrs[index] = batchErrs[i]
		}
	}
	if len(versionedKeys) > 0 {
		batchErrs := h.authorizeObjectActions(r, auth.ActionDeleteObjectVersion, bucket, versionedKeys)
		for i, index := range versionedIndexes {
			authErrs[index] = batchErrs[i]
		}
	}

	for i, obj := range req.Objects {
		if obj.Key == "" {
			response.Errors = append(response.Errors, models.DeleteError{
				Key:     obj.Key,
				Code:    s3ErrInvalidObjectKey.Code,
				Message: s3ErrInvalidObjectKey.Message,
			})
			continue
		}
		if strings.IndexByte(obj.Key, 0) >= 0 {
			response.Errors = append(response.Errors, models.DeleteError{
				Key:     obj.Key,
				Code:    s3ErrInvalidArgument.Code,
				Message: s3ErrInvalidArgument.Message,
			})
			continue
		}
		if len(obj.Key) > maxObjectKeyBytes {
			response.Errors = append(response.Errors, models.DeleteError{
				Key:     obj.Key,
				Code:    s3ErrKeyTooLong.Code,
				Message: s3ErrKeyTooLong.Message,
			})
			continue
		}
		if err := authErrs[i]; err != nil {
			if errors.Is(err, raftmeta.ErrNotLeader) || errors.Is(err, raftmeta.ErrFSMFaulted) || errors.Is(err, raftmeta.ErrClosed) {
				writeMappedS3Error(w, r, err)
				return
			}
			apiErr := mapToS3Error(err)
			response.Errors = append(response.Errors, models.DeleteError{
				Key:     obj.Key,
				Code:    apiErr.Code,
				Message: apiErr.Message,
			})
			continue
		}
		specs = append(specs, metadata.DeleteObjectSpec{
			Key:       obj.Key,
			VersionID: strings.TrimSpace(obj.VersionID),
		})
	}

	results, err := h.svc.DeleteObjectsVersioned(bucket, specs)
	if err != nil {
		writeMappedS3Error(w, r, err)
		return
	}

	if !req.Quiet {
		response.Deleted = make([]models.DeletedEntry, 0, len(results))
		for _, res := range results {
			entry := models.DeletedEntry{
				Key: res.Key,
			}
			if res.RequestedVersionID != "" && res.VersionID != "" {
				entry.VersionID = res.VersionID
			}
			if res.DeleteMarker {
				entry.DeleteMarker = true
				entry.DeleteMarkerVersionID = res.VersionID
			}
			response.Deleted = append(response.Deleted, entry)
		}
	}

	payload, err := xml.MarshalIndent(response, "", "    ")
	if err != nil {
		writeMappedS3Error(w, r, err)
		return
	}

	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(xml.Header)+len(payload)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(xml.Header))
	_, _ = w.Write(payload)
}

func (h *Handler) handleDeleteObject(w http.ResponseWriter, r *http.Request) {
	bucket := chi.URLParam(r, "bucket")
	key, apiErr := objectKeyFromRequest(r)
	if apiErr != nil {
		writeS3Error(w, r, *apiErr, r.URL.Path)
		return
	}
	if uploadId := r.URL.Query().Get("uploadId"); uploadId != "" {
		err := h.svc.AbortMultipartUpload(bucket, key, uploadId)
		if err != nil {
			writeMappedS3Error(w, r, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}
	versionID := versionIDFromRequest(r)
	result, err := h.svc.DeleteObjectVersion(bucket, key, versionID)
	if err != nil {
		if errors.Is(err, metadata.ErrObjectNotFound) {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		writeMappedS3Error(w, r, err)
		return
	}
	if result.VersionID != "" {
		w.Header().Set("x-amz-version-id", result.VersionID)
	}
	if result.DeleteMarker {
		w.Header().Set("x-amz-delete-marker", "true")
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) handleHeadBucket(w http.ResponseWriter, r *http.Request) {
	bucket := chi.URLParam(r, "bucket")
	if err := h.svc.HeadBucket(bucket); err != nil {
		writeMappedS3Error(w, r, err)
		return
	}
	if h.authSvc != nil {
		if region := strings.TrimSpace(h.authSvc.Config().Region); region != "" {
			w.Header().Set("x-amz-bucket-region", region)
		}
	}
	w.WriteHeader(http.StatusOK)
}

func (h *Handler) handleHeadObject(w http.ResponseWriter, r *http.Request) {
	bucket := chi.URLParam(r, "bucket")
	key, apiErr := objectKeyFromRequest(r)
	if apiErr != nil {
		writeS3Error(w, r, *apiErr, r.URL.Path)
		return
	}

	partNum, hasPartNumber, partErr := parsePartNumberQuery(r)
	if partErr != nil {
		writeS3Error(w, r, *partErr, r.URL.Path)
		return
	}
	if hasPartNumber && strings.TrimSpace(r.Header.Get("Range")) != "" {
		writeS3Error(w, r, s3ErrInvalidArgument, r.URL.Path)
		return
	}

	versionID := versionIDFromRequest(r)
	manifest, err := h.svc.HeadObjectVersion(bucket, key, versionID)
	if err != nil {
		if errors.Is(err, service.ErrDeleteMarker) {
			h.writeDeleteMarkerResponse(w, r, bucket, key, versionID, versionID != "")
			return
		}
		writeMappedS3Error(w, r, err)
		return
	}
	setObjectVersionHeaders(w, &manifest)
	etag := manifest.ETag

	contentType := manifest.ContentType
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("ETag", `"`+etag+`"`)
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Last-Modified", time.Unix(manifest.CreatedAt, 0).UTC().Format(http.TimeFormat))

	if hasPartNumber {
		start, length, partsCount, ok := resolvePartRange(&manifest, partNum)
		if !ok {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", manifest.Size))
			writeS3Error(w, r, s3ErrInvalidRange, r.URL.Path)
			return
		}
		status := writeObjectPartHeaders(w, &manifest, start, length, partsCount)
		w.WriteHeader(status)
		return
	}

	w.Header().Set("Content-Length", strconv.FormatInt(manifest.Size, 10))
	w.WriteHeader(http.StatusOK)
}

type limitedListener struct {
	net.Listener
	slots     chan struct{}
	closed    chan struct{}
	closeOnce sync.Once
}

func newLimitedListener(inner net.Listener, maxConns int) net.Listener {
	if maxConns <= 0 {
		return inner
	}
	metrics.Default.SetConnectionPoolMax(maxConns)
	return &limitedListener{
		Listener: inner,
		slots:    make(chan struct{}, maxConns),
		closed:   make(chan struct{}),
	}
}

func (l *limitedListener) Close() error {
	l.closeOnce.Do(func() {
		close(l.closed)
	})
	return l.Listener.Close()
}

func (l *limitedListener) Accept() (net.Conn, error) {
	select {
	case <-l.closed:
		return nil, net.ErrClosed
	case l.slots <- struct{}{}:
	default:
		metrics.Default.IncConnectionPoolWait()
		metrics.Default.IncRequestQueueLength()
		select {
		case l.slots <- struct{}{}:
			metrics.Default.DecRequestQueueLength()
		case <-l.closed:
			metrics.Default.DecRequestQueueLength()
			return nil, net.ErrClosed
		}
	}
	conn, err := l.Listener.Accept()
	if err != nil {
		<-l.slots
		return nil, err
	}
	metrics.Default.IncConnectionPoolActive()
	return &limitedConn{
		Conn: conn,
		done: func() {
			<-l.slots
			metrics.Default.DecConnectionPoolActive()
		},
	}, nil
}

type limitedConn struct {
	net.Conn
	once sync.Once
	done func()
}

func (c *limitedConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(c.done)
	return err
}

func (h *Handler) handleGetBuckets(w http.ResponseWriter, r *http.Request) {
	buckets, err := h.svc.ListBuckets()
	if err != nil {
		writeMappedS3Error(w, r, err)
		return
	}

	response := models.ListAllMyBucketsResult{
		Xmlns: "http://s3.amazonaws.com/doc/2006-03-01/",
		Owner: models.BucketsOwner{
			ID:          "local",
			DisplayName: "local",
		},
		Buckets: models.BucketsElement{
			Items: make([]models.BucketItem, 0, len(buckets)),
		},
	}

	for _, bucket := range buckets {
		manifest, err := h.svc.GetBucketManifest(bucket)
		if err != nil {
			h.logger.Warn("bucket_manifest_read_failed", "bucket", bucket, "error", err)
			continue
		}
		response.Buckets.Items = append(response.Buckets.Items, models.BucketItem{
			Name:         bucket,
			CreationDate: manifest.CreatedAt.UTC().Format("2006-01-02T15:04:05.000Z"),
		})
	}

	payload, err := xml.MarshalIndent(response, "", "    ")
	if err != nil {
		writeMappedS3Error(w, r, err)
		return
	}

	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(xml.Header)+len(payload)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(xml.Header))
	_, _ = w.Write(payload)
}

func (h *Handler) handleGetBucket(w http.ResponseWriter, r *http.Request) {
	bucket := chi.URLParam(r, "bucket")
	query := r.URL.Query()

	if query.Has("versioning") {
		h.handleGetBucketVersioning(w, r, bucket)
		return
	}
	if query.Has("versions") {
		h.handleListObjectVersions(w, r, bucket)
		return
	}
	if query.Has("uploads") {
		h.handleListMultipartUploads(w, r, bucket)
		return
	}

	if query.Has("location") {
		if err := h.svc.HeadBucket(bucket); err != nil {
			writeMappedS3Error(w, r, err)
			return
		}
		region := "us-east-1"
		if h.authSvc != nil {
			candidate := strings.TrimSpace(h.authSvc.Config().Region)
			if candidate != "" {
				region = candidate
			}
		}
		type locationConstraint struct {
			XMLName xml.Name `xml:"LocationConstraint"`
			Xmlns   string   `xml:"xmlns,attr"`
			Region  string   `xml:",chardata"`
		}
		payload, err := xml.Marshal(locationConstraint{
			Xmlns:  "http://s3.amazonaws.com/doc/2006-03-01/",
			Region: region,
		})
		if err != nil {
			writeMappedS3Error(w, r, err)
			return
		}

		w.Header().Set("Content-Type", "application/xml; charset=utf-8")
		w.Header().Set("Content-Length", strconv.Itoa(len(xml.Header)+len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(xml.Header))
		_, _ = w.Write(payload)
		return
	}

	listType := strings.TrimSpace(query.Get("list-type"))
	if listType == "2" {
		h.handleListObjectsV2(w, r, bucket)
		return
	}
	if listType != "" {
		writeS3Error(w, r, s3ErrInvalidArgument, r.URL.Path)
		return
	}

	if shouldUseListObjectsV1(query) {
		h.handleListObjectsV1(w, r, bucket)
		return
	}

	writeS3Error(w, r, s3ErrNotImplemented, r.URL.Path)
}

// listMultipartUploadsResult mirrors the S3 ListMultipartUploadsResult shape.
type listMultipartUploadsResult struct {
	XMLName xml.Name `xml:"ListMultipartUploadsResult"`
	Xmlns   string   `xml:"xmlns,attr"`

	Bucket             string `xml:"Bucket"`
	KeyMarker          string `xml:"KeyMarker"`
	UploadIDMarker     string `xml:"UploadIdMarker"`
	NextKeyMarker      string `xml:"NextKeyMarker,omitempty"`
	NextUploadIDMarker string `xml:"NextUploadIdMarker,omitempty"`
	Delimiter          string `xml:"Delimiter,omitempty"`
	Prefix             string `xml:"Prefix"`
	MaxUploads         int    `xml:"MaxUploads"`
	IsTruncated        bool   `xml:"IsTruncated"`
	EncodingType       string `xml:"EncodingType,omitempty"`

	Uploads        []listMultipartUploadItem `xml:"Upload,omitempty"`
	CommonPrefixes []models.CommonPrefixes   `xml:"CommonPrefixes,omitempty"`
}

type listMultipartUploadItem struct {
	Key          string `xml:"Key"`
	UploadID     string `xml:"UploadId"`
	Initiated    string `xml:"Initiated"`
	StorageClass string `xml:"StorageClass"`
}

func (h *Handler) handleListMultipartUploads(w http.ResponseWriter, r *http.Request, bucket string) {
	query := r.URL.Query()
	prefix := query.Get("prefix")
	delimiter := query.Get("delimiter")
	keyMarker := query.Get("key-marker")
	uploadIDMarker := query.Get("upload-id-marker")
	encodingType := strings.ToLower(strings.TrimSpace(query.Get("encoding-type")))
	if encodingType != "" && encodingType != "url" {
		writeS3Error(w, r, s3ErrInvalidArgument, r.URL.Path)
		return
	}
	// upload-id-marker is only meaningful together with key-marker.
	if keyMarker == "" {
		uploadIDMarker = ""
	}

	maxUploads := 1000
	if raw := strings.TrimSpace(query.Get("max-uploads")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 0 {
			writeS3Error(w, r, s3ErrInvalidArgument, r.URL.Path)
			return
		}
		if parsed > 1000 {
			parsed = 1000
		}
		maxUploads = parsed
	}

	page, err := h.svc.ListMultipartUploads(bucket, prefix, delimiter, keyMarker, uploadIDMarker, maxUploads)
	if err != nil {
		writeMappedS3Error(w, r, err)
		return
	}

	result := listMultipartUploadsResult{
		Xmlns:          "http://s3.amazonaws.com/doc/2006-03-01/",
		Bucket:         bucket,
		KeyMarker:      s3EncodeIfNeeded(keyMarker, encodingType),
		UploadIDMarker: uploadIDMarker,
		Delimiter:      s3EncodeIfNeeded(delimiter, encodingType),
		Prefix:         s3EncodeIfNeeded(prefix, encodingType),
		MaxUploads:     maxUploads,
		IsTruncated:    page.IsTruncated,
		EncodingType:   encodingType,
	}
	if page.IsTruncated {
		result.NextKeyMarker = s3EncodeIfNeeded(page.NextKeyMarker, encodingType)
		result.NextUploadIDMarker = page.NextUploadIDMarker
	}
	for _, upload := range page.Uploads {
		result.Uploads = append(result.Uploads, listMultipartUploadItem{
			Key:          s3EncodeIfNeeded(upload.Key, encodingType),
			UploadID:     upload.UploadID,
			Initiated:    formatMultipartInitiated(upload.CreatedAt),
			StorageClass: "STANDARD",
		})
	}
	for _, commonPrefix := range page.CommonPrefixes {
		result.CommonPrefixes = append(result.CommonPrefixes, models.CommonPrefixes{
			Prefix: s3EncodeIfNeeded(commonPrefix, encodingType),
		})
	}

	xmlResponse, err := xml.Marshal(result)
	if err != nil {
		writeMappedS3Error(w, r, err)
		return
	}

	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(xml.Header)+len(xmlResponse)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(xml.Header))
	_, _ = w.Write(xmlResponse)
}

// formatMultipartInitiated renders the stored RFC3339 timestamp in the
// millisecond ISO-8601 form S3 uses for Initiated.
func formatMultipartInitiated(createdAt string) string {
	parsed, err := time.Parse(time.RFC3339, createdAt)
	if err != nil {
		return createdAt
	}
	return parsed.UTC().Format("2006-01-02T15:04:05.000Z")
}

func shouldUseListObjectsV1(query url.Values) bool {
	if len(query) == 0 {
		return true
	}

	listingParams := map[string]struct{}{
		"delimiter":     {},
		"encoding-type": {},
		"marker":        {},
		"max-keys":      {},
		"prefix":        {},
	}
	for key := range query {
		if _, ok := listingParams[key]; !ok {
			return false
		}
	}
	return true
}

func (h *Handler) handleListObjectsV1(w http.ResponseWriter, r *http.Request, bucket string) {
	prefix := r.URL.Query().Get("prefix")
	delimiter := r.URL.Query().Get("delimiter")
	marker := r.URL.Query().Get("marker")
	encodingType := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("encoding-type")))
	if encodingType != "" && encodingType != "url" {
		writeS3Error(w, r, s3ErrInvalidArgument, r.URL.Path)
		return
	}

	maxKeys := 1000
	if rawMaxKeys := strings.TrimSpace(r.URL.Query().Get("max-keys")); rawMaxKeys != "" {
		parsed, err := strconv.Atoi(rawMaxKeys)
		if err != nil || parsed < 0 {
			writeS3Error(w, r, s3ErrInvalidArgument, r.URL.Path)
			return
		}
		if parsed > 1000 {
			parsed = 1000
		}
		maxKeys = parsed
	}

	result := models.ListBucketResultV1{
		Xmlns:        "http://s3.amazonaws.com/doc/2006-03-01/",
		Name:         bucket,
		Prefix:       s3EncodeIfNeeded(prefix, encodingType),
		Marker:       s3EncodeIfNeeded(marker, encodingType),
		Delimiter:    s3EncodeIfNeeded(delimiter, encodingType),
		MaxKeys:      maxKeys,
		EncodingType: encodingType,
	}

	type pageEntry struct {
		Key          string
		Object       *models.ObjectManifest
		CommonPrefix string
	}

	entries := make([]pageEntry, 0, maxKeys)
	seenCommonPrefixes := make(map[string]struct{})
	truncated := false

	versioningStatus, err := h.svc.GetBucketVersioning(bucket)
	if err != nil {
		writeMappedS3Error(w, r, err)
		return
	}
	filterDeleteMarkers := versioningStatus != ""

	startKey := prefix
	if marker != "" && marker > startKey {
		startKey = marker
	}

	if maxKeys > 0 {
		err := h.svc.ForEachObjectKeyFrom(bucket, startKey, func(key string, decode func() (*models.ObjectManifest, error)) error {
			if prefix != "" {
				if key < prefix {
					return nil
				}
				if !strings.HasPrefix(key, prefix) {
					return metadata.StopIteration()
				}
			}
			if marker != "" && key <= marker {
				return nil
			}

			var decoded *models.ObjectManifest
			if filterDeleteMarkers {
				var err error
				decoded, err = decode()
				if err != nil {
					return err
				}
				if decoded.DeleteMarker {
					return nil
				}
			}

			if delimiter != "" {
				relative := strings.TrimPrefix(key, prefix)
				if idx := strings.Index(relative, delimiter); idx >= 0 {
					commonPrefix := prefix + relative[:idx+len(delimiter)]
					if marker != "" && commonPrefix <= marker {
						return metadata.SkipPrefix(commonPrefix)
					}
					if _, exists := seenCommonPrefixes[commonPrefix]; exists {
						return metadata.SkipPrefix(commonPrefix)
					}
					seenCommonPrefixes[commonPrefix] = struct{}{}
					if len(entries) >= maxKeys {
						truncated = true
						return metadata.StopIteration()
					}
					entries = append(entries, pageEntry{
						CommonPrefix: commonPrefix,
					})
					return metadata.SkipPrefix(commonPrefix)
				}
			}

			if len(entries) >= maxKeys {
				truncated = true
				return metadata.StopIteration()
			}
			object := decoded
			if object == nil {
				var err error
				object, err = decode()
				if err != nil {
					return err
				}
			}
			entries = append(entries, pageEntry{Key: key, Object: object})
			return nil
		})
		if err != nil && !metadata.IsIterationStopped(err) {
			writeMappedS3Error(w, r, err)
			return
		}
	}

	for _, entry := range entries {
		if entry.Object != nil {
			result.Contents = append(result.Contents, models.Contents{
				Key:          s3EncodeIfNeeded(entry.Key, encodingType),
				LastModified: time.Unix(entry.Object.CreatedAt, 0).UTC().Format("2006-01-02T15:04:05.000Z"),
				ETag:         `"` + entry.Object.ETag + `"`,
				Size:         entry.Object.Size,
				StorageClass: "STANDARD",
			})
		} else {
			result.CommonPrefixes = append(result.CommonPrefixes, models.CommonPrefixes{
				Prefix: s3EncodeIfNeeded(entry.CommonPrefix, encodingType),
			})
		}
	}

	result.IsTruncated = truncated
	if result.IsTruncated && result.NextMarker == "" && len(entries) > 0 {
		last := entries[len(entries)-1]
		if last.Object != nil {
			result.NextMarker = s3EncodeIfNeeded(last.Key, encodingType)
		} else {
			result.NextMarker = s3EncodeIfNeeded(last.CommonPrefix, encodingType)
		}
	}

	xmlResponse, err := xml.Marshal(result)
	if err != nil {
		writeMappedS3Error(w, r, err)
		return
	}

	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(xml.Header)+len(xmlResponse)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(xml.Header))
	_, _ = w.Write(xmlResponse)
}

func (h *Handler) handleListObjectsV2(w http.ResponseWriter, r *http.Request, bucket string) {
	prefix := r.URL.Query().Get("prefix")
	delimiter := r.URL.Query().Get("delimiter")
	startAfter := r.URL.Query().Get("start-after")
	encodingType := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("encoding-type")))
	if encodingType != "" && encodingType != "url" {
		writeS3Error(w, r, s3ErrInvalidArgument, r.URL.Path)
		return
	}

	maxKeys := 1000
	if rawMaxKeys := strings.TrimSpace(r.URL.Query().Get("max-keys")); rawMaxKeys != "" {
		parsed, err := strconv.Atoi(rawMaxKeys)
		if err != nil || parsed < 0 {
			writeS3Error(w, r, s3ErrInvalidArgument, r.URL.Path)
			return
		}
		if parsed > 1000 {
			parsed = 1000
		}
		maxKeys = parsed
	}

	continuationToken := strings.TrimSpace(r.URL.Query().Get("continuation-token"))
	continuationMarker := ""
	continuationType := ""
	continuationValue := ""
	if continuationToken != "" {
		decoded, err := base64.StdEncoding.DecodeString(continuationToken)
		if err != nil || len(decoded) == 0 {
			writeS3Error(w, r, s3ErrInvalidArgument, r.URL.Path)
			return
		}
		continuationMarker = string(decoded)
		continuationType, continuationValue, _ = strings.Cut(continuationMarker, ":")
		if (continuationType != "K" && continuationType != "C") || continuationValue == "" {
			writeS3Error(w, r, s3ErrInvalidArgument, r.URL.Path)
			return
		}
	}

	result := models.ListBucketResultV2{
		Xmlns:             "http://s3.amazonaws.com/doc/2006-03-01/",
		Name:              bucket,
		Prefix:            s3EncodeIfNeeded(prefix, encodingType),
		Delimiter:         s3EncodeIfNeeded(delimiter, encodingType),
		MaxKeys:           maxKeys,
		ContinuationToken: continuationToken,
		StartAfter:        s3EncodeIfNeeded(startAfter, encodingType),
		EncodingType:      encodingType,
	}

	type pageEntry struct {
		Key          string
		Marker       string
		Object       *models.ObjectManifest
		CommonPrefix string
	}

	entries := make([]pageEntry, 0, maxKeys)
	seenCommonPrefixes := make(map[string]struct{})
	truncated := false

	versioningStatus, err := h.svc.GetBucketVersioning(bucket)
	if err != nil {
		writeMappedS3Error(w, r, err)
		return
	}
	filterDeleteMarkers := versioningStatus != ""

	startKey := prefix
	if continuationToken != "" {
		startKey = continuationValue
	} else if startAfter != "" && startAfter > startKey {
		startKey = startAfter
	}

	if maxKeys > 0 {
		err := h.svc.ForEachObjectKeyFrom(bucket, startKey, func(key string, decode func() (*models.ObjectManifest, error)) error {
			if prefix != "" {
				if key < prefix {
					return nil
				}
				if !strings.HasPrefix(key, prefix) {
					return metadata.StopIteration()
				}
			}

			if continuationToken != "" {
				if continuationType == "K" && key <= continuationValue {
					return nil
				}
				if continuationType == "C" && strings.HasPrefix(key, continuationValue) {
					return metadata.SkipPrefix(continuationValue)
				}
			} else if startAfter != "" && key <= startAfter {
				return nil
			}

			var decoded *models.ObjectManifest
			if filterDeleteMarkers {
				var err error
				decoded, err = decode()
				if err != nil {
					return err
				}
				if decoded.DeleteMarker {
					return nil
				}
			}

			if delimiter != "" {
				relative := strings.TrimPrefix(key, prefix)
				if idx := strings.Index(relative, delimiter); idx >= 0 {
					commonPrefix := prefix + relative[:idx+len(delimiter)]
					if continuationToken == "" && startAfter != "" && commonPrefix <= startAfter {
						return metadata.SkipPrefix(commonPrefix)
					}
					if _, exists := seenCommonPrefixes[commonPrefix]; exists {
						return metadata.SkipPrefix(commonPrefix)
					}
					seenCommonPrefixes[commonPrefix] = struct{}{}
					if len(entries) >= maxKeys {
						truncated = true
						return metadata.StopIteration()
					}
					entries = append(entries, pageEntry{
						Marker:       "C:" + commonPrefix,
						CommonPrefix: commonPrefix,
					})
					return metadata.SkipPrefix(commonPrefix)
				}
			}

			if len(entries) >= maxKeys {
				truncated = true
				return metadata.StopIteration()
			}
			object := decoded
			if object == nil {
				var err error
				object, err = decode()
				if err != nil {
					return err
				}
			}
			entries = append(entries, pageEntry{
				Key:    key,
				Marker: "K:" + key,
				Object: object,
			})
			return nil
		})
		if err != nil && !metadata.IsIterationStopped(err) {
			writeMappedS3Error(w, r, err)
			return
		}
	}

	for _, entry := range entries {
		if entry.Object != nil {
			result.Contents = append(result.Contents, models.Contents{
				Key:          s3EncodeIfNeeded(entry.Key, encodingType),
				LastModified: time.Unix(entry.Object.CreatedAt, 0).UTC().Format("2006-01-02T15:04:05.000Z"),
				ETag:         `"` + entry.Object.ETag + `"`,
				Size:         entry.Object.Size,
				StorageClass: "STANDARD",
			})
		} else {
			result.CommonPrefixes = append(result.CommonPrefixes, models.CommonPrefixes{
				Prefix: s3EncodeIfNeeded(entry.CommonPrefix, encodingType),
			})
		}
		result.KeyCount++
	}

	result.IsTruncated = truncated
	if result.IsTruncated && result.KeyCount > 0 {
		result.NextContinuationToken = base64.StdEncoding.EncodeToString([]byte(entries[result.KeyCount-1].Marker))
	}

	xmlResponse, err := xml.Marshal(result)
	if err != nil {
		writeMappedS3Error(w, r, err)
		return
	}

	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(xml.Header)+len(xmlResponse)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(xml.Header))
	_, _ = w.Write(xmlResponse)

}

func s3EncodeIfNeeded(value, encodingType string) string {
	if encodingType != "url" || value == "" {
		return value
	}
	encoded := url.QueryEscape(value)
	return strings.ReplaceAll(encoded, "+", "%20")
}

func parseSingleByteRange(rangeHeader string, size int64) (int64, int64, error) {
	if size <= 0 || len(rangeHeader) < len("bytes=") || !strings.EqualFold(rangeHeader[:len("bytes=")], "bytes=") {
		return 0, 0, errors.New("invalid range")
	}
	spec := strings.TrimSpace(rangeHeader[len("bytes="):])
	if spec == "" || strings.Contains(spec, ",") {
		return 0, 0, errors.New("invalid range")
	}

	parts := strings.SplitN(spec, "-", 2)
	if len(parts) != 2 {
		return 0, 0, errors.New("invalid range")
	}

	if parts[0] == "" {
		suffixLength, err := strconv.ParseInt(parts[1], 10, 64)
		if err != nil || suffixLength <= 0 {
			return 0, 0, errors.New("invalid range")
		}
		if suffixLength > size {
			suffixLength = size
		}
		start := size - suffixLength
		end := size - 1
		return start, end, nil
	}

	start, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || start < 0 || start >= size {
		return 0, 0, errors.New("invalid range")
	}

	var end int64
	if parts[1] == "" {
		end = size - 1
	} else {
		end, err = strconv.ParseInt(parts[1], 10, 64)
		if err != nil || end < start {
			return 0, 0, errors.New("invalid range")
		}
		if end >= size {
			end = size - 1
		}
	}

	return start, end, nil
}

func (h *Handler) Start(ctx context.Context, address string) error {
	if ctx == nil {
		ctx = context.Background()
	}

	h.logger.Info("server_starting",
		"address", address,
		"log_format", h.logConfig.Format,
		"log_level", h.logConfig.LevelName,
		"audit_log", h.logConfig.Audit,
	)
	h.setupRoutes()

	var rootHandler http.Handler = h.router
	if h.peerHandler != nil {
		// Dispatch /_peer/v1/ directly without http.ServeMux so S3 keys
		// containing repeated slashes (e.g. dir//obj.bin) are never normalized
		// or 307-redirected.
		rootHandler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasPrefix(r.URL.Path, "/_peer/v1/") {
				h.peerHandler.ServeHTTP(w, r)
				return
			}
			h.router.ServeHTTP(w, r)
		})
	}

	server := http.Server{
		Addr:              address,
		Handler:           rootHandler,
		ReadHeaderTimeout: serverReadHeaderTimeout,
		ReadTimeout:       serverReadTimeout,
		WriteTimeout:      serverWriteTimeout,
		IdleTimeout:       serverIdleTimeout,
		MaxHeaderBytes:    serverMaxHeaderBytes,
	}
	errCh := make(chan error, 1)
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	limitedListener := newLimitedListener(listener, serverMaxConnections)

	utils.Go("http-serve", func() {
		if err := server.Serve(limitedListener); err != nil {
			if !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
		}
	})

	select {
	case <-ctx.Done():
		h.logger.Info("shutdown_context_done", "reason", ctx.Err())
	case err := <-errCh:
		h.logger.Error("server_listen_failed", "error", err)
		if closeErr := h.svc.Close(); closeErr != nil {
			h.logger.Error("service_close_failed", "error", closeErr)
		}
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	shutdownErr := server.Shutdown(ctx)
	if shutdownErr != nil {
		h.logger.Error("server_shutdown_failed", "error", shutdownErr)
	}
	closeErr := h.svc.Close()
	if closeErr != nil {
		h.logger.Error("service_close_failed", "error", closeErr)
	}
	if shutdownErr != nil {
		return shutdownErr
	}
	if closeErr != nil {
		return closeErr
	}

	h.logger.Info("server_stopped")
	return nil
}
