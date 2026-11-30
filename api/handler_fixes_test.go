package api

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"encoding/base64"
	"fs/auth"
	"fs/logging"
	"fs/metadata"
	"fs/models"
	"fs/service"
	"fs/storage"
)

func TestGetObjectAcceptsCaseInsensitiveRangeUnit(t *testing.T) {
	handler, svc := newTestObjectHandler(t)
	if err := svc.CreateBucket("test-bucket"); err != nil {
		t.Fatalf("create bucket: %v", err)
	}
	if _, err := svc.PutObject("test-bucket", "data.bin", "application/octet-stream", strings.NewReader("0123456789")); err != nil {
		t.Fatalf("put object: %v", err)
	}

	for _, rangeHeader := range []string{"bytes=2-5", "BYTES=2-5", "Bytes=2-5"} {
		req := httptest.NewRequest(http.MethodGet, "/test-bucket/data.bin", nil)
		req.Header.Set("Range", rangeHeader)
		rec := httptest.NewRecorder()
		handler.router.ServeHTTP(rec, req)

		if rec.Code != http.StatusPartialContent {
			t.Fatalf("Range %q: status = %d, want %d (body: %s)", rangeHeader, rec.Code, http.StatusPartialContent, rec.Body.String())
		}
		body, _ := io.ReadAll(rec.Body)
		if string(body) != "2345" {
			t.Fatalf("Range %q: body = %q, want %q", rangeHeader, body, "2345")
		}
	}
}

func TestRecovererReturnsS3XMLErrorOnPanic(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	handler := NewHandler(nil, logger, logging.Config{}, nil, false)
	handler.router.Get("/boom", func(w http.ResponseWriter, r *http.Request) {
		panic("exploded")
	})

	req := httptest.NewRequest(http.MethodGet, "/boom", nil)
	rec := httptest.NewRecorder()
	handler.router.ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusInternalServerError)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "<Code>InternalError</Code>") {
		t.Fatalf("expected S3 XML error body, got: %s", body)
	}
	if !strings.Contains(rec.Header().Get("Content-Type"), "application/xml") {
		t.Fatalf("expected XML content type, got %q", rec.Header().Get("Content-Type"))
	}
}

func TestPutBucketSetsLocationHeader(t *testing.T) {
	handler, _ := newTestObjectHandler(t)

	req := httptest.NewRequest(http.MethodPut, "/new-bucket", bytes.NewReader(nil))
	rec := httptest.NewRecorder()
	handler.router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body: %s)", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Location"); got != "/new-bucket" {
		t.Fatalf("Location header = %q, want %q", got, "/new-bucket")
	}
}

func TestHeadObjectEchoesContentTypeAndAcceptRanges(t *testing.T) {
	handler, svc := newTestObjectHandler(t)
	if err := svc.CreateBucket("test-bucket"); err != nil {
		t.Fatalf("create bucket: %v", err)
	}
	if _, err := svc.PutObject("test-bucket", "doc.txt", "text/plain", strings.NewReader("hello")); err != nil {
		t.Fatalf("put object: %v", err)
	}

	req := httptest.NewRequest(http.MethodHead, "/test-bucket/doc.txt", nil)
	rec := httptest.NewRecorder()
	handler.router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); got != "text/plain" {
		t.Fatalf("Content-Type = %q, want text/plain", got)
	}
	if got := rec.Header().Get("Accept-Ranges"); got != "bytes" {
		t.Fatalf("Accept-Ranges = %q, want bytes", got)
	}
}

func TestCompleteMultipartUploadAcceptsUppercaseETagFromClient(t *testing.T) {
	handler, svc := newTestObjectHandler(t)
	if err := svc.CreateBucket("test-bucket"); err != nil {
		t.Fatalf("create bucket: %v", err)
	}
	initReq := httptest.NewRequest(http.MethodPost, "/test-bucket/big.bin?uploads", nil)
	initRec := httptest.NewRecorder()
	handler.router.ServeHTTP(initRec, initReq)
	if initRec.Code != http.StatusOK {
		t.Fatalf("initiate multipart status = %d", initRec.Code)
	}

	uploadID := extractUploadID(t, initRec.Body.String())
	partData := bytes.Repeat([]byte("p"), 5*1024*1024+1)
	partReq := httptest.NewRequest(http.MethodPut, "/test-bucket/big.bin?uploadId="+uploadID+"&partNumber=1", bytes.NewReader(partData))
	partRec := httptest.NewRecorder()
	handler.router.ServeHTTP(partRec, partReq)
	if partRec.Code != http.StatusOK {
		t.Fatalf("upload part status = %d body=%s", partRec.Code, partRec.Body.String())
	}
	partETag := strings.ToUpper(strings.Trim(partRec.Header().Get("ETag"), `"`))

	completeBody := `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>&quot;` + partETag + `&quot;</ETag></Part></CompleteMultipartUpload>`
	completeReq := httptest.NewRequest(http.MethodPost, "/test-bucket/big.bin?uploadId="+uploadID, strings.NewReader(completeBody))
	completeRec := httptest.NewRecorder()
	handler.router.ServeHTTP(completeRec, completeReq)

	if completeRec.Code != http.StatusOK {
		t.Fatalf("complete multipart status = %d body=%s", completeRec.Code, completeRec.Body.String())
	}
	if !strings.Contains(completeRec.Body.String(), "<ETag>") {
		t.Fatalf("expected CompleteMultipartUploadResult XML, got: %s", completeRec.Body.String())
	}
}

func extractUploadID(t *testing.T, xmlBody string) string {
	t.Helper()
	marker := "<UploadId>"
	start := strings.Index(xmlBody, marker)
	if start < 0 {
		t.Fatalf("no UploadId in response: %s", xmlBody)
	}
	start += len(marker)
	end := strings.Index(xmlBody[start:], "</UploadId>")
	if end < 0 {
		t.Fatalf("unterminated UploadId in response: %s", xmlBody)
	}
	return xmlBody[start : start+end]
}

func hmacSha256Test(key []byte, data string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(data))
	return h.Sum(nil)
}

func testSigningKey(secret, date string) []byte {
	k := hmacSha256Test([]byte("AWS4"+secret), date)
	k = hmacSha256Test(k, "us-east-1")
	k = hmacSha256Test(k, "s3")
	return hmacSha256Test(k, "aws4_request")
}

// Small deterministic trailer used by the signed-streaming test helper.
const checksumTrailerName = "x-amz-checksum-crc32c"

// signChunkedPutRequest turns req into a fully signed STREAMING-AWS4-HMAC-SHA256
// PUT whose body is the aws-chunked encoding of chunks (optionally with a
// checksum trailer). The framing and string-to-sign layouts follow the AWS
// SigV4 streaming specification:
//
//   - data and zero chunks use the six-line AWS4-HMAC-SHA256-PAYLOAD form
//     [label, date, scope, previous-signature, SHA256(""), SHA256(data)]
//   - the zero-size terminal chunk signs an empty payload, so its last two
//     lines are both SHA256("")
//   - with a trailer body the terminal chunk is still signed as a normal
//     PAYLOAD chunk; the declared x-amz-trailer header is part of the signed
//     envelope, and the trailing headers carry a separate five-line
//     AWS4-HMAC-SHA256-TRAILER signature over SHA256(canonicalTrailerBlock)
//
// Returns nothing; mutates req headers/body.
func signChunkedPutRequest(t *testing.T, req *http.Request, secret string, chunks [][]byte, trailer bool) {
	t.Helper()
	decodedLen := 0
	for _, chunk := range chunks {
		decodedLen += len(chunk)
	}
	signChunkedPutRequestDeclared(t, req, secret, chunks, trailer, decodedLen)
}

// signChunkedPutRequestDeclared is signChunkedPutRequest with an explicit
// x-amz-decoded-content-length, so tests can sign a stream whose declared
// length disagrees with the bytes actually sent.
func signChunkedPutRequestDeclared(t *testing.T, req *http.Request, secret string, chunks [][]byte, trailer bool, declaredDecodedLen int) {
	t.Helper()
	h := crc32.New(crc32.MakeTable(crc32.Castagnoli))
	for _, chunk := range chunks {
		_, _ = h.Write(chunk)
	}
	signChunkedPutRequestWithChecksum(t, req, secret, chunks, trailer, declaredDecodedLen, base64.StdEncoding.EncodeToString(h.Sum(nil)))
}

func signChunkedPutRequestWithChecksum(t *testing.T, req *http.Request, secret string, chunks [][]byte, trailer bool, declaredDecodedLen int, trailerValue string) {
	t.Helper()
	amzDate := time.Now().UTC().Format("20060102T150405Z")
	date := amzDate[:8]
	scope := strings.Join([]string{date, "us-east-1", "s3", "aws4_request"}, "/")
	mode := "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
	if trailer {
		mode += "-TRAILER"
	}
	decodedLenHeader := strconv.Itoa(declaredDecodedLen)

	signedHeaders := []string{"host", "x-amz-content-sha256", "x-amz-date", "x-amz-decoded-content-length"}
	req.Header.Set("x-amz-date", amzDate)
	req.Header.Set("x-amz-content-sha256", mode)
	req.Header.Set("x-amz-decoded-content-length", decodedLenHeader)
	req.Header.Set("Content-Encoding", "aws-chunked")

	canonicalHeaderParts := []string{
		"host:" + strings.TrimSpace(req.Host),
		"x-amz-content-sha256:" + mode,
		"x-amz-date:" + amzDate,
		"x-amz-decoded-content-length:" + decodedLenHeader,
	}
	if trailer {
		// TRAILER mode must declare which trailing header it will send, and
		// x-amz-trailer is part of the signed header set so a peer cannot
		// rewrite the declared trailer.
		signedHeaders = append(signedHeaders, "x-amz-trailer")
		req.Header.Set("x-amz-trailer", checksumTrailerName)
		canonicalHeaderParts = append(canonicalHeaderParts, "x-amz-trailer:"+checksumTrailerName)
	}
	canonicalHeaders := strings.Join(append(canonicalHeaderParts, ""), "\n")
	signedHeadersRaw := strings.Join(signedHeaders, ";")

	canonicalRequest := strings.Join([]string{
		req.Method,
		req.URL.EscapedPath(),
		canonicalTestQuery(req.URL.RawQuery),
		canonicalHeaders,
		signedHeadersRaw,
		mode,
	}, "\n")
	canonicalHash := sha256.Sum256([]byte(canonicalRequest))
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		scope,
		hex.EncodeToString(canonicalHash[:]),
	}, "\n")
	key := testSigningKey(secret, date)
	seedSig := hex.EncodeToString(hmacSha256Test(key, stringToSign))

	req.Header.Set("Authorization", fmt.Sprintf(
		"AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		"delete-user", scope, signedHeadersRaw, seedSig))

	emptySum := sha256.Sum256(nil)
	emptyHashHex := hex.EncodeToString(emptySum[:])

	// payloadSignature builds the six-line PAYLOAD string-to-sign for one
	// chunk (data or the zero-size terminal chunk). The trailer signature is a
	// different label and is computed separately below.
	payloadSignature := func(prev string, data []byte) string {
		sum := sha256.Sum256(data)
		sts := strings.Join([]string{
			"AWS4-HMAC-SHA256-PAYLOAD",
			amzDate,
			scope,
			prev,
			emptyHashHex,
			hex.EncodeToString(sum[:]),
		}, "\n")
		return hex.EncodeToString(hmacSha256Test(key, sts))
	}

	var b strings.Builder
	prev := seedSig
	for _, chunk := range chunks {
		sig := payloadSignature(prev, chunk)
		fmt.Fprintf(&b, "%x;chunk-signature=%s\r\n", len(chunk), sig)
		b.Write(chunk)
		b.WriteString("\r\n")
		prev = sig
	}

	// Zero-size terminal chunk: a PAYLOAD signature over an empty payload, so
	// its final two lines are both the empty-string hash.
	terminalSig := payloadSignature(prev, nil)
	b.WriteString("0;chunk-signature=" + terminalSig + "\r\n")

	if trailer {
		// The trailer headers are covered by a separate TRAILER signature that
		// chains from the terminal chunk signature. The canonical block is the
		// lowercased-name:normalized-value line(s) with a trailing newline.
		checksumLine := checksumTrailerName + ":" + trailerValue
		blockHash := sha256.Sum256([]byte(checksumLine + "\n"))
		sts := strings.Join([]string{
			"AWS4-HMAC-SHA256-TRAILER",
			amzDate,
			scope,
			terminalSig,
			hex.EncodeToString(blockHash[:]),
		}, "\n")
		trailerSig := hex.EncodeToString(hmacSha256Test(key, sts))
		b.WriteString(checksumLine + "\r\n")
		b.WriteString("x-amz-trailer-signature:" + trailerSig + "\r\n\r\n")
	} else {
		b.WriteString("\r\n")
	}

	req.Body = io.NopCloser(strings.NewReader(b.String()))
	req.ContentLength = int64(b.Len())
}

func newPutObjectUserHandler(t *testing.T) (*Handler, *service.ObjectService, *auth.Service) {
	handler, svc, authSvc := newAuthorizedDeleteHandler(t)
	handler.setupRoutes()
	if err := svc.CreateBucket("test-bucket"); err != nil {
		t.Fatalf("create bucket: %v", err)
	}
	createDeleteUserWithStatements(t, authSvc, []models.AuthPolicyStatement{
		{Effect: "allow", Actions: []string{"s3:PutObject"}, Bucket: "test-bucket"},
	})
	return handler, svc, authSvc
}

func TestPutObjectAcceptsVerifiedSignedStreamingChunks(t *testing.T) {
	handler, svc, _ := newPutObjectUserHandler(t)

	payload := bytes.Repeat([]byte("streamed-payload-"), 100)
	chunks := [][]byte{payload[:700], payload[700:1400], payload[1400:]}

	req := httptest.NewRequest(http.MethodPut, "/test-bucket/streamed.bin", nil)
	req.Host = "127.0.0.1"
	signChunkedPutRequest(t, req, "delete-secret-1", chunks, false)
	rec := httptest.NewRecorder()
	handler.router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	m, err := svc.HeadObject("test-bucket", "streamed.bin")
	if err != nil {
		t.Fatalf("head object: %v", err)
	}
	if m.Size != int64(len(payload)) {
		t.Fatalf("stored size = %d, want %d", m.Size, len(payload))
	}
	stream, _, err := svc.GetObject("test-bucket", "streamed.bin")
	if err != nil {
		t.Fatalf("get object: %v", err)
	}
	defer stream.Close()
	got, _ := io.ReadAll(stream)
	if !bytes.Equal(got, payload) {
		t.Fatalf("decoded content mismatch: got %d bytes", len(got))
	}
}

func TestPutObjectRejectsTamperedSignedStreamingChunk(t *testing.T) {
	handler, _, _ := newPutObjectUserHandler(t)

	payload := []byte("tamper-target-payload-0123456789")
	chunks := [][]byte{payload}

	req := httptest.NewRequest(http.MethodPut, "/test-bucket/evil.bin", nil)
	req.Host = "127.0.0.1"
	signChunkedPutRequest(t, req, "delete-secret-1", chunks, false)
	// corrupt the first payload byte AFTER signing
	body, _ := io.ReadAll(req.Body)
	headerEnd := bytes.Index(body, []byte("\r\n"))
	body[headerEnd+2] ^= 0xFF
	req.Body = io.NopCloser(bytes.NewReader(body))
	req.ContentLength = int64(len(body))

	rec := httptest.NewRecorder()
	handler.router.ServeHTTP(rec, req)

	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403 SignatureDoesNotMatch; body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "SignatureDoesNotMatch") {
		t.Fatalf("expected SignatureDoesNotMatch code, body=%s", rec.Body.String())
	}
}

func TestPutObjectTrailerModeAccepted(t *testing.T) {

	handler, svc, _ := newPutObjectUserHandler(t)

	payload := []byte("trailer-mode-payload")
	req := httptest.NewRequest(http.MethodPut, "/test-bucket/trailer.bin", nil)
	req.Host = "127.0.0.1"
	signChunkedPutRequest(t, req, "delete-secret-1", [][]byte{payload}, true)
	rec := httptest.NewRecorder()
	handler.router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	m, err := svc.HeadObject("test-bucket", "trailer.bin")
	if err != nil || m.Size != int64(len(payload)) {
		t.Fatalf("trailer object wrong: size=%d err=%v", m.Size, err)
	}
}

func TestAuthFailuresRateLimitedPerSource(t *testing.T) {
	root := t.TempDir()
	md, err := metadata.NewMetadataHandler(root + "/metadata.db")
	if err != nil {
		t.Fatal(err)
	}
	blob, err := storage.NewBlobStore(root, 1024)
	if err != nil {
		t.Fatal(err)
	}
	objSvc := service.NewObjectService(md, blob, time.Hour)
	t.Cleanup(func() { _ = objSvc.Close() })

	masterKey := base64.StdEncoding.EncodeToString(make([]byte, 32))
	authSvc, err := auth.NewService(auth.ConfigFromValues(
		true, "us-east-1", 0, 0, masterKey,
		"limit-user", "limit-secret-123456789", "",
		3, // three failures per minute, per source
	), md)
	if err != nil {
		t.Fatal(err)
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	handler := NewHandler(objSvc, logger, logging.Config{}, authSvc, false, time.Minute)
	handler.setupRoutes()

	if err := objSvc.CreateBucket("test-bucket"); err != nil {
		t.Fatal(err)
	}

	sawSlowDown := false
	for i := 0; i < 10; i++ {
		req := httptest.NewRequest(http.MethodGet, "/test-bucket/probe.bin", nil)
		signTestSigV4Request(t, req, "limit-user", "wrong-secret")
		rec := httptest.NewRecorder()
		handler.router.ServeHTTP(rec, req)

		if rec.Code == http.StatusServiceUnavailable && strings.Contains(rec.Body.String(), "SlowDown") {
			if rec.Header().Get("Retry-After") == "" {
				t.Fatal("SlowDown missing Retry-After header")
			}
			sawSlowDown = true
			break
		}
		if rec.Code != http.StatusForbidden {
			t.Fatalf("attempt %d unexpected status %d body=%s", i, rec.Code, rec.Body.String())
		}
	}
	if !sawSlowDown {
		t.Fatal("expected 503 SlowDown once failure limit exceeded")
	}
}

func TestGetBucketLocationRequiresExistingBucket(t *testing.T) {
	handler, svc := newTestObjectHandler(t)

	missingRec := httptest.NewRecorder()
	handler.router.ServeHTTP(missingRec, httptest.NewRequest(http.MethodGet, "/missing-bucket?location", nil))
	if missingRec.Code != http.StatusNotFound || !strings.Contains(missingRec.Body.String(), "NoSuchBucket") {
		t.Fatalf("missing bucket ?location = %d/%s, want 404 NoSuchBucket", missingRec.Code, missingRec.Body.String())
	}

	if err := svc.CreateBucket("existing-bucket"); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	okRec := httptest.NewRecorder()
	handler.router.ServeHTTP(okRec, httptest.NewRequest(http.MethodGet, "/existing-bucket?location", nil))
	if okRec.Code != http.StatusOK {
		t.Fatalf("existing bucket ?location = %d body=%s", okRec.Code, okRec.Body.String())
	}
	if !strings.Contains(okRec.Body.String(), "<LocationConstraint") || !strings.Contains(okRec.Body.String(), "us-east-1") {
		t.Fatalf("unexpected ?location body: %s", okRec.Body.String())
	}
}

func TestLimitedListenerCloseUnblocksAccept(t *testing.T) {
	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	ln := newLimitedListener(rawLn, 1)
	defer ln.Close()

	// Occupy the single connection slot.
	clientConn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("net.Dial: %v", err)
	}
	defer clientConn.Close()

	serverConn, err := ln.Accept()
	if err != nil {
		t.Fatalf("first Accept: %v", err)
	}
	defer serverConn.Close()

	acceptErr := make(chan error, 1)
	go func() {
		_, err := ln.Accept()
		acceptErr <- err
	}()

	time.Sleep(25 * time.Millisecond)
	if err := ln.Close(); err != nil {
		t.Fatalf("ln.Close: %v", err)
	}

	select {
	case err := <-acceptErr:
		if !errors.Is(err, net.ErrClosed) {
			t.Fatalf("blocked Accept returned %v, want net.ErrClosed", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocked Accept did not unblock on Close")
	}
}

func TestAdminRunGC(t *testing.T) {
	root := t.TempDir()
	md, err := metadata.NewMetadataHandler(root + "/metadata.db")
	if err != nil {
		t.Fatal(err)
	}
	blob, err := storage.NewBlobStore(root, 1024)
	if err != nil {
		_ = md.Close()
		t.Fatal(err)
	}
	objSvc := service.NewObjectService(md, blob, time.Hour)
	objSvc.SetGCGrace(0)
	t.Cleanup(func() { _ = objSvc.Close() })

	masterKey := base64.StdEncoding.EncodeToString(make([]byte, 32))
	authSvc, err := auth.NewService(auth.ConfigFromValues(
		true, "us-east-1", 0, 0, masterKey,
		"boot-admin", "boot-secret-12345678", "",
		0,
	), md)
	if err != nil {
		t.Fatal(err)
	}
	if err := authSvc.EnsureBootstrap(); err != nil {
		t.Fatal(err)
	}
	if _, err := authSvc.CreateUser(auth.CreateUserInput{
		AccessKeyID: "regular-user",
		SecretKey:   "regular-secret-123456",
		Status:      "active",
		Policy: models.AuthPolicy{
			Statements: []models.AuthPolicyStatement{{Effect: "allow", Actions: []string{"s3:*"}, Bucket: "*"}},
		},
	}); err != nil {
		t.Fatal(err)
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	handler := NewHandler(objSvc, logger, logging.Config{}, authSvc, true, time.Minute)
	handler.setupRoutes()

	if err := objSvc.CreateBucket("gc-bucket"); err != nil {
		t.Fatal(err)
	}
	if _, err := objSvc.PutObject("gc-bucket", "temp.bin", "text/plain", strings.NewReader("gc-sweep-payload")); err != nil {
		t.Fatal(err)
	}
	if err := objSvc.DeleteObject("gc-bucket", "temp.bin"); err != nil {
		t.Fatal(err)
	}
	chunksBefore, err := blob.ListChunks()
	if err != nil || len(chunksBefore) == 0 {
		t.Fatalf("expected queued orphan chunk before GC, got %d err=%v", len(chunksBefore), err)
	}

	// Unauthenticated request rejected.
	unauthRec := httptest.NewRecorder()
	handler.router.ServeHTTP(unauthRec, httptest.NewRequest(http.MethodPost, "/_admin/v1/gc", nil))
	if unauthRec.Code != http.StatusForbidden {
		t.Fatalf("unauthenticated POST /_admin/v1/gc = %d, want 403", unauthRec.Code)
	}

	// Non-bootstrap user rejected even with wildcard S3 permissions.
	userReq := httptest.NewRequest(http.MethodPost, "/_admin/v1/gc", nil)
	signTestSigV4Request(t, userReq, "regular-user", "regular-secret-123456")
	userRec := httptest.NewRecorder()
	handler.router.ServeHTTP(userRec, userReq)
	if userRec.Code != http.StatusForbidden {
		t.Fatalf("non-admin POST /_admin/v1/gc = %d, want 403 body=%s", userRec.Code, userRec.Body.String())
	}

	// Bootstrap admin succeeds and sweeps unreferenced chunks immediately.
	adminReq := httptest.NewRequest(http.MethodPost, "/_admin/v1/gc", nil)
	signTestSigV4Request(t, adminReq, "boot-admin", "boot-secret-12345678")
	adminRec := httptest.NewRecorder()
	handler.router.ServeHTTP(adminRec, adminReq)
	if adminRec.Code != http.StatusOK {
		t.Fatalf("admin POST /_admin/v1/gc = %d, want 200 body=%s", adminRec.Code, adminRec.Body.String())
	}
	if !strings.Contains(adminRec.Body.String(), `"ok"`) {
		t.Fatalf("unexpected admin GC response: %s", adminRec.Body.String())
	}
	chunksAfter, err := blob.ListChunks()
	if err != nil {
		t.Fatalf("ListChunks after admin GC: %v", err)
	}
	if len(chunksAfter) != 0 {
		t.Fatalf("chunks remaining after admin GC = %d, want 0", len(chunksAfter))
	}
}
