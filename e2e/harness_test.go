package e2e

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

const (
	defaultRootUser  = "e2e-root"
	defaultRootPass  = "e2e-root-secret-key-123"
	defaultMasterKey = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="
	defaultRegion    = "us-east-1"
)

var (
	fsBinaryPath string
	binTempDir   string
)

func TestMain(m *testing.M) {
	tmpDir, err := os.MkdirTemp("", "fs-e2e-bin-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "create temp bin dir: %v\n", err)
		os.Exit(1)
	}
	binTempDir = tmpDir
	fsBinaryPath = os.Getenv("FS_E2E_BINARY")
	if fsBinaryPath == "" {
		fsBinaryPath = filepath.Join(tmpDir, "fs-bin")
		buildCmd := exec.Command("go", "build", "-o", fsBinaryPath, ".")
		buildCmd.Dir = ".."
		if out, err := buildCmd.CombinedOutput(); err != nil {
			fmt.Fprintf(os.Stderr, "build fs binary: %v\n%s\n", err, string(out))
			_ = os.RemoveAll(tmpDir)
			os.Exit(1)
		}
	}

	code := m.Run()
	_ = os.RemoveAll(tmpDir)
	os.Exit(code)
}

type serverOpts struct {
	DataPath           string
	ChunkSize          int
	MaxUploadBytes     int64
	BodyReadTimeoutSec *int64
	GCGraceSec         *int
	GCIntervalSec      int
	EnableMetrics      bool
	DisableAuth        bool
	ExtraEnv           []string
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type testServer struct {
	t               *testing.T
	opts            serverOpts
	dataPath        string
	endpoint        string
	metricsEndpoint string
	cmd             *exec.Cmd
	exited          chan error
	exitOnce        sync.Once
	logs            *syncBuffer
}

func allocFreePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocFreePort: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func startServer(t *testing.T, opts serverOpts) *testServer {
	t.Helper()

	dataPath := opts.DataPath
	if dataPath == "" {
		dataPath = t.TempDir()
	}
	chunkSize := opts.ChunkSize
	if chunkSize <= 0 {
		chunkSize = 65536
	}
	maxUpload := opts.MaxUploadBytes
	if maxUpload <= 0 {
		maxUpload = 128 << 20
	}
	bodyTimeout := int64(5)
	if opts.BodyReadTimeoutSec != nil {
		bodyTimeout = *opts.BodyReadTimeoutSec
	}
	gcGrace := 0
	if opts.GCGraceSec != nil {
		gcGrace = *opts.GCGraceSec
	}
	gcInterval := opts.GCIntervalSec
	if gcInterval <= 0 {
		gcInterval = 3600
	}

	port := allocFreePort(t)
	metricsPort := 0
	var metricsEndpoint string
	if opts.EnableMetrics {
		metricsPort = allocFreePort(t)
		metricsEndpoint = fmt.Sprintf("http://127.0.0.1:%d", metricsPort)
	}

	env := []string{
		"HOME=" + dataPath,
		"PATH=" + os.Getenv("PATH"),
		"DATA_PATH=" + dataPath,
		"ADDRESS=127.0.0.1",
		"PORT=" + strconv.Itoa(port),
		"METRICS_ADDRESS=127.0.0.1",
		"METRICS_PORT=" + strconv.Itoa(metricsPort),
		"CHUNK_SIZE=" + strconv.Itoa(chunkSize),
		"FS_MAX_OBJECT_UPLOAD_BYTES=" + strconv.FormatInt(maxUpload, 10),
		"FS_BODY_READ_TIMEOUT_SECONDS=" + strconv.FormatInt(bodyTimeout, 10),
		"GC_ENABLED=true",
		"GC_INTERVAL_SECONDS=" + strconv.Itoa(gcInterval),
		"GC_GRACE_SECONDS=" + strconv.Itoa(gcGrace),
		"LOG_LEVEL=warn",
		"LOG_FORMAT=text",
		"AUDIT_LOG=false",
		"ADMIN_API_ENABLED=true",
		"FS_AUTH_REGION=" + defaultRegion,
		"FS_MASTER_KEY=" + defaultMasterKey,
		"FS_ROOT_USER=" + defaultRootUser,
		"FS_ROOT_PASSWORD=" + defaultRootPass,
	}
	if opts.DisableAuth {
		env = append(env, "FS_AUTH_ENABLED=false")
	} else {
		env = append(env, "FS_AUTH_ENABLED=true")
	}
	env = append(env, opts.ExtraEnv...)

	logs := &syncBuffer{}
	cmd := exec.Command(fsBinaryPath, "server")
	cmd.Dir = dataPath
	cmd.Env = env
	cmd.Stdout = logs
	cmd.Stderr = logs

	if err := cmd.Start(); err != nil {
		t.Fatalf("start fs-bin: %v", err)
	}

	exited := make(chan error, 1)
	go func() {
		exited <- cmd.Wait()
	}()

	ts := &testServer{
		t:               t,
		opts:            opts,
		dataPath:        dataPath,
		endpoint:        fmt.Sprintf("http://127.0.0.1:%d", port),
		metricsEndpoint: metricsEndpoint,
		cmd:             cmd,
		exited:          exited,
		logs:            logs,
	}

	t.Cleanup(func() {
		ts.ensureStopped()
		if t.Failed() {
			t.Logf("--- fs-bin logs (%s) ---\n%s", ts.endpoint, ts.logs.String())
		}
	})

	ts.waitHealthy(10 * time.Second)
	return ts
}

func (ts *testServer) waitHealthy(timeout time.Duration) {
	ts.t.Helper()
	deadline := time.Now().Add(timeout)
	client := &http.Client{Timeout: 500 * time.Millisecond}
	for time.Now().Before(deadline) {
		select {
		case err := <-ts.exited:
			ts.exited <- err
			ts.t.Fatalf("fs-bin exited prematurely: %v\nlogs:\n%s", err, ts.logs.String())
		default:
		}
		resp, err := client.Get(ts.endpoint + "/healthz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	ts.t.Fatalf("timed out waiting for %s/healthz\nlogs:\n%s", ts.endpoint, ts.logs.String())
}

func (ts *testServer) ensureStopped() {
	if ts.cmd == nil || ts.cmd.Process == nil {
		return
	}
	select {
	case <-ts.exited:
		return
	default:
	}
	_ = ts.cmd.Process.Kill()
	select {
	case <-ts.exited:
	case <-time.After(3 * time.Second):
	}
}

func (ts *testServer) Kill() {
	ts.t.Helper()
	if ts.cmd == nil || ts.cmd.Process == nil {
		return
	}
	_ = ts.cmd.Process.Kill()
	select {
	case <-ts.exited:
	case <-time.After(5 * time.Second):
		ts.t.Fatalf("process did not exit after SIGKILL")
	}
}

func (ts *testServer) Stop() {
	ts.t.Helper()
	if ts.cmd == nil || ts.cmd.Process == nil {
		return
	}
	_ = ts.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-ts.exited:
	case <-time.After(5 * time.Second):
		ts.Kill()
	}
}

func (ts *testServer) Restart(override ...serverOpts) *testServer {
	ts.t.Helper()
	ts.ensureStopped()
	nextOpts := ts.opts
	if len(override) > 0 {
		nextOpts = override[0]
	}
	nextOpts.DataPath = ts.dataPath
	return startServer(ts.t, nextOpts)
}

func (ts *testServer) RootS3Client(optFns ...func(*s3.Options)) *s3.Client {
	return ts.S3Client(defaultRootUser, defaultRootPass, optFns...)
}

func (ts *testServer) RootS3ClientNoRetry() *s3.Client {
	return ts.S3ClientNoRetry(defaultRootUser, defaultRootPass)
}

func (ts *testServer) S3Client(accessKey, secretKey string, optFns ...func(*s3.Options)) *s3.Client {
	return newS3ClientForEndpoint(ts.t, ts.endpoint, accessKey, secretKey, optFns...)
}

func (ts *testServer) S3ClientNoRetry(accessKey, secretKey string) *s3.Client {
	return ts.S3Client(accessKey, secretKey, func(o *s3.Options) {
		o.RetryMaxAttempts = 1
	})
}

func (ts *testServer) PresignClient(accessKey, secretKey string) *s3.PresignClient {
	return s3.NewPresignClient(ts.S3Client(accessKey, secretKey))
}

func newS3ClientForEndpoint(t *testing.T, endpoint, accessKey, secretKey string, optFns ...func(*s3.Options)) *s3.Client {
	t.Helper()
	cfg, err := awsconfig.LoadDefaultConfig(
		context.Background(),
		awsconfig.WithRegion(defaultRegion),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(accessKey, secretKey, "")),
	)
	if err != nil {
		t.Fatalf("LoadDefaultConfig: %v", err)
	}
	allOpts := []func(*s3.Options){
		func(o *s3.Options) {
			o.BaseEndpoint = aws.String(endpoint)
			o.UsePathStyle = true
		},
	}
	allOpts = append(allOpts, optFns...)
	return s3.NewFromConfig(cfg, allOpts...)
}

func (ts *testServer) SignedHTTPRequest(ctx context.Context, method, pathAndQuery, ak, sk string, body []byte, extraHeaders map[string]string) (*http.Response, error) {
	urlStr := ts.endpoint + pathAndQuery
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, urlStr, reader)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.ContentLength = int64(len(body))
	}
	for k, v := range extraHeaders {
		req.Header.Set(k, v)
	}
	sum := sha256.Sum256(body)
	payloadHash := hex.EncodeToString(sum[:])
	if req.Header.Get("x-amz-content-sha256") == "" {
		req.Header.Set("x-amz-content-sha256", payloadHash)
	}
	if req.Header.Get("x-amz-date") == "" {
		req.Header.Set("x-amz-date", time.Now().UTC().Format("20060102T150405Z"))
	}

	signer := v4.NewSigner()
	creds := aws.Credentials{AccessKeyID: ak, SecretAccessKey: sk}
	if err := signer.SignHTTP(ctx, creds, req, payloadHash, "s3", defaultRegion, time.Now().UTC()); err != nil {
		return nil, err
	}
	client := &http.Client{Timeout: 15 * time.Second}
	return client.Do(req)
}

func (ts *testServer) TriggerGC(t *testing.T) {
	t.Helper()
	resp, err := ts.SignedHTTPRequest(context.Background(), http.MethodPost, "/_admin/v1/gc", defaultRootUser, defaultRootPass, nil, nil)
	if err != nil {
		t.Fatalf("TriggerGC request: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("TriggerGC status=%d body=%s", resp.StatusCode, string(body))
	}
}

func (ts *testServer) RunAdminCLI(args ...string) (string, error) {
	allArgs := append([]string{"admin"}, args...)
	cmd := exec.Command(fsBinaryPath, allArgs...)
	cmd.Dir = ts.dataPath
	cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + ts.dataPath,
		"FSCLI_ENDPOINT=" + ts.endpoint,
		"FSCLI_REGION=" + defaultRegion,
		"FSCLI_ACCESS_KEY=" + defaultRootUser,
		"FSCLI_SECRET_KEY=" + defaultRootPass,
	}
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func runOfflineCLI(t *testing.T, args ...string) (string, error) {
	t.Helper()
	cmd := exec.Command(fsBinaryPath, args...)
	cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + t.TempDir(),
	}
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func (ts *testServer) BlobFiles() (chunks []string, temps []string, err error) {
	blobsRoot := filepath.Join(ts.dataPath, "blobs")
	err = filepath.WalkDir(blobsRoot, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			if os.IsNotExist(walkErr) {
				return nil
			}
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		name := d.Name()
		if strings.Contains(name, ".tmp-") {
			temps = append(temps, path)
		} else {
			chunks = append(chunks, path)
		}
		return nil
	})
	sort.Strings(chunks)
	sort.Strings(temps)
	return chunks, temps, err
}

func (ts *testServer) MetricsText(t *testing.T) string {
	t.Helper()
	if ts.metricsEndpoint == "" {
		t.Fatal("metrics listener not enabled")
	}
	resp, err := http.Get(ts.metricsEndpoint + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read /metrics: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics status=%d", resp.StatusCode)
	}
	return string(body)
}

func deterministicBytes(size int, seed byte) []byte {
	out := make([]byte, size)
	for i := range out {
		out[i] = byte((i*31 + int(seed)*17 + i/251) & 0xff)
	}
	return out
}

func randomBytes(t *testing.T, size int) []byte {
	t.Helper()
	out := make([]byte, size)
	if _, err := rand.Read(out); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	return out
}

func mustCreateBucket(t *testing.T, client *s3.Client, bucket string) {
	t.Helper()
	if _, err := client.CreateBucket(context.Background(), &s3.CreateBucketInput{Bucket: &bucket}); err != nil {
		t.Fatalf("CreateBucket(%q): %v", bucket, err)
	}
}

func mustPutBytes(t *testing.T, client *s3.Client, bucket, key string, data []byte) *s3.PutObjectOutput {
	t.Helper()
	out, err := client.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket: &bucket,
		Key:    &key,
		Body:   bytes.NewReader(data),
	})
	if err != nil {
		t.Fatalf("PutObject(%s/%s): %v", bucket, key, err)
	}
	return out
}

func mustGetBytes(t *testing.T, client *s3.Client, bucket, key string) []byte {
	t.Helper()
	out, err := client.GetObject(context.Background(), &s3.GetObjectInput{
		Bucket: &bucket,
		Key:    &key,
	})
	if err != nil {
		t.Fatalf("GetObject(%s/%s): %v", bucket, key, err)
	}
	defer out.Body.Close()
	data, err := io.ReadAll(out.Body)
	if err != nil {
		t.Fatalf("ReadAll(%s/%s): %v", bucket, key, err)
	}
	return data
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func awsCredentials(ak, sk string) aws.Credentials {
	return aws.Credentials{AccessKeyID: ak, SecretAccessKey: sk}
}

func signHTTPRequest(req *http.Request, creds aws.Credentials, payloadHash string) error {
	return v4.NewSigner().SignHTTP(context.Background(), creds, req, payloadHash, "s3", defaultRegion, time.Now().UTC())
}

func strconvItoa64(v int64) string {
	return strconv.FormatInt(v, 10)
}
