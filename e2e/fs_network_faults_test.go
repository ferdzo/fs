package e2e

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func TestReadOnlyStorageFaultAndRecovery(t *testing.T) {
	t.Parallel()
	ts := startServer(t, serverOpts{ChunkSize: 32768})
	client := ts.RootS3ClientNoRetry()
	bucket := "ro-fault"
	mustCreateBucket(t, client, bucket)

	safeData := deterministicBytes(48*1024, 1)
	mustPutBytes(t, client, bucket, "existing.bin", safeData)

	blobsDir := filepath.Join(ts.dataPath, "blobs")
	var chmodDirs []string
	if err := filepath.WalkDir(blobsDir, func(path string, d os.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			return err
		}
		chmodDirs = append(chmodDirs, path)
		return nil
	}); err != nil {
		t.Fatalf("walk blobsDir: %v", err)
	}
	// Make leaf shard dirs and blobsDir read-only (reverse order so children lock first).
	for i := len(chmodDirs) - 1; i >= 0; i-- {
		if err := os.Chmod(chmodDirs[i], 0o555); err != nil {
			t.Fatalf("chmod 0555 %s: %v", chmodDirs[i], err)
		}
	}
	t.Cleanup(func() {
		for _, dir := range chmodDirs {
			_ = os.Chmod(dir, 0o755)
		}
	})

	// New unique PUT must fail cleanly with no partial object visible.
	newData := deterministicBytes(48*1024, 2)
	if _, err := client.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket: &bucket,
		Key:    aws.String("blocked.bin"),
		Body:   bytes.NewReader(newData),
	}); err == nil {
		t.Fatal("expected PUT to fail when blobs directory is read-only")
	}
	if _, err := client.HeadObject(context.Background(), &s3.HeadObjectInput{
		Bucket: &bucket,
		Key:    aws.String("blocked.bin"),
	}); err == nil {
		t.Fatal("failed PUT left partial blocked.bin visible")
	}

	// Restore writable permissions -> existing data still intact and new PUT succeeds.
	for _, dir := range chmodDirs {
		if err := os.Chmod(dir, 0o755); err != nil {
			t.Fatalf("restore chmod 0755 %s: %v", dir, err)
		}
	}
	if got := mustGetBytes(t, client, bucket, "existing.bin"); !bytes.Equal(got, safeData) {
		t.Fatalf("existing.bin altered during storage fault")
	}
	mustPutBytes(t, client, bucket, "blocked.bin", newData)
	if got := mustGetBytes(t, client, bucket, "blocked.bin"); !bytes.Equal(got, newData) {
		t.Fatalf("blocked.bin mismatch after fault cleared")
	}
}

func TestStalledUploadAndDownloadDisconnect(t *testing.T) {
	t.Parallel()
	timeoutSec := int64(2)
	grace := 0
	ts := startServer(t, serverOpts{
		ChunkSize:          32768,
		BodyReadTimeoutSec: &timeoutSec,
		GCGraceSec:         &grace,
	})
	client := ts.RootS3ClientNoRetry()
	bucket := "net-fault"
	mustCreateBucket(t, client, bucket)

	// 1. Stalled upload gets reaped after 2s idle read deadline while healthy requests keep working.
	conn := sendStalledPutRequest(t, ts, bucket, "stalled.bin", 128*1024, deterministicBytes(40*1024, 3))
	defer conn.Close()

	// Healthy traffic during the stall must succeed immediately.
	healthy := deterministicBytes(64*1024, 4)
	mustPutBytes(t, client, bucket, "healthy.bin", healthy)

	status, err := readHTTPStatusOnConn(conn, 6*time.Second)
	if err == nil && status >= 200 && status < 300 {
		t.Fatalf("stalled upload unexpectedly succeeded with %d", status)
	}
	_ = conn.Close()

	// 2. Proxy cuts download mid-stream -> client detects short/incomplete read, server stays healthy.
	proxy := startFaultProxy(t, ts.endpoint)
	large := deterministicBytes(200*1024, 5)
	mustPutBytes(t, client, bucket, "large.bin", large)

	proxy.SetMode(proxyDropDownloadAfterBytes, 4096)
	proxiedClient := newS3ClientForEndpoint(t, proxy.addr, defaultRootUser, defaultRootPass, func(o *s3.Options) {
		o.RetryMaxAttempts = 1
	})
	out, err := proxiedClient.GetObject(context.Background(), &s3.GetObjectInput{
		Bucket: &bucket,
		Key:    aws.String("large.bin"),
	})
	if err == nil {
		got, readErr := io.ReadAll(out.Body)
		_ = out.Body.Close()
		if readErr == nil && len(got) == len(large) {
			t.Fatalf("truncated proxy download somehow returned full %d bytes", len(got))
		}
		if readErr == nil {
			t.Fatalf("client ReadAll accepted truncated response (%d bytes) without error!", len(got))
		}
	}

	// Verify server stays responsive afterward.
	if got := mustGetBytes(t, client, bucket, "large.bin"); !bytes.Equal(got, large) {
		t.Fatalf("large.bin corrupted after mid-download disconnect")
	}
}

func TestSecondServerRefusesSameDataDir(t *testing.T) {
	t.Parallel()
	ts := startServer(t, serverOpts{})
	client := ts.RootS3Client()
	mustCreateBucket(t, client, "lock-check")
	mustPutBytes(t, client, "lock-check", "ok.txt", []byte("primary-still-alive"))

	secondPort := allocFreePort(t)
	cmd := exec.Command(fsBinaryPath, "server")
	cmd.Dir = ts.dataPath
	cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + ts.dataPath,
		"DATA_PATH=" + ts.dataPath,
		"ADDRESS=127.0.0.1",
		"PORT=" + strconvItoa64(int64(secondPort)),
		"METRICS_PORT=0",
		"FS_AUTH_ENABLED=true",
		"FS_MASTER_KEY=" + defaultMasterKey,
		"FS_ROOT_USER=" + defaultRootUser,
		"FS_ROOT_PASSWORD=" + defaultRootPass,
	}
	err := cmd.Run()
	if err == nil {
		t.Fatal("expected second server on same DATA_PATH to fail due to bbolt lock, but it exited 0")
	}

	// Primary server must remain completely healthy.
	if got := mustGetBytes(t, client, "lock-check", "ok.txt"); string(got) != "primary-still-alive" {
		t.Fatalf("primary server degraded after second server lock attempt")
	}
}
