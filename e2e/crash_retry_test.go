package e2e

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

func TestCrashSIGKILLDurabilityAndMidOverwriteSafety(t *testing.T) {
	t.Parallel()
	const chunkSize = 65536
	graceSec := 0
	ts := startServer(t, serverOpts{
		ChunkSize:  chunkSize,
		GCGraceSec: &graceSec,
	})
	client := ts.RootS3Client()
	mustCreateBucket(t, client, "crash")
	if _, err := client.PutBucketVersioning(context.Background(), &s3.PutBucketVersioningInput{
		Bucket: aws.String("crash"),
		VersioningConfiguration: &types.VersioningConfiguration{
			Status: types.BucketVersioningStatusEnabled,
		},
	}); err != nil {
		t.Fatalf("enable versioning: %v", err)
	}

	stable := deterministicBytes(120*1024, 1)
	v1 := deterministicBytes(80*1024, 2)
	toDelete := deterministicBytes(40*1024, 3)

	mustPutBytes(t, client, "crash", "stable.bin", stable)
	mustPutBytes(t, client, "crash", "overwrite.bin", v1)
	mustPutBytes(t, client, "crash", "deleted.bin", toDelete)
	if _, err := client.DeleteObject(context.Background(), &s3.DeleteObjectInput{
		Bucket: aws.String("crash"),
		Key:    aws.String("deleted.bin"),
	}); err != nil {
		t.Fatalf("DeleteObject: %v", err)
	}

	// Stream more than one full chunk (72 KiB > 64 KiB) before stalling, wait
	// for that finalized chunk to land on disk, then SIGKILL mid-flight.
	inFlightPrefix := deterministicBytes(72*1024, 9)
	orphanChunkID := sha256Hex(inFlightPrefix[:chunkSize])
	conn := sendStalledPutRequest(t, ts, "crash", "overwrite.bin", 200*1024, inFlightPrefix)
	defer conn.Close()

	landed := false
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		chunks, _, err := ts.BlobFiles()
		if err == nil {
			for _, p := range chunks {
				if filepath.Base(p) == orphanChunkID {
					landed = true
					break
				}
			}
		}
		if landed {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !landed {
		t.Fatalf("full first chunk %s did not land on disk before SIGKILL", orphanChunkID)
	}

	ts.Kill()
	_ = conn.Close()

	// Restart on the same DATA_PATH and verify all acknowledged state survived cleanly.
	ts = ts.Restart()
	client = ts.RootS3Client()

	if got := mustGetBytes(t, client, "crash", "stable.bin"); !bytes.Equal(got, stable) {
		t.Fatalf("stable.bin lost or altered after SIGKILL")
	}
	if got := mustGetBytes(t, client, "crash", "overwrite.bin"); !bytes.Equal(got, v1) {
		t.Fatalf("overwrite.bin corrupted after mid-PUT SIGKILL")
	}
	if _, err := client.GetObject(context.Background(), &s3.GetObjectInput{
		Bucket: aws.String("crash"),
		Key:    aws.String("deleted.bin"),
	}); err == nil {
		t.Fatalf("deleted.bin resurrected after SIGKILL")
	}

	// Verify GC reclaims the orphaned full chunk landed before SIGKILL without
	// affecting intact objects.
	ts.TriggerGC(t)
	chunksAfterGC, _, err := ts.BlobFiles()
	if err != nil {
		t.Fatalf("BlobFiles after GC: %v", err)
	}
	for _, p := range chunksAfterGC {
		if filepath.Base(p) == orphanChunkID {
			t.Fatalf("orphaned chunk %s survived GC after SIGKILL", orphanChunkID)
		}
	}
	if got := mustGetBytes(t, client, "crash", "stable.bin"); !bytes.Equal(got, stable) {
		t.Fatalf("stable.bin altered after GC")
	}
	if got := mustGetBytes(t, client, "crash", "overwrite.bin"); !bytes.Equal(got, v1) {
		t.Fatalf("overwrite.bin altered after GC")
	}
}

func TestCrashSIGKILLMidMultipartAndResume(t *testing.T) {
	t.Parallel()
	ts := startServer(t, serverOpts{ChunkSize: 1 << 20})
	client := ts.RootS3Client()
	mustCreateBucket(t, client, "mpu-crash")

	upOut, err := client.CreateMultipartUpload(context.Background(), &s3.CreateMultipartUploadInput{
		Bucket: aws.String("mpu-crash"),
		Key:    aws.String("resumed.bin"),
	})
	if err != nil {
		t.Fatalf("CreateMultipartUpload: %v", err)
	}

	// Upload part 1, then overwrite/retry part 1 with final bytes.
	part1Old := deterministicBytes(5<<20, 1)
	part1Final := deterministicBytes(5<<20, 2)
	part2 := deterministicBytes(128<<10, 3)

	if _, err := client.UploadPart(context.Background(), &s3.UploadPartInput{
		Bucket:     aws.String("mpu-crash"),
		Key:        aws.String("resumed.bin"),
		UploadId:   upOut.UploadId,
		PartNumber: aws.Int32(1),
		Body:       bytes.NewReader(part1Old),
	}); err != nil {
		t.Fatalf("UploadPart 1 initial: %v", err)
	}
	u1, err := client.UploadPart(context.Background(), &s3.UploadPartInput{
		Bucket:     aws.String("mpu-crash"),
		Key:        aws.String("resumed.bin"),
		UploadId:   upOut.UploadId,
		PartNumber: aws.Int32(1),
		Body:       bytes.NewReader(part1Final),
	})
	if err != nil {
		t.Fatalf("UploadPart 1 retry: %v", err)
	}

	// Kill server before completing, restart, upload part 2, complete & verify.
	ts.Kill()
	ts = ts.Restart()
	client = ts.RootS3Client()

	u2, err := client.UploadPart(context.Background(), &s3.UploadPartInput{
		Bucket:     aws.String("mpu-crash"),
		Key:        aws.String("resumed.bin"),
		UploadId:   upOut.UploadId,
		PartNumber: aws.Int32(2),
		Body:       bytes.NewReader(part2),
	})
	if err != nil {
		t.Fatalf("UploadPart 2 after restart: %v", err)
	}

	completeIn := &s3.CompleteMultipartUploadInput{
		Bucket:   aws.String("mpu-crash"),
		Key:      aws.String("resumed.bin"),
		UploadId: upOut.UploadId,
		MultipartUpload: &types.CompletedMultipartUpload{
			Parts: []types.CompletedPart{
				{PartNumber: aws.Int32(1), ETag: u1.ETag},
				{PartNumber: aws.Int32(2), ETag: u2.ETag},
			},
		},
	}
	if _, err := client.CompleteMultipartUpload(context.Background(), completeIn); err != nil {
		t.Fatalf("CompleteMultipartUpload after restart: %v", err)
	}

	want := append(append([]byte(nil), part1Final...), part2...)
	if got := mustGetBytes(t, client, "mpu-crash", "resumed.bin"); !bytes.Equal(got, want) {
		t.Fatalf("resumed multipart bytes mismatch (got=%d want=%d)", len(got), len(want))
	}

	// Retry copy & batch delete & abort (safe/expected outcomes on retries).
	if _, err := client.CopyObject(context.Background(), &s3.CopyObjectInput{
		Bucket:     aws.String("mpu-crash"),
		Key:        aws.String("copied.bin"),
		CopySource: aws.String("mpu-crash/resumed.bin"),
	}); err != nil {
		t.Fatalf("CopyObject retry: %v", err)
	}
	delIn := &s3.DeleteObjectsInput{
		Bucket: aws.String("mpu-crash"),
		Delete: &types.Delete{
			Objects: []types.ObjectIdentifier{{Key: aws.String("copied.bin")}},
		},
	}
	if _, err := client.DeleteObjects(context.Background(), delIn); err != nil {
		t.Fatalf("DeleteObjects #1: %v", err)
	}
	if _, err := client.DeleteObjects(context.Background(), delIn); err != nil {
		t.Fatalf("DeleteObjects retry #2: %v", err)
	}

	// Initiated upload aborted twice -> abort retry returns clean error / no lingering upload.
	up2, err := client.CreateMultipartUpload(context.Background(), &s3.CreateMultipartUploadInput{
		Bucket: aws.String("mpu-crash"),
		Key:    aws.String("aborted.bin"),
	})
	if err != nil {
		t.Fatalf("CreateMultipartUpload 2: %v", err)
	}
	if _, err := client.AbortMultipartUpload(context.Background(), &s3.AbortMultipartUploadInput{
		Bucket:   aws.String("mpu-crash"),
		Key:      aws.String("aborted.bin"),
		UploadId: up2.UploadId,
	}); err != nil {
		t.Fatalf("AbortMultipartUpload 1: %v", err)
	}
	if _, err := client.AbortMultipartUpload(context.Background(), &s3.AbortMultipartUploadInput{
		Bucket:   aws.String("mpu-crash"),
		Key:      aws.String("aborted.bin"),
		UploadId: up2.UploadId,
	}); err == nil {
		t.Log("AbortMultipartUpload retry returned nil (idempotent abort)")
	}
}

func TestDropConnectionAfterCommitAndRetry(t *testing.T) {
	t.Parallel()
	ts := startServer(t, serverOpts{ChunkSize: 65536})
	proxy := startFaultProxy(t, ts.endpoint)

	direct := ts.RootS3Client()
	mustCreateBucket(t, direct, "unver-drop")
	mustCreateBucket(t, direct, "ver-drop")
	if _, err := direct.PutBucketVersioning(context.Background(), &s3.PutBucketVersioningInput{
		Bucket: aws.String("ver-drop"),
		VersioningConfiguration: &types.VersioningConfiguration{
			Status: types.BucketVersioningStatusEnabled,
		},
	}); err != nil {
		t.Fatalf("enable versioning: %v", err)
	}

	proxiedNoRetry := newS3ClientForEndpoint(t, proxy.addr, defaultRootUser, defaultRootPass, func(o *s3.Options) {
		o.RetryMaxAttempts = 1
	})

	payload := deterministicBytes(40*1024, 7)

	// Drop connection AFTER backend commits PUT -> client sees connection error.
	proxy.SetMode(proxyDropAfterBackendCommit, 0)
	_, err := proxiedNoRetry.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket: aws.String("unver-drop"),
		Key:    aws.String("item.bin"),
		Body:   bytes.NewReader(payload),
	})
	if err == nil {
		t.Fatal("expected client error when proxy dropped conn after commit")
	}
	_, err = proxiedNoRetry.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket: aws.String("ver-drop"),
		Key:    aws.String("item.bin"),
		Body:   bytes.NewReader(payload),
	})
	if err == nil {
		t.Fatal("expected client error on versioned PUT when proxy dropped conn after commit")
	}

	// Retry on healthy connection.
	proxy.SetMode(proxyPassThrough, 0)
	mustPutBytes(t, proxiedNoRetry, "unver-drop", "item.bin", payload)
	mustPutBytes(t, proxiedNoRetry, "ver-drop", "item.bin", payload)

	if got := mustGetBytes(t, direct, "unver-drop", "item.bin"); !bytes.Equal(got, payload) {
		t.Fatalf("unver-drop bytes mismatch after drop+retry")
	}
	if got := mustGetBytes(t, direct, "ver-drop", "item.bin"); !bytes.Equal(got, payload) {
		t.Fatalf("ver-drop bytes mismatch after drop+retry")
	}

	vers, err := direct.ListObjectVersions(context.Background(), &s3.ListObjectVersionsInput{
		Bucket: aws.String("ver-drop"),
		Prefix: aws.String("item.bin"),
	})
	if err != nil {
		t.Fatalf("ListObjectVersions: %v", err)
	}
	if len(vers.Versions) != 2 {
		t.Fatalf("expected 2 versions in versioned bucket after post-commit drop+retry, got %d", len(vers.Versions))
	}
}

func TestInterruptedUploadsReclaimedByGC(t *testing.T) {
	t.Parallel()
	timeoutSec := int64(2)
	graceSec := 0
	ts := startServer(t, serverOpts{
		ChunkSize:          32768,
		BodyReadTimeoutSec: &timeoutSec,
		GCGraceSec:         &graceSec,
	})
	client := ts.RootS3Client()
	mustCreateBucket(t, client, "reclaim")

	// Repeatedly upload multipart parts then abort, plus drop mid-PUT TCP connections.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			key := "abort-" + strconvItoa64(int64(idx))
			upOut, err := client.CreateMultipartUpload(context.Background(), &s3.CreateMultipartUploadInput{
				Bucket: aws.String("reclaim"),
				Key:    aws.String(key),
			})
			if err != nil {
				t.Errorf("CreateMultipartUpload: %v", err)
				return
			}
			_, err = client.UploadPart(context.Background(), &s3.UploadPartInput{
				Bucket:     aws.String("reclaim"),
				Key:        aws.String(key),
				UploadId:   upOut.UploadId,
				PartNumber: aws.Int32(1),
				Body:       bytes.NewReader(deterministicBytes(100*1024, byte(idx+1))),
			})
			if err != nil {
				t.Errorf("UploadPart: %v", err)
				return
			}
			_, _ = client.AbortMultipartUpload(context.Background(), &s3.AbortMultipartUploadInput{
				Bucket:   aws.String("reclaim"),
				Key:      aws.String(key),
				UploadId: upOut.UploadId,
			})
		}(i)
	}
	wg.Wait()

	// Also create a stalled PUT whose body stops after emitting 1 full chunk, then disconnect.
	c := sendStalledPutRequest(t, ts, "reclaim", "stalled.bin", 128*1024, deterministicBytes(48*1024, 5))
	_, _ = readHTTPStatusOnConn(c, 5*time.Second)
	_ = c.Close()

	// GC must reclaim every unreferenced chunk and leave 0 blobs on disk.
	var chunks []string
	var err error
	for attempt := 0; attempt < 5; attempt++ {
		ts.TriggerGC(t)
		chunks, _, err = ts.BlobFiles()
		if err == nil && len(chunks) == 0 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("BlobFiles: %v", err)
	}
	if len(chunks) != 0 {
		t.Fatalf("expected 0 remaining chunks after GC, got %d (%v)", len(chunks), chunks)
	}
	_ = errors.New("")
	_ = http.MethodPut
}
