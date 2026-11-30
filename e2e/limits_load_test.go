package e2e

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func TestConfiguredUploadKeyAndListingLimits(t *testing.T) {
	t.Parallel()
	const maxUpload = 131072 // 128 KiB
	ts := startServer(t, serverOpts{
		ChunkSize:      32768,
		MaxUploadBytes: maxUpload,
	})
	client := ts.RootS3ClientNoRetry()
	bucket := "limits"
	mustCreateBucket(t, client, bucket)

	// Exact upload limit succeeds; +1 byte fails cleanly without leaving an object.
	exactData := deterministicBytes(maxUpload, 1)
	mustPutBytes(t, client, bucket, "exact.bin", exactData)
	if got := mustGetBytes(t, client, bucket, "exact.bin"); !bytes.Equal(got, exactData) {
		t.Fatalf("exact max upload roundtrip mismatch")
	}

	overData := deterministicBytes(maxUpload+1, 2)
	if _, err := client.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket: &bucket,
		Key:    aws.String("over.bin"),
		Body:   bytes.NewReader(overData),
	}); err == nil {
		t.Fatal("expected over-limit PUT to fail")
	}
	if _, err := client.HeadObject(context.Background(), &s3.HeadObjectInput{
		Bucket: &bucket,
		Key:    aws.String("over.bin"),
	}); err == nil {
		t.Fatal("over-limit PUT created object")
	}

	// Exact 1024-byte key succeeds; 1025-byte key fails.
	key1024 := strings.Repeat("a", 1024)
	mustPutBytes(t, client, bucket, key1024, []byte("k1024"))
	key1025 := strings.Repeat("a", 1025)
	if _, err := client.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket: &bucket,
		Key:    aws.String(key1025),
		Body:   bytes.NewReader([]byte("k1025")),
	}); err == nil {
		t.Fatal("expected 1025-byte key to be rejected")
	}
}

func TestSustainedMixedLoadWithGCAndMetrics(t *testing.T) {
	t.Parallel()
	grace := 0
	ts := startServer(t, serverOpts{
		ChunkSize:     32768,
		GCGraceSec:    &grace,
		GCIntervalSec: 1,
		EnableMetrics: true,
	})
	client := ts.RootS3Client()
	bucket := "load-gc"
	mustCreateBucket(t, client, bucket)

	ctx, cancel := context.WithTimeout(context.Background(), 2500*time.Millisecond)
	defer cancel()

	var opErrs atomic.Int64
	var totalOps atomic.Int64
	var wg sync.WaitGroup

	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; ctx.Err() == nil; i++ {
				key := fmt.Sprintf("w%d/item-%02d.bin", worker, i%8)
				payload := deterministicBytes(40*1024+(i%3)*1024, byte(worker+i))
				if _, err := client.PutObject(context.Background(), &s3.PutObjectInput{
					Bucket: &bucket,
					Key:    &key,
					Body:   bytes.NewReader(payload),
				}); err != nil {
					opErrs.Add(1)
					t.Errorf("worker %d PUT %s: %v", worker, key, err)
					return
				}
				totalOps.Add(1)

				got := mustGetBytes(t, client, bucket, key)
				if !bytes.Equal(got, payload) {
					opErrs.Add(1)
					t.Errorf("worker %d GET %s byte mismatch", worker, key)
					return
				}
				totalOps.Add(1)

				if i%4 == 3 {
					if _, err := client.ListObjectsV2(context.Background(), &s3.ListObjectsV2Input{
						Bucket: &bucket,
						Prefix: aws.String(fmt.Sprintf("w%d/", worker)),
					}); err != nil {
						opErrs.Add(1)
						t.Errorf("worker %d LIST: %v", worker, err)
						return
					}
					if _, err := client.DeleteObject(context.Background(), &s3.DeleteObjectInput{
						Bucket: &bucket,
						Key:    &key,
					}); err != nil {
						opErrs.Add(1)
						t.Errorf("worker %d DELETE %s: %v", worker, key, err)
						return
					}
					totalOps.Add(2)
				}
			}
		}(w)
	}
	wg.Wait()
	if opErrs.Load() > 0 {
		t.Fatalf("sustained mixed load recorded %d errors", opErrs.Load())
	}
	if totalOps.Load() == 0 {
		t.Fatal("expected non-zero operations during load test")
	}

	// Clean up all remaining objects and verify GC reclaims every chunk + metrics are populated.
	var token *string
	for {
		listOut, err := client.ListObjectsV2(context.Background(), &s3.ListObjectsV2Input{
			Bucket:            &bucket,
			ContinuationToken: token,
		})
		if err != nil {
			t.Fatalf("cleanup ListObjectsV2: %v", err)
		}
		for _, obj := range listOut.Contents {
			_, _ = client.DeleteObject(context.Background(), &s3.DeleteObjectInput{Bucket: &bucket, Key: obj.Key})
		}
		if !aws.ToBool(listOut.IsTruncated) {
			break
		}
		token = listOut.NextContinuationToken
	}
	ts.TriggerGC(t)

	chunks, temps, err := ts.BlobFiles()
	if err != nil {
		t.Fatalf("BlobFiles: %v", err)
	}
	if len(chunks) != 0 || len(temps) != 0 {
		t.Fatalf("expected 0 chunks/temps after sustained load cleanup, got chunks=%d temps=%d", len(chunks), len(temps))
	}

	metricsOut := ts.MetricsText(t)
	for _, needle := range []string{
		"fs_http_requests_total",
		"fs_gc_runs_total",
		"fs_runtime_goroutines",
		"process_resident_memory_bytes",
	} {
		if !strings.Contains(metricsOut, needle) {
			t.Fatalf("metrics output missing %q", needle)
		}
	}

	// On Linux verify open FD count of child process is well bounded (< 256).
	if ts.cmd != nil && ts.cmd.Process != nil {
		fdEntries, fdErr := os.ReadDir("/proc/" + strconv.Itoa(ts.cmd.Process.Pid) + "/fd")
		if fdErr == nil && len(fdEntries) > 256 {
			t.Fatalf("excessive open FDs after traffic subsided: %d", len(fdEntries))
		}
	}
}
