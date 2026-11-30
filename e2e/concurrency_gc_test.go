package e2e

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

func TestConcurrentReadVsOverwriteAndDelete(t *testing.T) {
	t.Parallel()
	ts := startServer(t, serverOpts{ChunkSize: 32768})
	client := ts.RootS3ClientNoRetry()
	bucket := "race-rw"
	mustCreateBucket(t, client, bucket)

	const objSize = 128 * 1024
	makePattern := func(tag byte) []byte {
		return bytes.Repeat([]byte{tag}, objSize)
	}
	mustPutBytes(t, client, bucket, "hot.bin", makePattern(1))

	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()

	var errs atomic.Int64
	var reads atomic.Int64
	var wg sync.WaitGroup

	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				out, err := client.GetObject(context.Background(), &s3.GetObjectInput{
					Bucket: &bucket,
					Key:    aws.String("hot.bin"),
				})
				if err != nil {
					continue
				}
				data, readErr := io.ReadAll(out.Body)
				_ = out.Body.Close()
				if readErr != nil {
					continue
				}
				if len(data) != objSize {
					errs.Add(1)
					t.Errorf("read mixed/wrong size=%d want=%d", len(data), objSize)
					return
				}
				first := data[0]
				for i, b := range data {
					if b != first {
						errs.Add(1)
						t.Errorf("mixed bytes detected at offset %d: got 0x%02x want 0x%02x", i, b, first)
						return
					}
				}
				reads.Add(1)
			}
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		tag := byte(2)
		for iter := 0; ctx.Err() == nil; iter++ {
			if _, err := client.PutObject(context.Background(), &s3.PutObjectInput{
				Bucket: &bucket,
				Key:    aws.String("hot.bin"),
				Body:   bytes.NewReader(makePattern(tag)),
			}); err != nil {
				errs.Add(1)
				t.Errorf("overwrite failed: %v", err)
				return
			}
			tag++
			if tag == 0 {
				tag = 1
			}
			if iter%5 == 4 {
				_, _ = client.DeleteObject(context.Background(), &s3.DeleteObjectInput{
					Bucket: &bucket,
					Key:    aws.String("hot.bin"),
				})
			}
		}
	}()

	wg.Wait()
	if errs.Load() > 0 {
		t.Fatalf("concurrency invariants violated (%d errors)", errs.Load())
	}
	if reads.Load() == 0 {
		t.Fatal("expected at least one verified concurrent read")
	}
}

func TestConcurrentConditionalCopyAndMultipartRaces(t *testing.T) {
	t.Parallel()
	ts := startServer(t, serverOpts{ChunkSize: 65536})
	client := ts.RootS3ClientNoRetry()
	bucket := "race-cond"
	mustCreateBucket(t, client, bucket)

	// 1. 8 goroutines race If-None-Match: * on same key -> exactly 1 wins.
	var wins atomic.Int32
	var startGate sync.WaitGroup
	startGate.Add(1)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			startGate.Wait()
			_, err := client.PutObject(context.Background(), &s3.PutObjectInput{
				Bucket:      &bucket,
				Key:         aws.String("once.bin"),
				IfNoneMatch: aws.String("*"),
				Body:        bytes.NewReader([]byte(fmt.Sprintf("winner-%d", idx))),
			})
			if err == nil {
				wins.Add(1)
			}
		}(i)
	}
	startGate.Done()
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("If-None-Match=* concurrent wins = %d, want exactly 1", wins.Load())
	}

	// 2. Copy vs source deletion -> destination either matches full source bytes or doesn't exist.
	srcData := deterministicBytes(100*1024, 3)
	for i := 0; i < 10; i++ {
		srcKey := fmt.Sprintf("src-%d.bin", i)
		dstKey := fmt.Sprintf("dst-%d.bin", i)
		mustPutBytes(t, client, bucket, srcKey, srcData)

		var gate sync.WaitGroup
		gate.Add(1)
		var copyErr error
		var raceWG sync.WaitGroup
		raceWG.Add(2)
		go func() {
			defer raceWG.Done()
			gate.Wait()
			_, copyErr = client.CopyObject(context.Background(), &s3.CopyObjectInput{
				Bucket:     &bucket,
				Key:        &dstKey,
				CopySource: aws.String(bucket + "/" + srcKey),
			})
		}()
		go func() {
			defer raceWG.Done()
			gate.Wait()
			_, _ = client.DeleteObject(context.Background(), &s3.DeleteObjectInput{
				Bucket: &bucket,
				Key:    &srcKey,
			})
		}()
		gate.Done()
		raceWG.Wait()

		if copyErr == nil {
			if got := mustGetBytes(t, client, bucket, dstKey); !bytes.Equal(got, srcData) {
				t.Fatalf("raced CopyObject succeeded with mismatched bytes")
			}
		}
	}

	// 3. CompleteMultipartUpload vs AbortMultipartUpload -> deterministic clean outcome.
	partData := deterministicBytes(5<<20, 4)
	for i := 0; i < 4; i++ {
		key := fmt.Sprintf("mpu-race-%d.bin", i)
		upOut, err := client.CreateMultipartUpload(context.Background(), &s3.CreateMultipartUploadInput{
			Bucket: &bucket,
			Key:    &key,
		})
		if err != nil {
			t.Fatalf("CreateMultipartUpload: %v", err)
		}
		u1, err := client.UploadPart(context.Background(), &s3.UploadPartInput{
			Bucket:     &bucket,
			Key:        &key,
			UploadId:   upOut.UploadId,
			PartNumber: aws.Int32(1),
			Body:       bytes.NewReader(partData),
		})
		if err != nil {
			t.Fatalf("UploadPart: %v", err)
		}

		var gate sync.WaitGroup
		gate.Add(1)
		var compErr error
		var raceWG sync.WaitGroup
		raceWG.Add(2)
		go func() {
			defer raceWG.Done()
			gate.Wait()
			_, compErr = client.CompleteMultipartUpload(context.Background(), &s3.CompleteMultipartUploadInput{
				Bucket:   &bucket,
				Key:      &key,
				UploadId: upOut.UploadId,
				MultipartUpload: &types.CompletedMultipartUpload{
					Parts: []types.CompletedPart{{PartNumber: aws.Int32(1), ETag: u1.ETag}},
				},
			})
		}()
		go func() {
			defer raceWG.Done()
			gate.Wait()
			_, _ = client.AbortMultipartUpload(context.Background(), &s3.AbortMultipartUploadInput{
				Bucket:   &bucket,
				Key:      &key,
				UploadId: upOut.UploadId,
			})
		}()
		gate.Done()
		raceWG.Wait()

		if compErr == nil {
			if got := mustGetBytes(t, client, bucket, key); !bytes.Equal(got, partData) {
				t.Fatalf("raced CompleteMultipartUpload produced corrupt object")
			}
		} else {
			if _, err := client.HeadObject(context.Background(), &s3.HeadObjectInput{Bucket: &bucket, Key: &key}); err == nil {
				t.Fatalf("raced aborted upload should not exist")
			}
		}
	}
}

func TestLiveGCUnderActiveIOAndSlowReaders(t *testing.T) {
	t.Parallel()
	grace := 0
	ts := startServer(t, serverOpts{ChunkSize: 32768, GCGraceSec: &grace})
	client := ts.RootS3Client()
	bucket := "gc-live"
	mustCreateBucket(t, client, bucket)

	// Hold an open slow reader while deleting its key and running GC repeatedly.
	slowPayload := deterministicBytes(1024*1024, 6) // 32 chunks
	mustPutBytes(t, client, bucket, "slow.bin", slowPayload)

	slowOut, err := client.GetObject(context.Background(), &s3.GetObjectInput{
		Bucket: &bucket,
		Key:    aws.String("slow.bin"),
	})
	if err != nil {
		t.Fatalf("open slow reader: %v", err)
	}
	firstBuf := make([]byte, 1024)
	if _, err := io.ReadFull(slowOut.Body, firstBuf); err != nil {
		_ = slowOut.Body.Close()
		t.Fatalf("read slow prefix: %v", err)
	}

	// Delete slow.bin and trigger GC while slow reader has only read 1 KiB!
	if _, err := client.DeleteObject(context.Background(), &s3.DeleteObjectInput{
		Bucket: &bucket,
		Key:    aws.String("slow.bin"),
	}); err != nil {
		_ = slowOut.Body.Close()
		t.Fatalf("DeleteObject slow.bin: %v", err)
	}

	var ioWG sync.WaitGroup
	var ioErr atomic.Int64
	liveKeys := make([]string, 8)
	for i := range liveKeys {
		k := fmt.Sprintf("live-%d.bin", i)
		liveKeys[i] = k
		ioWG.Add(1)
		go func(key string, idx int) {
			defer ioWG.Done()
			payload := deterministicBytes(90*1024, byte(idx+10))
			if _, err := client.PutObject(context.Background(), &s3.PutObjectInput{
				Bucket: &bucket,
				Key:    &key,
				Body:   bytes.NewReader(payload),
			}); err != nil {
				ioErr.Add(1)
				t.Errorf("live PUT %s: %v", key, err)
				return
			}
			out, err := client.GetObject(context.Background(), &s3.GetObjectInput{Bucket: &bucket, Key: &key})
			if err != nil {
				ioErr.Add(1)
				t.Errorf("live GET %s: %v", key, err)
				return
			}
			got, readErr := io.ReadAll(out.Body)
			_ = out.Body.Close()
			if readErr != nil || !bytes.Equal(got, payload) {
				ioErr.Add(1)
				t.Errorf("live object %s corrupted during concurrent GC: readErr=%v", key, readErr)
			}
		}(k, i)
	}
	ts.TriggerGC(t)
	ioWG.Wait()
	if ioErr.Load() > 0 {
		t.Fatalf("concurrent GC worker error count = %d", ioErr.Load())
	}

	// Finish reading slow.bin -> all remaining chunks must still arrive intact!
	rest, err := io.ReadAll(slowOut.Body)
	_ = slowOut.Body.Close()
	if err != nil {
		t.Fatalf("finish slow reader after delete+GC: %v", err)
	}
	fullSlow := append(firstBuf, rest...)
	if !bytes.Equal(fullSlow, slowPayload) {
		t.Fatalf("slow reader received corrupted bytes after concurrent delete+GC (got=%d want=%d)", len(fullSlow), len(slowPayload))
	}

	// Cleanup all live keys and trigger GC -> 0 blobs remain.
	for _, k := range liveKeys {
		_, _ = client.DeleteObject(context.Background(), &s3.DeleteObjectInput{Bucket: &bucket, Key: &k})
	}
	ts.TriggerGC(t)

	chunks, _, err := ts.BlobFiles()
	if err != nil {
		t.Fatalf("BlobFiles: %v", err)
	}
	if len(chunks) != 0 {
		t.Fatalf("expected 0 chunks after deleting all objects & triggering GC, got %d", len(chunks))
	}
	_ = errors.New("")
}
