package e2e

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

func TestSnapshotBackupRestoreAndCorruptionRejection(t *testing.T) {
	t.Parallel()
	ts := startServer(t, serverOpts{ChunkSize: 32768})
	client := ts.RootS3Client()
	bucket := "snap-bucket"
	mustCreateBucket(t, client, bucket)
	if _, err := client.PutBucketVersioning(context.Background(), &s3.PutBucketVersioningInput{
		Bucket: &bucket,
		VersioningConfiguration: &types.VersioningConfiguration{
			Status: types.BucketVersioningStatusEnabled,
		},
	}); err != nil {
		t.Fatalf("enable versioning: %v", err)
	}

	v1 := deterministicBytes(70*1024, 1)
	v2 := deterministicBytes(80*1024, 2)
	v1Out := mustPutBytes(t, client, bucket, "ver.bin", v1)
	mustPutBytes(t, client, bucket, "ver.bin", v2)
	mustPutBytes(t, client, bucket, "gone.bin", []byte("delete-me"))
	if _, err := client.DeleteObject(context.Background(), &s3.DeleteObjectInput{
		Bucket: &bucket,
		Key:    aws.String("gone.bin"),
	}); err != nil {
		t.Fatalf("DeleteObject gone.bin: %v", err)
	}

	// Create a scoped user whose identity & policy must also survive backup/restore.
	out, err := ts.RunAdminCLI("user", "create", "--access-key", "snap-reader", "--role", "readonly", "--bucket", bucket, "--json")
	if err != nil {
		t.Fatalf("admin user create: %v\n%s", err, out)
	}
	var snapSecret string
	// Extract secretKey from JSON cleanly without failing on ordering.
	for _, line := range bytes.Split([]byte(out), []byte("\n")) {
		if bytes.Contains(line, []byte(`"secretKey"`)) {
			parts := bytes.SplitN(line, []byte(":"), 2)
			if len(parts) == 2 {
				snapSecret = string(bytes.Trim(bytes.TrimSpace(parts[1]), `",`))
			}
		}
	}
	if snapSecret == "" {
		t.Fatalf("failed to parse snap-reader secretKey from %s", out)
	}

	// Stop server before taking offline snapshot.
	ts.Stop()

	snapDir := t.TempDir()
	snapPath := filepath.Join(snapDir, "backup.tar.gz")
	if out, err := runOfflineCLI(t, "admin", "snapshot", "create", "--data-path", ts.dataPath, "--out", snapPath); err != nil {
		t.Fatalf("snapshot create: %v\n%s", err, out)
	}
	if out, err := runOfflineCLI(t, "admin", "snapshot", "inspect", "--file", snapPath); err != nil {
		t.Fatalf("snapshot inspect: %v\n%s", err, out)
	}

	// Corrupt snapshot copy (truncate) -> inspect & restore must reject it.
	rawSnap, err := os.ReadFile(snapPath)
	if err != nil {
		t.Fatalf("read snapshot: %v", err)
	}
	badSnap := filepath.Join(snapDir, "corrupt.tar.gz")
	if err := os.WriteFile(badSnap, rawSnap[:len(rawSnap)/2], 0o644); err != nil {
		t.Fatalf("write corrupt snapshot: %v", err)
	}
	if _, err := runOfflineCLI(t, "admin", "snapshot", "inspect", "--file", badSnap); err == nil {
		t.Fatal("corrupt snapshot passed inspect unexpectedly")
	}
	if _, err := runOfflineCLI(t, "admin", "snapshot", "restore", "--file", badSnap, "--data-path", filepath.Join(snapDir, "bad-restore"), "--force"); err == nil {
		t.Fatal("corrupt snapshot passed restore unexpectedly")
	}

	// Restore clean snapshot into fresh directory and start a fresh server on it.
	restoreDir := filepath.Join(snapDir, "restored-data")
	if out, err := runOfflineCLI(t, "admin", "snapshot", "restore", "--file", snapPath, "--data-path", restoreDir, "--force"); err != nil {
		t.Fatalf("snapshot restore: %v\n%s", err, out)
	}

	restoredSrv := startServer(t, serverOpts{DataPath: restoreDir, ChunkSize: 32768})
	rClient := restoredSrv.S3Client("snap-reader", snapSecret)

	if got := mustGetBytes(t, rClient, bucket, "ver.bin"); !bytes.Equal(got, v2) {
		t.Fatalf("restored latest ver.bin mismatch")
	}
	gotV1, err := rClient.GetObject(context.Background(), &s3.GetObjectInput{
		Bucket:    &bucket,
		Key:       aws.String("ver.bin"),
		VersionId: v1Out.VersionId,
	})
	if err != nil {
		t.Fatalf("restored v1 GetObject: %v", err)
	}
	v1Bytes, _ := io.ReadAll(gotV1.Body)
	_ = gotV1.Body.Close()
	if !bytes.Equal(v1Bytes, v1) {
		t.Fatalf("restored v1 bytes mismatch")
	}
	if _, err := rClient.GetObject(context.Background(), &s3.GetObjectInput{
		Bucket: &bucket,
		Key:    aws.String("gone.bin"),
	}); err == nil {
		t.Fatal("restored delete marker did not hide gone.bin")
	}
}

func TestChunkSizeChangeAcrossRestart(t *testing.T) {
	t.Parallel()
	ts := startServer(t, serverOpts{ChunkSize: 65536})
	client := ts.RootS3Client()
	bucket := "chunk-resize"
	mustCreateBucket(t, client, bucket)

	oldData := deterministicBytes(200*1024, 3)
	mustPutBytes(t, client, bucket, "old-64k.bin", oldData)

	part1 := deterministicBytes(5<<20, 4)
	part2 := deterministicBytes(100<<10, 5)
	mpuFull := append(append([]byte(nil), part1...), part2...)
	upOut, err := client.CreateMultipartUpload(context.Background(), &s3.CreateMultipartUploadInput{
		Bucket: &bucket,
		Key:    aws.String("old-mpu.bin"),
	})
	if err != nil {
		t.Fatalf("CreateMultipartUpload: %v", err)
	}
	u1, err := client.UploadPart(context.Background(), &s3.UploadPartInput{
		Bucket: &bucket, Key: aws.String("old-mpu.bin"), UploadId: upOut.UploadId, PartNumber: aws.Int32(1), Body: bytes.NewReader(part1),
	})
	if err != nil {
		t.Fatalf("UploadPart 1: %v", err)
	}
	u2, err := client.UploadPart(context.Background(), &s3.UploadPartInput{
		Bucket: &bucket, Key: aws.String("old-mpu.bin"), UploadId: upOut.UploadId, PartNumber: aws.Int32(2), Body: bytes.NewReader(part2),
	})
	if err != nil {
		t.Fatalf("UploadPart 2: %v", err)
	}
	if _, err := client.CompleteMultipartUpload(context.Background(), &s3.CompleteMultipartUploadInput{
		Bucket: &bucket, Key: aws.String("old-mpu.bin"), UploadId: upOut.UploadId,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: []types.CompletedPart{
			{PartNumber: aws.Int32(1), ETag: u1.ETag},
			{PartNumber: aws.Int32(2), ETag: u2.ETag},
		}},
	}); err != nil {
		t.Fatalf("CompleteMultipartUpload: %v", err)
	}

	// Restart with 4x smaller CHUNK_SIZE=16384!
	ts = ts.Restart(serverOpts{ChunkSize: 16384})
	client = ts.RootS3Client()

	newData := deterministicBytes(90*1024, 8)
	mustPutBytes(t, client, bucket, "new-16k.bin", newData)

	if got := mustGetBytes(t, client, bucket, "old-64k.bin"); !bytes.Equal(got, oldData) {
		t.Fatalf("old-64k.bin full GET mismatch after CHUNK_SIZE change")
	}
	if got := mustGetBytes(t, client, bucket, "new-16k.bin"); !bytes.Equal(got, newData) {
		t.Fatalf("new-16k.bin full GET mismatch")
	}

	// Cross old 64KiB chunk boundary on old-64k.bin AND cross part boundary on old-mpu.bin!
	rangeChecks := []struct {
		key  string
		hdr  string
		want []byte
	}{
		{"old-64k.bin", fmt.Sprintf("bytes=%d-%d", 65536-200, 65536+399), oldData[65536-200 : 65536+400]},
		{"old-mpu.bin", fmt.Sprintf("bytes=%d-%d", (5<<20)-500, (5<<20)+499), mpuFull[(5<<20)-500 : (5<<20)+500]},
	}
	for _, rc := range rangeChecks {
		out, err := client.GetObject(context.Background(), &s3.GetObjectInput{
			Bucket: &bucket,
			Key:    aws.String(rc.key),
			Range:  aws.String(rc.hdr),
		})
		if err != nil {
			t.Fatalf("%s range %s: %v", rc.key, rc.hdr, err)
		}
		got, _ := io.ReadAll(out.Body)
		_ = out.Body.Close()
		if !bytes.Equal(got, rc.want) {
			t.Fatalf("%s range %s mismatch (got=%d want=%d)", rc.key, rc.hdr, len(got), len(rc.want))
		}
	}
}
