package e2e

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

func TestIntegrityExactByteRoundTrips(t *testing.T) {
	t.Parallel()
	const chunkSize = 16384
	ts := startServer(t, serverOpts{ChunkSize: chunkSize})
	client := ts.RootS3Client()
	mustCreateBucket(t, client, "integrity-rt")

	sizes := []int{0, 1, chunkSize - 1, chunkSize, chunkSize + 1, 2*chunkSize + 17}
	for i, sz := range sizes {
		key := fmt.Sprintf("obj-%d.bin", sz)
		payload := deterministicBytes(sz, byte(i+1))
		putOut := mustPutBytes(t, client, "integrity-rt", key, payload)
		if putOut.ETag == nil || *putOut.ETag == "" {
			t.Fatalf("size=%d empty ETag", sz)
		}

		headOut, err := client.HeadObject(context.Background(), &s3.HeadObjectInput{
			Bucket: aws.String("integrity-rt"),
			Key:    aws.String(key),
		})
		if err != nil {
			t.Fatalf("size=%d HeadObject: %v", sz, err)
		}
		if aws.ToInt64(headOut.ContentLength) != int64(sz) {
			t.Fatalf("size=%d Head ContentLength=%d", sz, aws.ToInt64(headOut.ContentLength))
		}

		got := mustGetBytes(t, client, "integrity-rt", key)
		if !bytes.Equal(got, payload) {
			t.Fatalf("size=%d round-trip byte mismatch (got len=%d)", sz, len(got))
		}
	}
}

func TestIntegrityBadChecksumAndStreamingRejection(t *testing.T) {
	t.Parallel()
	ts := startServer(t, serverOpts{ChunkSize: 16384})
	client := ts.RootS3Client()
	mustCreateBucket(t, client, "bad-hash")
	if _, err := client.PutBucketVersioning(context.Background(), &s3.PutBucketVersioningInput{
		Bucket: aws.String("bad-hash"),
		VersioningConfiguration: &types.VersioningConfiguration{
			Status: types.BucketVersioningStatusEnabled,
		},
	}); err != nil {
		t.Fatalf("PutBucketVersioning: %v", err)
	}

	orig := []byte("original-safe-payload-bytes")
	mustPutBytes(t, client, "bad-hash", "target.bin", orig)

	// 1. Signed PUT whose declared x-amz-content-sha256 disagrees with the actual wire body.
	signedBody := []byte("0123456789abcdef0123456789abcdef")
	badBody := []byte("TAMPERED6789abcdef0123456789abcd")
	amzDate := time.Now().UTC().Format("20060102T150405Z")
	req, err := http.NewRequest(http.MethodPut, ts.endpoint+"/bad-hash/target.bin", bytes.NewReader(signedBody))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("x-amz-date", amzDate)
	if err := signHTTPRequest(req, awsCredentials(defaultRootUser, defaultRootPass), sha256Hex(signedBody)); err != nil {
		t.Fatalf("sign: %v", err)
	}
	// Replace body AFTER signing while keeping the signed SHA-256 header.
	req.Body = io.NopCloser(bytes.NewReader(badBody))
	req.ContentLength = int64(len(badBody))
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("Do tampered fixed PUT: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest && resp.StatusCode != http.StatusForbidden {
		t.Fatalf("tampered fixed PUT status=%d, want 400 or 403", resp.StatusCode)
	}

	// 2. Signed streaming PUT (STREAMING-AWS4-HMAC-SHA256-PAYLOAD) with corrupted chunk signature.
	streamStatus := sendCorruptSignedStreamingPut(t, ts, "bad-hash", "target.bin", []byte("streaming-chunk-data"))
	if streamStatus != http.StatusBadRequest && streamStatus != http.StatusForbidden {
		t.Fatalf("tampered streaming PUT status=%d, want 400 or 403", streamStatus)
	}

	// 3. Multipart UploadPart with mismatched payload hash -> rejected and parts list remains empty.
	upOut, err := client.CreateMultipartUpload(context.Background(), &s3.CreateMultipartUploadInput{
		Bucket: aws.String("bad-hash"),
		Key:    aws.String("mpu-target.bin"),
	})
	if err != nil {
		t.Fatalf("CreateMultipartUpload: %v", err)
	}
	partReq, err := http.NewRequest(http.MethodPut, ts.endpoint+"/bad-hash/mpu-target.bin?uploadId="+*upOut.UploadId+"&partNumber=1", bytes.NewReader(signedBody))
	if err != nil {
		t.Fatalf("NewRequest UploadPart: %v", err)
	}
	if err := signHTTPRequest(partReq, awsCredentials(defaultRootUser, defaultRootPass), sha256Hex(signedBody)); err != nil {
		t.Fatalf("sign UploadPart: %v", err)
	}
	partReq.Body = io.NopCloser(bytes.NewReader(badBody))
	partReq.ContentLength = int64(len(badBody))
	partResp, err := (&http.Client{Timeout: 10 * time.Second}).Do(partReq)
	if err != nil {
		t.Fatalf("Do tampered UploadPart: %v", err)
	}
	_ = partResp.Body.Close()
	if partResp.StatusCode != http.StatusBadRequest && partResp.StatusCode != http.StatusForbidden {
		t.Fatalf("tampered UploadPart status=%d, want 400 or 403", partResp.StatusCode)
	}
	partsOut, err := client.ListParts(context.Background(), &s3.ListPartsInput{
		Bucket:   aws.String("bad-hash"),
		Key:      aws.String("mpu-target.bin"),
		UploadId: upOut.UploadId,
	})
	if err != nil {
		t.Fatalf("ListParts: %v", err)
	}
	if len(partsOut.Parts) != 0 {
		t.Fatalf("expected 0 parts after rejected UploadPart, got %d", len(partsOut.Parts))
	}

	// 4. Validly signed PUT (valid x-amz-content-sha256 matching wire body) with incorrect Content-MD5 -> BadDigest, no new version.
	validWireBody := []byte("validly-signed-body-wrong-md5-or-checksum")
	wrongMD5 := md5.Sum([]byte("some-other-payload"))
	respBadMD5, err := ts.SignedHTTPRequest(
		context.Background(),
		http.MethodPut,
		"/bad-hash/target.bin",
		defaultRootUser,
		defaultRootPass,
		validWireBody,
		map[string]string{
			"Content-MD5": base64.StdEncoding.EncodeToString(wrongMD5[:]),
		},
	)
	if err != nil {
		t.Fatalf("SignedHTTPRequest bad Content-MD5: %v", err)
	}
	badMD5Body, _ := io.ReadAll(respBadMD5.Body)
	_ = respBadMD5.Body.Close()
	if respBadMD5.StatusCode != http.StatusBadRequest || !strings.Contains(string(badMD5Body), "<Code>BadDigest</Code>") {
		t.Fatalf("signed PUT wrong Content-MD5 = (%d, %s), want 400 BadDigest", respBadMD5.StatusCode, string(badMD5Body))
	}

	// 5. Validly signed PUT with incorrect x-amz-checksum-sha256 -> BadDigest, no new version.
	wrongSHA256 := sha256.Sum256([]byte("some-other-payload"))
	respBadSHA, err := ts.SignedHTTPRequest(
		context.Background(),
		http.MethodPut,
		"/bad-hash/target.bin",
		defaultRootUser,
		defaultRootPass,
		validWireBody,
		map[string]string{
			"x-amz-checksum-sha256": base64.StdEncoding.EncodeToString(wrongSHA256[:]),
		},
	)
	if err != nil {
		t.Fatalf("SignedHTTPRequest bad x-amz-checksum-sha256: %v", err)
	}
	badSHABody, _ := io.ReadAll(respBadSHA.Body)
	_ = respBadSHA.Body.Close()
	if respBadSHA.StatusCode != http.StatusBadRequest || !strings.Contains(string(badSHABody), "<Code>BadDigest</Code>") {
		t.Fatalf("signed PUT wrong x-amz-checksum-sha256 = (%d, %s), want 400 BadDigest", respBadSHA.StatusCode, string(badSHABody))
	}

	// 6. Unsigned streaming trailer PUT with incorrect CRC32 trailer -> BadDigest, no new version.
	wrongCRC := make([]byte, 4)
	binary.BigEndian.PutUint32(wrongCRC, crc32.ChecksumIEEE([]byte("wrong-payload-for-crc32")))
	trailerPayload := []byte("unsigned-streaming-body-with-bad-crc")
	var unsignedChunked bytes.Buffer
	fmt.Fprintf(&unsignedChunked, "%x\r\n", len(trailerPayload))
	unsignedChunked.Write(trailerPayload)
	unsignedChunked.WriteString("\r\n0\r\n")
	unsignedChunked.WriteString("x-amz-checksum-crc32:" + base64.StdEncoding.EncodeToString(wrongCRC) + "\r\n\r\n")

	trailerReq, err := http.NewRequest(http.MethodPut, ts.endpoint+"/bad-hash/target.bin", bytes.NewReader(unsignedChunked.Bytes()))
	if err != nil {
		t.Fatalf("NewRequest unsigned trailer PUT: %v", err)
	}
	trailerReq.ContentLength = int64(unsignedChunked.Len())
	trailerReq.Header.Set("Content-Encoding", "aws-chunked")
	trailerReq.Header.Set("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER")
	trailerReq.Header.Set("x-amz-decoded-content-length", strconvItoa64(int64(len(trailerPayload))))
	trailerReq.Header.Set("x-amz-trailer", "x-amz-checksum-crc32")
	trailerReq.Header.Set("x-amz-date", time.Now().UTC().Format("20060102T150405Z"))
	if err := signHTTPRequest(trailerReq, awsCredentials(defaultRootUser, defaultRootPass), "STREAMING-UNSIGNED-PAYLOAD-TRAILER"); err != nil {
		t.Fatalf("sign unsigned trailer PUT: %v", err)
	}
	trailerResp, err := (&http.Client{Timeout: 10 * time.Second}).Do(trailerReq)
	if err != nil {
		t.Fatalf("Do unsigned trailer PUT: %v", err)
	}
	badTrailerBody, _ := io.ReadAll(trailerResp.Body)
	_ = trailerResp.Body.Close()
	if trailerResp.StatusCode != http.StatusBadRequest || !strings.Contains(string(badTrailerBody), "<Code>BadDigest</Code>") {
		t.Fatalf("unsigned trailer PUT wrong CRC32 = (%d, %s), want 400 BadDigest", trailerResp.StatusCode, string(badTrailerBody))
	}

	// Verify existing object was never replaced or versioned by rejected uploads.
	if got := mustGetBytes(t, client, "bad-hash", "target.bin"); !bytes.Equal(got, orig) {
		t.Fatalf("existing object mutated by rejected uploads")
	}
	versOut, err := client.ListObjectVersions(context.Background(), &s3.ListObjectVersionsInput{
		Bucket: aws.String("bad-hash"),
		Prefix: aws.String("target.bin"),
	})
	if err != nil {
		t.Fatalf("ListObjectVersions: %v", err)
	}
	if len(versOut.Versions) != 1 {
		t.Fatalf("target.bin versions count = %d, want 1", len(versOut.Versions))
	}
}

func sendCorruptSignedStreamingPut(t *testing.T, ts *testServer, bucket, key string, chunkData []byte) int {
	t.Helper()
	now := time.Now().UTC()
	amzDate := now.Format("20060102T150405Z")
	dateStamp := now.Format("20060102")
	scope := fmt.Sprintf("%s/%s/s3/aws4_request", dateStamp, defaultRegion)
	host := ts.endpoint[len("http://"):]

	req, err := http.NewRequest(http.MethodPut, ts.endpoint+"/"+bucket+"/"+key, nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Host = host
	req.Header.Set("x-amz-date", amzDate)
	req.Header.Set("x-amz-decoded-content-length", strconvItoa64(int64(len(chunkData))))
	if err := signHTTPRequest(req, awsCredentials(defaultRootUser, defaultRootPass), "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"); err != nil {
		t.Fatalf("SignHTTP streaming: %v", err)
	}

	// Derive bogus chunk signature directly so it is syntactically valid hex but mismatches chain.
	mac := hmac.New(sha256.New, []byte("wrong-key"))
	mac.Write([]byte(scope))
	badSig := hex.EncodeToString(mac.Sum(nil))

	var body bytes.Buffer
	fmt.Fprintf(&body, "%x;chunk-signature=%s\r\n", len(chunkData), badSig)
	body.Write(chunkData)
	body.WriteString("\r\n0;chunk-signature=" + badSig + "\r\n\r\n")

	req.Body = io.NopCloser(&body)
	req.ContentLength = int64(body.Len())
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("Do corrupt streaming PUT: %v", err)
	}
	defer resp.Body.Close()
	return resp.StatusCode
}

func TestIntegrityRangesAcrossChunksAndMultipart(t *testing.T) {
	t.Parallel()
	const chunkSize = 1 << 20 // 1 MiB
	ts := startServer(t, serverOpts{ChunkSize: chunkSize})
	client := ts.RootS3Client()
	mustCreateBucket(t, client, "ranges")

	part1 := deterministicBytes(5<<20, 1) // 5 MiB = 5 chunks
	part2 := deterministicBytes(200<<10, 2)
	full := append(append([]byte(nil), part1...), part2...)

	upOut, err := client.CreateMultipartUpload(context.Background(), &s3.CreateMultipartUploadInput{
		Bucket: aws.String("ranges"),
		Key:    aws.String("mpu.bin"),
	})
	if err != nil {
		t.Fatalf("CreateMultipartUpload: %v", err)
	}
	u1, err := client.UploadPart(context.Background(), &s3.UploadPartInput{
		Bucket:     aws.String("ranges"),
		Key:        aws.String("mpu.bin"),
		UploadId:   upOut.UploadId,
		PartNumber: aws.Int32(1),
		Body:       bytes.NewReader(part1),
	})
	if err != nil {
		t.Fatalf("UploadPart 1: %v", err)
	}
	u2, err := client.UploadPart(context.Background(), &s3.UploadPartInput{
		Bucket:     aws.String("ranges"),
		Key:        aws.String("mpu.bin"),
		UploadId:   upOut.UploadId,
		PartNumber: aws.Int32(2),
		Body:       bytes.NewReader(part2),
	})
	if err != nil {
		t.Fatalf("UploadPart 2: %v", err)
	}
	if _, err := client.CompleteMultipartUpload(context.Background(), &s3.CompleteMultipartUploadInput{
		Bucket:   aws.String("ranges"),
		Key:      aws.String("mpu.bin"),
		UploadId: upOut.UploadId,
		MultipartUpload: &types.CompletedMultipartUpload{
			Parts: []types.CompletedPart{
				{PartNumber: aws.Int32(1), ETag: u1.ETag},
				{PartNumber: aws.Int32(2), ETag: u2.ETag},
			},
		},
	}); err != nil {
		t.Fatalf("CompleteMultipartUpload: %v", err)
	}

	cases := []struct {
		name string
		hdr  string
		want []byte
	}{
		{"cross_chunk", fmt.Sprintf("bytes=%d-%d", chunkSize-100, chunkSize+299), full[chunkSize-100 : chunkSize+300]},
		{"cross_multipart_part", fmt.Sprintf("bytes=%d-%d", (5<<20)-256, (5<<20)+511), full[(5<<20)-256 : (5<<20)+512]},
		{"suffix_1024", "bytes=-1024", full[len(full)-1024:]},
		{"open_ended", fmt.Sprintf("bytes=%d-", len(full)-500), full[len(full)-500:]},
	}
	for _, tc := range cases {
		out, err := client.GetObject(context.Background(), &s3.GetObjectInput{
			Bucket: aws.String("ranges"),
			Key:    aws.String("mpu.bin"),
			Range:  aws.String(tc.hdr),
		})
		if err != nil {
			t.Fatalf("%s GetObject(%s): %v", tc.name, tc.hdr, err)
		}
		got, err := io.ReadAll(out.Body)
		_ = out.Body.Close()
		if err != nil || !bytes.Equal(got, tc.want) {
			t.Fatalf("%s range byte mismatch (got=%d want=%d err=%v)", tc.name, len(got), len(tc.want), err)
		}
	}

	// Unsatisfiable range -> 416 InvalidRange.
	_, err = client.GetObject(context.Background(), &s3.GetObjectInput{
		Bucket: aws.String("ranges"),
		Key:    aws.String("mpu.bin"),
		Range:  aws.String(fmt.Sprintf("bytes=%d-%d", len(full)+10, len(full)+20)),
	})
	if err == nil {
		t.Fatal("expected error for unsatisfiable range, got nil")
	}

	// partNumber=2 GET & HEAD.
	p2Head, err := client.HeadObject(context.Background(), &s3.HeadObjectInput{
		Bucket:     aws.String("ranges"),
		Key:        aws.String("mpu.bin"),
		PartNumber: aws.Int32(2),
	})
	if err != nil {
		t.Fatalf("HeadObject partNumber=2: %v", err)
	}
	if aws.ToInt32(p2Head.PartsCount) != 2 || aws.ToInt64(p2Head.ContentLength) != int64(len(part2)) {
		t.Fatalf("partNumber=2 head mismatch: partsCount=%d len=%d", aws.ToInt32(p2Head.PartsCount), aws.ToInt64(p2Head.ContentLength))
	}
	p2Get, err := client.GetObject(context.Background(), &s3.GetObjectInput{
		Bucket:     aws.String("ranges"),
		Key:        aws.String("mpu.bin"),
		PartNumber: aws.Int32(2),
	})
	if err != nil {
		t.Fatalf("GetObject partNumber=2: %v", err)
	}
	p2Got, err := io.ReadAll(p2Get.Body)
	_ = p2Get.Body.Close()
	if err != nil || !bytes.Equal(p2Got, part2) {
		t.Fatalf("GetObject partNumber=2 bytes mismatch (got=%d err=%v)", len(p2Got), err)
	}
}

func TestIntegrityMissingTruncatedCorruptedChunks(t *testing.T) {
	t.Parallel()
	ts := startServer(t, serverOpts{ChunkSize: 65536})
	client := ts.RootS3ClientNoRetry()
	mustCreateBucket(t, client, "corrupt")

	payload := deterministicBytes(150*1024, 9)
	mustPutBytes(t, client, "corrupt", "obj.bin", payload)

	chunks, _, err := ts.BlobFiles()
	if err != nil || len(chunks) < 2 {
		t.Fatalf("BlobFiles: err=%v len=%d", err, len(chunks))
	}
	targetChunk := chunks[0]
	origBytes, err := os.ReadFile(targetChunk)
	if err != nil {
		t.Fatalf("ReadFile chunk: %v", err)
	}

	assertDownloadFails := func(label string) {
		out, err := client.GetObject(context.Background(), &s3.GetObjectInput{
			Bucket: aws.String("corrupt"),
			Key:    aws.String("obj.bin"),
		})
		if err == nil {
			got, readErr := io.ReadAll(out.Body)
			_ = out.Body.Close()
			if readErr == nil && len(got) == len(payload) {
				t.Fatalf("%s: client accepted full %d bytes on damaged chunk!", label, len(got))
			}
			// If HTTP stream aborted mid-transfer with partial bytes, readErr MUST be non-nil!
			if readErr == nil {
				t.Fatalf("%s: ReadAll returned nil error with len=%d", label, len(got))
			}
		}
		// CopyObject referencing damaged data must also fail without leaving dst object visible.
		_, copyErr := client.CopyObject(context.Background(), &s3.CopyObjectInput{
			Bucket:     aws.String("corrupt"),
			Key:        aws.String("copy-bad.bin"),
			CopySource: aws.String("corrupt/obj.bin"),
		})
		if copyErr == nil {
			t.Fatalf("%s: CopyObject succeeded on damaged source chunk!", label)
		}
	}

	// 1. Corrupt bit flip in stored chunk -> GET & CopyObject fail, and re-uploading identical bytes repairs it!
	flipped := append([]byte(nil), origBytes...)
	flipped[0] ^= 0xff
	if err := os.WriteFile(targetChunk, flipped, 0o644); err != nil {
		t.Fatalf("write corrupted chunk: %v", err)
	}
	assertDownloadFails("bitflip")

	// Re-upload identical bytes directly over the bit-flipped chunk -> heals chunk on disk!
	mustPutBytes(t, client, "corrupt", "obj.bin", payload)
	if got := mustGetBytes(t, client, "corrupt", "obj.bin"); !bytes.Equal(got, payload) {
		t.Fatalf("re-upload over bitflipped chunk did not heal chunk")
	}

	// Re-corrupt and verify truncated + missing fail cleanly too.
	if err := os.WriteFile(targetChunk, origBytes[:len(origBytes)/2], 0o644); err != nil {
		t.Fatalf("truncate chunk: %v", err)
	}
	assertDownloadFails("truncated")

	// 3. Missing chunk -> fails cleanly; re-uploading identical bytes repairs missing chunk.
	if err := os.Remove(targetChunk); err != nil {
		t.Fatalf("remove chunk: %v", err)
	}
	assertDownloadFails("missing")

	mustPutBytes(t, client, "corrupt", "obj.bin", payload)
	if got := mustGetBytes(t, client, "corrupt", "obj.bin"); !bytes.Equal(got, payload) {
		t.Fatalf("re-upload after missing chunk did not recover object")
	}

	// 4. Multipart CompleteMultipartUpload referencing a damaged part chunk must fail cleanly without exposing an object.
	upOut, err := client.CreateMultipartUpload(context.Background(), &s3.CreateMultipartUploadInput{
		Bucket: aws.String("corrupt"),
		Key:    aws.String("mpu-bad.bin"),
	})
	if err != nil {
		t.Fatalf("CreateMultipartUpload: %v", err)
	}
	partData := deterministicBytes(5<<20, 12)
	u1, err := client.UploadPart(context.Background(), &s3.UploadPartInput{
		Bucket:     aws.String("corrupt"),
		Key:        aws.String("mpu-bad.bin"),
		UploadId:   upOut.UploadId,
		PartNumber: aws.Int32(1),
		Body:       bytes.NewReader(partData),
	})
	if err != nil {
		t.Fatalf("UploadPart: %v", err)
	}
	// Find a chunk that belongs to partData (not payload) and corrupt it on disk.
	chunks2, _, err := ts.BlobFiles()
	if err != nil {
		t.Fatalf("BlobFiles 2: %v", err)
	}
	origSet := make(map[string]bool, len(chunks))
	for _, c := range chunks {
		origSet[c] = true
	}
	var mpuChunk string
	for _, c := range chunks2 {
		if !origSet[c] {
			mpuChunk = c
			break
		}
	}
	if mpuChunk == "" {
		t.Fatal("failed to locate multipart chunk file on disk")
	}
	rawMPU, err := os.ReadFile(mpuChunk)
	if err != nil {
		t.Fatalf("read mpuChunk: %v", err)
	}
	rawMPU[0] ^= 0xff
	if err := os.WriteFile(mpuChunk, rawMPU, 0o644); err != nil {
		t.Fatalf("corrupt mpuChunk: %v", err)
	}
	if _, err := client.CompleteMultipartUpload(context.Background(), &s3.CompleteMultipartUploadInput{
		Bucket:   aws.String("corrupt"),
		Key:      aws.String("mpu-bad.bin"),
		UploadId: upOut.UploadId,
		MultipartUpload: &types.CompletedMultipartUpload{
			Parts: []types.CompletedPart{{PartNumber: aws.Int32(1), ETag: u1.ETag}},
		},
	}); err == nil {
		t.Fatal("CompleteMultipartUpload succeeded referencing a corrupted chunk!")
	}
	if _, err := client.HeadObject(context.Background(), &s3.HeadObjectInput{
		Bucket: aws.String("corrupt"),
		Key:    aws.String("mpu-bad.bin"),
	}); err == nil {
		t.Fatal("failed CompleteMultipartUpload exposed mpu-bad.bin")
	}

	// Also verify damaged-chunk check didn't create stray copy-bad.bin.
	_, err = client.HeadObject(context.Background(), &s3.HeadObjectInput{
		Bucket: aws.String("corrupt"),
		Key:    aws.String("copy-bad.bin"),
	})
	if err == nil {
		t.Fatalf("failed CopyObject created copy-bad.bin unexpectedly")
	} else {
		var nf *types.NotFound
		if !errors.As(err, &nf) && !strings.Contains(err.Error(), "404") {
			t.Logf("head copy-bad.bin err=%v", err)
		}
	}
}

func TestIntegrityDeduplicationDeleteSafety(t *testing.T) {
	t.Parallel()
	ts := startServer(t, serverOpts{ChunkSize: 65536})
	client := ts.RootS3Client()
	mustCreateBucket(t, client, "dedup")
	if _, err := client.PutBucketVersioning(context.Background(), &s3.PutBucketVersioningInput{
		Bucket: aws.String("dedup"),
		VersioningConfiguration: &types.VersioningConfiguration{
			Status: types.BucketVersioningStatusEnabled,
		},
	}); err != nil {
		t.Fatalf("enable versioning: %v", err)
	}

	payload := deterministicBytes(100*1024, 5) // 2 chunks
	mustPutBytes(t, client, "dedup", "a.bin", payload)
	mustPutBytes(t, client, "dedup", "b.bin", payload)
	v1 := mustPutBytes(t, client, "dedup", "ver.bin", payload)
	mustPutBytes(t, client, "dedup", "ver.bin", payload)

	chunks, _, err := ts.BlobFiles()
	if err != nil {
		t.Fatalf("BlobFiles: %v", err)
	}
	if len(chunks) != 2 {
		t.Fatalf("expected 2 deduplicated chunks for 4 identical copies, got %d (%v)", len(chunks), filepath.Base(chunks[0]))
	}

	// Delete a.bin + v1 of ver.bin + run GC -> b.bin and v2 of ver.bin must remain intact.
	if _, err := client.DeleteObject(context.Background(), &s3.DeleteObjectInput{
		Bucket: aws.String("dedup"),
		Key:    aws.String("a.bin"),
	}); err != nil {
		t.Fatalf("delete a.bin: %v", err)
	}
	if _, err := client.DeleteObject(context.Background(), &s3.DeleteObjectInput{
		Bucket:    aws.String("dedup"),
		Key:       aws.String("ver.bin"),
		VersionId: v1.VersionId,
	}); err != nil {
		t.Fatalf("delete ver.bin v1: %v", err)
	}
	ts.TriggerGC(t)

	if got := mustGetBytes(t, client, "dedup", "b.bin"); !bytes.Equal(got, payload) {
		t.Fatalf("b.bin corrupted after deduplicated sibling delete + GC")
	}
	if got := mustGetBytes(t, client, "dedup", "ver.bin"); !bytes.Equal(got, payload) {
		t.Fatalf("ver.bin v2 corrupted after v1 delete + GC")
	}
}
