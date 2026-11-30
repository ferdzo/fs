package api

import (
	"bytes"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash/crc32"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestPutObjectChecksumVerification(t *testing.T) {
	handler, svc := newTestObjectHandler(t)
	if err := svc.CreateBucket("checksum-bkt"); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	if err := svc.SetBucketVersioning("checksum-bkt", "Enabled"); err != nil {
		t.Fatalf("SetBucketVersioning: %v", err)
	}

	payload := []byte("verified-object-payload-bytes")
	md5Good := md5.Sum(payload)
	shaGood := sha256.Sum256(payload)
	md5Bad := md5.Sum([]byte("different-payload"))
	shaBad := sha256.Sum256([]byte("different-payload"))

	// 1. Valid Content-MD5 and x-amz-checksum-sha256 succeed.
	req := httptest.NewRequest(http.MethodPut, "/checksum-bkt/obj.bin", bytes.NewReader(payload))
	req.Header.Set("Content-MD5", base64.StdEncoding.EncodeToString(md5Good[:]))
	req.Header.Set("x-amz-checksum-sha256", base64.StdEncoding.EncodeToString(shaGood[:]))
	rec := httptest.NewRecorder()
	handler.router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("valid checksum PUT status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 2. Mismatched Content-MD5 -> 400 BadDigest and no new version.
	reqBadMD5 := httptest.NewRequest(http.MethodPut, "/checksum-bkt/obj.bin", bytes.NewReader([]byte("new-payload-md5-fail")))
	reqBadMD5.Header.Set("Content-MD5", base64.StdEncoding.EncodeToString(md5Bad[:]))
	recBadMD5 := httptest.NewRecorder()
	handler.router.ServeHTTP(recBadMD5, reqBadMD5)
	if recBadMD5.Code != http.StatusBadRequest || !strings.Contains(recBadMD5.Body.String(), "<Code>BadDigest</Code>") {
		t.Fatalf("bad Content-MD5 response = (%d, %s), want 400 BadDigest", recBadMD5.Code, recBadMD5.Body.String())
	}

	// 3. Mismatched x-amz-checksum-sha256 -> 400 BadDigest and no new version.
	reqBadSHA := httptest.NewRequest(http.MethodPut, "/checksum-bkt/obj.bin", bytes.NewReader([]byte("new-payload-sha-fail")))
	reqBadSHA.Header.Set("x-amz-checksum-sha256", base64.StdEncoding.EncodeToString(shaBad[:]))
	recBadSHA := httptest.NewRecorder()
	handler.router.ServeHTTP(recBadSHA, reqBadSHA)
	if recBadSHA.Code != http.StatusBadRequest || !strings.Contains(recBadSHA.Body.String(), "<Code>BadDigest</Code>") {
		t.Fatalf("bad x-amz-checksum-sha256 response = (%d, %s), want 400 BadDigest", recBadSHA.Code, recBadSHA.Body.String())
	}

	// 4. Malformed Content-MD5 -> 400 InvalidDigest.
	reqInvalid := httptest.NewRequest(http.MethodPut, "/checksum-bkt/obj.bin", bytes.NewReader(payload))
	reqInvalid.Header.Set("Content-MD5", "not-valid-base64!")
	recInvalid := httptest.NewRecorder()
	handler.router.ServeHTTP(recInvalid, reqInvalid)
	if recInvalid.Code != http.StatusBadRequest || !strings.Contains(recInvalid.Body.String(), "<Code>InvalidDigest</Code>") {
		t.Fatalf("malformed Content-MD5 response = (%d, %s), want 400 InvalidDigest", recInvalid.Code, recInvalid.Body.String())
	}

	page, err := svc.ListObjectVersions("checksum-bkt", "obj.bin", "", "", "", 10)
	if err != nil {
		t.Fatalf("ListObjectVersions: %v", err)
	}
	if len(page.Versions) != 1 {
		t.Fatalf("versions count = %d, want 1 (no new version on BadDigest/InvalidDigest)", len(page.Versions))
	}
}

func signUnsignedStreamingPut(t *testing.T, req *http.Request, accessKey, secretKey string) {
	t.Helper()
	amzDate := time.Now().UTC().Format("20060102T150405Z")
	date := amzDate[:8]
	scope := strings.Join([]string{date, "us-east-1", "s3", "aws4_request"}, "/")
	payloadHash := "STREAMING-UNSIGNED-PAYLOAD-TRAILER"
	req.Header.Set("x-amz-date", amzDate)
	req.Header.Set("x-amz-content-sha256", payloadHash)
	signedHeaders := "host;x-amz-content-sha256;x-amz-date"
	canonicalRequest := strings.Join([]string{
		req.Method,
		req.URL.EscapedPath(),
		canonicalTestQuery(req.URL.RawQuery),
		"host:" + strings.TrimSpace(req.Host) + "\n" +
			"x-amz-content-sha256:" + payloadHash + "\n" +
			"x-amz-date:" + amzDate + "\n",
		signedHeaders,
		payloadHash,
	}, "\n")
	canonicalHash := sha256.Sum256([]byte(canonicalRequest))
	sts := strings.Join([]string{"AWS4-HMAC-SHA256", amzDate, scope, hex.EncodeToString(canonicalHash[:])}, "\n")
	sig := hex.EncodeToString(hmacSha256Test(testSigningKey(secretKey, date), sts))
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+accessKey+"/"+scope+", SignedHeaders="+signedHeaders+", Signature="+sig)
}

func TestPutObjectUnsignedStreamingTrailerChecksum(t *testing.T) {
	handler, svc, _ := newPutObjectUserHandler(t)
	if err := svc.SetBucketVersioning("test-bucket", "Enabled"); err != nil {
		t.Fatalf("SetBucketVersioning: %v", err)
	}

	payload := []byte("unsigned-streaming-payload")
	var goodCRC [4]byte
	binary.BigEndian.PutUint32(goodCRC[:], crc32.ChecksumIEEE(payload))
	goodBody := fmt.Sprintf("%x\r\n%s\r\n0\r\nx-amz-checksum-crc32:%s\r\n\r\n",
		len(payload), payload, base64.StdEncoding.EncodeToString(goodCRC[:]))

	reqOK := httptest.NewRequest(http.MethodPut, "/test-bucket/stream.bin", strings.NewReader(goodBody))
	reqOK.Host = "127.0.0.1"
	reqOK.Header.Set("Content-Encoding", "aws-chunked")
	reqOK.Header.Set("x-amz-trailer", "x-amz-checksum-crc32")
	signUnsignedStreamingPut(t, reqOK, "delete-user", "delete-secret-1")
	recOK := httptest.NewRecorder()
	handler.router.ServeHTTP(recOK, reqOK)
	if recOK.Code != http.StatusOK {
		t.Fatalf("valid unsigned trailer PUT = (%d, %s), want 200", recOK.Code, recOK.Body.String())
	}

	var wrongCRC [4]byte
	binary.BigEndian.PutUint32(wrongCRC[:], crc32.ChecksumIEEE([]byte("wrong-payload")))
	badBody := fmt.Sprintf("%x\r\n%s\r\n0\r\nx-amz-checksum-crc32:%s\r\n\r\n",
		len(payload), payload, base64.StdEncoding.EncodeToString(wrongCRC[:]))

	reqBad := httptest.NewRequest(http.MethodPut, "/test-bucket/stream.bin", strings.NewReader(badBody))
	reqBad.Host = "127.0.0.1"
	reqBad.Header.Set("Content-Encoding", "aws-chunked")
	reqBad.Header.Set("x-amz-trailer", "x-amz-checksum-crc32")
	signUnsignedStreamingPut(t, reqBad, "delete-user", "delete-secret-1")
	recBad := httptest.NewRecorder()
	handler.router.ServeHTTP(recBad, reqBad)
	if recBad.Code != http.StatusBadRequest || !strings.Contains(recBad.Body.String(), "<Code>BadDigest</Code>") {
		t.Fatalf("bad unsigned trailer PUT = (%d, %s), want 400 BadDigest", recBad.Code, recBad.Body.String())
	}

	page, err := svc.ListObjectVersions("test-bucket", "stream.bin", "", "", "", 10)
	if err != nil {
		t.Fatalf("ListObjectVersions: %v", err)
	}
	if len(page.Versions) != 1 {
		t.Fatalf("stream.bin versions count = %d, want 1", len(page.Versions))
	}
}

func TestPutObjectSignedStreamingTrailerBadDigest(t *testing.T) {
	handler, svc, _ := newPutObjectUserHandler(t)
	if err := svc.SetBucketVersioning("test-bucket", "Enabled"); err != nil {
		t.Fatalf("SetBucketVersioning: %v", err)
	}

	payload := []byte("signed-streaming-payload")
	reqOK := httptest.NewRequest(http.MethodPut, "/test-bucket/signed-stream.bin", nil)
	reqOK.Host = "127.0.0.1"
	signChunkedPutRequest(t, reqOK, "delete-secret-1", [][]byte{payload}, true)
	recOK := httptest.NewRecorder()
	handler.router.ServeHTTP(recOK, reqOK)
	if recOK.Code != http.StatusOK {
		t.Fatalf("valid signed trailer PUT = (%d, %s), want 200", recOK.Code, recOK.Body.String())
	}

	// Re-sign a valid trailer signature whose CRC32C value mismatches payload.
	var wrongCRC32C [4]byte
	binary.BigEndian.PutUint32(wrongCRC32C[:], crc32.Checksum([]byte("wrong-payload"), crc32.MakeTable(crc32.Castagnoli)))
	reqBad := httptest.NewRequest(http.MethodPut, "/test-bucket/signed-stream.bin", nil)
	reqBad.Host = "127.0.0.1"
	signChunkedPutRequestWithChecksum(t, reqBad, "delete-secret-1", [][]byte{payload}, true, len(payload), base64.StdEncoding.EncodeToString(wrongCRC32C[:]))
	recBad := httptest.NewRecorder()
	handler.router.ServeHTTP(recBad, reqBad)
	if recBad.Code != http.StatusBadRequest || !strings.Contains(recBad.Body.String(), "<Code>BadDigest</Code>") {
		t.Fatalf("signed trailer wrong CRC32C = (%d, %s), want 400 BadDigest", recBad.Code, recBad.Body.String())
	}

	page, err := svc.ListObjectVersions("test-bucket", "signed-stream.bin", "", "", "", 10)
	if err != nil {
		t.Fatalf("ListObjectVersions: %v", err)
	}
	if len(page.Versions) != 1 {
		t.Fatalf("signed-stream.bin versions = %d, want 1", len(page.Versions))
	}
}
