package api

import (
	"bytes"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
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
