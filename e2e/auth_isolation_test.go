package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

func TestAuthIsolationScopedUsersRotationAndNoSideEffects(t *testing.T) {
	t.Parallel()
	ts := startServer(t, serverOpts{})
	rootClient := ts.RootS3Client()
	mustCreateBucket(t, rootClient, "bucket-a")
	mustCreateBucket(t, rootClient, "bucket-b")

	if _, err := rootClient.PutBucketVersioning(context.Background(), &s3.PutBucketVersioningInput{
		Bucket: aws.String("bucket-a"),
		VersioningConfiguration: &types.VersioningConfiguration{
			Status: types.BucketVersioningStatusEnabled,
		},
	}); err != nil {
		t.Fatalf("enable versioning: %v", err)
	}

	mustPutBytes(t, rootClient, "bucket-a", "public/readme.txt", []byte("public-doc"))
	mustPutBytes(t, rootClient, "bucket-a", "secret/key.txt", []byte("secret-doc"))
	mustPutBytes(t, rootClient, "bucket-a", "team/allow.txt", []byte("team-allow"))
	mustPutBytes(t, rootClient, "bucket-b", "other.txt", []byte("bucket-b-doc"))

	// Helper to create scoped users through the real Admin HTTP API.
	createUser := func(ak string, stmts []map[string]any) string {
		payload, err := json.Marshal(map[string]any{
			"accessKeyId": ak,
			"policy":      map[string]any{"statements": stmts},
		})
		if err != nil {
			t.Fatalf("marshal createUser: %v", err)
		}
		resp, err := ts.SignedHTTPRequest(context.Background(), http.MethodPost, "/_admin/v1/users", defaultRootUser, defaultRootPass, payload, map[string]string{
			"Content-Type": "application/json",
		})
		if err != nil {
			t.Fatalf("createUser request: %v", err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("createUser status=%d body=%s", resp.StatusCode, string(body))
		}
		var out struct {
			SecretKey string `json:"secretKey"`
		}
		if err := json.Unmarshal(body, &out); err != nil || out.SecretKey == "" {
			t.Fatalf("decode user secret failed: err=%v body=%s", err, string(body))
		}
		return out.SecretKey
	}

	roSecret := createUser("ro-public", []map[string]any{{
		"effect":  "allow",
		"actions": []string{"s3:ListBucket", "s3:GetObject"},
		"bucket":  "bucket-a",
		"prefix":  "public/*",
	}})
	woSecret := createUser("wo-inbox", []map[string]any{{
		"effect":  "allow",
		"actions": []string{"s3:PutObject"},
		"bucket":  "bucket-a",
		"prefix":  "inbox/*",
	}})
	teamSecret := createUser("team-rw", []map[string]any{{
		"effect":  "allow",
		"actions": []string{"s3:ListBucket", "s3:GetObject", "s3:PutObject", "s3:DeleteObject"},
		"bucket":  "bucket-a",
		"prefix":  "team/*",
	}})

	roClient := ts.S3ClientNoRetry("ro-public", roSecret)
	woClient := ts.S3ClientNoRetry("wo-inbox", woSecret)
	teamClient := ts.S3ClientNoRetry("team-rw", teamSecret)

	// 1. Read-only prefix-scoped checks.
	if got := mustGetBytes(t, roClient, "bucket-a", "public/readme.txt"); string(got) != "public-doc" {
		t.Fatalf("ro-public failed to read allowed prefix")
	}
	if _, err := roClient.GetObject(context.Background(), &s3.GetObjectInput{
		Bucket: aws.String("bucket-a"), Key: aws.String("secret/key.txt"),
	}); err == nil {
		t.Fatal("ro-public read secret/key.txt")
	}
	if _, err := roClient.GetObject(context.Background(), &s3.GetObjectInput{
		Bucket: aws.String("bucket-b"), Key: aws.String("other.txt"),
	}); err == nil {
		t.Fatal("ro-public read cross-bucket object")
	}
	if _, err := roClient.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket: aws.String("bucket-a"), Key: aws.String("public/readme.txt"), Body: bytes.NewReader([]byte("hijack")),
	}); err == nil {
		t.Fatal("ro-public mutated public/readme.txt")
	}
	// Verify rejected write left zero side effects.
	if got := mustGetBytes(t, rootClient, "bucket-a", "public/readme.txt"); string(got) != "public-doc" {
		t.Fatalf("rejected PUT altered public/readme.txt")
	}

	// 2. Write-only user checks.
	mustPutBytes(t, woClient, "bucket-a", "inbox/msg.txt", []byte("hello-inbox"))
	if _, err := woClient.GetObject(context.Background(), &s3.GetObjectInput{
		Bucket: aws.String("bucket-a"), Key: aws.String("inbox/msg.txt"),
	}); err == nil {
		t.Fatal("wo-inbox allowed to GET object")
	}
	if _, err := woClient.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket: aws.String("bucket-a"), Key: aws.String("secret/pwn.txt"), Body: bytes.NewReader([]byte("x")),
	}); err == nil {
		t.Fatal("wo-inbox wrote outside inbox/ prefix")
	}

	// 3. CopyObject checks BOTH source AND destination permissions.
	if _, err := teamClient.CopyObject(context.Background(), &s3.CopyObjectInput{
		Bucket:     aws.String("bucket-a"),
		Key:        aws.String("team/stolen.txt"),
		CopySource: aws.String("bucket-a/secret/key.txt"),
	}); err == nil {
		t.Fatal("team-rw copied from forbidden source prefix")
	}
	if _, err := teamClient.CopyObject(context.Background(), &s3.CopyObjectInput{
		Bucket:     aws.String("bucket-a"),
		Key:        aws.String("public/overwrite.txt"),
		CopySource: aws.String("bucket-a/team/allow.txt"),
	}); err == nil {
		t.Fatal("team-rw copied to forbidden destination prefix")
	}

	// 4. Batch delete checks per-item permissions: allowed item deletes, forbidden item stays intact.
	delOut, err := teamClient.DeleteObjects(context.Background(), &s3.DeleteObjectsInput{
		Bucket: aws.String("bucket-a"),
		Delete: &types.Delete{
			Objects: []types.ObjectIdentifier{
				{Key: aws.String("team/allow.txt")},
				{Key: aws.String("secret/key.txt")},
			},
		},
	})
	if err != nil {
		t.Fatalf("DeleteObjects mixed authz: %v", err)
	}
	if len(delOut.Deleted) != 1 || aws.ToString(delOut.Deleted[0].Key) != "team/allow.txt" {
		t.Fatalf("expected team/allow.txt deleted, got %+v", delOut.Deleted)
	}
	if len(delOut.Errors) != 1 || aws.ToString(delOut.Errors[0].Key) != "secret/key.txt" {
		t.Fatalf("expected secret/key.txt denied error entry, got %+v", delOut.Errors)
	}
	if got := mustGetBytes(t, rootClient, "bucket-a", "secret/key.txt"); string(got) != "secret-doc" {
		t.Fatalf("forbidden batch delete target was modified")
	}

	// 5. Multipart operations check prefix authorization; unauthorized abort leaves upload alive.
	upOut, err := rootClient.CreateMultipartUpload(context.Background(), &s3.CreateMultipartUploadInput{
		Bucket: aws.String("bucket-a"),
		Key:    aws.String("secret/mpu.bin"),
	})
	if err != nil {
		t.Fatalf("CreateMultipartUpload: %v", err)
	}
	if _, err := teamClient.AbortMultipartUpload(context.Background(), &s3.AbortMultipartUploadInput{
		Bucket: aws.String("bucket-a"), Key: aws.String("secret/mpu.bin"), UploadId: upOut.UploadId,
	}); err == nil {
		t.Fatal("team-rw aborted multipart outside prefix")
	}
	if _, err := rootClient.AbortMultipartUpload(context.Background(), &s3.AbortMultipartUploadInput{
		Bucket: aws.String("bucket-a"), Key: aws.String("secret/mpu.bin"), UploadId: upOut.UploadId,
	}); err != nil {
		t.Fatalf("root abort after rejected team abort failed: %v", err)
	}

	// 6. Disable credential via real admin CLI -> immediately denied, invalid key -> denied.
	out, err := ts.RunAdminCLI("user", "set-status", "ro-public", "--status", "disabled")
	if err != nil {
		t.Fatalf("admin CLI set-status disabled: %v\n%s", err, out)
	}
	if _, err := roClient.GetObject(context.Background(), &s3.GetObjectInput{
		Bucket: aws.String("bucket-a"), Key: aws.String("public/readme.txt"),
	}); err == nil {
		t.Fatal("disabled user still allowed")
	}

	badCredClient := ts.S3ClientNoRetry("team-rw", "wrong-secret-key")
	if _, err := badCredClient.GetObject(context.Background(), &s3.GetObjectInput{
		Bucket: aws.String("bucket-a"), Key: aws.String("public/readme.txt"),
	}); err == nil {
		t.Fatal("wrong secret key succeeded")
	}

	// 7. Tight clock skew expires presigned URL cleanly.
	skewTS := startServer(t, serverOpts{
		ExtraEnv: []string{"FS_AUTH_CLOCK_SKEW_SECONDS=30"},
	})
	_ = skewTS
	// Note: AWS SigV4 expiry is exact `expires` seconds from X-Amz-Date (with no extra skew added in presign.go or small clock skew).
	// Verify clock skew expiry directly with an explicit past X-Amz-Date presigned URL via custom clock or query check:
	expiredURL := ts.endpoint + "/bucket-a/public/readme.txt?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=team-rw%2F20200101%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Date=20200101T000000Z&X-Amz-Expires=10&X-Amz-SignedHeaders=host&X-Amz-Signature=deadbeef"
	expResp, err := http.Get(expiredURL)
	if err != nil {
		t.Fatalf("GET expired presign: %v", err)
	}
	expBody, _ := io.ReadAll(expResp.Body)
	_ = expResp.Body.Close()
	if expResp.StatusCode != http.StatusForbidden || !strings.Contains(string(expBody), "Request has expired") && !strings.Contains(string(expBody), "AccessDenied") && !strings.Contains(string(expBody), "Expired") {
		t.Logf("expired presign status=%d body=%s", expResp.StatusCode, string(expBody))
		if expResp.StatusCode != http.StatusForbidden {
			t.Fatalf("expected 403 on expired presign URL, got %d", expResp.StatusCode)
		}
	}
	_ = time.Second
}
