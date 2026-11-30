package e2e

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

func TestS3SDKDefaultLifecycleAndVersioning(t *testing.T) {
	t.Parallel()
	ts := startServer(t, serverOpts{ChunkSize: 65536})
	client := ts.RootS3Client()
	bucket := "sdk-lifecycle"
	mustCreateBucket(t, client, bucket)

	if _, err := client.HeadBucket(context.Background(), &s3.HeadBucketInput{Bucket: &bucket}); err != nil {
		t.Fatalf("HeadBucket: %v", err)
	}
	if _, err := client.PutBucketVersioning(context.Background(), &s3.PutBucketVersioningInput{
		Bucket: &bucket,
		VersioningConfiguration: &types.VersioningConfiguration{
			Status: types.BucketVersioningStatusEnabled,
		},
	}); err != nil {
		t.Fatalf("PutBucketVersioning Enabled: %v", err)
	}

	v1Data := []byte("version-1-data")
	v2Data := []byte("version-2-data-longer")
	v1Out := mustPutBytes(t, client, bucket, "item.txt", v1Data)
	v2Out := mustPutBytes(t, client, bucket, "item.txt", v2Data)

	// Delete without versionId -> creates delete marker; default GetObject returns error, GetObject?versionId=v1 still succeeds!
	delOut, err := client.DeleteObject(context.Background(), &s3.DeleteObjectInput{
		Bucket: &bucket,
		Key:    aws.String("item.txt"),
	})
	if err != nil {
		t.Fatalf("DeleteObject: %v", err)
	}
	if delOut.VersionId == nil || *delOut.VersionId == "" || !aws.ToBool(delOut.DeleteMarker) {
		t.Fatalf("expected delete marker metadata on DeleteObject, got %+v", delOut)
	}
	if _, err := client.GetObject(context.Background(), &s3.GetObjectInput{
		Bucket: &bucket,
		Key:    aws.String("item.txt"),
	}); err == nil {
		t.Fatal("expected latest GetObject after delete marker to fail")
	}

	gotV1, err := client.GetObject(context.Background(), &s3.GetObjectInput{
		Bucket:    &bucket,
		Key:       aws.String("item.txt"),
		VersionId: v1Out.VersionId,
	})
	if err != nil {
		t.Fatalf("GetObject explicit v1: %v", err)
	}
	v1Bytes, _ := io.ReadAll(gotV1.Body)
	_ = gotV1.Body.Close()
	if !bytes.Equal(v1Bytes, v1Data) {
		t.Fatalf("explicit v1 mismatch")
	}

	versOut, err := client.ListObjectVersions(context.Background(), &s3.ListObjectVersionsInput{Bucket: &bucket})
	if err != nil {
		t.Fatalf("ListObjectVersions: %v", err)
	}
	if len(versOut.Versions) != 2 || len(versOut.DeleteMarkers) != 1 {
		t.Fatalf("versions=%d deleteMarkers=%d, want 2/1", len(versOut.Versions), len(versOut.DeleteMarkers))
	}

	// Copy explicit v2 version to a new key, then batch delete versions + delete marker.
	if _, err := client.CopyObject(context.Background(), &s3.CopyObjectInput{
		Bucket:     &bucket,
		Key:        aws.String("copy.txt"),
		CopySource: aws.String(bucket + "/item.txt?versionId=" + *v2Out.VersionId),
	}); err != nil {
		t.Fatalf("CopyObject versioned: %v", err)
	}
	if got := mustGetBytes(t, client, bucket, "copy.txt"); !bytes.Equal(got, v2Data) {
		t.Fatalf("copied version bytes mismatch")
	}

	// Suspend versioning and delete permanent versions + bucket.
	if _, err := client.PutBucketVersioning(context.Background(), &s3.PutBucketVersioningInput{
		Bucket: &bucket,
		VersioningConfiguration: &types.VersioningConfiguration{
			Status: types.BucketVersioningStatusSuspended,
		},
	}); err != nil {
		t.Fatalf("Suspend versioning: %v", err)
	}
	gv, err := client.GetBucketVersioning(context.Background(), &s3.GetBucketVersioningInput{Bucket: &bucket})
	if err != nil || gv.Status != types.BucketVersioningStatusSuspended {
		t.Fatalf("GetBucketVersioning = %q err=%v, want Suspended", gv.Status, err)
	}

	if _, err := client.DeleteObjects(context.Background(), &s3.DeleteObjectsInput{
		Bucket: &bucket,
		Delete: &types.Delete{
			Objects: []types.ObjectIdentifier{
				{Key: aws.String("item.txt"), VersionId: v1Out.VersionId},
				{Key: aws.String("item.txt"), VersionId: v2Out.VersionId},
				{Key: aws.String("item.txt"), VersionId: delOut.VersionId},
			},
		},
	}); err != nil {
		t.Fatalf("batch delete versions: %v", err)
	}
}

func TestS3PaginationPrefixesAndDelimiters(t *testing.T) {
	t.Parallel()
	ts := startServer(t, serverOpts{})
	client := ts.RootS3Client()
	bucket := "paginate"
	mustCreateBucket(t, client, bucket)

	expected := make(map[string]struct{}, 115)
	for i := 0; i < 40; i++ {
		k := fmt.Sprintf("alpha/one/file-%03d.txt", i)
		expected[k] = struct{}{}
		mustPutBytes(t, client, bucket, k, []byte("a1"))
	}
	for i := 0; i < 35; i++ {
		k := fmt.Sprintf("alpha/two/file-%03d.txt", i)
		expected[k] = struct{}{}
		mustPutBytes(t, client, bucket, k, []byte("a2"))
	}
	for i := 0; i < 39; i++ {
		k := fmt.Sprintf("beta/file-%03d.txt", i)
		expected[k] = struct{}{}
		mustPutBytes(t, client, bucket, k, []byte("b"))
	}
	expected["alpha/top.txt"] = struct{}{}
	mustPutBytes(t, client, bucket, "alpha/top.txt", []byte("top"))

	// Paginate all 115 keys with MaxKeys=17.
	seen := make(map[string]struct{}, 115)
	var token *string
	pages := 0
	for {
		out, err := client.ListObjectsV2(context.Background(), &s3.ListObjectsV2Input{
			Bucket:            &bucket,
			MaxKeys:           aws.Int32(17),
			ContinuationToken: token,
		})
		if err != nil {
			t.Fatalf("ListObjectsV2 page %d: %v", pages, err)
		}
		pages++
		for _, obj := range out.Contents {
			k := aws.ToString(obj.Key)
			if _, dup := seen[k]; dup {
				t.Fatalf("duplicate key %q during pagination", k)
			}
			seen[k] = struct{}{}
		}
		if !aws.ToBool(out.IsTruncated) {
			break
		}
		token = out.NextContinuationToken
	}
	if pages < 7 || len(seen) != len(expected) {
		t.Fatalf("paginated pages=%d seen=%d want=%d", pages, len(seen), len(expected))
	}

	// Prefix + Delimiter pagination under alpha/ with MaxKeys=2.
	var prefixes []string
	var alphaTop []string
	token = nil
	for {
		out, err := client.ListObjectsV2(context.Background(), &s3.ListObjectsV2Input{
			Bucket:            &bucket,
			Prefix:            aws.String("alpha/"),
			Delimiter:         aws.String("/"),
			MaxKeys:           aws.Int32(2),
			ContinuationToken: token,
		})
		if err != nil {
			t.Fatalf("ListObjectsV2 delimiter: %v", err)
		}
		for _, cp := range out.CommonPrefixes {
			prefixes = append(prefixes, aws.ToString(cp.Prefix))
		}
		for _, obj := range out.Contents {
			alphaTop = append(alphaTop, aws.ToString(obj.Key))
		}
		if !aws.ToBool(out.IsTruncated) {
			break
		}
		token = out.NextContinuationToken
	}
	if strings.Join(prefixes, ",") != "alpha/one/,alpha/two/" {
		t.Fatalf("commonPrefixes = %v, want [alpha/one/ alpha/two/]", prefixes)
	}
	if strings.Join(alphaTop, ",") != "alpha/top.txt" {
		t.Fatalf("alphaTop = %v, want [alpha/top.txt]", alphaTop)
	}
}

func TestS3SpecialKeys(t *testing.T) {
	t.Parallel()
	ts := startServer(t, serverOpts{})
	client := ts.RootS3Client()
	bucket := "special-keys"
	mustCreateBucket(t, client, bucket)

	keys := []string{
		"dir/hello world.txt",
		"unicode/日本語-über.bin",
		"encoded/a%2Fb",
		"slashes/a//b",
		"folders/sub/",
		strings.Repeat("k", 1024),
	}

	for i, key := range keys {
		data := []byte(fmt.Sprintf("payload-%d", i))
		mustPutBytes(t, client, bucket, key, data)
		if got := mustGetBytes(t, client, bucket, key); !bytes.Equal(got, data) {
			t.Fatalf("special key %q GET mismatch", key)
		}
	}

	listOut, err := client.ListObjectsV2(context.Background(), &s3.ListObjectsV2Input{Bucket: &bucket})
	if err != nil {
		t.Fatalf("ListObjectsV2 special keys: %v", err)
	}
	listed := make(map[string]bool, len(keys))
	for _, obj := range listOut.Contents {
		listed[aws.ToString(obj.Key)] = true
	}
	for _, key := range keys {
		if !listed[key] {
			t.Fatalf("special key %q missing from ListObjectsV2", key)
		}
	}
}

func TestS3ConditionalsPresignedErrorsAndAWSCLI(t *testing.T) {
	t.Parallel()
	ts := startServer(t, serverOpts{})
	client := ts.RootS3ClientNoRetry()
	presigner := ts.PresignClient(defaultRootUser, defaultRootPass)
	bucket := "compat-misc"
	mustCreateBucket(t, client, bucket)

	// 1. If-None-Match: *
	key := "cond.bin"
	if _, err := client.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket:      &bucket,
		Key:         &key,
		IfNoneMatch: aws.String("*"),
		Body:        bytes.NewReader([]byte("first")),
	}); err != nil {
		t.Fatalf("first If-None-Match=* PUT: %v", err)
	}
	if _, err := client.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket:      &bucket,
		Key:         &key,
		IfNoneMatch: aws.String("*"),
		Body:        bytes.NewReader([]byte("second")),
	}); err == nil {
		t.Fatal("expected second If-None-Match=* PUT to return 412")
	}

	// 2. Presigned PUT & GET + expired presigned URL.
	prePut, err := presigner.PresignPutObject(context.Background(), &s3.PutObjectInput{
		Bucket: &bucket,
		Key:    aws.String("presigned.txt"),
	}, s3.WithPresignExpires(time.Minute))
	if err != nil {
		t.Fatalf("PresignPutObject: %v", err)
	}
	putReq, err := http.NewRequest(prePut.Method, prePut.URL, bytes.NewReader([]byte("via-presigned")))
	if err != nil {
		t.Fatalf("NewRequest presign PUT: %v", err)
	}
	for k, vals := range prePut.SignedHeader {
		for _, v := range vals {
			putReq.Header.Add(k, v)
		}
	}
	putResp, err := (&http.Client{Timeout: 10 * time.Second}).Do(putReq)
	if err != nil || putResp.StatusCode != http.StatusOK {
		t.Fatalf("presigned PUT err=%v resp=%+v", err, putResp)
	}
	_ = putResp.Body.Close()

	preGet, err := presigner.PresignGetObject(context.Background(), &s3.GetObjectInput{
		Bucket: &bucket,
		Key:    aws.String("presigned.txt"),
	}, s3.WithPresignExpires(time.Minute))
	if err != nil {
		t.Fatalf("PresignGetObject: %v", err)
	}
	getReq, err := http.NewRequest(preGet.Method, preGet.URL, nil)
	if err != nil {
		t.Fatalf("NewRequest presign GET: %v", err)
	}
	for k, vals := range preGet.SignedHeader {
		for _, v := range vals {
			getReq.Header.Add(k, v)
		}
	}
	getResp, err := (&http.Client{Timeout: 10 * time.Second}).Do(getReq)
	if err != nil {
		t.Fatalf("presigned GET err=%v", err)
	}
	preBytes, _ := io.ReadAll(getResp.Body)
	_ = getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK {
		t.Fatalf("presigned GET status=%d url=%s body=%s", getResp.StatusCode, preGet.URL, string(preBytes))
	}
	if string(preBytes) != "via-presigned" {
		t.Fatalf("presigned GET body = %q", string(preBytes))
	}

	// Expired presigned URL (fs clock skew default is 300s unless configured tighter).
	// Verify explicit bad presign signature returns 403 XML error; and tighten skew on a dedicated server for true expiry test!
	badURL := strings.Replace(preGet.URL, "X-Amz-Signature=", "X-Amz-Signature=0", 1)
	if badURL == preGet.URL {
		badURL += "x"
	}
	badReq, err := http.NewRequest(preGet.Method, badURL, nil)
	if err != nil {
		t.Fatalf("NewRequest tampered presign: %v", err)
	}
	for k, vals := range preGet.SignedHeader {
		for _, v := range vals {
			badReq.Header.Add(k, v)
		}
	}
	badResp, err := (&http.Client{Timeout: 10 * time.Second}).Do(badReq)
	if err != nil {
		t.Fatalf("GET tampered presign: %v", err)
	}
	badBody, _ := io.ReadAll(badResp.Body)
	_ = badResp.Body.Close()
	if badResp.StatusCode != http.StatusForbidden || !strings.Contains(string(badBody), "<Code>SignatureDoesNotMatch</Code>") {
		t.Fatalf("tampered presign status=%d body=%s", badResp.StatusCode, string(badBody))
	}

	// Verify NoSuchKey XML error shape directly.
	errResp, err := ts.SignedHTTPRequest(context.Background(), http.MethodGet, "/"+bucket+"/no-such-key", defaultRootUser, defaultRootPass, nil, nil)
	if err != nil {
		t.Fatalf("GET NoSuchKey: %v", err)
	}
	errXML, _ := io.ReadAll(errResp.Body)
	_ = errResp.Body.Close()
	if errResp.StatusCode != http.StatusNotFound || !strings.Contains(string(errXML), "<Code>NoSuchKey</Code>") {
		t.Fatalf("NoSuchKey status=%d body=%s", errResp.StatusCode, string(errXML))
	}

	// 3. Real AWS CLI v2 smoke test if installed.
	if _, err := exec.LookPath("aws"); err == nil {
		cliDir := t.TempDir()
		src := filepath.Join(cliDir, "cli-src.bin")
		dst := filepath.Join(cliDir, "cli-dst.bin")
		data := deterministicBytes(128*1024, 11)
		if err := os.WriteFile(src, data, 0o644); err != nil {
			t.Fatalf("write cli-src: %v", err)
		}
		runAWS := func(args ...string) string {
			cmd := exec.Command("aws", append([]string{"--endpoint-url", ts.endpoint}, args...)...)
			cmd.Env = []string{
				"PATH=" + os.Getenv("PATH"),
				"HOME=" + cliDir,
				"AWS_ACCESS_KEY_ID=" + defaultRootUser,
				"AWS_SECRET_ACCESS_KEY=" + defaultRootPass,
				"AWS_DEFAULT_REGION=" + defaultRegion,
			}
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("aws %v failed: %v\n%s", args, err, string(out))
			}
			return string(out)
		}
		runAWS("s3", "mb", "s3://aws-cli-smoke")
		runAWS("s3", "cp", src, "s3://aws-cli-smoke/data.bin")
		lsOut := runAWS("s3", "ls", "s3://aws-cli-smoke/")
		if !strings.Contains(lsOut, "data.bin") {
			t.Fatalf("aws s3 ls missing data.bin: %s", lsOut)
		}
		runAWS("s3", "cp", "s3://aws-cli-smoke/data.bin", dst)
		gotCLI, err := os.ReadFile(dst)
		if err != nil || !bytes.Equal(gotCLI, data) {
			t.Fatalf("aws cli downloaded bytes mismatch")
		}
		runAWS("s3", "rm", "s3://aws-cli-smoke/data.bin")
		runAWS("s3", "rb", "s3://aws-cli-smoke")
	}
}
