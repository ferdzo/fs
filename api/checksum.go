package api

import (
	"bytes"
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"net/http"
	"strings"
)

var (
	errBadDigest     = errors.New("bad digest")
	errInvalidDigest = errors.New("invalid digest")
)

type checksumCheck struct {
	hasher   hash.Hash
	expected []byte
}

type checksumSpec struct {
	header string
	size   int
	newFn  func() hash.Hash
}

var supportedChecksums = []checksumSpec{
	{header: "Content-MD5", size: md5.Size, newFn: md5.New},
	{header: "x-amz-checksum-sha256", size: sha256.Size, newFn: sha256.New},
	{header: "x-amz-checksum-sha1", size: sha1.Size, newFn: sha1.New},
	{header: "x-amz-checksum-crc32", size: crc32.Size, newFn: func() hash.Hash { return crc32.NewIEEE() }},
	{header: "x-amz-checksum-crc32c", size: crc32.Size, newFn: func() hash.Hash { return crc32.New(crc32.MakeTable(crc32.Castagnoli)) }},
}

// wrapChecksumVerifier inspects Content-MD5 and x-amz-checksum-* request
// headers and wraps body in a streaming verifier when any are present.
func wrapChecksumVerifier(r *http.Request, body io.Reader) (io.Reader, error) {
	if r == nil {
		return body, nil
	}
	var checks []checksumCheck
	for _, spec := range supportedChecksums {
		raw := strings.TrimSpace(r.Header.Get(spec.header))
		if raw == "" {
			continue
		}
		decoded, err := base64.StdEncoding.DecodeString(raw)
		if err != nil || len(decoded) != spec.size {
			return nil, fmt.Errorf("%w: header %s", errInvalidDigest, spec.header)
		}
		checks = append(checks, checksumCheck{
			hasher:   spec.newFn(),
			expected: decoded,
		})
	}
	if len(checks) == 0 {
		return body, nil
	}
	return &checksumVerifyingReader{
		inner:  body,
		checks: checks,
	}, nil
}

type checksumVerifyingReader struct {
	inner     io.Reader
	checks    []checksumCheck
	verified  bool
	verifyErr error
}

func (cr *checksumVerifyingReader) Read(p []byte) (int, error) {
	if cr.verified {
		if cr.verifyErr != nil {
			return 0, cr.verifyErr
		}
		return cr.inner.Read(p)
	}

	n, err := cr.inner.Read(p)
	if n > 0 {
		for _, c := range cr.checks {
			_, _ = c.hasher.Write(p[:n])
		}
	}
	if errors.Is(err, io.EOF) {
		cr.verified = true
		for _, c := range cr.checks {
			if !bytes.Equal(c.hasher.Sum(nil), c.expected) {
				cr.verifyErr = errBadDigest
				return n, errBadDigest
			}
		}
	}
	return n, err
}
