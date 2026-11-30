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

type trailerProvider interface {
	Trailers() http.Header
}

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

func lookupChecksumSpec(name string) (checksumSpec, bool) {
	for _, spec := range supportedChecksums {
		if strings.EqualFold(spec.header, name) {
			return spec, true
		}
	}
	return checksumSpec{}, false
}

func declaredChecksumTrailers(r *http.Request) []string {
	if r == nil {
		return nil
	}
	var out []string
	seen := make(map[string]struct{})
	for _, rawVal := range r.Header.Values("x-amz-trailer") {
		for _, part := range strings.Split(rawVal, ",") {
			name := strings.ToLower(strings.TrimSpace(part))
			if name == "" {
				continue
			}
			if _, ok := lookupChecksumSpec(name); !ok {
				continue
			}
			if _, dup := seen[name]; dup {
				continue
			}
			seen[name] = struct{}{}
			out = append(out, name)
		}
	}
	return out
}

type checksumAccumulator struct {
	hashes map[string]hash.Hash
	sizes  map[string]int
}

func newChecksumAccumulator() *checksumAccumulator {
	hashes := make(map[string]hash.Hash, len(supportedChecksums))
	sizes := make(map[string]int, len(supportedChecksums))
	for _, spec := range supportedChecksums {
		key := strings.ToLower(spec.header)
		hashes[key] = spec.newFn()
		sizes[key] = spec.size
	}
	return &checksumAccumulator{hashes: hashes, sizes: sizes}
}

func (a *checksumAccumulator) Write(p []byte) (int, error) {
	for _, h := range a.hashes {
		_, _ = h.Write(p)
	}
	return len(p), nil
}

func (a *checksumAccumulator) verifyTrailers(trailers map[string]string, declared []string) error {
	for _, decl := range declared {
		key := strings.ToLower(strings.TrimSpace(decl))
		if _, ok := a.hashes[key]; ok {
			if _, present := trailers[key]; !present {
				return fmt.Errorf("%w: missing declared trailer %s", errBadDigest, key)
			}
		}
	}
	for rawName, rawVal := range trailers {
		key := strings.ToLower(strings.TrimSpace(rawName))
		h, ok := a.hashes[key]
		if !ok {
			continue
		}
		decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(rawVal))
		if err != nil || len(decoded) != a.sizes[key] {
			return fmt.Errorf("%w: trailer %s", errInvalidDigest, key)
		}
		if !bytes.Equal(h.Sum(nil), decoded) {
			return fmt.Errorf("%w: trailer %s", errBadDigest, key)
		}
	}
	return nil
}

// wrapChecksumVerifier inspects Content-MD5 and x-amz-checksum-* request
// headers (and streaming trailer checksums when exposed by a decoded body
// reader) and wraps body in a streaming verifier before metadata commit.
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

	var tp trailerProvider
	if provider, ok := body.(trailerProvider); ok {
		tp = provider
	}
	if len(checks) == 0 && tp == nil {
		return body, nil
	}

	var acc *checksumAccumulator
	var declared []string
	if tp != nil {
		acc = newChecksumAccumulator()
		declared = declaredChecksumTrailers(r)
	}
	return &checksumVerifyingReader{
		inner:            body,
		checks:           checks,
		trailerProvider:  tp,
		trailerAcc:       acc,
		declaredTrailers: declared,
	}, nil
}

type checksumVerifyingReader struct {
	inner            io.Reader
	checks           []checksumCheck
	trailerProvider  trailerProvider
	trailerAcc       *checksumAccumulator
	declaredTrailers []string
	verified         bool
	verifyErr        error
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
		if cr.trailerAcc != nil {
			_, _ = cr.trailerAcc.Write(p[:n])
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
		if cr.trailerProvider != nil && cr.trailerAcc != nil {
			hdrs := cr.trailerProvider.Trailers()
			trailerMap := make(map[string]string, len(hdrs))
			for k, vals := range hdrs {
				if len(vals) > 0 {
					trailerMap[strings.ToLower(k)] = vals[0]
				}
			}
			if tErr := cr.trailerAcc.verifyTrailers(trailerMap, cr.declaredTrailers); tErr != nil {
				cr.verifyErr = tErr
				return n, tErr
			}
		}
	}
	return n, err
}
