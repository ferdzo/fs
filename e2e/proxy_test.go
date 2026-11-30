package e2e

import (
	"bufio"
	"bytes"
	"io"
	"net"
	"net/http"
	"net/textproto"
	"sync"
	"testing"
	"time"
)

type proxyMode int

const (
	proxyPassThrough proxyMode = iota
	proxyDropAfterBackendCommit
	proxyDropDownloadAfterBytes
)

// faultProxy sits in front of a backend fs-bin HTTP server to inject real TCP
// disconnects after backend commits or mid-stream, without relying on mocks.
type faultProxy struct {
	addr    string
	backend string
	ln      net.Listener

	mu          sync.Mutex
	mode        proxyMode
	limitBytes  int64
	clientConns []net.Conn
}

func startFaultProxy(t *testing.T, backendEndpoint string) *faultProxy {
	t.Helper()
	backendHost := backendEndpoint[len("http://"):]
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("startFaultProxy listen: %v", err)
	}
	p := &faultProxy{
		addr:    "http://" + ln.Addr().String(),
		backend: backendHost,
		ln:      ln,
	}

	srv := &http.Server{
		Handler: p,
	}
	go func() {
		_ = srv.Serve(ln)
	}()

	t.Cleanup(func() {
		_ = srv.Close()
		_ = ln.Close()
		p.mu.Lock()
		for _, c := range p.clientConns {
			_ = c.Close()
		}
		p.mu.Unlock()
	})
	return p
}

func (p *faultProxy) SetMode(mode proxyMode, limitBytes int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.mode = mode
	p.limitBytes = limitBytes
}

func (p *faultProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	mode := p.mode
	limit := p.limitBytes
	p.mu.Unlock()

	bodyBytes, err := io.ReadAll(r.Body)
	_ = r.Body.Close()
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	outReq, err := http.NewRequestWithContext(r.Context(), r.Method, "http://"+p.backend+r.URL.RequestURI(), bytes.NewReader(bodyBytes))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	outReq.Header = r.Header.Clone()
	outReq.Host = r.Host
	outReq.ContentLength = int64(len(bodyBytes))

	resp, err := (&http.Transport{}).RoundTrip(outReq)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	if mode == proxyDropAfterBackendCommit {
		// Backend has already processed & committed the request and returned headers;
		// drain response body to be certain backend finished, then drop client TCP conn.
		_, _ = io.Copy(io.Discard, resp.Body)
		if hj, ok := w.(http.Hijacker); ok {
			conn, _, hErr := hj.Hijack()
			if hErr == nil {
				_ = conn.Close()
				return
			}
		}
		return
	}

	if mode == proxyDropDownloadAfterBytes {
		hj, ok := w.(http.Hijacker)
		if !ok {
			http.Error(w, "hijack unsupported", http.StatusInternalServerError)
			return
		}
		partial := make([]byte, limit)
		n, _ := io.ReadFull(resp.Body, partial)
		conn, rw, hErr := hj.Hijack()
		if hErr != nil {
			return
		}
		_, _ = rw.WriteString("HTTP/1.1 200 OK\r\n")
		for k, vals := range resp.Header {
			for _, v := range vals {
				_, _ = rw.WriteString(k + ": " + v + "\r\n")
			}
		}
		_, _ = rw.WriteString("\r\n")
		_, _ = rw.Write(partial[:n])
		_ = rw.Flush()
		_ = conn.Close()
		return
	}

	for k, vals := range resp.Header {
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

// sendSlowStalledRequest opens a raw TCP connection to backendEndpoint, sends
// valid SigV4-signed PUT headers with a declared Content-Length > len(prefix),
// writes only prefix bytes, and holds the socket open so the server hits its
// body-read idle deadline. Returns the raw conn for verification.
func sendStalledPutRequest(t *testing.T, ts *testServer, bucket, key string, declaredLen int64, prefix []byte) net.Conn {
	t.Helper()
	payload := append(append([]byte(nil), prefix...), bytes.Repeat([]byte("X"), int(declaredLen)-len(prefix))...)

	req, err := http.NewRequest(http.MethodPut, ts.endpoint+"/"+bucket+"/"+key, bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.ContentLength = declaredLen
	sum := sha256Hex(payload)
	req.Header.Set("x-amz-content-sha256", sum)
	req.Header.Set("x-amz-date", time.Now().UTC().Format("20060102T150405Z"))
	creds := awsCredentials(defaultRootUser, defaultRootPass)
	if err := signHTTPRequest(req, creds, sum); err != nil {
		t.Fatalf("SignHTTP: %v", err)
	}

	host := ts.endpoint[len("http://"):]
	conn, err := net.DialTimeout("tcp", host, 2*time.Second)
	if err != nil {
		t.Fatalf("Dial backend: %v", err)
	}

	var hdr bytes.Buffer
	hdr.WriteString("PUT " + req.URL.RequestURI() + " HTTP/1.1\r\n")
	hdr.WriteString("Host: " + host + "\r\n")
	hdr.WriteString("Content-Length: " + strconvItoa64(declaredLen) + "\r\n")
	for k, vals := range req.Header {
		for _, v := range vals {
			hdr.WriteString(textproto.CanonicalMIMEHeaderKey(k) + ": " + v + "\r\n")
		}
	}
	hdr.WriteString("\r\n")
	hdr.Write(prefix)

	if _, err := conn.Write(hdr.Bytes()); err != nil {
		_ = conn.Close()
		t.Fatalf("write stalled PUT headers+prefix: %v", err)
	}
	return conn
}

func readHTTPStatusOnConn(conn net.Conn, timeout time.Duration) (int, error) {
	_ = conn.SetReadDeadline(time.Now().Add(timeout))
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		return 0, err
	}
	_ = resp.Body.Close()
	return resp.StatusCode, nil
}
