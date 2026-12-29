package server

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
)

type tlsTestMaterial struct {
	caPEM         []byte
	clientCertPEM []byte
	clientKeyPEM  []byte
	serverCert    tls.Certificate
	caPath        string
	certPath      string
	keyPath       string
}

func newTLSTestCA(t *testing.T, commonName string) (*ecdsa.PrivateKey, *x509.Certificate, []byte) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create CA certificate: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse CA certificate: %v", err)
	}
	return key, cert, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func newTLSTestLeaf(t *testing.T, caKey *ecdsa.PrivateKey, caCert *x509.Certificate, commonName string, server bool) ([]byte, []byte) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate leaf key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: commonName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
	}
	if server {
		template.DNSNames = []string{"localhost"}
		template.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
		template.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	} else {
		template.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	}
	der, err := x509.CreateCertificate(rand.Reader, template, caCert, &key.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create leaf certificate: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("marshal leaf key: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}

func newTLSTestMaterial(t *testing.T, name string) tlsTestMaterial {
	t.Helper()

	dir := t.TempDir()
	caKey, caCert, caPEM := newTLSTestCA(t, "Test CA "+name)
	serverCertPEM, serverKeyPEM := newTLSTestLeaf(t, caKey, caCert, "server-"+name, true)
	clientCertPEM, clientKeyPEM := newTLSTestLeaf(t, caKey, caCert, "client-"+name, false)

	caPath := filepath.Join(dir, "ca.pem")
	certPath := filepath.Join(dir, "client.pem")
	keyPath := filepath.Join(dir, "client-key.pem")
	for path, data := range map[string][]byte{
		caPath:   caPEM,
		certPath: clientCertPEM,
		keyPath:  clientKeyPEM,
	} {
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatalf("write TLS file: %v", err)
		}
	}

	serverCert, err := tls.X509KeyPair(serverCertPEM, serverKeyPEM)
	if err != nil {
		t.Fatalf("load server certificate: %v", err)
	}
	return tlsTestMaterial{
		caPEM:         caPEM,
		clientCertPEM: clientCertPEM,
		clientKeyPEM:  clientKeyPEM,
		serverCert:    serverCert,
		caPath:        caPath,
		certPath:      certPath,
		keyPath:       keyPath,
	}
}

func waitForCondition(t *testing.T, timeout time.Duration, condition func() bool) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition was not met before timeout")
}

func TestBuildTLSConfigFromSnapshotUsesCapturedFileBytes(t *testing.T) {
	material := newTLSTestMaterial(t, "snapshot")
	cfg := TLSConfig{
		CACert: material.caPath,
		Cert:   material.certPath,
		Key:    material.keyPath,
	}

	snapshot, err := readTLSFiles(cfg)
	if err != nil {
		t.Fatalf("readTLSFiles() error = %v", err)
	}
	for _, path := range []string{material.caPath, material.certPath, material.keyPath} {
		if err := os.Remove(path); err != nil {
			t.Fatalf("remove TLS file: %v", err)
		}
	}

	tlsConfig, err := buildTLSConfigFromSnapshot(cfg, *snapshot)
	if err != nil {
		t.Fatalf("buildTLSConfigFromSnapshot() error = %v", err)
	}
	if tlsConfig == nil || tlsConfig.RootCAs == nil || len(tlsConfig.Certificates) != 1 {
		t.Fatalf("unexpected TLS config: %+v", tlsConfig)
	}
}

func TestReloadingTLSRoundTripperKeepsLastGoodTransportAndRecovers(t *testing.T) {
	before := newTLSTestMaterial(t, "before")
	after := newTLSTestMaterial(t, "after")

	rt, err := newReloadingTLSRoundTripper(TLSConfig{
		CACert: before.caPath,
		Cert:   before.certPath,
		Key:    before.keyPath,
	}, 1, logr.Discard())
	if err != nil {
		t.Fatalf("newReloadingTLSRoundTripper() error = %v", err)
	}
	rt.reloadInterval = 0
	initial := rt.currentTransport()

	for path, data := range map[string][]byte{
		before.certPath: after.clientCertPEM,
		before.keyPath:  before.clientKeyPEM,
	} {
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatalf("write mismatched TLS file: %v", err)
		}
	}
	if got := rt.currentTransport(); got != initial {
		t.Fatal("expected failed reload to keep the last-good transport")
	}

	for path, data := range map[string][]byte{
		before.certPath: after.clientCertPEM,
		before.keyPath:  after.clientKeyPEM,
	} {
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatalf("write recovered TLS file: %v", err)
		}
	}
	recovered := rt.currentTransport()
	if recovered == initial {
		t.Fatal("expected valid reload to replace the transport")
	}
	if got := rt.currentTransport(); got != recovered {
		t.Fatal("expected unchanged files to reuse the same transport")
	}
}

func TestReloadingTLSRoundTripperReloadsCACertificateOnly(t *testing.T) {
	before := newTLSTestMaterial(t, "ca-before")
	after := newTLSTestMaterial(t, "ca-after")

	rt, err := newReloadingTLSRoundTripper(TLSConfig{CACert: before.caPath}, 1, logr.Discard())
	if err != nil {
		t.Fatalf("newReloadingTLSRoundTripper() error = %v", err)
	}
	rt.reloadInterval = 0
	initial := rt.currentTransport()

	if err := os.WriteFile(before.caPath, after.caPEM, 0600); err != nil {
		t.Fatalf("rotate CA certificate: %v", err)
	}
	if got := rt.currentTransport(); got == initial {
		t.Fatal("expected CA-only rotation to replace the transport")
	}
}

func TestReloadingTLSRoundTripperThrottlesReloadChecks(t *testing.T) {
	before := newTLSTestMaterial(t, "throttle-before")
	after := newTLSTestMaterial(t, "throttle-after")

	rt, err := newReloadingTLSRoundTripper(TLSConfig{
		CACert: before.caPath,
		Cert:   before.certPath,
		Key:    before.keyPath,
	}, 1, logr.Discard())
	if err != nil {
		t.Fatalf("newReloadingTLSRoundTripper() error = %v", err)
	}
	rt.reloadInterval = time.Hour
	initial := rt.currentTransport()

	for path, data := range map[string][]byte{
		before.caPath:   after.caPEM,
		before.certPath: after.clientCertPEM,
		before.keyPath:  after.clientKeyPEM,
	} {
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatalf("rotate TLS file: %v", err)
		}
	}
	if got := rt.currentTransport(); got != initial {
		t.Fatal("expected throttled reload check to reuse the transport")
	}

	rt.reloadInterval = 0
	if got := rt.currentTransport(); got == initial {
		t.Fatal("expected reload check after the interval to replace the transport")
	}
}

func TestReloadingTLSRoundTripperWithoutTLSFiles(t *testing.T) {
	tests := []struct {
		name string
		cfg  TLSConfig
	}{
		{name: "empty", cfg: TLSConfig{}},
		{name: "TLS 1.2 default transport", cfg: TLSConfig{MinVersion: "1.2"}},
		{name: "insecure skip verify", cfg: TLSConfig{InsecureSkipVerify: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			rt, err := newReloadingTLSRoundTripper(test.cfg, 1, logr.Discard())
			if err != nil {
				t.Fatalf("newReloadingTLSRoundTripper() error = %v", err)
			}
			rt.reloadInterval = 0
			first := rt.currentTransport()
			if second := rt.currentTransport(); second != first {
				t.Fatal("expected no TLS files to reuse the same transport")
			}
		})
	}
}

func TestReloadingTLSRoundTripperConcurrentAccess(t *testing.T) {
	material := newTLSTestMaterial(t, "concurrent")

	rt, err := newReloadingTLSRoundTripper(TLSConfig{
		CACert: material.caPath,
		Cert:   material.certPath,
		Key:    material.keyPath,
	}, 4, logr.Discard())
	if err != nil {
		t.Fatalf("newReloadingTLSRoundTripper() error = %v", err)
	}
	rt.reloadInterval = 0
	initial := rt.currentTransport()

	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if got := rt.currentTransport(); got != initial {
				t.Errorf("unexpected transport during concurrent unchanged-file checks")
			}
		}()
	}
	wg.Wait()
}

func TestReloadingTLSRoundTripperConcurrentRoundTripsDuringRotation(t *testing.T) {
	before := newTLSTestMaterial(t, "roundtrip-before")
	after := newTLSTestMaterial(t, "roundtrip-after")

	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	server.TLS = &tls.Config{
		ClientAuth: tls.RequireAnyClientCert,
		MinVersion: tls.VersionTLS12,
	}
	server.StartTLS()
	defer server.Close()

	rt, err := newReloadingTLSRoundTripper(TLSConfig{
		InsecureSkipVerify: true,
		Cert:               before.certPath,
		Key:                before.keyPath,
	}, 16, logr.Discard())
	if err != nil {
		t.Fatalf("newReloadingTLSRoundTripper() error = %v", err)
	}
	rt.reloadInterval = 0
	initial := rt.currentTransport()

	const workers = 16
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stop := make(chan struct{})
	var requests atomic.Int64
	var requestsAfterRotation atomic.Int64
	var rotated atomic.Bool
	errCh := make(chan error, workers)
	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}

				req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
				if err != nil {
					errCh <- err
					cancel()
					return
				}
				resp, err := rt.RoundTrip(req)
				if err != nil {
					errCh <- err
					cancel()
					return
				}
				if _, err := io.Copy(io.Discard, resp.Body); err != nil {
					errCh <- err
					_ = resp.Body.Close()
					cancel()
					return
				}
				if err := resp.Body.Close(); err != nil {
					errCh <- err
					cancel()
					return
				}
				requests.Add(1)
				if rotated.Load() {
					requestsAfterRotation.Add(1)
				}
			}
		}()
	}

	waitForCondition(t, 2*time.Second, func() bool {
		return requests.Load() >= workers || len(errCh) > 0
	})
	for path, data := range map[string][]byte{
		before.certPath: after.clientCertPEM,
		before.keyPath:  after.clientKeyPEM,
	} {
		if err := os.WriteFile(path, data, 0600); err != nil {
			cancel()
			close(stop)
			wg.Wait()
			t.Fatalf("rotate client certificate and key: %v", err)
		}
	}
	rotated.Store(true)

	waitForCondition(t, 2*time.Second, func() bool {
		return requestsAfterRotation.Load() >= workers || len(errCh) > 0
	})
	close(stop)
	wg.Wait()

	select {
	case err := <-errCh:
		t.Fatalf("concurrent RoundTrip failed: %v", err)
	default:
	}
	if got := rt.currentTransport(); got == initial {
		t.Fatal("expected rotation to replace the transport during concurrent RoundTrip calls")
	}
	if got := requestsAfterRotation.Load(); got < workers {
		t.Fatalf("requests after rotation = %d, want at least %d", got, workers)
	}
}

func TestInferenceClientReloadsRotatedTLSMaterialOverHTTP2(t *testing.T) {
	before := newTLSTestMaterial(t, "before")
	after := newTLSTestMaterial(t, "after")

	var current atomic.Pointer[tlsTestMaterial]
	current.Store(&before)
	var handshakes atomic.Int64
	var idleConnections atomic.Int64
	var closedConnections atomic.Int64
	protocols := make(chan string, 2)

	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case protocols <- r.Proto:
		default:
		}
		w.WriteHeader(http.StatusOK)
	}))
	server.TLS = &tls.Config{
		MinVersion: tls.VersionTLS12,
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			handshakes.Add(1)
			material := current.Load()
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(material.caPEM) {
				return nil, errors.New("invalid test CA")
			}
			return &tls.Config{
				Certificates: []tls.Certificate{material.serverCert},
				ClientCAs:    pool,
				ClientAuth:   tls.RequireAndVerifyClientCert,
				MinVersion:   tls.VersionTLS12,
				NextProtos:   []string{"h2", "http/1.1"},
			}, nil
		},
	}
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateIdle:
			idleConnections.Add(1)
		case http.StateClosed:
			closedConnections.Add(1)
		}
	}
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()

	roundTripper, err := newReloadingTLSRoundTripper(TLSConfig{
		CACert: before.caPath,
		Cert:   before.certPath,
		Key:    before.keyPath,
	}, 1, logr.Discard())
	if err != nil {
		t.Fatalf("newReloadingTLSRoundTripper() error = %v", err)
	}
	roundTripper.reloadInterval = 0
	client := newHTTPInferenceClient(roundTripper, WorkerConfig{})

	if _, err := client.SendRequest(context.Background(), server.URL, nil, []byte(`{}`)); err != nil {
		t.Fatalf("first request failed: %v", err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		return idleConnections.Load() > 0
	})
	if got := handshakes.Load(); got != 1 {
		t.Fatalf("handshakes after first request = %d, want 1", got)
	}

	for path, data := range map[string][]byte{
		before.caPath:   after.caPEM,
		before.certPath: after.clientCertPEM,
		before.keyPath:  after.clientKeyPEM,
	} {
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatalf("rotate TLS file: %v", err)
		}
	}
	current.Store(&after)

	if _, err := client.SendRequest(context.Background(), server.URL, nil, []byte(`{}`)); err != nil {
		t.Fatalf("second request after TLS rotation failed: %v", err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		return closedConnections.Load() > 0
	})
	if got := handshakes.Load(); got < 2 {
		t.Fatalf("handshakes after rotation = %d, want at least 2", got)
	}
	for i := 0; i < 2; i++ {
		select {
		case proto := <-protocols:
			if proto != "HTTP/2.0" {
				t.Fatalf("request protocol = %q, want HTTP/2.0", proto)
			}
		default:
			t.Fatal("test server did not receive both requests")
		}
	}
}
