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
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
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

func TestInferenceClientReloadsRotatedTLSMaterial(t *testing.T) {
	before := newTLSTestMaterial(t, "before")
	after := newTLSTestMaterial(t, "after")

	var current atomic.Pointer[tlsTestMaterial]
	current.Store(&before)

	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Connection", "close")
		w.WriteHeader(http.StatusOK)
	}))
	server.TLS = &tls.Config{
		MinVersion: tls.VersionTLS12,
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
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
				NextProtos:   []string{"http/1.1"},
			}, nil
		},
	}
	server.EnableHTTP2 = false
	server.StartTLS()
	defer server.Close()

	client, err := initInferenceClient(TLSConfig{
		CACert: before.caPath,
		Cert:   before.certPath,
		Key:    before.keyPath,
	}, 1, WorkerConfig{})
	if err != nil {
		t.Fatalf("initInferenceClient() error = %v", err)
	}
	if _, err := client.SendRequest(context.Background(), server.URL, nil, []byte(`{}`)); err != nil {
		t.Fatalf("first request failed: %v", err)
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
}
