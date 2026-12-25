package server

import (
	"crypto/sha256"
	"crypto/tls"
	"fmt"
	"net/http"
	"os"
	"sync"
	"time"
)

type tlsFingerprint struct {
	ca   [sha256.Size]byte
	cert [sha256.Size]byte
	key  [sha256.Size]byte
}

type reloadingTLSRoundTripper struct {
	cfg              TLSConfig
	totalConcurrency int
	mu               sync.Mutex
	fingerprint      tlsFingerprint
	transport        *http.Transport
}

func newReloadingTLSRoundTripper(cfg TLSConfig, totalConcurrency int) (*reloadingTLSRoundTripper, error) {
	var _ http.RoundTripper = (*reloadingTLSRoundTripper)(nil)

	tlsConfig, err := buildTLSConfig(cfg)
	if err != nil {
		return nil, err
	}
	fingerprint, err := newTLSFingerprint(cfg)
	if err != nil {
		return nil, err
	}
	return &reloadingTLSRoundTripper{
		cfg:              cfg,
		totalConcurrency: totalConcurrency,
		fingerprint:      *fingerprint,
		transport:        newInferenceHTTPTransport(tlsConfig, totalConcurrency),
	}, nil
}

func (r *reloadingTLSRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	transport, err := r.currentTransport()
	if err != nil {
		return nil, err
	}
	resp, err := transport.RoundTrip(req)
	if err != nil {
		return nil, fmt.Errorf("inference HTTP transport: %w", err)
	}
	return resp, nil
}

func (r *reloadingTLSRoundTripper) currentTransport() (*http.Transport, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if !tlsFilesConfigured(r.cfg) {
		return r.transport, nil
	}

	fingerprint, err := newTLSFingerprint(r.cfg)
	if err != nil {
		return nil, err
	}
	if *fingerprint == r.fingerprint {
		return r.transport, nil
	}

	tlsConfig, err := buildTLSConfig(r.cfg)
	if err != nil {
		return nil, fmt.Errorf("reload TLS configuration: %w", err)
	}
	oldTransport := r.transport
	r.transport = newInferenceHTTPTransport(tlsConfig, r.totalConcurrency)
	r.fingerprint = *fingerprint
	oldTransport.CloseIdleConnections()
	return r.transport, nil
}

func tlsFilesConfigured(cfg TLSConfig) bool {
	return cfg.CACert != "" || cfg.Cert != "" || cfg.Key != ""
}

func newTLSFingerprint(cfg TLSConfig) (*tlsFingerprint, error) {
	caHash, err := fileFingerprint(cfg.CACert)
	if err != nil {
		return nil, fmt.Errorf("read CA certificate: %w", err)
	}
	certHash, err := fileFingerprint(cfg.Cert)
	if err != nil {
		return nil, fmt.Errorf("read client certificate: %w", err)
	}
	keyHash, err := fileFingerprint(cfg.Key)
	if err != nil {
		return nil, fmt.Errorf("read client key: %w", err)
	}

	return &tlsFingerprint{
		ca:   caHash,
		cert: certHash,
		key:  keyHash,
	}, nil
}

func fileFingerprint(path string) ([sha256.Size]byte, error) {
	if path == "" {
		return [sha256.Size]byte{}, nil
	}
	data, err := os.ReadFile(path) // #nosec G304 -- path from trusted CLI flag
	if err != nil {
		return [sha256.Size]byte{}, fmt.Errorf("read %s: %w", path, err)
	}
	return sha256.Sum256(data), nil
}

func newInferenceHTTPTransport(tlsConfig *tls.Config, totalConcurrency int) *http.Transport {
	return &http.Transport{
		MaxIdleConns:        totalConcurrency,
		MaxIdleConnsPerHost: totalConcurrency,
		IdleConnTimeout:     90 * time.Second,
		TLSClientConfig:     tlsConfig,
		ForceAttemptHTTP2:   true,
	}
}
