package server

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
)

const inferenceTLSReloadInterval = 5 * time.Second

var _ http.RoundTripper = (*reloadingTLSRoundTripper)(nil)

type tlsFingerprint struct {
	ca   [sha256.Size]byte
	cert [sha256.Size]byte
	key  [sha256.Size]byte
}

type tlsFileSnapshot struct {
	ca          []byte
	cert        []byte
	key         []byte
	fingerprint tlsFingerprint
}

type reloadingTLSRoundTripper struct {
	cfg              TLSConfig
	totalConcurrency int
	logger           logr.Logger
	reloadInterval   time.Duration
	reloadMu         sync.Mutex
	lastCheckNs      atomic.Int64
	transport        atomic.Pointer[http.Transport]
	fingerprint      tlsFingerprint
}

func newReloadingTLSRoundTripper(cfg TLSConfig, totalConcurrency int, logger logr.Logger) (*reloadingTLSRoundTripper, error) {
	snapshot, err := readTLSFiles(cfg)
	if err != nil {
		return nil, err
	}
	tlsConfig, err := buildTLSConfigFromSnapshot(cfg, *snapshot)
	if err != nil {
		return nil, err
	}

	rt := &reloadingTLSRoundTripper{
		cfg:              cfg,
		totalConcurrency: totalConcurrency,
		logger:           logger.WithName("inference-tls-reload"),
		reloadInterval:   inferenceTLSReloadInterval,
		fingerprint:      snapshot.fingerprint,
	}
	rt.transport.Store(newInferenceHTTPTransport(tlsConfig, totalConcurrency))
	return rt, nil
}

func (r *reloadingTLSRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	transport := r.currentTransport()
	resp, err := transport.RoundTrip(req)
	if err != nil {
		return nil, fmt.Errorf("inference HTTP transport: %w", err)
	}
	return resp, nil
}

func (r *reloadingTLSRoundTripper) currentTransport() *http.Transport {
	transport := r.transport.Load()
	if !tlsFilesConfigured(r.cfg) {
		return transport
	}

	now := time.Now().UnixNano()
	last := r.lastCheckNs.Load()
	if r.reloadInterval > 0 && now-last < int64(r.reloadInterval) {
		return transport
	}
	if !r.lastCheckNs.CompareAndSwap(last, now) {
		return transport
	}

	r.reloadMu.Lock()
	next, old, err := r.reloadTransportLocked()
	r.reloadMu.Unlock()
	if err != nil {
		r.logger.Error(err, "Failed to reload inference TLS files; keeping last-good transport")
		return r.transport.Load()
	}
	if next != nil {
		old.CloseIdleConnections()
		r.logger.Info("Reloaded inference TLS files")
	}
	return r.transport.Load()
}

func (r *reloadingTLSRoundTripper) reloadTransportLocked() (*http.Transport, *http.Transport, error) {
	snapshot, err := readTLSFiles(r.cfg)
	if err != nil {
		return nil, nil, err
	}
	if snapshot.fingerprint == r.fingerprint {
		return nil, nil, nil
	}

	tlsConfig, err := buildTLSConfigFromSnapshot(r.cfg, *snapshot)
	if err != nil {
		return nil, nil, fmt.Errorf("reload TLS configuration: %w", err)
	}

	old := r.transport.Load()
	next := newInferenceHTTPTransport(tlsConfig, r.totalConcurrency)
	r.fingerprint = snapshot.fingerprint
	r.transport.Store(next)
	return next, old, nil
}

func tlsFilesConfigured(cfg TLSConfig) bool {
	return cfg.CACert != "" || cfg.Cert != "" || cfg.Key != ""
}

func readTLSFiles(cfg TLSConfig) (*tlsFileSnapshot, error) {
	ca, caHash, err := readTLSFile(cfg.CACert)
	if err != nil {
		return nil, fmt.Errorf("read CA certificate: %w", err)
	}
	cert, certHash, err := readTLSFile(cfg.Cert)
	if err != nil {
		return nil, fmt.Errorf("read client certificate: %w", err)
	}
	key, keyHash, err := readTLSFile(cfg.Key)
	if err != nil {
		return nil, fmt.Errorf("read client key: %w", err)
	}

	return &tlsFileSnapshot{
		ca:   ca,
		cert: cert,
		key:  key,
		fingerprint: tlsFingerprint{
			ca:   caHash,
			cert: certHash,
			key:  keyHash,
		},
	}, nil
}

func readTLSFile(path string) ([]byte, [sha256.Size]byte, error) {
	if path == "" {
		return nil, [sha256.Size]byte{}, nil
	}
	data, err := os.ReadFile(path) // #nosec G304 -- path from trusted CLI flag
	if err != nil {
		return nil, [sha256.Size]byte{}, fmt.Errorf("read %s: %w", path, err)
	}
	return data, sha256.Sum256(data), nil
}

func buildTLSConfig(cfg TLSConfig) (*tls.Config, error) {
	snapshot, err := readTLSFiles(cfg)
	if err != nil {
		return nil, err
	}
	return buildTLSConfigFromSnapshot(cfg, *snapshot)
}

func buildTLSConfigFromSnapshot(cfg TLSConfig, snapshot tlsFileSnapshot) (*tls.Config, error) {
	minVersion, err := parseTLSMinVersion(cfg.MinVersion)
	if err != nil {
		return nil, err
	}
	if cfg.CACert == "" && cfg.Cert == "" && cfg.Key == "" && !cfg.InsecureSkipVerify && minVersion == tls.VersionTLS12 {
		return nil, nil
	}

	if (cfg.Cert != "") != (cfg.Key != "") {
		return nil, fmt.Errorf("both --tls-cert and --tls-key must be provided together")
	}

	tlsConfig := &tls.Config{MinVersion: minVersion} //nolint:gosec

	if cfg.InsecureSkipVerify {
		// #nosec G402 -- explicitly requested by the server TLS setting
		tlsConfig.InsecureSkipVerify = true //nolint:gosec
	}

	if cfg.CACert != "" {
		caCertPool, err := x509.SystemCertPool()
		if err != nil {
			caCertPool = x509.NewCertPool()
		}
		if !caCertPool.AppendCertsFromPEM(snapshot.ca) {
			return nil, fmt.Errorf("no valid certificates found in %s", cfg.CACert)
		}
		tlsConfig.RootCAs = caCertPool
	}

	if cfg.Cert != "" && cfg.Key != "" {
		cert, err := tls.X509KeyPair(snapshot.cert, snapshot.key)
		if err != nil {
			return nil, fmt.Errorf("failed to load client certificate key pair: %w", err)
		}
		tlsConfig.Certificates = []tls.Certificate{cert}
	}

	return tlsConfig, nil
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
