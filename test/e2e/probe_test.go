package e2e

import (
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/onsi/gomega"
)

// startStaleFirstConnServer simulates a Kind NodePort immediately after a pod
// rollout: the first TCP connection is accepted, held open past staleHold
// (simulating a dead conntrack entry to a terminating pod), and reset with TCP
// RST (connection reset by peer). Subsequent connections return HTTP 200 OK.
func startStaleFirstConnServer(t *testing.T, staleHold time.Duration) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	var conns atomic.Int32
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			n := conns.Add(1)
			go func(c net.Conn, idx int32) {
				buf := make([]byte, 1024)
				_ = c.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
				_, _ = c.Read(buf)
				if idx == 1 {
					time.Sleep(staleHold)
					if tc, ok := c.(*net.TCPConn); ok {
						_ = tc.SetLinger(0)
					}
					_ = c.Close()
					return
				}
				_, _ = c.Write([]byte("HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok"))
				_ = c.Close()
			}(conn, n)
		}
	}()

	return fmt.Sprintf("http://%s", ln.Addr().String())
}

// TestProbeHTTPGetRecoversFromStalledConnection verifies that probeHTTPGet
// bounds each attempt so a stalled NodePort connection after a pod rollout
// times out quickly and retries on a fresh socket instead of blocking past
// Eventually's timeout.
func TestProbeHTTPGetRecoversFromStalledConnection(t *testing.T) {
	url := startStaleFirstConnServer(t, 1200*time.Millisecond) + "/metrics"
	g := gomega.NewWithT(t)
	g.Eventually(func() error {
		statusCode, err := probeHTTPGet(url, 150*time.Millisecond)
		if err != nil {
			return err
		}
		if statusCode != http.StatusOK {
			return fmt.Errorf("sim returned %d, want 200", statusCode)
		}
		return nil
	}, 1*time.Second, 50*time.Millisecond).Should(gomega.Succeed())
}

// TestProbeHTTPGetDoesNotReuseKeepAliveConnection verifies that probeHTTPGet
// sets Connection: close so consecutive probes open fresh TCP connections
// rather than reusing an idle keep-alive socket across pod rollouts.
func TestProbeHTTPGetDoesNotReuseKeepAliveConnection(t *testing.T) {
	var newConns atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !r.Close {
			t.Errorf("expected Connection: close on probe request")
		}
		w.WriteHeader(http.StatusOK)
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			newConns.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()

	g := gomega.NewWithT(t)
	for range 2 {
		statusCode, err := probeHTTPGet(srv.URL+"/metrics", time.Second)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(statusCode).To(gomega.Equal(http.StatusOK))
	}
	g.Expect(newConns.Load()).To(gomega.Equal(int32(2)))
}
