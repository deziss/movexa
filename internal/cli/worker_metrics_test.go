package cli

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/deziss/movexa/internal/observ"
)

// TestServeMetricsExposesCounters covers the standalone worker's metrics
// listener: it must actually answer on the address it reported, and shutting
// down must actually stop it.
//
// ":0" is the interesting argument. The flag exists because a worker has no API
// server to attach to, and in practice several workers share a host — so the
// listener is opened synchronously and its port read back off the socket. That
// makes `--metrics-addr :0` usable and, more importantly, turns a bind failure
// into a startup error instead of a goroutine that logged once and died, which
// is the difference between a worker whose metrics are missing and a worker
// that never started.
// getMetrics is http.Get with the test's context attached, which is what the
// project's lint config (noctx) asks for and which also means a hung listener
// cannot outlive the test.
func getMetrics(ctx context.Context, url string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	return http.DefaultClient.Do(req)
}

func TestServeMetricsExposesCounters(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cmd := newWorkerCmd(&Globals{})
	cmd.SetContext(ctx)

	metrics := observ.New()
	metrics.RecordItemResult(true)
	metrics.RecordBytesTransferred(1234)

	var out strings.Builder
	shutdown, err := serveMetrics(cmd, "127.0.0.1:0", metrics, &out)
	if err != nil {
		t.Fatalf("serveMetrics: %v", err)
	}

	addr := ""
	for _, line := range strings.Split(out.String(), "\n") {
		if rest, ok := strings.CutPrefix(line, "metrics on http://"); ok {
			addr = strings.TrimSuffix(rest, "/metrics")
		}
	}
	if addr == "" {
		t.Fatalf("serveMetrics did not report the address it bound to, output was %q", out.String())
	}

	resp, err := getMetrics(ctx, "http://"+addr+"/metrics")
	if err != nil {
		t.Fatalf("GET http://%s/metrics: %v", addr, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	for _, want := range []string{
		`movexa_items_total{result="done"} 1`,
		"movexa_bytes_transferred_total 1234",
	} {
		if !strings.Contains(string(body), want) {
			t.Fatalf("missing %q in:\n%s", want, body)
		}
	}

	// Counters must be live per request, not a snapshot taken at startup.
	metrics.RecordItemResult(true)
	resp2, err := getMetrics(ctx, "http://"+addr+"/metrics")
	if err != nil {
		t.Fatalf("second GET: %v", err)
	}
	defer resp2.Body.Close()
	body2, _ := io.ReadAll(resp2.Body)
	if !strings.Contains(string(body2), `movexa_items_total{result="done"} 2`) {
		t.Fatalf("metrics did not update between scrapes:\n%s", body2)
	}

	shutdown()

	// After shutdown the port must refuse connections. Poll briefly rather
	// than asserting immediately: the listen socket is released by the OS.
	deadline := time.Now().Add(2 * time.Second)
	for {
		c, err := getMetrics(ctx, "http://"+addr+"/metrics")
		if err != nil {
			break
		}
		c.Body.Close()
		if time.Now().After(deadline) {
			t.Fatalf("metrics endpoint still answering after shutdown")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestServeMetricsReportsBindFailure pins the other half of why the listener is
// opened synchronously: a bad address has to be an error from this function.
func TestServeMetricsReportsBindFailure(t *testing.T) {
	cmd := newWorkerCmd(&Globals{})
	cmd.SetContext(context.Background())

	// No port at all: net.Listen rejects this on every platform. (A "privileged
	// port" trick like 127.0.0.1:1 works on Linux but Windows has no reserved
	// port range, so it would bind fine and this test would fail there.)
	_, err := serveMetrics(cmd, "127.0.0.1", observ.New(), io.Discard)
	if err == nil {
		t.Fatal("serveMetrics on an unusable address returned no error")
	}
	if !strings.Contains(err.Error(), "metrics") {
		t.Fatalf("error %q should mention metrics so the operator knows which listener failed", err)
	}
}
