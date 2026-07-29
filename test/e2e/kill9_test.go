//go:build e2e

// Package e2e holds Movexa's end-to-end tests: real OS processes, a real
// Postgres, real filesystem I/O — no mocks. TestKill9Resume in particular is
// the authoritative test for docs/adr/0002-dest-as-source-of-truth-resume.md:
// it kills a real `movexa run` process mid-transfer at a randomized point and
// asserts `movexa resume` produces byte-identical output. Run it repeatedly
// with `go test -tags e2e -run TestKill9Resume -count=20 ./test/e2e/...` (see
// Taskfile.yml's test:resume target) — a single pass proves the happy path,
// not the guarantee; the guarantee is that it never fails across many
// randomized kill points.
package e2e

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"math/big"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

var movexaBin string

func TestMain(m *testing.M) {
	tmpDir, err := os.MkdirTemp("", "movexa-e2e-bin")
	if err != nil {
		fmt.Fprintln(os.Stderr, "movexa e2e: mktemp:", err)
		os.Exit(1)
	}
	defer os.RemoveAll(tmpDir)

	movexaBin = filepath.Join(tmpDir, "movexa")
	build := exec.Command("go", "build", "-o", movexaBin, "github.com/deziss/movexa/cmd/movexa")
	build.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := build.CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "movexa e2e: build movexa: %v\n%s\n", err, out)
		os.Exit(1)
	}

	os.Exit(m.Run())
}

// testDBURL returns the Postgres URL these tests run against, matching the
// same MOVEXA_TEST_DB_URL / dev-container-port convention internal/store and
// internal/engine's tests use, so `task test:e2e` and ad hoc local runs agree
// on where to look without extra configuration.
func testDBURL() string {
	if u := os.Getenv("MOVEXA_DB_URL"); u != "" {
		return u
	}
	if u := os.Getenv("MOVEXA_TEST_DB_URL"); u != "" {
		return u
	}
	return "postgres://movexa:movexa@localhost:55433/movexa_db?sslmode=disable"
}

func requireDB(t *testing.T, ctx context.Context, url string) {
	t.Helper()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Skipf("no reachable Postgres at %s: %v", url, err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		t.Skipf("no reachable Postgres at %s: %v", url, err)
	}
}

// randFraction returns a crypto/rand-backed float in [0.1, 0.9) — this test
// deliberately avoids math/rand's global seed so repeated `-count=N` runs
// each pick a genuinely different kill point rather than the same
// deterministic sequence every process start.
func randFraction(t *testing.T) float64 {
	t.Helper()
	n, err := rand.Int(rand.Reader, big.NewInt(800))
	if err != nil {
		t.Fatalf("rand: %v", err)
	}
	return 0.1 + float64(n.Int64())/1000.0
}

func latestRunIDForJob(t *testing.T, ctx context.Context, dbURL, jobName string) string {
	t.Helper()
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		t.Fatalf("connect for run lookup: %v", err)
	}
	defer pool.Close()

	var runID string
	err = pool.QueryRow(ctx, `
		SELECT r.id::text FROM runs r
		JOIN jobs j ON j.id = r.job_id
		WHERE j.name = $1
		ORDER BY r.started_at DESC NULLS LAST, r.id DESC
		LIMIT 1`, jobName).Scan(&runID)
	if err != nil {
		t.Fatalf("query latest run for job %q: %v", jobName, err)
	}
	return runID
}

// TestKill9Resume is the fault-injection test behind Phase 1's milestone
// gate: SIGKILL a real `movexa run` process at a randomized point during a
// chunked transfer, then run `movexa resume` as a separate process, and
// assert the final content is byte-identical to the source — never
// corrupted, never silently wrong. See
// docs/adr/0002-dest-as-source-of-truth-resume.md.
func TestKill9Resume(t *testing.T) {
	ctx := context.Background()
	dbURL := testDBURL()
	requireDB(t, ctx, dbURL)

	srcRoot := t.TempDir()
	dstRoot := t.TempDir()
	const size = 64 << 20 // 64MiB: several 8MiB chunks, enough transfer time to land a kill mid-flight.
	content := make([]byte, size)
	if _, err := rand.Read(content); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcRoot, "big.bin"), content, 0o644); err != nil {
		t.Fatal(err)
	}

	specPath := filepath.Join(t.TempDir(), "job.yaml")
	specYAML := fmt.Sprintf("version: \"1\"\nname: kill9-test\nsource: { uri: %q }\ndest: { uri: %q }\nmode: oneshot\nverify: { mode: none }\n",
		"file://"+srcRoot, "file://"+dstRoot)
	if err := os.WriteFile(specPath, []byte(specYAML), 0o644); err != nil {
		t.Fatal(err)
	}

	// A short lease so this test doesn't have to wait out the production-
	// sized 30s window before the killed run's lease actually expires and
	// becomes reclaimable — see store.DefaultLeaseSeconds's doc comment.
	// This changes only the fencing window's DURATION, not the fencing
	// check itself.
	env := append(os.Environ(), "MOVEXA_DB_URL="+dbURL, "MOVEXA_LEASE_SECONDS=1")

	cmd := exec.Command(movexaBin, "run", specPath)
	cmd.Env = env
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start movexa run: %v", err)
	}

	fraction := randFraction(t)
	targetSize := int64(float64(size) * fraction)
	partialPath := filepath.Join(dstRoot, "big.bin.movexa-partial")

	killed := false
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if info, err := os.Stat(partialPath); err == nil && info.Size() >= targetSize {
			if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
				t.Fatalf("SIGKILL movexa run (pid %d): %v", cmd.Process.Pid, err)
			}
			killed = true
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	_ = cmd.Wait() // reap; a kill-induced error here is expected, not checked.

	if !killed {
		// The transfer outran our polling before reaching the target size
		// (too fast, or a target near 100%) — nothing landed to resume this
		// iteration. Skip rather than claim a false pass: this run simply
		// didn't exercise the kill path.
		t.Skip("transfer finished before reaching the target kill point this iteration — nothing to resume")
	}

	runID := latestRunIDForJob(t, ctx, dbURL, "kill9-test")

	// The killed process's lease doesn't expire instantaneously (MOVEXA_
	// LEASE_SECONDS=1 above still means "up to ~1s", not "0s") — retry
	// briefly rather than racing it. A production operator hits the exact
	// same window; this loop is just standing in for "wait a moment and try
	// again," not bypassing the fencing check.
	var resumeOut []byte
	var resumeErr error
	retryDeadline := time.Now().Add(5 * time.Second)
	for {
		resumeCmd := exec.Command(movexaBin, "resume", runID)
		resumeCmd.Env = env
		resumeOut, resumeErr = resumeCmd.CombinedOutput()
		if resumeErr == nil || time.Now().After(retryDeadline) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if resumeErr != nil {
		t.Fatalf("movexa resume (kill at %.1f%%) failed: %v\n%s", fraction*100, resumeErr, resumeOut)
	}

	got, err := os.ReadFile(filepath.Join(dstRoot, "big.bin"))
	if err != nil {
		t.Fatalf("read final dest after resume (kill at %.1f%%): %v", fraction*100, err)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("resumed content does not match source byte-for-byte (kill at %.1f%% of %d bytes)", fraction*100, size)
	}
}
