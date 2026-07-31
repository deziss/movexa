// Package croc implements the "croc" transport: Movexa's WAN/NAT-traversal
// wire protocol, built on schollz/croc's PAKE-secured, relay-mediated
// transfer protocol (see docs/adr/0003-transport-libs.md).
//
// # Phase 1 scope — read this before assuming "croc" means peer-to-peer here
//
// croc's own design is fundamentally peer-initiated: one computer runs
// `croc send`, a DIFFERENT computer runs `croc <code>` to receive, and the
// two rendezvous at a relay using a shared passphrase exchanged out of
// band. That two-different-machines shape does not map cleanly onto
// Movexa's transport.Transport.Transfer(ctx, task, ck, prog) signature,
// which is called ONCE, by the engine, with BOTH task.Src and task.Dst
// already open as connector.Session values IN THE SAME Movexa process.
// Movexa's engine is the thing orchestrating an entire migration; it is not
// naturally "two separate people running two separate croc commands on two
// separate machines."
//
// What this package actually implements is the piece of that which IS
// honestly buildable as a transport package today: Transfer spins up its
// own ephemeral, loopback-only croc relay (or, if MOVEXA_CROC_RELAY is set,
// points at an already-running self-hosted one — see below), generates a
// one-shot PAKE codephrase and relay password itself, and then runs a `croc
// send` and a `croc` (receive) as two subprocesses OF THAT SAME Transfer
// call — one fed by task.Src's reader over a pipe (croc's stdin), the other
// writing into a throwaway temp file that then gets copied, hashed, and
// committed into task.Dst. Both subprocesses rendezvous at the SAME relay.
// This makes croc's relay/PAKE wire protocol available as an internal
// byte-movement mechanism even though ONE Movexa process holds both ends of
// the migration — which is every case Movexa's job/CLI layer supports
// today.
//
// This is deliberately NOT the "genuinely across two air-gapped networks"
// use case ADR 0003 names croc for — two separate `movexa` instances, each
// holding only ONE side of the migration, coordinated purely via a relay +
// passphrase with no process or Session in common. That shape needs a
// `movexa send` / `movexa receive` pair of distinct CLI commands (or a
// job-spec mode where one side is a bare `croc://<code>` endpoint with no
// local Session at all) — a job-spec/CLI-layer change, not something a
// transport package can honestly implement on its own. That is future
// work, deferred until the CLI/job-spec layer grows the concept of a
// one-sided job.
//
// # Library vs. CLI subprocess
//
// github.com/schollz/croc/v10's croc.Client LIBRARY is not an importable
// dependency of this module: as of this package's implementation it is
// absent from go.mod, go.sum, and the local module cache, and adding it is
// explicitly out of scope for this package (a concurrent, unrelated
// go.mod/go.sum edit race with other in-flight work was the reason given,
// and in any case a transport package should not need to alter the
// project's dependency file). Rather than write code against an import
// that cannot build, this package shells out to the `croc` CLI binary
// (github.com/schollz/croc/v10's own cmd/croc), located at Transfer time
// via exec.LookPath, running it as three cooperating subprocesses (relay,
// send, receive) for the duration of one Transfer call — analogous in
// spirit to how the rsync transport shells out to the system `rsync`
// binary rather than linking rsync-derived code (see
// docs/adr/0003-transport-libs.md and NOTICE). If
// github.com/schollz/croc/v10 is later added to go.mod as a real
// dependency, this package is a reasonable candidate to revisit and
// reimplement against croc.Client directly (constructing croc.Options and
// calling Send/Receive in-process instead of forking a binary) — nothing
// about the Transport interface implementation here depends on staying a
// subprocess forever. Every CLI flag and env var this package relies on
// (--relay, --pass, --yes, --no-local, --transfers, CROC_SECRET, croc
// relay --host/--ports) was verified against the actual installed `croc
// version 10.7.0` binary's `--help` output and real, empirical send/relay/
// receive round trips (byte-identical, BLAKE3-verified, from 53 bytes to
// 8MiB) while building this package, not assumed from older CLI docs — see
// this package's test file for the automated version of that same
// end-to-end proof.
//
// One concrete, version-specific finding from that verification: croc
// 10.7.0's default ("secure"/non-classic) mode REJECTS a codephrase passed
// as a CLI argument on either side (`send --code ...` errors out; a bare
// `croc <code>` on receive also errors out) specifically because an
// argv-visible secret is a local-attacker-via-`ps` risk. Both sides must
// instead receive the codephrase via the CROC_SECRET environment variable.
// This package does exactly that — see runSend/runReceive — rather than
// reaching for croc's older/`--classic` mode, since CROC_SECRET is croc's
// own currently-recommended non-interactive automation path.
//
// # Relay
//
// By default, Transfer starts its own private relay (`croc relay --host
// 127.0.0.1 --ports <p>,<p+1>`) bound to two dynamically chosen free
// loopback ports, uses it for exactly one item's send+receive, and tears it
// down before returning — fully self-contained, safe for concurrent
// Transfer calls (each picks its own ports, codephrase, and relay
// password), and exactly what this package's tests exercise. A real
// deployment that wants a persistent, already-running self-hosted relay
// (rather than paying ephemeral relay startup cost per item — see ADR
// 0003's "wired to a self-hosted relay container" framing) can set
// MOVEXA_CROC_RELAY=host:port (and, if that relay was itself started with a
// non-default --pass, MOVEXA_CROC_RELAY_PASS) to point Transfer at it
// instead.
//
// # Resume
//
// Like every whole-item (non-chunked) transfer in this codebase — see
// transports/stream's transferWhole and internal/engine/resume.go's
// handling of non-ItemChunked items — croc has no chunk-level granularity
// exposed to Movexa's resume system here: a resume of a croc-transported
// item restarts the whole item from scratch (internal/engine/resume.go
// already resets any non-chunked item to 'pending' and re-invokes Transfer
// fresh, rather than asking the transport to resume mid-item). This is why
// Transfer below never inspects task.Resume: it is dead code for this
// transport in exactly the same way it is unused by stream.Transport's own
// transferWhole. This is a deliberate, documented Phase 1 limitation, not
// an oversight — restarting the whole item is already the codebase's
// standing convention for anything that isn't chunked.
//
// # Reliability: retries, relay supervision, and progress
//
// Three hardening properties on top of the Phase 1 shape above, added once
// real end-to-end verification (relay + simultaneous send/receive
// subprocesses rendezvousing over a freshly generated codephrase) showed
// the PAKE handshake can fail transiently — e.g. a "could not secure
// channel" / message-decode error with no other sign of misconfiguration —
// even with known-good binaries and a private loopback relay. Nothing here
// suggests this is common, but a WAN transport that gives up on the first
// such hiccup is needlessly fragile:
//
//   - Retry is whole-attempt, not finer-grained: exported Transfer wraps
//     unexported transferOnce in a bounded retry loop (maxAttempts, with
//     exponential backoff between attempts — see retry). transferOnce
//     internally calls ensureRelay and generates a fresh codephrase every
//     time it runs, so each retry gets an entirely new relay (new ports,
//     new password) and a new PAKE handshake rather than trying to resume
//     whatever state the failed attempt left behind — there is no partial
//     PAKE state worth salvaging, and a fresh relay avoids inheriting
//     anything the previous attempt's relay subprocess was doing. Only
//     exec.LookPath's binary-not-found check stays outside the loop: that
//     failure is deterministic and retrying it would just add latency
//     before an identical failure. Every other failure inside transferOnce
//     is treated as potentially transient and retried up to maxAttempts
//     times; retry reports Progress{Retries: attempt} on prog before each
//     retry so callers watching progress can distinguish "slow" from
//     "retrying."
//   - Relay supervision: ensureRelay's returned stop func is guarded by a
//     sync.Once so it is safe to both defer (the unconditional cleanup
//     path, covering every early return) and call explicitly once more at
//     the point transferOnce is about to report a failure — the second
//     call is free (sync.Once just replays the cached result) and lets
//     transferOnce ask "did the relay subprocess itself exit unexpectedly?"
//     If so, that's very likely the real root cause of whatever confusing
//     network error send/receive surfaced, and the returned error says so
//     explicitly instead of leaving the caller to guess.
//   - Progress is sourced from disk, not from parsing croc's own stdout.
//     Empirically (see this package's own verification and croc's source),
//     `croc send` prints TWO distinct progress bars sharing the same
//     `\r`-repainted, percentage-and-humanized-bytes rendering: one for a
//     local pre-flight content hash (its description literally starts with
//     "Hashing "), and a separate one for the actual relay transfer (its
//     description is just the filename — "stdin" for this package's piped
//     invocation). Telling them apart means pattern-matching that
//     description text, and even once told apart, the transfer bar's exact
//     spacing/units/throttle are an internal presentation detail of a
//     third-party CLI's third-party progress-bar dependency, not a
//     contract either project promises to keep stable. Reporting hashing
//     progress as if it were transfer progress would be actively
//     misleading (100% hashed, 0 bytes actually sent). Instead,
//     pollReceiveProgress periodically sums the size of whatever runReceive
//     has written into recvDir so far and reports that as BytesDone —
//     a direct, version-independent measurement of the exact thing
//     Progress.BytesDone means, with SpeedBps derived from the delta
//     between polls.
package croc

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"time"

	"github.com/zeebo/blake3"

	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/transport"
)

// binaryName is the croc CLI executable Transfer shells out to — see the
// package doc comment's "Library vs. CLI subprocess" section for why.
const binaryName = "croc"

// Environment variables letting a real deployment point Transfer at an
// already-running, persistent self-hosted relay instead of the default
// ephemeral-per-Transfer-call one. Both optional; see the package doc
// comment's "Relay" section.
const (
	envRelayAddr = "MOVEXA_CROC_RELAY"      // host:port of an already-running croc relay.
	envRelayPass = "MOVEXA_CROC_RELAY_PASS" // that relay's --pass, if it was given one; only consulted when envRelayAddr is set.
)

// sendTransfers is the value passed to `croc send --transfers`: the number
// of additional relay ports (beyond the base one) used for parallel
// chunk-streams within croc's own protocol. Deliberately the minimum (1,
// meaning "just the base port, no extra parallel streams") since Phase 1's
// croc transport is a whole-item transfer with no chunk-level granularity
// of its own (see the package doc comment's "Resume" section) — Movexa
// already gets its parallelism across items, not within one croc-mediated
// item.
const sendTransfers = "1"

// relayReadyTimeout bounds how long Transfer waits for a freshly started
// ephemeral relay subprocess to accept TCP connections before giving up.
const relayReadyTimeout = 5 * time.Second

// maxCapturedOutput bounds how much of a subprocess's combined stdout+
// stderr this package retains for error diagnostics. croc repaints a
// progress bar continuously while a transfer runs, so retaining everything
// would hold an unbounded (and, for a large transfer, potentially large)
// amount of that output in memory purely for the case where it's never
// even looked at (a successful run discards it entirely) — capping it to
// the first few KiB is enough to diagnose the startup/auth/connectivity
// failures this output realistically helps with.
const maxCapturedOutput = 8 << 10

// Retry/backoff tuning for Transfer's outer retry loop — see the package
// doc comment's "Reliability" section for why whole-attempt retry (rather
// than resuming a failed attempt's PAKE state) is the right grain here, and
// what motivated adding it.
const (
	maxAttempts = 3
	baseBackoff = 500 * time.Millisecond
)

// progressPollInterval is how often Transfer's receive-side progress
// poller re-stats recvDir to estimate bytes landed so far — see
// pollReceiveProgress and the package doc comment's "Reliability" section
// for why this polls the filesystem rather than parsing croc's own stdout
// progress bar.
const progressPollInterval = 200 * time.Millisecond

// Transport is the croc WAN/NAT-traversal transport. See the package doc
// comment for its Phase 1 scope.
type Transport struct{}

func New() *Transport { return &Transport{} }

func (t *Transport) Name() string { return "croc" }

// Fit scores high for a WAN transfer where both endpoints are behind NAT —
// exactly croc's reason for existing (PAKE key exchange + relay traversal
// so neither side needs an inbound port opened) — and 0 otherwise. This
// mirrors internal/selector/selector.go's own "croc" rule verbatim.
func (t *Transport) Fit(p transport.Profile) int {
	if p.Net.Class == transport.NetWAN && p.Net.NATBoth {
		return 75
	}
	return 0
}

func init() { transport.Register(New()) }

// Transfer moves task.SrcObj from task.Src to task.Dst under task.DstKey
// through a croc relay, per the package doc comment's Phase 1 design. The
// binary lookup happens once, outside the retry loop, since a missing
// binary is deterministic — retrying it would only add latency before an
// identical failure. Everything else (a fresh relay, fresh codephrase, and
// the send/receive subprocess pair) is attempted up to maxAttempts times
// via retry/transferOnce — see the package doc comment's "Reliability"
// section for why. task.Resume is intentionally never consulted — see the
// package doc comment's "Resume" section.
func (t *Transport) Transfer(ctx context.Context, task transport.Task, ck transport.CheckpointSink, prog chan<- transport.Progress) (transport.Result, error) {
	crocPath, err := exec.LookPath(binaryName)
	if err != nil {
		return transport.Result{}, fmt.Errorf("croc: %q binary not found in PATH (this transport shells out to it rather than linking github.com/schollz/croc/v10 — see the package doc comment): %w", binaryName, err)
	}

	return retry(ctx, task.DstKey, prog, func(ctx context.Context) (transport.Result, error) {
		return transferOnce(ctx, crocPath, task, ck, prog)
	})
}

// retry runs attempt up to maxAttempts times with exponential backoff
// between tries, returning the first success or the last error wrapped
// once attempts are exhausted. It reports Progress{Retries: n} before each
// retry (n starts at 1 for the first retry, i.e. the second overall
// attempt) so a caller watching prog can tell "slow" from "retrying." A
// context cancellation/deadline during the backoff wait — or an attempt
// itself returning ctx.Err() — stops retrying immediately rather than
// burning remaining attempts on a transfer that's already being torn down.
func retry(ctx context.Context, key string, prog chan<- transport.Progress, attempt func(context.Context) (transport.Result, error)) (transport.Result, error) {
	var lastErr error
	for n := 0; n < maxAttempts; n++ {
		if n > 0 {
			reportRetry(prog, key, n)
			backoff := baseBackoff * time.Duration(uint(1)<<(n-1))
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return transport.Result{}, ctx.Err()
			case <-timer.C:
			}
		}
		res, err := attempt(ctx)
		if err == nil {
			return res, nil
		}
		lastErr = err
		if ctx.Err() != nil {
			return transport.Result{}, err
		}
	}
	return transport.Result{}, fmt.Errorf("croc: giving up after %d attempts: %w", maxAttempts, lastErr)
}

// transferOnce is exactly one attempt at moving task.SrcObj through a
// fresh, ephemeral (or MOVEXA_CROC_RELAY-pointed) relay: a one-shot
// codephrase and relay password generated fresh for THIS attempt, a `croc
// send` / `croc` (receive) subprocess pair that rendezvous there — one fed
// by task.Src's reader, the other landing in recvDir — and, once both
// finish, a copy (hashing as it goes) into task.Dst. Called directly by
// Transfer's retry loop; every failure return is a candidate for retry.
func transferOnce(ctx context.Context, crocPath string, task transport.Task, ck transport.CheckpointSink, prog chan<- transport.Progress) (transport.Result, error) {
	writer, err := task.Dst.NewWriter(ctx, task.DstKey, 0, task.SrcObj.Size, task.SrcObj)
	if err != nil {
		return transport.Result{}, fmt.Errorf("croc: open destination writer for %s: %w", task.DstKey, err)
	}

	code, err := randomSecret(20)
	if err != nil {
		_ = writer.Abort(ctx)
		return transport.Result{}, fmt.Errorf("croc: generate codephrase: %w", err)
	}

	relayAddr, relayPass, stopRelay, err := ensureRelay(ctx, crocPath)
	if err != nil {
		_ = writer.Abort(ctx)
		return transport.Result{}, fmt.Errorf("croc: prepare relay: %w", err)
	}
	defer stopRelay()

	recvDir, err := os.MkdirTemp("", "movexa-croc-recv-*")
	if err != nil {
		_ = writer.Abort(ctx)
		return transport.Result{}, fmt.Errorf("croc: create receive temp dir: %w", err)
	}
	defer os.RemoveAll(recvDir)

	// pairCtx bounds the send+receive dance specifically: if either side
	// fails, cancel the other rather than leaving it waiting forever for a
	// peer that's never coming (mirrors stream.go's transferChunkedParallel
	// canceling sibling chunk workers on the first error).
	pairCtx, cancelPair := context.WithCancel(ctx)
	defer cancelPair()

	var wg sync.WaitGroup
	errs := make(chan error, 2)

	wg.Add(1)
	go func() {
		defer wg.Done()
		if sendErr := runSend(pairCtx, crocPath, task, relayAddr, relayPass, code); sendErr != nil {
			errs <- fmt.Errorf("send: %w", sendErr)
			cancelPair()
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		if recvErr := runReceive(pairCtx, crocPath, relayAddr, relayPass, code, recvDir); recvErr != nil {
			errs <- fmt.Errorf("receive: %w", recvErr)
			cancelPair()
		}
	}()

	// pollDone stops the progress poller once send+receive both finish;
	// it does not itself feed errs (a poll failure is never a transfer
	// failure) so it deliberately isn't part of wg. See pollReceiveProgress
	// and the package doc comment's "Reliability" section.
	pollDone := make(chan struct{})
	go pollReceiveProgress(pairCtx, pollDone, recvDir, task.DstKey, task.SrcObj.Size, prog)

	wg.Wait()
	close(pollDone)
	close(errs)
	for firstErr := range errs {
		_ = writer.Abort(ctx)
		if diedEarly, relayErr := stopRelay(); diedEarly {
			return transport.Result{}, fmt.Errorf("croc: relay subprocess exited unexpectedly (%v) before send/receive finished — likely the underlying cause of: %w", relayErr, firstErr)
		}
		return transport.Result{}, fmt.Errorf("croc: %w", firstErr)
	}

	digest, written, err := copyReceivedIntoDest(recvDir, writer)
	if err != nil {
		_ = writer.Abort(ctx)
		return transport.Result{}, fmt.Errorf("croc: %w", err)
	}
	reportProgress(prog, task.DstKey, written, task.SrcObj.Size)

	if ck != nil {
		if err := ck.CommitChunk(ctx, transport.Chunk{PartNum: 1, Offset: 0, Length: written, Digest: digest}); err != nil {
			_ = writer.Abort(ctx)
			return transport.Result{}, fmt.Errorf("croc: checkpoint whole-item transfer: %w", err)
		}
	}

	obj, err := writer.Commit(ctx)
	if err != nil {
		return transport.Result{}, fmt.Errorf("croc: commit %s: %w", task.DstKey, err)
	}
	return transport.Result{Object: obj, Digest: digest, Bytes: written}, nil
}

// runSend opens task.SrcObj for reading and pipes it, whole, into `croc
// send`'s stdin — croc treats piped stdin as a virtual file (its sent name
// becomes "stdin"; the receiving side materializes it under a generated
// "croc-stdin-<random>" name, which is why copyReceivedIntoDest doesn't
// key off any particular filename). --no-local disables croc's automatic
// same-LAN direct-connection shortcut so the transfer deterministically
// goes through the relay this package just started — the whole point of
// this transport existing is to exercise that relay/NAT-traversal path,
// not bypass it.
func runSend(ctx context.Context, crocPath string, task transport.Task, relayAddr, relayPass, code string) error {
	r, err := task.Src.NewReader(ctx, task.SrcObj.Key, 0, 0)
	if err != nil {
		return fmt.Errorf("open source reader for %s: %w", task.SrcObj.Key, err)
	}
	defer r.Close()

	args := relayClientArgs(relayAddr, relayPass)
	args = append(args, "--yes", "send", "--no-local", "--transfers", sendTransfers)

	cmd := exec.CommandContext(ctx, crocPath, args...)
	cmd.Env = append(os.Environ(), "CROC_SECRET="+code)
	cmd.Stdin = r
	out := &boundedWriter{limit: maxCapturedOutput}
	cmd.Stdout = out
	cmd.Stderr = out

	if err := cmd.Run(); err != nil {
		return fmt.Errorf("croc send: %w (output: %s)", err, out.String())
	}
	return nil
}

// runReceive runs `croc` (no subcommand — receive is the implicit action
// when given a codephrase via CROC_SECRET and no send subcommand) with its
// working directory set to recvDir, so whatever single file croc writes
// lands there for copyReceivedIntoDest to pick up.
func runReceive(ctx context.Context, crocPath string, relayAddr, relayPass, code, recvDir string) error {
	args := relayClientArgs(relayAddr, relayPass)
	args = append(args, "--yes")

	cmd := exec.CommandContext(ctx, crocPath, args...)
	cmd.Env = append(os.Environ(), "CROC_SECRET="+code)
	cmd.Dir = recvDir
	out := &boundedWriter{limit: maxCapturedOutput}
	cmd.Stdout = out
	cmd.Stderr = out

	if err := cmd.Run(); err != nil {
		return fmt.Errorf("croc receive: %w (output: %s)", err, out.String())
	}
	return nil
}

// relayClientArgs builds the --relay/--pass prefix shared by send and
// receive invocations. --pass is omitted entirely when relayPass is empty
// (rather than passed as ""), so croc falls back to its own compiled-in
// default password — the correct behavior when MOVEXA_CROC_RELAY points at
// a relay that was itself started without a custom --pass.
func relayClientArgs(relayAddr, relayPass string) []string {
	args := []string{"--relay", relayAddr}
	if relayPass != "" {
		args = append(args, "--pass", relayPass)
	}
	return args
}

// copyReceivedIntoDest expects recvDir to contain exactly the one file
// runReceive just wrote, opens it, and copies it into writer while hashing
// with BLAKE3 — the same io.MultiWriter(writer, hasher) idiom
// transports/stream uses, so Result.Digest means the same thing across
// both transports.
func copyReceivedIntoDest(recvDir string, writer connector.Writer) (digest []byte, written int64, err error) {
	entries, err := os.ReadDir(recvDir)
	if err != nil {
		return nil, 0, fmt.Errorf("read receive temp dir: %w", err)
	}
	if len(entries) != 1 || entries[0].IsDir() {
		names := make([]string, len(entries))
		for i, e := range entries {
			names[i] = e.Name()
		}
		return nil, 0, fmt.Errorf("expected exactly one received file in %s, found %v", recvDir, names)
	}

	f, err := os.Open(filepath.Join(recvDir, entries[0].Name()))
	if err != nil {
		return nil, 0, fmt.Errorf("open received file: %w", err)
	}
	defer f.Close()

	hasher := blake3.New()
	written, err = io.Copy(io.MultiWriter(writer, hasher), f)
	if err != nil {
		return nil, 0, fmt.Errorf("copy received file into destination: %w", err)
	}
	return hasher.Sum(nil), written, nil
}

// ensureRelay returns a relay address and password Transfer's send/receive
// subprocesses should rendezvous at, plus a stop func to release whatever
// ensureRelay allocated and report how the relay subprocess actually
// exited. When MOVEXA_CROC_RELAY is set, it's used directly (stop is a
// no-op returning nil: Transfer doesn't own that relay's lifecycle).
// Otherwise ensureRelay starts its own private `croc relay` subprocess on
// two dynamically chosen free loopback ports and waits for it to start
// accepting connections before returning.
//
// stop is safe to call more than once (guarded by a sync.Once): the caller
// always defers it as an unconditional cleanup covering every return path,
// and may ALSO call it explicitly once earlier, on the failure path, to
// learn whether the relay subprocess itself had ALREADY exited — on its
// own, for whatever reason — before anything asked it to. stop's first
// (bool) result is true only in that case, with its error the relay's
// genuine exit reason; when the relay was still healthy and stop is what
// ends it (the ordinary teardown path, including a "check" call that finds
// nothing wrong yet), the first result is false and the error nil,
// regardless of the *exec.ExitError a deliberate kill always produces —
// that's expected, not a failure. See the package doc comment's
// "Reliability" section and transferOnce's use of this distinction.
func ensureRelay(ctx context.Context, crocPath string) (addr, pass string, stop func() (bool, error), err error) {
	if envAddr := os.Getenv(envRelayAddr); envAddr != "" {
		return envAddr, os.Getenv(envRelayPass), func() (bool, error) { return false, nil }, nil
	}

	p0, p1, err := findFreePortPair()
	if err != nil {
		return "", "", nil, fmt.Errorf("find free relay ports: %w", err)
	}
	relayPass, err := randomSecret(16)
	if err != nil {
		return "", "", nil, fmt.Errorf("generate relay password: %w", err)
	}

	relayCtx, cancel := context.WithCancel(ctx)
	cmd := exec.CommandContext(relayCtx, crocPath,
		"--pass", relayPass,
		"relay",
		"--host", "127.0.0.1",
		"--ports", fmt.Sprintf("%d,%d", p0, p1),
	)
	out := &boundedWriter{limit: maxCapturedOutput}
	cmd.Stdout = out
	cmd.Stderr = out
	if err := cmd.Start(); err != nil {
		cancel()
		return "", "", nil, fmt.Errorf("start relay subprocess: %w", err)
	}

	// died receives cmd.Wait()'s result exactly once, from the goroutine
	// below — the ONLY place that ever calls cmd.Wait(). stop's sync.Once
	// makes it safe for both an explicit early call and a deferred later
	// call to reach for that single result without a second, blocking
	// Wait() call or a double-receive on died.
	died := make(chan error, 1)
	go func() { died <- cmd.Wait() }()

	addr = fmt.Sprintf("127.0.0.1:%d", p0)
	if err := waitForRelayReady(addr, relayReadyTimeout); err != nil {
		cancel()
		<-died
		return "", "", nil, fmt.Errorf("relay did not become ready on %s within %s: %w (output: %s)", addr, relayReadyTimeout, err, out.String())
	}

	var stopOnce sync.Once
	var diedEarly bool
	var diedErr error
	stop = func() (bool, error) {
		stopOnce.Do(func() {
			select {
			case diedErr = <-died:
				// It had already exited on its own, unprompted, before
				// anything called stop — a genuine, suspicious exit.
				diedEarly = true
			default:
				// Still running: we're the ones ending it. Expected —
				// discard the resulting *exec.ExitError from being killed.
				cancel()
				<-died
			}
		})
		return diedEarly, diedErr
	}
	return addr, relayPass, stop, nil
}

// waitForRelayReady polls addr until something accepts a TCP connection or
// timeout elapses. Used instead of a fixed sleep so Transfer proceeds as
// soon as the relay subprocess is actually listening (usually well under
// 100ms) while still tolerating a slow-starting relay up to timeout.
func waitForRelayReady(addr string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return nil
		}
		lastErr = err
		time.Sleep(50 * time.Millisecond)
	}
	if lastErr == nil {
		lastErr = errors.New("timed out")
	}
	return lastErr
}

// findFreePortPair returns two CONTIGUOUS free TCP ports on 127.0.0.1: base
// and base+1, matching `croc relay --ports base,base+1` alongside `croc
// send --transfers 1` (the client computes its extra transfer ports as
// base+1..base+N itself rather than asking the relay, so the relay's port
// list and the client's --transfers count must agree on how many
// contiguous ports are in play). There's an inherent TOCTOU race between
// checking a port is free here and croc's relay actually binding it a
// moment later — the same trade-off every "find a free port for a test
// server" helper makes — acceptable for an ephemeral, per-Transfer-call
// relay.
func findFreePortPair() (int, int, error) {
	const maxAttempts = 20
	for i := 0; i < maxAttempts; i++ {
		p0, err := freeTCPPort()
		if err != nil {
			return 0, 0, err
		}
		if portIsFree(p0 + 1) {
			return p0, p0 + 1, nil
		}
	}
	return 0, 0, fmt.Errorf("no two contiguous free TCP ports found after %d attempts", maxAttempts)
}

func freeTCPPort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

func portIsFree(port int) bool {
	l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		return false
	}
	_ = l.Close()
	return true
}

// randomSecret returns n random bytes, hex-encoded — used for both the
// PAKE codephrase and the relay password. Both are generated fresh per
// Transfer call and never leave this process except as a subprocess
// argument/environment variable, so cryptographic strength here is about
// making them unguessable to whoever else might reach this loopback relay
// while it's up, not about long-term secrecy.
func randomSecret(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// boundedWriter retains only the first limit bytes ever written to it,
// silently discarding the rest while still reporting every write as fully
// consumed (this must never cause the wrapped subprocess to see a short
// write or a failing one — it's purely a diagnostic capture, not a real
// sink). See maxCapturedOutput's doc comment for why unbounded capture
// isn't appropriate here.
type boundedWriter struct {
	buf   bytes.Buffer
	limit int
}

func (w *boundedWriter) Write(p []byte) (int, error) {
	if remaining := w.limit - w.buf.Len(); remaining > 0 {
		if remaining > len(p) {
			remaining = len(p)
		}
		w.buf.Write(p[:remaining])
	}
	return len(p), nil
}

func (w *boundedWriter) String() string { return w.buf.String() }

// reportProgress mirrors transports/stream's reportProgress exactly: a
// best-effort, non-blocking send so a slow or absent prog consumer can
// never block the transfer itself (see pkg/transport's CheckpointSink/
// Progress doc comments).
func reportProgress(prog chan<- transport.Progress, key string, done, total int64) {
	if prog == nil {
		return
	}
	select {
	case prog <- transport.Progress{Key: key, BytesDone: done, BytesTotal: total}:
	default:
	}
}

// reportRetry is reportProgress's counterpart for retry's Progress.Retries
// signal — sent once at the start of each retry (n is the retry number,
// starting at 1) so a caller watching prog can distinguish "slow" from
// "retrying." Same best-effort, non-blocking convention as reportProgress.
func reportRetry(prog chan<- transport.Progress, key string, n int) {
	if prog == nil {
		return
	}
	select {
	case prog <- transport.Progress{Key: key, Retries: n}:
	default:
	}
}

// pollReceiveProgress periodically sums the size of every file in recvDir
// and reports that as BytesDone until either done is closed (send+receive
// both finished, the normal stop signal) or ctx is done (the overall
// transfer is being torn down). SpeedBps is derived from the byte delta
// between consecutive polls. See the package doc comment's "Reliability"
// section for why this polls the filesystem rather than parsing croc's own
// stdout progress bar. Runs as its own goroutine, deliberately outside
// transferOnce's WaitGroup — a poll failure or a slightly-late final tick
// is never a transfer failure, so nothing needs to wait for it.
func pollReceiveProgress(ctx context.Context, done <-chan struct{}, recvDir, key string, total int64, prog chan<- transport.Progress) {
	if prog == nil {
		return
	}
	ticker := time.NewTicker(progressPollInterval)
	defer ticker.Stop()

	var lastBytes int64
	var lastAt time.Time
	for {
		select {
		case <-done:
			return
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			n, err := dirTotalSize(recvDir)
			if err != nil {
				continue // best-effort; a transient stat error just skips this tick.
			}
			var speed float64
			if !lastAt.IsZero() {
				if dt := now.Sub(lastAt).Seconds(); dt > 0 {
					speed = float64(n-lastBytes) / dt
				}
			}
			lastBytes, lastAt = n, now
			select {
			case prog <- transport.Progress{Key: key, BytesDone: n, BytesTotal: total, SpeedBps: speed}:
			default:
			}
		}
	}
}

// dirTotalSize sums the size of every regular file directly inside dir.
// Used by pollReceiveProgress against recvDir, which holds at most the one
// file runReceive is currently writing — summing rather than assuming a
// single known name means it doesn't matter whether croc writes under a
// temporary or final filename while the transfer is in flight.
func dirTotalSize(dir string) (int64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, err
	}
	var total int64
	for _, e := range entries {
		info, err := e.Info()
		if err != nil {
			continue // removed/renamed between ReadDir and Info; next tick retries.
		}
		total += info.Size()
	}
	return total, nil
}
