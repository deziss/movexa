// Package rsync implements the "rsync" transport: a LAN accelerator for
// POSIX-filesystem-to-POSIX-filesystem transfers (local<->sftp today) that
// shells out to the real `rsync` binary (GPL-3.0, arm's-length subprocess —
// never linked, see AGENTS.md's licensing note and NOTICE) rather than
// moving bytes through connector.Session's generic ranged reader/writer.
//
// # Never auto-selected
//
// internal/selector.go deliberately never adds "rsync" as an automatic
// candidate, even though it's registered here. Whether a given sftp
// endpoint can actually use it depends on a per-SESSION runtime fact the
// selector's static Profile/Caps model can't see: real rsync-over-ssh needs
// key-based auth (see connector.RsyncTarget's doc comment), which isn't
// known until the endpoint is actually opened — long after Plan already
// locked in a transport choice. This transport is reachable only via an
// explicit `transport: rsync` job-spec pin.
//
// # Local endpoint required
//
// rsync is invoked as a real local subprocess reading/writing one real local
// path directly, shelling to the OTHER side via `-e ssh` when that side is
// remote. It has no notion of two different remote hosts from a third
// process, so Transfer requires EXACTLY ONE side to be
// connector.RsyncSpec.Local (the local<->sftp case) — local<->local (where
// transports/servercopy already wins on score) and sftp<->sftp both return
// an error rather than attempting something rsync was never invoked for.
//
// # Resume
//
// Unlike stream/local's staging-file-then-atomic-rename Writer, rsync writes
// directly to (a temp file next to) the final destination path using its
// own --partial/--append-verify machinery — there is no connector.Writer
// staging file for internal/engine/resume.go's PartialReader-based
// reconciliation (docs/adr/0002-dest-as-source-of-truth-resume.md) to
// re-verify. Like croc's whole-item transfers, Movexa's own resume layer
// just restarts the whole item from scratch on crash recovery. In practice
// this is cheaper than it sounds: `--append-verify` makes rsync itself
// checksum-verify and resume from its own leftover partial file when
// re-invoked against the same destination, independent of anything Movexa
// tracks — just not verified by Movexa's own reconciliation layer the way
// local/sftp's staging file is.
package rsync

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"github.com/zeebo/blake3"

	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/transport"
)

const binaryName = "rsync"

// maxCapturedOutput bounds how much of rsync's stderr this package retains
// for error diagnostics — mirrors transports/croc's identical constant and
// rationale.
const maxCapturedOutput = 8 << 10

// Transport is the rsync LAN-accelerator transport.
type Transport struct{}

func New() *Transport { return &Transport{} }

func (t *Transport) Name() string { return "rsync" }

// Fit always returns 0 — see the package doc comment's "Never
// auto-selected" section. This transport is reachable only via an explicit
// job-spec pin, which bypasses Fit/internal/selector entirely.
func (t *Transport) Fit(transport.Profile) int { return 0 }

func init() { transport.Register(New()) }

// Transfer shells out to the real `rsync` binary for one item, with exactly
// one side resolved as a real local path and the other as an ssh-reachable
// remote path — see the package doc comment.
func (t *Transport) Transfer(ctx context.Context, task transport.Task, ck transport.CheckpointSink, prog chan<- transport.Progress) (transport.Result, error) {
	rsyncPath, err := exec.LookPath(binaryName)
	if err != nil {
		return transport.Result{}, fmt.Errorf("rsync: %q binary not found in PATH: %w", binaryName, err)
	}

	srcTarget, ok := task.Src.(connector.RsyncTarget)
	if !ok {
		return transport.Result{}, fmt.Errorf("rsync: source %T does not implement connector.RsyncTarget", task.Src)
	}
	srcSpec, err := srcTarget.RsyncSpec(ctx, task.SrcObj.Key)
	if err != nil {
		return transport.Result{}, fmt.Errorf("rsync: resolve source spec for %s: %w", task.SrcObj.Key, err)
	}

	dstTarget, ok := task.Dst.(connector.RsyncTarget)
	if !ok {
		return transport.Result{}, fmt.Errorf("rsync: destination %T does not implement connector.RsyncTarget", task.Dst)
	}
	dstSpec, err := dstTarget.RsyncSpec(ctx, task.DstKey)
	if err != nil {
		return transport.Result{}, fmt.Errorf("rsync: resolve destination spec for %s: %w", task.DstKey, err)
	}

	if srcSpec.Local == dstSpec.Local {
		return transport.Result{}, fmt.Errorf("rsync: requires exactly one local and one remote endpoint (got local=%v both sides) — see the package doc comment", srcSpec.Local)
	}

	if dstSpec.Local {
		if err := os.MkdirAll(filepath.Dir(dstSpec.Path), 0o755); err != nil {
			return transport.Result{}, fmt.Errorf("rsync: create destination directory for %s: %w", dstSpec.Path, err)
		}
	}

	args := []string{"-a", "--partial", "--append-verify", "--inplace", "--mkpath", "--info=progress2"}
	var remote connector.RsyncSpec
	var srcArg, dstArg string
	if srcSpec.Local {
		remote = dstSpec
		srcArg = srcSpec.Path
		dstArg = rsyncRemoteArg(dstSpec)
	} else {
		remote = srcSpec
		srcArg = rsyncRemoteArg(srcSpec)
		dstArg = dstSpec.Path
	}
	if len(remote.SSHArgs) > 0 {
		args = append(args, "-e", "ssh "+strings.Join(remote.SSHArgs, " "))
	}
	args = append(args, srcArg, dstArg)

	cmd := exec.CommandContext(ctx, rsyncPath, args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return transport.Result{}, fmt.Errorf("rsync: attach stdout pipe: %w", err)
	}
	stderrBuf := &boundedWriter{limit: maxCapturedOutput}
	cmd.Stderr = stderrBuf

	if err := cmd.Start(); err != nil {
		return transport.Result{}, fmt.Errorf("rsync: start %s %s: %w", rsyncPath, strings.Join(args, " "), err)
	}

	go parseProgress(stdout, task.DstKey, task.SrcObj.Size, prog)

	if err := cmd.Wait(); err != nil {
		return transport.Result{}, fmt.Errorf("rsync: %s %s: %w (stderr: %s)", rsyncPath, strings.Join(args, " "), err, stderrBuf.String())
	}

	digest, written, err := hashDestination(ctx, task)
	if err != nil {
		return transport.Result{}, fmt.Errorf("rsync: hash transferred destination %s: %w", task.DstKey, err)
	}
	reportProgress(prog, task.DstKey, written, task.SrcObj.Size)

	if ck != nil {
		if err := ck.CommitChunk(ctx, transport.Chunk{PartNum: 1, Offset: 0, Length: written, Digest: digest}); err != nil {
			return transport.Result{}, fmt.Errorf("rsync: checkpoint whole-item transfer: %w", err)
		}
	}

	obj, err := task.Dst.Stat(ctx, task.DstKey)
	if err != nil {
		return transport.Result{}, fmt.Errorf("rsync: stat committed destination %s: %w", task.DstKey, err)
	}
	return transport.Result{Object: obj, Digest: digest, Bytes: written}, nil
}

// rsyncRemoteArg formats spec as rsync's `user@host:path` remote target
// syntax.
func rsyncRemoteArg(spec connector.RsyncSpec) string {
	return fmt.Sprintf("%s@%s:%s", spec.User, spec.Host, spec.Path)
}

// hashDestination re-reads the just-transferred object through task.Dst's
// normal Session interface and BLAKE3-hashes it — the same "no Writer to
// tee through, so hash the committed result after the fact" pattern
// transports/servercopy uses, needed here because rsync wrote bytes
// directly via its own subprocess, never through a connector.Writer this
// package could tee.
func hashDestination(ctx context.Context, task transport.Task) (digest []byte, written int64, err error) {
	r, err := task.Dst.NewReader(ctx, task.DstKey, 0, 0)
	if err != nil {
		return nil, 0, err
	}
	defer r.Close()
	h := blake3.New()
	written, err = io.Copy(h, r)
	if err != nil {
		return nil, 0, err
	}
	return h.Sum(nil), written, nil
}

// progressLineRE matches rsync --info=progress2's repeating summary line,
// e.g.: "   1,048,576  50%   12.34MB/s    0:00:01 (xfr#1, to-chk=0/1)"
// Verified against the actual installed rsync 3.2.7's real output — the
// leading bytes-transferred field is comma-grouped, which is why the
// pattern strips commas before parsing it, not why it's excluded.
var progressLineRE = regexp.MustCompile(`^\s*([\d,]+)\s+(\d+)%`)

// parseProgress reads rsync's stdout (redirected through a pipe, one
// \r-delimited progress repaint at a time) and forwards each update as a
// transport.Progress. Runs in its own goroutine for the lifetime of the
// subprocess; returns (closing prog's producer side implicitly) once stdout
// closes, whether that's from normal completion or the process being killed
// on ctx cancellation.
func parseProgress(stdout io.Reader, key string, total int64, prog chan<- transport.Progress) {
	scanner := bufio.NewScanner(stdout)
	scanner.Split(scanLinesOrCR)
	scanner.Buffer(make([]byte, 4096), 64<<10)
	for scanner.Scan() {
		m := progressLineRE.FindStringSubmatch(scanner.Text())
		if m == nil {
			continue
		}
		done, err := strconv.ParseInt(strings.ReplaceAll(m[1], ",", ""), 10, 64)
		if err != nil {
			continue
		}
		reportProgress(prog, key, done, total)
	}
}

// scanLinesOrCR is a bufio.SplitFunc splitting on '\n' OR '\r' — rsync
// --info=progress2 repaints its single summary line via carriage returns,
// not newlines, so bufio.ScanLines alone would block until the WHOLE
// transfer finished and only one final "line" arrived.
func scanLinesOrCR(data []byte, atEOF bool) (advance int, token []byte, err error) {
	if atEOF && len(data) == 0 {
		return 0, nil, nil
	}
	for i, b := range data {
		if b == '\n' || b == '\r' {
			return i + 1, data[:i], nil
		}
	}
	if atEOF {
		return len(data), data, nil
	}
	return 0, nil, nil
}

// boundedWriter mirrors transports/croc's identical helper: retains only the
// first `limit` bytes ever written, for diagnostic capture without
// unbounded memory growth.
type boundedWriter struct {
	buf   strings.Builder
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

// reportProgress is a best-effort, non-blocking send — identical convention
// to transports/stream and transports/croc's helpers of the same name.
func reportProgress(prog chan<- transport.Progress, key string, done, total int64) {
	if prog == nil {
		return
	}
	select {
	case prog <- transport.Progress{Key: key, BytesDone: done, BytesTotal: total}:
	default:
	}
}
