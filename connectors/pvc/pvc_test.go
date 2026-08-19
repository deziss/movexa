package pvc

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilexec "k8s.io/client-go/util/exec"

	"github.com/deziss/movexa/pkg/connector"
)

// ---------------------------------------------------------------------------
// Real values, captured rather than invented
//
// Every st_mode hex value, stderr string and exit code below was produced on a
// real host by the real utilities this connector drives (GNU coreutils 9.x /
// GNU tar 1.35 and busybox), and every error VALUE is constructed the same way
// the client-go code path involved constructs it — see the comments on each.
// The point of these tests is that the classification is structural, so feeding
// it fabricated error text would test nothing.
// ---------------------------------------------------------------------------

var (
	tarCmd  = []string{"tar", "cf", "-", "-C", "/", "vol"}
	statCmd = []string{"stat", "-c", "%s %Y %f %u %g", "/vol/x"}

	// exitCode is what remotecommand's errorDecoderV4 hands back when the
	// remote process genuinely ran and exited non-zero: a utilexec.CodeExitError
	// built from the metav1.Status's ExitCode cause, with exactly this message.
	exit1 = utilexec.CodeExitError{Err: errors.New("command terminated with exit code 1"), Code: 1}
	exit2 = utilexec.CodeExitError{Err: errors.New("command terminated with exit code 2"), Code: 2}
	// 126 is the conventional "found but not executable / could not start"
	// status; the CRI reports a missing binary either this way or via the
	// message-only shape below, and neither says anything about the path.
	exit126 = utilexec.CodeExitError{Err: errors.New("command terminated with exit code 126"), Code: 126}

	// A deleted or evicted helper Pod does NOT surface as an
	// apierrors.StatusError on the exec path: the SPDY upgrade is refused and
	// k8s.io/streaming's SpdyRoundTripper.NewConnection returns a plain
	// fmt.Errorf("unable to upgrade connection: %s") whose %s is the response
	// body's status.message (upgradeErrorMessage). This is the exact shape, and
	// it is why apierrors.IsNotFound alone cannot be the whole answer.
	errPodGoneUpgrade = &execError{
		Cmd: tarCmd,
		Err: errors.New(`unable to upgrade connection: pods "movexa-pvc-helper-a1b2c3d4" not found`),
	}

	// The same Pod, seen through a clientset call instead of the exec stream:
	// a structured apierrors.StatusError. Different failure domain from a
	// missing path, and must not be conflated with one either.
	errPodGoneAPI = &execError{
		Cmd: tarCmd,
		Err: fmt.Errorf("helper pod: %w", apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, "movexa-pvc-helper-a1b2c3d4")),
	}

	// A distroless/scratch helper_image (helper_image is a user-settable Param)
	// has no tar. errorDecoderV4 falls through to errors.New(status.Message) for
	// any StatusFailure whose Reason is not NonZeroExitCodeReason, so this
	// arrives as a message-only error with no exit code at all.
	errNoTarBinary = &execError{
		Cmd: tarCmd,
		Err: errors.New(`error executing command in container: failed to exec in container: failed to start exec "e3b0c44298fc": OCI runtime exec failed: exec failed: unable to start container process: exec: "tar": executable file not found in $PATH: unknown`),
	}

	// The same condition when the runtime reports it as a non-zero exit instead.
	errNoTarBinaryExit = &execError{Cmd: tarCmd, Err: exit126}

	// Real GNU tar 1.35 output for `tar cf - -C /vol nonexistent`, exit 2. Note
	// that tar STILL wrote a complete end-of-archive marker before exiting.
	errTarENOENTGNU = &execError{
		Cmd:    tarCmd,
		Stderr: "tar: nonexistent: Cannot stat: No such file or directory\ntar: Exiting with failure status due to previous errors\n",
		Err:    exit2,
	}

	// Real busybox tar output for the same command, exit 1.
	errTarENOENTBusybox = &execError{
		Cmd:    tarCmd,
		Stderr: "tar: nonexistent: No such file or directory\ntar: error exit delayed from previous errors\n",
		Err:    exit1,
	}

	// Real GNU tar 1.35 output for an unreadable subdirectory: a VALID PARTIAL
	// archive plus exit 2. A partial listing is not an absent path.
	errTarEACCES = &execError{
		Cmd:    tarCmd,
		Stderr: "tar: src/secret: Cannot open: Permission denied\ntar: Exiting with failure status due to previous errors\n",
		Err:    exit2,
	}

	// One tar run reporting both a missing path and an unreadable one. Mixed is
	// not absent.
	errTarMixed = &execError{
		Cmd:    tarCmd,
		Stderr: "tar: gone: Cannot stat: No such file or directory\ntar: src/secret: Cannot open: Permission denied\ntar: Exiting with failure status due to previous errors\n",
		Err:    exit2,
	}

	// Real GNU coreutils and busybox `stat` output. BOTH implementations exit 1
	// for a missing path AND for permission denied — which is precisely why the
	// exit code alone cannot be the classifier.
	errStatENOENTCoreutils = &execError{
		Cmd:    statCmd,
		Stderr: "stat: cannot statx '/vol/x': No such file or directory\n",
		Err:    exit1,
	}
	errStatENOENTBusybox = &execError{
		Cmd:    statCmd,
		Stderr: "stat: can't stat '/vol/x': No such file or directory\n",
		Err:    exit1,
	}
	errStatEACCESCoreutils = &execError{
		Cmd:    statCmd,
		Stderr: "stat: cannot statx '/vol/x': Permission denied\n",
		Err:    exit1,
	}
	errStatEACCESBusybox = &execError{
		Cmd:    statCmd,
		Stderr: "stat: can't stat '/vol/x': Permission denied\n",
		Err:    exit1,
	}
	// An exit-1 with nothing on stderr: unknowable, so it must not become
	// "absent".
	errExitOneSilent = &execError{Cmd: statCmd, Err: exit1}
)

// ---------------------------------------------------------------------------
// Existing negative tests (kept)
// ---------------------------------------------------------------------------

func TestConnectorSchemeAndCapabilities(t *testing.T) {
	c := New()
	if c.Scheme() != "pvc" {
		t.Fatalf("expected scheme pvc, got %s", c.Scheme())
	}
	caps := c.Capabilities()
	if caps.RandomRead || caps.RandomWrite {
		t.Fatalf("expected RandomRead/RandomWrite to be false")
	}
}

func TestOpenRequiresPVCName(t *testing.T) {
	c := New()
	ctx := context.Background()

	// Missing PVC name
	ep := connector.Endpoint{Scheme: "pvc", Host: "default", Path: "/"}
	_, err := c.Open(ctx, ep)
	if err == nil {
		t.Fatalf("expected error for empty PVC name")
	}
}

func TestOpenFailsGracefullyWithoutCluster(t *testing.T) {
	c := New()
	ctx := context.Background()

	ep := connector.Endpoint{
		Scheme: "pvc",
		Host:   "default",
		Path:   "/test-pvc",
		Params: map[string]string{"kubeconfig": "/nonexistent/path/kubeconfig"},
	}
	_, err := c.Open(ctx, ep)
	if err == nil {
		t.Fatalf("expected error when opening against nonexistent kubeconfig")
	}
}

// ---------------------------------------------------------------------------
// st_mode -> ObjectKind (P2)
// ---------------------------------------------------------------------------

// TestKindFromRawMode pins the masked-equality classification against real
// `stat -c %f` values captured from both GNU coreutils and busybox.
//
// The regression this exists for: S_IFMT is a 4-bit FIELD holding a VALUE, not
// a set of independent bits. `rawMode & 0xA000 != 0` reads like a symlink bit
// test but S_IFLNK (0xA000) and S_IFREG (0x8000) share the 0x8000 bit, so every
// regular file matched it — 0x81a4 & 0xA000 == 0x8000 != 0 — and
// connector.KindFile became unreachable for any regular file at all.
func TestKindFromRawMode(t *testing.T) {
	tests := []struct {
		name    string
		rawMode uint64 // exactly what `stat -c %f` prints, parsed as hex.
		want    connector.ObjectKind
	}{
		{"regular file 0644 (stat -c %f = 81a4)", 0x81a4, connector.KindFile},
		{"regular file 0600 (stat -c %f = 8180)", 0x8180, connector.KindFile},
		{"regular file 0755 (stat -c %f = 81ed)", 0x81ed, connector.KindFile},
		{"empty regular file 0000 (S_IFREG only)", 0x8000, connector.KindFile},
		{"directory 0755 (stat -c %f = 41ed)", 0x41ed, connector.KindDir},
		{"directory 0700", 0x41c0, connector.KindDir},
		{"symlink (stat -c %f = a1ff)", 0xa1ff, connector.KindSymlink},
		{"fifo 0644 (stat -c %f = 11b4)", 0x11b4, connector.KindFile},
		{"unix socket", 0xc1ff, connector.KindFile},
		{"block device", 0x61b0, connector.KindFile},
		{"char device", 0x21b6, connector.KindFile},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := kindFromRawMode(tc.rawMode); got != tc.want {
				t.Fatalf("kindFromRawMode(%#x) = %v, want %v", tc.rawMode, got, tc.want)
			}
		})
	}
}

// TestRegularFileIsNeverClassifiedAsSymlink states the P2 regression directly:
// no plain-file st_mode may ever come back as KindSymlink, for any permission
// bits at all.
func TestRegularFileIsNeverClassifiedAsSymlink(t *testing.T) {
	for perm := uint64(0); perm <= 0o777; perm++ {
		rawMode := sIFREG | perm
		if got := kindFromRawMode(rawMode); got != connector.KindFile {
			t.Fatalf("kindFromRawMode(%#x) (regular file, perm %#o) = %v, want KindFile", rawMode, perm, got)
		}
	}
}

// ---------------------------------------------------------------------------
// Error classification (P1 / P3)
// ---------------------------------------------------------------------------

// TestClassifyExecOnlyTreatsGenuineENOENTAsAbsent is the core P1/P3 test: it
// feeds real error values from every failure mode this connector can hit and
// asserts that only a genuine remote-process exit reporting ENOENT counts as
// "the path is not there". Everything else must be classUnknown so the caller
// surfaces an error instead of an empty listing — an empty source listing under
// mode: mirror makes internal/engine/plan.go emit OpDelete for every
// destination key.
func TestClassifyExecOnlyTreatsGenuineENOENTAsAbsent(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want pathClass
	}{
		// The one legitimate "absent" shape, from both tar implementations.
		{"GNU tar missing path", errTarENOENTGNU, classAbsent},
		{"busybox tar missing path", errTarENOENTBusybox, classAbsent},
		{"coreutils stat missing path", errStatENOENTCoreutils, classAbsent},
		{"busybox stat missing path", errStatENOENTBusybox, classAbsent},

		// Control plane: the helper Pod is gone. Movexa can no longer SEE
		// anything, which is not the same as there being nothing to see.
		{"helper pod evicted (SPDY upgrade refused)", errPodGoneUpgrade, classUnknown},
		{"helper pod gone (apierrors.StatusError)", errPodGoneAPI, classUnknown},

		// Container runtime: the helper_image has no tar.
		{"distroless helper_image, no tar in PATH", errNoTarBinary, classUnknown},
		{"distroless helper_image, reported as exit 126", errNoTarBinaryExit, classUnknown},

		// Permission problems are "cannot tell", never "not there".
		{"GNU tar unreadable subtree", errTarEACCES, classUnknown},
		{"coreutils stat permission denied", errStatEACCESCoreutils, classUnknown},
		{"busybox stat permission denied", errStatEACCESBusybox, classUnknown},
		{"tar reporting ENOENT and EACCES together", errTarMixed, classUnknown},

		// Exit code with no explanation at all.
		{"exit 1 with empty stderr", errExitOneSilent, classUnknown},

		// Cancellation and plumbing failures.
		{"context cancelled", &execError{Cmd: tarCmd, Err: context.Canceled}, classUnknown},
		{"context deadline exceeded", &execError{Cmd: tarCmd, Err: context.DeadlineExceeded}, classUnknown},
		{"executor could not be built", &execError{Cmd: tarCmd, Err: errors.New("build executor: no host in kubeconfig")}, classUnknown},
		{"RBAC denied the exec subresource", &execError{Cmd: tarCmd, Err: errors.New(`unable to upgrade connection: pods "movexa-pvc-helper-a1b2c3d4" is forbidden: User "sa" cannot create resource "pods/exec"`)}, classUnknown},
		{"truncated archive, not an exec failure at all", io.ErrUnexpectedEOF, classUnknown},
		{"nil", nil, classUnknown},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := classifyExec(tc.err); got != tc.want {
				t.Fatalf("classifyExec(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

// TestClassifyExecIgnoresErrorMessageText guards the specific anti-pattern that
// caused the bug: the message text of an *execError contains both the wrapped
// error and the command's stderr, so any classifier that reads Error() would
// match "not found" in `pods "..." not found` and "No such file" in a stderr
// line that also reported a permission failure. Classification must survive
// those strings being present in the formatted message.
func TestClassifyExecIgnoresErrorMessageText(t *testing.T) {
	for _, err := range []error{errPodGoneUpgrade, errNoTarBinary, errTarMixed} {
		msg := err.Error()
		if !bytes.Contains([]byte(msg), []byte("not found")) && !bytes.Contains([]byte(msg), []byte("No such file")) {
			t.Fatalf("test fixture is no longer representative: %q contains neither %q nor %q", msg, "not found", "No such file")
		}
		if got := classifyExec(err); got != classUnknown {
			t.Fatalf("classifyExec(%q) = %v, want classUnknown despite the message text", msg, got)
		}
	}
}

func TestExecExitStatus(t *testing.T) {
	tests := []struct {
		name       string
		err        error
		wantCode   int
		wantExited bool
	}{
		{"CodeExitError 1", exit1, 1, true},
		{"CodeExitError 2", exit2, 2, true},
		{"CodeExitError wrapped in execError", errTarENOENTBusybox, 1, true},
		{"CodeExitError double-wrapped", fmt.Errorf("pvc: discover /vol: %w", errTarENOENTGNU), 2, true},
		{"refused SPDY upgrade has no exit status", errPodGoneUpgrade, 0, false},
		{"CRI could not start the binary", errNoTarBinary, 0, false},
		{"apierrors.StatusError", errPodGoneAPI, 0, false},
		{"context cancelled", context.Canceled, 0, false},
		{"nil", nil, 0, false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			code, exited := execExitStatus(tc.err)
			if exited != tc.wantExited || code != tc.wantCode {
				t.Fatalf("execExitStatus() = (%d, %t), want (%d, %t)", code, exited, tc.wantCode, tc.wantExited)
			}
		})
	}
}

func TestIsENOENT(t *testing.T) {
	tests := []struct {
		name   string
		stderr string
		want   bool
	}{
		{"GNU tar", "tar: nonexistent: Cannot stat: No such file or directory\n", true},
		{"busybox tar", "tar: nonexistent: No such file or directory\n", true},
		{"coreutils stat", "stat: cannot statx '/vol/x': No such file or directory\n", true},
		{"busybox stat", "stat: can't stat '/vol/x': No such file or directory\n", true},
		{"coreutils rm", "rm: cannot remove '/vol/x': No such file or directory\n", true},
		{"empty", "", false},
		{"permission denied", "stat: cannot statx '/vol/x': Permission denied\n", false},
		{"tar cannot open", "tar: src/secret: Cannot open: Permission denied\n", false},
		{"mixed ENOENT + EACCES", errTarMixed.Stderr, false},
		{"read-only filesystem", "tar: /vol/x: Cannot open: Read-only file system\n", false},
		{"stale NFS handle", "stat: cannot statx '/vol/x': Stale file handle\n", false},
		{"out of space", "tar: /vol/x: Cannot write: No space left on device\n", false},
		{"unrecognized message fails toward 'unknown'", "tar: something nobody has seen before\n", false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := isENOENT(tc.stderr); got != tc.want {
				t.Fatalf("isENOENT(%q) = %t, want %t", tc.stderr, got, tc.want)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Discover (P1, P4)
// ---------------------------------------------------------------------------

type fakeEntry struct {
	name string // tar entry name, i.e. relative to the requested path's PARENT.
	body string
	dir  bool
}

// fakeTarExec returns an exec seam that writes entries as a tar archive and
// then fails with execErr.
//
// Critically it ALWAYS closes the tar.Writer first, which emits the all-zero
// end-of-archive marker — because that is what the real tar binaries do. GNU
// tar 1.35 and busybox tar both write a complete, valid end-of-archive and only
// THEN exit non-zero for a missing path (verified on the build host: a
// `tar cf - -C /tmp nonexistent` produced 10240 and 1024 zero bytes
// respectively, both of which Go's archive/tar reports as a clean io.EOF).
// A Discover that treats io.EOF as "listing complete" therefore returns an
// empty listing with a NIL error for a missing path, a vanished helper Pod, or
// an image without tar — never even reaching its error classifier.
func fakeTarExec(entries []fakeEntry, execErr error) func(context.Context, []string, io.Reader, io.Writer) error {
	return func(_ context.Context, _ []string, _ io.Reader, stdout io.Writer) error {
		tw := tar.NewWriter(stdout)
		for _, e := range entries {
			hdr := &tar.Header{Name: e.name, Mode: 0o644, Size: int64(len(e.body)), ModTime: time.Unix(1700000000, 0)}
			if e.dir {
				hdr.Typeflag, hdr.Mode, hdr.Size = tar.TypeDir, 0o755, 0
			}
			if err := tw.WriteHeader(hdr); err != nil {
				return err
			}
			if _, err := tw.Write([]byte(e.body)); err != nil {
				return err
			}
		}
		if err := tw.Close(); err != nil {
			return err
		}
		return execErr
	}
}

func drainDiscover(t *testing.T, sess *Session, opts connector.DiscoverOpts) ([]connector.Object, error) {
	t.Helper()
	var objs []connector.Object
	for obj, err := range sess.Discover(context.Background(), opts) {
		if err != nil {
			return objs, err
		}
		objs = append(objs, obj)
	}
	return objs, nil
}

func TestDiscoverNeverSilentlyReturnsAnEmptyListing(t *testing.T) {
	full := []fakeEntry{
		{name: "vol/", dir: true},
		{name: "vol/a.txt", body: "aaa"},
		{name: "vol/sub/", dir: true},
		{name: "vol/sub/b.txt", body: "bb"},
	}

	tests := []struct {
		name     string
		entries  []fakeEntry
		execErr  error
		wantKeys []string
		wantErr  error // errors.Is target; nil means "must succeed".
	}{
		{
			name:     "clean listing",
			entries:  full,
			wantKeys: []string{"a.txt", "sub", "sub/b.txt"},
		},
		{
			// The legitimate empty case: a not-yet-created destination root,
			// same treatment connectors/docker gives it.
			name:    "path genuinely absent (GNU tar)",
			execErr: errTarENOENTGNU,
		},
		{
			name:    "path genuinely absent (busybox tar)",
			execErr: errTarENOENTBusybox,
		},
		{
			// THE mirror-wipe scenario. tar wrote a valid end-of-archive, so
			// the iteration reaches io.EOF with zero objects; only the exec's
			// exit status reveals that the listing means nothing.
			name:    "helper pod evicted mid-run",
			execErr: errPodGoneUpgrade,
			wantErr: errPodGoneUpgrade,
		},
		{
			name:    "helper pod gone, reported by the API",
			execErr: errPodGoneAPI,
			wantErr: errPodGoneAPI,
		},
		{
			name:    "distroless helper_image has no tar",
			execErr: errNoTarBinary,
			wantErr: errNoTarBinary,
		},
		{
			name:    "distroless helper_image, exit 126",
			execErr: errNoTarBinaryExit,
			wantErr: errNoTarBinaryExit,
		},
		{
			// A PARTIAL archive plus a non-zero exit. The entries tar managed
			// to read are still yielded, but the iteration must not end
			// cleanly — a partial source listing deletes the rest of the
			// destination under mode: mirror just as surely as an empty one.
			name:     "unreadable subtree yields a partial listing, then an error",
			entries:  full[:2],
			execErr:  errTarEACCES,
			wantKeys: []string{"a.txt"},
			wantErr:  errTarEACCES,
		},
		{
			name:    "exit 1 with no explanation",
			execErr: errExitOneSilent,
			wantErr: errExitOneSilent,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sess := &Session{root: "/vol", execFn: fakeTarExec(tc.entries, tc.execErr)}
			objs, err := drainDiscover(t, sess, connector.DiscoverOpts{Recursive: true})

			switch {
			case tc.wantErr != nil && err == nil:
				t.Fatalf("Discover returned %d objects and a NIL error; want an error wrapping %v", len(objs), tc.wantErr)
			case tc.wantErr != nil && !errors.Is(err, tc.wantErr):
				t.Fatalf("Discover error = %v, want it to wrap %v", err, tc.wantErr)
			case tc.wantErr == nil && err != nil:
				t.Fatalf("Discover returned unexpected error: %v", err)
			}

			var gotKeys []string
			for _, o := range objs {
				gotKeys = append(gotKeys, o.Key)
			}
			if len(gotKeys) != len(tc.wantKeys) {
				t.Fatalf("keys = %v, want %v", gotKeys, tc.wantKeys)
			}
			for i := range gotKeys {
				if gotKeys[i] != tc.wantKeys[i] {
					t.Fatalf("keys = %v, want %v", gotKeys, tc.wantKeys)
				}
			}
		})
	}
}

func TestDiscoverMapsTarTypeflagsToKinds(t *testing.T) {
	sess := &Session{root: "/vol", execFn: func(_ context.Context, _ []string, _ io.Reader, stdout io.Writer) error {
		tw := tar.NewWriter(stdout)
		headers := []*tar.Header{
			{Name: "vol/", Typeflag: tar.TypeDir, Mode: 0o755},
			{Name: "vol/f.txt", Typeflag: tar.TypeReg, Mode: 0o644, Size: 3, Uid: 1000, Gid: 1000},
			{Name: "vol/d", Typeflag: tar.TypeDir, Mode: 0o750},
			{Name: "vol/l", Typeflag: tar.TypeSymlink, Mode: 0o777, Linkname: "f.txt"},
		}
		for _, h := range headers {
			if err := tw.WriteHeader(h); err != nil {
				return err
			}
			if h.Size > 0 {
				if _, err := tw.Write(bytes.Repeat([]byte("x"), int(h.Size))); err != nil {
					return err
				}
			}
		}
		return tw.Close()
	}}

	objs, err := drainDiscover(t, sess, connector.DiscoverOpts{Recursive: true})
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	want := map[string]connector.ObjectKind{
		"f.txt": connector.KindFile,
		"d":     connector.KindDir,
		"l":     connector.KindSymlink,
	}
	if len(objs) != len(want) {
		t.Fatalf("got %d objects, want %d: %+v", len(objs), len(want), objs)
	}
	for _, o := range objs {
		if o.Kind != want[o.Key] {
			t.Errorf("%s: Kind = %v, want %v", o.Key, o.Kind, want[o.Key])
		}
	}
}

// TestDiscoverPrefixKeysStayRelativeToSessionRoot pins that a prefixed
// Discover reports exactly the keys an unprefixed one would for the same
// subtree — including the prefix directory itself, which an unprefixed listing
// of /vol also yields as a KindDir entry. Keys are derived against the SESSION
// root, never against the prefix.
func TestDiscoverPrefixKeysStayRelativeToSessionRoot(t *testing.T) {
	sess := &Session{root: "/vol", execFn: fakeTarExec([]fakeEntry{
		{name: "sub/", dir: true},
		{name: "sub/b.txt", body: "bb"},
	}, nil)}

	objs, err := drainDiscover(t, sess, connector.DiscoverOpts{Prefix: "sub", Recursive: true})
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	if len(objs) != 2 || objs[0].Key != "sub" || objs[1].Key != "sub/b.txt" {
		t.Fatalf("keys = %+v, want exactly [sub sub/b.txt]", objs)
	}
	if objs[0].Kind != connector.KindDir {
		t.Errorf("prefix dir Kind = %v, want KindDir", objs[0].Kind)
	}
}

// TestDiscoverReleasesStreamOnEarlyBreak pins P4. pkg/connector's Discover
// contract explicitly permits the consumer to stop ranging early ("Iteration
// stops ... as soon as the consumer stops ranging"), so breaking out of the
// range must tear down the exec stream. Previously the io.PipeReader was never
// closed on any exit path and the stream context was the caller's, so the
// writer goroutine stayed blocked in pw.Write forever, holding an open SPDY
// exec session against the helper Pod: one leaked goroutine and one leaked Pod
// exec per early-terminated Discover.
func TestDiscoverReleasesStreamOnEarlyBreak(t *testing.T) {
	streamCtx := make(chan context.Context, 1)
	streamDone := make(chan error, 1)
	body := bytes.Repeat([]byte("x"), 64*1024) // large enough that the write blocks on an unread pipe.

	sess := &Session{root: "/vol", execFn: func(ctx context.Context, _ []string, _ io.Reader, stdout io.Writer) error {
		streamCtx <- ctx
		tw := tar.NewWriter(stdout)
		var err error
		for i := 0; i < 64 && err == nil; i++ {
			hdr := &tar.Header{Name: fmt.Sprintf("vol/f%02d.bin", i), Mode: 0o644, Size: int64(len(body))}
			if err = tw.WriteHeader(hdr); err != nil {
				break
			}
			_, err = tw.Write(body)
		}
		if err == nil {
			err = tw.Close()
		}
		streamDone <- err
		return err
	}}

	baseline := runtime.NumGoroutine()

	seen := 0
	for obj, err := range sess.Discover(context.Background(), connector.DiscoverOpts{Recursive: true}) {
		if err != nil {
			t.Fatalf("unexpected error from Discover: %v", err)
		}
		if obj.Key == "" {
			t.Fatalf("empty key")
		}
		seen++
		break // the whole point: stop early, mid-archive.
	}
	if seen != 1 {
		t.Fatalf("expected to consume exactly one object before breaking, got %d", seen)
	}

	select {
	case err := <-streamDone:
		if err == nil {
			t.Fatalf("stream goroutine finished cleanly; it should have been interrupted by the reader closing")
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("stream goroutine still blocked after the consumer stopped ranging: Discover leaked the exec stream and the goroutine")
	}

	// The exec context must also have been cancelled, which is what actually
	// tears down the SPDY session against the helper Pod (closing the pipe only
	// unblocks the local writer).
	ctx := <-streamCtx
	if err := waitFor(2*time.Second, func() bool { return ctx.Err() != nil }); err != nil {
		t.Fatalf("exec context was never cancelled: the Pod exec session is still open")
	}

	if err := waitFor(5*time.Second, func() bool { return runtime.NumGoroutine() <= baseline }); err != nil {
		t.Errorf("goroutine count %d still above the pre-Discover baseline %d", runtime.NumGoroutine(), baseline)
	}
}

func waitFor(limit time.Duration, cond func() bool) error {
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		if cond() {
			return nil
		}
		time.Sleep(5 * time.Millisecond)
	}
	if cond() {
		return nil
	}
	return errors.New("condition not met in time")
}

// ---------------------------------------------------------------------------
// Stat (P2, P3)
// ---------------------------------------------------------------------------

func fakeStatExec(stdout string, execErr error) func(context.Context, []string, io.Reader, io.Writer) error {
	return func(_ context.Context, _ []string, _ io.Reader, out io.Writer) error {
		if execErr != nil {
			return execErr
		}
		_, err := io.WriteString(out, stdout)
		return err
	}
}

func TestStatParsesRealStatOutput(t *testing.T) {
	tests := []struct {
		name     string
		stdout   string
		wantKind connector.ObjectKind
		wantSize int64
		wantMode uint32
	}{
		{"regular file 0644", "12 1700000000 81a4 1000 1000\n", connector.KindFile, 12, 0o644},
		{"regular file 0600", "7 1700000001 8180 0 0\n", connector.KindFile, 7, 0o600},
		{"directory 0755", "4096 1700000002 41ed 1000 1000\n", connector.KindDir, 4096, 0o755},
		{"symlink", "5 1700000003 a1ff 1000 1000\n", connector.KindSymlink, 5, 0o777},
		{"setuid binary 4755", "1024 1700000004 89ed 0 0\n", connector.KindFile, 1024, 0o755},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sess := &Session{root: "/vol", execFn: fakeStatExec(tc.stdout, nil)}
			obj, err := sess.Stat(context.Background(), "x")
			if err != nil {
				t.Fatalf("Stat: %v", err)
			}
			if obj.Kind != tc.wantKind {
				t.Errorf("Kind = %v, want %v", obj.Kind, tc.wantKind)
			}
			if obj.Size != tc.wantSize {
				t.Errorf("Size = %d, want %d", obj.Size, tc.wantSize)
			}
			if obj.Mode != tc.wantMode {
				t.Errorf("Mode = %#o, want %#o", obj.Mode, tc.wantMode)
			}
			if obj.Key != "x" {
				t.Errorf("Key = %q, want %q", obj.Key, "x")
			}
			if obj.ModTime.Unix() <= 0 {
				t.Errorf("ModTime = %v, want a parsed timestamp", obj.ModTime)
			}
		})
	}
}

// TestStatDistinguishesAbsentFromCannotTell pins P3. `stat` exits 1 for a
// missing path AND for permission denied (verified against both GNU coreutils
// and busybox), so mapping every exit-1 to ErrNotFound made a 0700
// subdirectory owned by another UID indistinguishable from an empty one — and
// a caller using Stat to tell "not there" from "can't tell" then concludes the
// endpoint is reachable and empty, which chains into Discover's mirror wipe.
func TestStatDistinguishesAbsentFromCannotTell(t *testing.T) {
	tests := []struct {
		name        string
		execErr     error
		wantNotFoun bool
	}{
		{"coreutils: missing path", errStatENOENTCoreutils, true},
		{"busybox: missing path", errStatENOENTBusybox, true},
		{"coreutils: permission denied", errStatEACCESCoreutils, false},
		{"busybox: permission denied", errStatEACCESBusybox, false},
		{"exit 1 with no stderr", errExitOneSilent, false},
		{"helper pod evicted", errPodGoneUpgrade, false},
		{"helper pod gone, per the API", errPodGoneAPI, false},
		{"distroless image, no stat binary", errNoTarBinary, false},
		{"context cancelled", &execError{Cmd: statCmd, Err: context.Canceled}, false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sess := &Session{root: "/vol", execFn: fakeStatExec("", tc.execErr)}
			_, err := sess.Stat(context.Background(), "x")
			if err == nil {
				t.Fatalf("Stat succeeded; want an error")
			}
			if got := errors.Is(err, connector.ErrNotFound); got != tc.wantNotFoun {
				t.Fatalf("errors.Is(err, ErrNotFound) = %t, want %t (err = %v)", got, tc.wantNotFoun, err)
			}
			if !tc.wantNotFoun && !errors.Is(err, tc.execErr) {
				t.Fatalf("error %v does not wrap the underlying exec failure %v", err, tc.execErr)
			}
		})
	}
}

func TestStatRejectsUnparseableOutput(t *testing.T) {
	for _, stdout := range []string{
		"",
		"\n",
		"12 1700000000 81a4\n",              // too few fields
		"notanumber 1700000000 81a4 0 0\n",  // bad size
		"12 notanumber 81a4 0 0\n",          // bad mtime
		"12 1700000000 zzzz 0 0\n",          // bad st_mode
		"12 1700000000 81a4 notanumber 0\n", // bad uid
		"12 1700000000 81a4 0 notanumber\n", // bad gid
		"stat: unrecognized option '-c'\n",  // a helper image whose stat is not GNU/busybox
	} {
		sess := &Session{root: "/vol", execFn: fakeStatExec(stdout, nil)}
		if obj, err := sess.Stat(context.Background(), "x"); err == nil {
			t.Errorf("Stat(%q) returned %+v and no error; a half-parsed descriptor must be an error", stdout, obj)
		} else if errors.Is(err, connector.ErrNotFound) {
			t.Errorf("Stat(%q): unparseable output must not be reported as ErrNotFound (got %v)", stdout, err)
		}
	}
}

// ---------------------------------------------------------------------------
// Writer / Mkdir / Delete
// ---------------------------------------------------------------------------

// TestWriterCommitStreamsTarAndReportsRegularFile moves real bytes through the
// whole write path and checks the Object that comes back out. Commit returns
// session.Stat's result, so before the P2 fix every committed pvc:// file was
// reported to the engine as a KindSymlink.
func TestWriterCommitStreamsTarAndReportsRegularFile(t *testing.T) {
	const key = "dir/hello.txt"
	content := []byte("hello pvc, these are real bytes\n")

	var gotCmds [][]string
	extracted := map[string][]byte{}

	sess := &Session{root: "/vol", execFn: func(_ context.Context, cmd []string, stdin io.Reader, stdout io.Writer) error {
		gotCmds = append(gotCmds, cmd)
		switch {
		case cmd[0] == "tar" && cmd[1] == "xf":
			tr := tar.NewReader(stdin)
			for {
				hdr, err := tr.Next()
				if err == io.EOF {
					return nil
				}
				if err != nil {
					return err
				}
				b, err := io.ReadAll(tr)
				if err != nil {
					return err
				}
				extracted[hdr.Name] = b
			}
		case cmd[0] == "stat":
			_, err := fmt.Fprintf(stdout, "%d 1700000000 81a4 1000 1000\n", len(content))
			return err
		default:
			return fmt.Errorf("unexpected command %v", cmd)
		}
	}}

	w, err := sess.NewWriter(context.Background(), key, 0, int64(len(content)), connector.Object{})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if n, err := w.Write(content); err != nil || n != len(content) {
		t.Fatalf("Write = (%d, %v), want (%d, nil)", n, err, len(content))
	}
	obj, err := w.Commit(context.Background())
	if err != nil {
		t.Fatalf("Commit: %v", err)
	}

	if got := extracted[key]; !bytes.Equal(got, content) {
		t.Fatalf("extracted %q = %q, want %q", key, got, content)
	}
	if len(gotCmds) != 2 || gotCmds[0][len(gotCmds[0])-1] != "/vol" {
		t.Fatalf("commands = %v, want a `tar xf - -C /vol` followed by a stat", gotCmds)
	}
	if obj.Kind != connector.KindFile {
		t.Errorf("committed Object.Kind = %v, want KindFile", obj.Kind)
	}
	if obj.Key != key {
		t.Errorf("committed Object.Key = %q, want %q", obj.Key, key)
	}
	if obj.Size != int64(len(content)) {
		t.Errorf("committed Object.Size = %d, want %d", obj.Size, len(content))
	}
	if obj.Mode != 0o644 {
		t.Errorf("committed Object.Mode = %#o, want 0644", obj.Mode)
	}
}

func TestWriterAbortLeavesNoScratchFile(t *testing.T) {
	sess := &Session{root: "/vol", execFn: func(context.Context, []string, io.Reader, io.Writer) error {
		return errors.New("Commit must not run for an aborted writer")
	}}
	w, err := sess.NewWriter(context.Background(), "x", 0, 3, connector.Object{})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if _, err := w.Write([]byte("abc")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	scratch := w.(*Writer).tmp.Name()
	if err := w.Abort(context.Background()); err != nil {
		t.Fatalf("Abort: %v", err)
	}
	if _, err := os.Stat(scratch); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("scratch file %s still present after Abort (stat err = %v)", scratch, err)
	}
}

func TestMkdirAndDeleteIssueRootedCommands(t *testing.T) {
	tests := []struct {
		name    string
		call    func(*Session) error
		wantCmd []string
	}{
		{"Mkdir", func(s *Session) error { return s.Mkdir(context.Background(), "a/b") }, []string{"mkdir", "-p", "/vol/a/b"}},
		{"Delete", func(s *Session) error { return s.Delete(context.Background(), "a/b") }, []string{"rm", "-rf", "/vol/a/b"}},
	}

	for _, tc := range tests {
		t.Run(tc.name+" success", func(t *testing.T) {
			var got []string
			sess := &Session{root: "/vol", execFn: func(_ context.Context, cmd []string, _ io.Reader, _ io.Writer) error {
				got = cmd
				return nil
			}}
			if err := tc.call(sess); err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			if fmt.Sprint(got) != fmt.Sprint(tc.wantCmd) {
				t.Fatalf("command = %v, want %v", got, tc.wantCmd)
			}
		})

		t.Run(tc.name+" surfaces the exec failure", func(t *testing.T) {
			boom := &execError{Cmd: tc.wantCmd, Stderr: "rm: can't remove '/vol/a/b': Permission denied\n", Err: exit1}
			sess := &Session{root: "/vol", execFn: func(context.Context, []string, io.Reader, io.Writer) error { return boom }}
			err := tc.call(sess)
			if err == nil {
				t.Fatalf("%s swallowed a failed exec", tc.name)
			}
			if !errors.Is(err, boom) {
				t.Fatalf("%s error %v does not wrap the exec failure", tc.name, err)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// NewReader
// ---------------------------------------------------------------------------

func TestNewReaderStreamsEntryAndReleasesStreamOnClose(t *testing.T) {
	content := "the quick brown fox\n"
	streamCtx := make(chan context.Context, 1)

	sess := &Session{root: "/vol", execFn: func(ctx context.Context, _ []string, _ io.Reader, stdout io.Writer) error {
		streamCtx <- ctx
		tw := tar.NewWriter(stdout)
		if err := tw.WriteHeader(&tar.Header{Name: "f.txt", Mode: 0o644, Size: int64(len(content))}); err != nil {
			return err
		}
		if _, err := tw.Write([]byte(content)); err != nil {
			return err
		}
		return tw.Close()
	}}

	rc, err := sess.NewReader(context.Background(), "f.txt", 0, 0)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(got) != content {
		t.Fatalf("read %q, want %q", got, content)
	}
	if err := rc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	ctx := <-streamCtx
	if err := waitFor(2*time.Second, func() bool { return ctx.Err() != nil }); err != nil {
		t.Fatalf("exec context was never cancelled after Close: the Pod exec session is still open")
	}
}

func TestNewReaderClassifiesAbsentAndUnknownDifferently(t *testing.T) {
	tests := []struct {
		name        string
		execErr     error
		wantNotFoun bool
	}{
		{"missing path", errTarENOENTBusybox, true},
		{"helper pod evicted", errPodGoneUpgrade, false},
		{"unreadable path", errTarEACCES, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sess := &Session{root: "/vol", execFn: fakeTarExec(nil, tc.execErr)}
			rc, err := sess.NewReader(context.Background(), "f.txt", 0, 0)
			if err == nil {
				_ = rc.Close()
				t.Fatalf("NewReader succeeded; want an error")
			}
			if got := errors.Is(err, connector.ErrNotFound); got != tc.wantNotFoun {
				t.Fatalf("errors.Is(err, ErrNotFound) = %t, want %t (err = %v)", got, tc.wantNotFoun, err)
			}
		})
	}
}
