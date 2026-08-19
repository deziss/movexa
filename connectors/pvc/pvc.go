// Package pvc implements the pvc:// connector for Kubernetes PersistentVolumeClaims
// (PVCs), on top of k8s.io/client-go. See docs/CONNECTOR_GUIDE.md for the general
// connector-writing pattern.
//
// # Endpoint URI
//
// pvc://[namespace]/pvc-name[/subpath] — Host is the Kubernetes namespace
// (defaults to "default" if empty), Path's first segment is the PVC name, and
// any remaining path segments form a root subpath within the PVC, baked into
// the session root at Open time exactly like connectors/docker's volume root.
//
// # Credentials & Kubeconfig
//
// Kubeconfig is resolved in order:
// 1. Params["kubeconfig"] if set
// 2. $KUBECONFIG environment variable if set
// 3. In-cluster config (rest.InClusterConfig()) if running inside a Pod
// 4. Default user kubeconfig (~/.kube/config)
//
// Recognized Params:
//
//	kubeconfig   - Path to explicit kubeconfig file.
//	context      - Kubeconfig context name to use.
//	helper_image - Image used for helper pod (default: "busybox:latest").
//
// # No byte-level PVC API — the helper-pod bridge
//
// Kubernetes has no API endpoint for reading/writing raw PVC contents directly.
// Open creates a short-lived helper Pod (busybox, Cmd: ["sleep", "infinity"]) in
// the target namespace with the PVC mounted at /vol. All Session operations
// (Discover, Stat, NewReader, NewWriter, Delete) execute commands or stream tar
// archives against that helper Pod via client-go's remotecommand SPDY executor.
// The helper Pod is torn down in Close.
//
// Capabilities().RandomRead and RandomWrite are both false — matching
// connectors/docker's whole-item tarball scoping.
//
// # Two failure domains, never conflated
//
// Driving a POSIX utility over a Pod exec stream means a failure can come from
// either of two completely separate places, and telling them apart structurally
// is load-bearing for correctness rather than cosmetic:
//
//   - The CONTROL PLANE: the helper Pod was evicted or deleted mid-run, the PVC
//     vanished, the SPDY upgrade was refused, RBAC denied the exec subresource,
//     the container runtime could not start the requested binary at all (a
//     distroless or scratch helper_image — and helper_image is a user-settable
//     Param — has no tar and no stat). None of these say anything about the
//     contents of the volume.
//   - The REMOTE COMMAND: tar or stat actually ran, wrote to its own stderr, and
//     exited with a code. Only this domain can report ENOENT for a path.
//
// Only the second domain, and only its ENOENT case, is allowed to mean "that
// path is not there" (see classifyExec and isENOENT). Everything else surfaces
// as an error, because internal/engine/discover.go accepts an empty listing with
// a nil error and internal/engine/plan.go then emits OpDelete for every
// destination key absent from the source under mode: mirror — so a swallowed
// "cannot tell" is a full destination wipe reported as success. Classifying by
// substring-matching the formatted error text (which is what this connector
// originally did: strings.Contains(err.Error(), "not found") also matches
// `pods "movexa-pvc-helper-xxxx" not found` and `exec: "tar": executable file
// not found in $PATH`) is exactly the anti-pattern already fixed twice in this
// repo — see connectors/nfs's isNotExist and connectors/docker's isNotFound.
//
// # Testing status
//
// No Kubernetes cluster was available while this connector was written, so
// nothing here has been exercised against a live API server or a real helper
// Pod; the Open path (kube client construction, PVC existence check, helper Pod
// create/wait/delete) is therefore unverified beyond building and vetting
// cleanly, in the same spirit as the gaps docs/DEFERRED.md records for
// connectors/nfs and the OAuth-backed connectors.
//
// What IS verified, in pvc_test.go, is everything below the exec transport,
// via an injectable exec seam (Session.execFn) that substitutes a fake stream
// for the SPDY executor: the tar-header/st_mode-to-Object mapping, the error
// classification above against real error values produced by the exact
// client-go code paths involved (utilexec.CodeExitError from
// remotecommand's errorDecoderV4, apierrors.StatusError, and the plain
// fmt.Errorf that k8s.io/streaming's SpdyRoundTripper.NewConnection returns for
// a refused upgrade), Discover's stream teardown on early consumer exit, and a
// full NewWriter → Write → Commit tar round trip.
//
// Two behaviors of the real tar binaries were established empirically on the
// build host rather than assumed, because the correctness of Discover depends
// on them: GNU tar 1.35 and busybox tar BOTH write a complete, valid
// end-of-archive marker (all-zero blocks, which Go's archive/tar reports as
// io.EOF) and only THEN exit non-zero when the requested path does not exist —
// so reaching the end of the tar stream is not evidence that the listing is
// complete. And GNU tar emits a valid PARTIAL archive with exit status 2 when a
// subtree is unreadable, so a partial listing likewise cannot be allowed to end
// cleanly.
package pvc

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/remotecommand"
	utilexec "k8s.io/client-go/util/exec"

	"github.com/deziss/movexa/pkg/connector"
)

const (
	defaultHelperImage = "busybox:latest"
	helperMount        = "/vol"
)

// Connector is the pvc:// connector.
type Connector struct{}

func New() *Connector { return &Connector{} }

func (c *Connector) Scheme() connector.Scheme { return "pvc" }

func (c *Connector) Capabilities() connector.Caps {
	return connector.Caps{
		RandomRead:  false, // whole-item tar streaming over pod exec
		RandomWrite: false,
		ServerCopy:  false,
		Multipart:   false,
		NativeHash:  connector.HashNone,
		Location:    connector.LocalityLAN,
	}
}

func init() { connector.Register(New()) }

func (c *Connector) Open(ctx context.Context, ep connector.Endpoint) (connector.Session, error) {
	namespace := ep.Host
	if namespace == "" || namespace == "." {
		namespace = "default"
	}

	cleanPath := strings.TrimPrefix(ep.Path, "/")
	if cleanPath == "" {
		return nil, fmt.Errorf("pvc: endpoint has no PVC name: %s", ep)
	}

	parts := strings.SplitN(cleanPath, "/", 2)
	pvcName := parts[0]
	subPath := ""
	if len(parts) > 1 {
		subPath = parts[1]
	}

	root := path.Join(helperMount, subPath)

	restConfig, clientset, err := getKubeClient(ep)
	if err != nil {
		return nil, fmt.Errorf("pvc: kube client setup: %w", err)
	}

	// Ensure PVC exists
	_, err = clientset.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, pvcName, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("pvc: PVC %q in namespace %q: %w", pvcName, namespace, err)
	}

	helperImage := defaultHelperImage
	if img := ep.Params["helper_image"]; img != "" {
		helperImage = img
	}

	podName := fmt.Sprintf("movexa-pvc-helper-%s", rand.String(8))
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      podName,
			Namespace: namespace,
			Labels: map[string]string{
				"app.kubernetes.io/managed-by": "movexa",
				"app.kubernetes.io/component":  "pvc-helper",
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name:    "helper",
					Image:   helperImage,
					Command: []string{"sleep", "infinity"},
					VolumeMounts: []corev1.VolumeMount{
						{
							Name:      "vol",
							MountPath: helperMount,
						},
					},
				},
			},
			Volumes: []corev1.Volume{
				{
					Name: "vol",
					VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
							ClaimName: pvcName,
						},
					},
				},
			},
			RestartPolicy: corev1.RestartPolicyNever,
		},
	}

	createdPod, err := clientset.CoreV1().Pods(namespace).Create(ctx, pod, metav1.CreateOptions{})
	if err != nil {
		return nil, fmt.Errorf("pvc: create helper pod for PVC %q: %w", pvcName, err)
	}

	// Wait for Pod to become Running
	err = wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, 45*time.Second, true, func(c context.Context) (bool, error) {
		p, err := clientset.CoreV1().Pods(namespace).Get(c, createdPod.Name, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		if p.Status.Phase == corev1.PodRunning {
			return true, nil
		}
		if p.Status.Phase == corev1.PodFailed || p.Status.Phase == corev1.PodSucceeded {
			return false, fmt.Errorf("pod reached terminal phase: %s", p.Status.Phase)
		}
		return false, nil
	})
	if err != nil {
		_ = clientset.CoreV1().Pods(namespace).Delete(context.Background(), createdPod.Name, metav1.DeleteOptions{})
		return nil, fmt.Errorf("pvc: helper pod %q failed to reach Running state: %w", createdPod.Name, err)
	}

	return &Session{
		restConfig:    restConfig,
		clientset:     clientset,
		namespace:     namespace,
		podName:       createdPod.Name,
		containerName: "helper",
		root:          root,
	}, nil
}

func getKubeClient(ep connector.Endpoint) (*rest.Config, *kubernetes.Clientset, error) {
	var config *rest.Config
	var err error

	kubeconfigPath := ep.Params["kubeconfig"]
	if kubeconfigPath == "" {
		kubeconfigPath = os.Getenv("KUBECONFIG")
	}

	contextName := ep.Params["context"]

	if kubeconfigPath != "" {
		loadingRules := &clientcmd.ClientConfigLoadingRules{ExplicitPath: kubeconfigPath}
		configOverrides := &clientcmd.ConfigOverrides{}
		if contextName != "" {
			configOverrides.CurrentContext = contextName
		}
		config, err = clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, configOverrides).ClientConfig()
	} else {
		// Try in-cluster first
		config, err = rest.InClusterConfig()
		if err != nil {
			// Fallback to default ~/.kube/config
			home, _ := os.UserHomeDir()
			defaultPath := filepath.Join(home, ".kube", "config")
			if _, statErr := os.Stat(defaultPath); statErr == nil {
				loadingRules := &clientcmd.ClientConfigLoadingRules{ExplicitPath: defaultPath}
				configOverrides := &clientcmd.ConfigOverrides{}
				if contextName != "" {
					configOverrides.CurrentContext = contextName
				}
				config, err = clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, configOverrides).ClientConfig()
			}
		}
	}

	if err != nil {
		return nil, nil, fmt.Errorf("build kubeconfig: %w", err)
	}

	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, nil, fmt.Errorf("create kubernetes clientset: %w", err)
	}

	return config, clientset, nil
}

// Session represents an active pvc:// session backed by a running helper Pod.
type Session struct {
	restConfig    *rest.Config
	clientset     *kubernetes.Clientset
	namespace     string
	podName       string
	containerName string
	root          string

	// execFn overrides how commands reach the helper Pod. It is nil for every
	// Session Open returns (which routes to execStream, the real SPDY
	// executor) and exists solely as a test seam: there is no way to stand up
	// a real Pod in a unit test, and the logic layered on top of the exec
	// transport — Discover's completion check, stream teardown and error
	// classification, Stat's parsing, Commit's tar framing — is where this
	// connector's correctness actually lives. Injecting here rather than
	// mocking client-go keeps pkg/connector's public contract untouched.
	execFn func(ctx context.Context, cmd []string, stdin io.Reader, stdout io.Writer) error
}

func (s *Session) Close() error {
	gracePeriod := int64(0)
	return s.clientset.CoreV1().Pods(s.namespace).Delete(context.Background(), s.podName, metav1.DeleteOptions{
		GracePeriodSeconds: &gracePeriod,
	})
}

func (s *Session) fullPath(key string) string {
	if key == "" {
		return s.root
	}
	return path.Join(s.root, key)
}

// exec runs cmd inside the helper Pod. Every command this connector issues goes
// through here so the test seam and the error shape are uniform.
func (s *Session) exec(ctx context.Context, cmd []string, stdin io.Reader, stdout io.Writer) error {
	if s.execFn != nil {
		return s.execFn(ctx, cmd, stdin, stdout)
	}
	return s.execStream(ctx, cmd, stdin, stdout)
}

// execStream runs cmd in the helper Pod over a SPDY exec stream, wiring stdin
// and stdout to the given streams and capturing the command's own stderr.
// A non-nil result is always an *execError.
func (s *Session) execStream(ctx context.Context, cmd []string, stdin io.Reader, stdout io.Writer) error {
	req := s.clientset.CoreV1().RESTClient().Post().
		Resource("pods").
		Name(s.podName).
		Namespace(s.namespace).
		SubResource("exec")

	// Stderr is always requested: it is the only place the remote utility can
	// state WHY it failed, and classifyExec needs it as data rather than as
	// text already flattened into an error message.
	var stderr bytes.Buffer
	option := &corev1.PodExecOptions{
		Container: s.containerName,
		Command:   cmd,
		Stdin:     stdin != nil,
		Stdout:    stdout != nil,
		Stderr:    true,
		TTY:       false,
	}

	req.VersionedParams(option, scheme.ParameterCodec)

	executor, err := remotecommand.NewSPDYExecutor(s.restConfig, "POST", req.URL())
	if err != nil {
		return &execError{Cmd: cmd, Err: fmt.Errorf("build executor: %w", err)}
	}

	if err := executor.StreamWithContext(ctx, remotecommand.StreamOptions{
		Stdin:  stdin,
		Stdout: stdout,
		Stderr: &stderr,
	}); err != nil {
		return &execError{Cmd: cmd, Stderr: stderr.String(), Err: err}
	}
	return nil
}

// execError is the single error shape every helper-Pod exec failure takes. It
// keeps the remote command's stderr in a FIELD instead of flattening it into
// the message text, and unwraps to the transport's own error — which is a
// utilexec.CodeExitError exactly when the remote process genuinely ran and
// exited non-zero. Both properties exist so callers classify structurally; the
// original code formatted stderr and a wrapped API error into one string and
// then substring-matched it, which is what made a vanished helper Pod
// indistinguishable from an empty volume.
type execError struct {
	Cmd    []string
	Stderr string
	Err    error
}

func (e *execError) Error() string {
	if strings.TrimSpace(e.Stderr) == "" {
		return fmt.Sprintf("pvc exec %v: %v", e.Cmd, e.Err)
	}
	return fmt.Sprintf("pvc exec %v: %v (stderr: %s)", e.Cmd, e.Err, strings.TrimSpace(e.Stderr))
}

func (e *execError) Unwrap() error { return e.Err }

// pathClass is the answer to the only question error classification is allowed
// to decide here: was this exec failure caused by the target path not existing?
type pathClass int

const (
	// classUnknown means the failure cannot be attributed to the target path:
	// the helper Pod was evicted, the helper_image has no such binary, the SPDY
	// upgrade was refused, RBAC denied exec, the context was cancelled, a
	// subtree was unreadable. Callers MUST surface this as an error — see the
	// package doc comment on why turning it into an empty listing is a
	// destination wipe.
	classUnknown pathClass = iota

	// classAbsent means the remote utility itself ran, exited non-zero, and
	// reported ENOENT for the target path — the one case that may legitimately
	// become "there is nothing here".
	classAbsent
)

// classifyExec decides whether err means "the target path does not exist",
// requiring positive structural evidence from BOTH failure domains described in
// the package doc comment: the remote process must actually have run and exited
// (an exit code exists), and its own stderr must report ENOENT and nothing
// else. Absent either, the answer is classUnknown, which must propagate.
func classifyExec(err error) pathClass {
	if err == nil {
		return classUnknown
	}

	// Control-plane 404s (helper Pod or PVC gone) are a different failure
	// domain from a missing path inside the mounted volume and must never be
	// conflated: losing the Pod means Movexa can no longer see anything, not
	// that there is nothing to see.
	if apierrors.IsNotFound(err) {
		return classUnknown
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return classUnknown
	}

	// The remote process must have run to completion and exited. Anything with
	// no exit code never got far enough to have an opinion about the path.
	if _, exited := execExitStatus(err); !exited {
		return classUnknown
	}

	var xe *execError
	if !errors.As(err, &xe) {
		return classUnknown
	}
	if isENOENT(xe.Stderr) {
		return classAbsent
	}
	return classUnknown
}

// execExitStatus reports the remote process's exit code and whether it exited
// at all. Only the remotecommand v4/v5 protocols carry a real exit code —
// errorDecoderV4 builds a utilexec.CodeExitError from the metav1.Status's
// ExitCode cause. Every other failure reaches the caller with no exit status,
// including the one a deleted helper Pod actually produces: k8s.io/streaming's
// SpdyRoundTripper.NewConnection returns a plain
// fmt.Errorf("unable to upgrade connection: %s") built from the response body,
// NOT an apierrors.StatusError — so apierrors.IsNotFound alone would not catch
// that case either, and "no exit code" is the signal that does.
func execExitStatus(err error) (int, bool) {
	var coded utilexec.CodeExitError
	if errors.As(err, &coded) {
		return coded.Code, true
	}
	var exit utilexec.ExitError
	if errors.As(err, &exit) && exit.Exited() {
		return exit.ExitStatus(), true
	}
	return 0, false
}

// otherErrnoMarkers are strerror renderings for failures that are emphatically
// NOT "this path does not exist". tar happily prints one ENOENT line and one
// EACCES line in the same run (verified against GNU tar 1.35), and a listing
// that silently dropped an unreadable subtree is not an absent path.
var otherErrnoMarkers = []string{
	"permission denied",
	"operation not permitted",
	"cannot open",
	"can't open",
	"input/output error",
	"no space left on device",
	"too many levels of symbolic links",
	"stale file handle",
	"read-only file system",
}

// isENOENT reports whether stderr is the remote utility saying the target path
// does not exist — strerror(ENOENT), as printed by GNU coreutils/GNU tar and by
// busybox alike.
//
// Two rules keep this honest. It may only ever be used to conclude "absent": a
// stderr this does not recognize returns false, so an unfamiliar locale, tar
// variant or busybox build fails toward surfacing an error rather than toward
// an empty listing. And any other errno present in the same message
// disqualifies the whole thing, because a mixed failure is not an absent path.
func isENOENT(stderr string) bool {
	s := strings.ToLower(stderr)
	if !strings.Contains(s, "no such file or directory") {
		return false
	}
	for _, other := range otherErrnoMarkers {
		if strings.Contains(s, other) {
			return false
		}
	}
	return true
}

// Discover streams entries lazily by running `tar cf -` over the requested path
// inside the helper Pod and yielding one Object per tar header as it comes off
// the exec stream, never buffering the archive.
//
// Three properties here are load-bearing:
//
//  1. Reaching the end of the tar stream is NOT on its own evidence that the
//     listing is complete. Both GNU tar and busybox tar emit a valid
//     end-of-archive marker — which Go's archive/tar reports as io.EOF — and
//     THEN exit non-zero when the source path is missing or a subtree was
//     unreadable (verified empirically; see the package doc comment). So the
//     exec's own completion status is always consulted before iteration is
//     allowed to end cleanly, on the EOF path as well as the error path.
//  2. Only a failure positively attributable to "that path does not exist"
//     becomes an empty listing (matching connectors/docker's treatment of a
//     not-yet-created destination root). Everything else is yielded as an
//     error — see classifyExec.
//  3. Every exit path releases the exec stream and the writer goroutine,
//     including the consumer breaking out of the range early, which
//     pkg/connector's Discover contract explicitly permits.
func (s *Session) Discover(ctx context.Context, opts connector.DiscoverOpts) iter.Seq2[connector.Object, error] {
	return func(yield func(connector.Object, error) bool) {
		start := s.root
		if opts.Prefix != "" {
			start = s.fullPath(opts.Prefix)
		}
		parent := path.Dir(start)
		cmd := []string{"tar", "cf", "-", "-C", parent, path.Base(start)}

		// Teardown, needed on every return below: pr.Close wakes a pw.Write
		// already in flight (io.Pipe releases pending writers when the reader
		// closes), and cancelStream unblocks the executor itself, which would
		// otherwise still be waiting on the remote command's exit status, and
		// closes the SPDY connection to the helper Pod. Without both, a
		// consumer that breaks out of the range leaks one goroutine and one
		// live Pod exec session per call. Same intent as connectors/docker's
		// `defer result.Content.Close()` and this package's tarEntryReader.
		streamCtx, cancelStream := context.WithCancel(ctx)
		pr, pw := io.Pipe()
		defer func() {
			_ = pr.Close()
			cancelStream()
		}()

		// Buffered so the writer goroutine can always finish and exit even
		// when nobody reads the result (the early-break path).
		errCh := make(chan error, 1)
		go func() {
			err := s.exec(streamCtx, cmd, nil, pw)
			if err != nil {
				_ = pw.CloseWithError(err)
			} else {
				_ = pw.Close()
			}
			errCh <- err
		}()

		tr := tar.NewReader(pr)
		for {
			hdr, err := tr.Next()
			if err != nil {
				// Either the archive ended (io.EOF) or the pipe was closed
				// carrying the exec's error. In BOTH cases the exec's own
				// outcome decides whether this listing can be trusted.
				execErr := err
				if err == io.EOF {
					select {
					case execErr = <-errCh:
					case <-ctx.Done():
						yield(connector.Object{}, fmt.Errorf("pvc: discover %s: %w", start, ctx.Err()))
						return
					}
				}
				switch {
				case execErr == nil:
					return // complete archive, command exited 0.
				case classifyExec(execErr) == classAbsent:
					return // path genuinely absent: an empty listing, not an error.
				default:
					yield(connector.Object{}, fmt.Errorf("pvc: discover %s: %w", start, execErr))
					return
				}
			}

			// tar names every entry relative to the requested path's own
			// PARENT (`-C parent base` yields "vol/", "vol/a.txt"), so the
			// absolute path is reconstructed and the key re-derived against
			// the SESSION root — keeping keys identical whether or not
			// opts.Prefix was set, exactly as connectors/docker does.
			absPath := path.Join(parent, hdr.Name)
			key := strings.TrimPrefix(absPath, s.root+"/")
			if key == "" || key == s.root {
				continue // the requested directory's own entry, never a real object.
			}

			if !yield(objectFromHeader(hdr, key), nil) {
				return
			}
		}
	}
}

func (s *Session) Stat(ctx context.Context, key string) (connector.Object, error) {
	full := s.fullPath(key)
	var stdout bytes.Buffer
	// Format: %s (size), %Y (mtime), %f (raw st_mode in hex), %u (uid), %g (gid)
	cmd := []string{"stat", "-c", "%s %Y %f %u %g", full}
	if err := s.exec(ctx, cmd, nil, &stdout); err != nil {
		// `stat` exits 1 for a missing path, but also for permission denied, an
		// unreadable parent directory, and an unsupported -c format — so the
		// exit code alone says nothing, and treating every exit-1 as ErrNotFound
		// made an unreadable 0700 subdirectory owned by another UID look like a
		// reachable-and-empty endpoint. Only a genuine process exit whose own
		// stderr reports ENOENT is ErrNotFound; "cannot tell" stays an error.
		if classifyExec(err) == classAbsent {
			return connector.Object{}, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return connector.Object{}, fmt.Errorf("pvc: stat %s: %w", key, err)
	}

	fields := strings.Fields(strings.TrimSpace(stdout.String()))
	if len(fields) < 5 {
		return connector.Object{}, fmt.Errorf("pvc: invalid stat output for %s: %q", key, stdout.String())
	}

	// Parsed strictly: a half-parsed descriptor (size 0, mtime zero) silently
	// misinforms the engine's plan diff, so an unparseable field is an error.
	size, err := strconv.ParseInt(fields[0], 10, 64)
	if err != nil {
		return connector.Object{}, fmt.Errorf("pvc: stat %s: parse size %q: %w", key, fields[0], err)
	}
	mtimeSec, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil {
		return connector.Object{}, fmt.Errorf("pvc: stat %s: parse mtime %q: %w", key, fields[1], err)
	}
	rawMode, err := strconv.ParseUint(fields[2], 16, 32)
	if err != nil {
		return connector.Object{}, fmt.Errorf("pvc: stat %s: parse st_mode %q: %w", key, fields[2], err)
	}
	uid, err := strconv.Atoi(fields[3])
	if err != nil {
		return connector.Object{}, fmt.Errorf("pvc: stat %s: parse uid %q: %w", key, fields[3], err)
	}
	gid, err := strconv.Atoi(fields[4])
	if err != nil {
		return connector.Object{}, fmt.Errorf("pvc: stat %s: parse gid %q: %w", key, fields[4], err)
	}

	return connector.Object{
		Key:     key,
		Kind:    kindFromRawMode(rawMode),
		Size:    size,
		ModTime: time.Unix(mtimeSec, 0),
		Mode:    uint32(rawMode & sPerm),
		UID:     uid,
		GID:     gid,
	}, nil
}

// POSIX st_mode constants, exactly as `stat -c %f` prints st_mode in hex.
//
// S_IFMT selects a 4-bit FIELD holding one of the S_IF* VALUES below — it is
// not a set of independent flag bits, which is why kindFromRawMode uses masked
// EQUALITY. Testing `rawMode & S_IFLNK != 0` looks like a bit test but is not:
// S_IFLNK (0xA000) and S_IFREG (0x8000) share the 0x8000 bit, so a plain 0644
// regular file (st_mode 0x81a4) satisfies it. That is the bug this comment
// exists to prevent — it made connector.KindFile unreachable for every regular
// file, so Writer.Commit's returned Object and `movexa ls` both reported every
// pvc:// file as a symlink.
const (
	sIFMT  = 0xF000 // S_IFMT   0170000 — the file-type field's mask.
	sIFDIR = 0x4000 // S_IFDIR  0040000
	sIFREG = 0x8000 // S_IFREG  0100000
	sIFLNK = 0xA000 // S_IFLNK  0120000
	sPerm  = 0o777  // permission bits, matching connectors/docker's Mode.Perm().
)

// kindFromRawMode maps a raw st_mode to the connector contract's ObjectKind.
// Types the contract has no name for — FIFOs, sockets, character/block devices
// — fall through to KindFile, the same default objectFromHeader uses for tar
// typeflags it does not distinguish; none of them carry migratable content a
// tar-based connector could move anyway.
func kindFromRawMode(rawMode uint64) connector.ObjectKind {
	switch rawMode & sIFMT {
	case sIFDIR:
		return connector.KindDir
	case sIFLNK:
		return connector.KindSymlink
	case sIFREG:
		return connector.KindFile
	default:
		return connector.KindFile
	}
}

func (s *Session) NewReader(ctx context.Context, key string, _, _ int64) (io.ReadCloser, error) {
	full := s.fullPath(key)
	parent := path.Dir(full)
	base := path.Base(full)

	// The stream is torn down by tarEntryReader.Close (or by the error path
	// below): pr.Close wakes the blocked pw.Write and cancelStream releases the
	// executor and the SPDY connection, the same pairing Discover uses.
	streamCtx, cancelStream := context.WithCancel(ctx)
	pr, pw := io.Pipe()
	errCh := make(chan error, 1)

	go func() {
		cmd := []string{"tar", "cf", "-", "-C", parent, base}
		err := s.exec(streamCtx, cmd, nil, pw)
		if err != nil {
			_ = pw.CloseWithError(err)
		} else {
			_ = pw.Close()
		}
		errCh <- err
	}()

	tr := tar.NewReader(pr)
	if _, err := tr.Next(); err != nil {
		// Same reason Discover consults the exec's outcome on its EOF path: real
		// tar writes a complete end-of-archive marker even when it is about to
		// exit non-zero, so an immediate io.EOF here is what a MISSING key looks
		// like, and only the command's exit status and stderr can say so.
		if err == io.EOF {
			select {
			case execErr := <-errCh:
				if execErr != nil {
					err = execErr
				}
			case <-ctx.Done():
				err = ctx.Err()
			}
		}
		_ = pr.Close()
		cancelStream()
		if classifyExec(err) == classAbsent {
			return nil, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return nil, fmt.Errorf("pvc: read archive entry for %s: %w", key, err)
	}

	return &tarEntryReader{tr: tr, underlying: pr, cancel: cancelStream}, nil
}

type tarEntryReader struct {
	tr         *tar.Reader
	underlying io.Closer
	cancel     context.CancelFunc
}

func (r *tarEntryReader) Read(p []byte) (int, error) { return r.tr.Read(p) }

func (r *tarEntryReader) Close() error {
	err := r.underlying.Close()
	r.cancel()
	return err
}

func (s *Session) NewWriter(_ context.Context, key string, _, total int64, _ connector.Object) (connector.Writer, error) {
	tmp, err := os.CreateTemp("", "movexa-pvc-*")
	if err != nil {
		return nil, fmt.Errorf("pvc: create local scratch file for %s: %w", key, err)
	}
	return &Writer{session: s, key: key, tmp: tmp, total: total}, nil
}

func (s *Session) Mkdir(ctx context.Context, key string) error {
	full := s.fullPath(key)
	cmd := []string{"mkdir", "-p", full}
	if err := s.exec(ctx, cmd, nil, nil); err != nil {
		return fmt.Errorf("pvc: mkdir %s: %w", key, err)
	}
	return nil
}

type Writer struct {
	session *Session
	key     string
	tmp     *os.File
	total   int64
	pos     int64
}

func (w *Writer) Write(p []byte) (int, error) {
	n, err := w.tmp.Write(p)
	w.pos += int64(n)
	return n, err
}

func (w *Writer) Commit(ctx context.Context) (connector.Object, error) {
	defer w.cleanup()
	if _, err := w.tmp.Seek(0, io.SeekStart); err != nil {
		return connector.Object{}, fmt.Errorf("pvc: rewind scratch file: %w", err)
	}
	size := w.total
	if size <= 0 {
		size = w.pos
	}

	var tarBuf bytes.Buffer
	tw := tar.NewWriter(&tarBuf)
	if err := tw.WriteHeader(&tar.Header{Name: w.key, Mode: 0o644, Size: size}); err != nil {
		return connector.Object{}, fmt.Errorf("pvc: build archive header for %s: %w", w.key, err)
	}
	if _, err := io.Copy(tw, w.tmp); err != nil {
		return connector.Object{}, fmt.Errorf("pvc: build archive body for %s: %w", w.key, err)
	}
	if err := tw.Close(); err != nil {
		return connector.Object{}, fmt.Errorf("pvc: finalize archive for %s: %w", w.key, err)
	}

	// Stream tar archive into tar xf - -C /vol inside helper pod
	destDir := w.session.root
	cmd := []string{"tar", "xf", "-", "-C", destDir}
	if err := w.session.exec(ctx, cmd, &tarBuf, nil); err != nil {
		return connector.Object{}, fmt.Errorf("pvc: extract archive for %s: %w", w.key, err)
	}

	return w.session.Stat(ctx, w.key)
}

func (w *Writer) Abort(context.Context) error {
	w.cleanup()
	return nil
}

func (w *Writer) cleanup() {
	_ = w.tmp.Close()
	_ = os.Remove(w.tmp.Name())
}

func (s *Session) Delete(ctx context.Context, key string) error {
	full := s.fullPath(key)
	cmd := []string{"rm", "-rf", full}
	if err := s.exec(ctx, cmd, nil, nil); err != nil {
		return fmt.Errorf("pvc: delete %s: %w", key, err)
	}
	return nil
}

func objectFromHeader(hdr *tar.Header, key string) connector.Object {
	kind := connector.KindFile
	switch hdr.Typeflag {
	case tar.TypeDir:
		kind = connector.KindDir
	case tar.TypeSymlink:
		kind = connector.KindSymlink
	}
	return connector.Object{
		Key:     key,
		Kind:    kind,
		Size:    hdr.Size,
		ModTime: hdr.ModTime,
		Mode:    uint32(hdr.Mode),
		UID:     hdr.Uid,
		GID:     hdr.Gid,
	}
}
