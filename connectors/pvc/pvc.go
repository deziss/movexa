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
package pvc

import (
	"archive/tar"
	"bytes"
	"context"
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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/remotecommand"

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

func (s *Session) execStream(ctx context.Context, cmd []string, stdin io.Reader, stdout, stderr io.Writer) error {
	req := s.clientset.CoreV1().RESTClient().Post().
		Resource("pods").
		Name(s.podName).
		Namespace(s.namespace).
		SubResource("exec")

	option := &corev1.PodExecOptions{
		Container: s.containerName,
		Command:   cmd,
		Stdin:     stdin != nil,
		Stdout:    stdout != nil,
		Stderr:    stderr != nil,
		TTY:       false,
	}

	req.VersionedParams(option, scheme.ParameterCodec)

	exec, err := remotecommand.NewSPDYExecutor(s.restConfig, "POST", req.URL())
	if err != nil {
		return fmt.Errorf("pvc: build executor: %w", err)
	}

	return exec.StreamWithContext(ctx, remotecommand.StreamOptions{
		Stdin:  stdin,
		Stdout: stdout,
		Stderr: stderr,
	})
}

func (s *Session) Discover(ctx context.Context, opts connector.DiscoverOpts) iter.Seq2[connector.Object, error] {
	return func(yield func(connector.Object, error) bool) {
		start := s.root
		if opts.Prefix != "" {
			start = s.fullPath(opts.Prefix)
		}

		pr, pw := io.Pipe()

		go func() {
			var errBuf bytes.Buffer
			// tar cf - -C parent basename
			parent := path.Dir(start)
			base := path.Base(start)
			cmd := []string{"tar", "cf", "-", "-C", parent, base}
			err := s.execStream(ctx, cmd, nil, pw, &errBuf)
			if err != nil {
				_ = pw.CloseWithError(fmt.Errorf("pvc exec tar %v: %w (stderr: %s)", cmd, err, errBuf.String()))
			} else {
				_ = pw.Close()
			}
		}()

		parent := path.Dir(start)
		tr := tar.NewReader(pr)
		for {
			hdr, err := tr.Next()
			if err == io.EOF {
				return
			}
			if err != nil {
				if isNotFoundErr(err) {
					return
				}
				yield(connector.Object{}, fmt.Errorf("pvc: read tar archive: %w", err))
				return
			}

			absPath := path.Join(parent, hdr.Name)
			key := strings.TrimPrefix(absPath, s.root+"/")
			if key == "" || key == s.root {
				continue
			}

			if !yield(objectFromHeader(hdr, key), nil) {
				return
			}
		}
	}
}

func (s *Session) Stat(ctx context.Context, key string) (connector.Object, error) {
	full := s.fullPath(key)
	var stdout, stderr bytes.Buffer
	// Format: %s (size), %Y (mtime), %f (raw mode hex), %u (uid), %g (gid)
	cmd := []string{"stat", "-c", "%s %Y %f %u %g", full}
	err := s.execStream(ctx, cmd, nil, &stdout, &stderr)
	if err != nil {
		if strings.Contains(stderr.String(), "No such file") || strings.Contains(err.Error(), "command terminated with exit code 1") {
			return connector.Object{}, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return connector.Object{}, fmt.Errorf("pvc: stat %s: %w", key, err)
	}

	fields := strings.Fields(strings.TrimSpace(stdout.String()))
	if len(fields) < 5 {
		return connector.Object{}, fmt.Errorf("pvc: invalid stat output for %s: %s", key, stdout.String())
	}

	size, _ := strconv.ParseInt(fields[0], 10, 64)
	mtimeSec, _ := strconv.ParseInt(fields[1], 10, 64)
	rawModeHex, _ := strconv.ParseUint(fields[2], 16, 32)
	uid, _ := strconv.Atoi(fields[3])
	gid, _ := strconv.Atoi(fields[4])

	kind := connector.KindFile
	// S_IFDIR is 0040000 in octal -> 0x4000
	if rawModeHex&0x4000 != 0 {
		kind = connector.KindDir
	} else if rawModeHex&0xA000 != 0 { // S_IFLNK is 0120000 -> 0xA000
		kind = connector.KindSymlink
	}

	return connector.Object{
		Key:     key,
		Kind:    kind,
		Size:    size,
		ModTime: time.Unix(mtimeSec, 0),
		Mode:    uint32(rawModeHex & 0777),
		UID:     uid,
		GID:     gid,
	}, nil
}

func (s *Session) NewReader(ctx context.Context, key string, _, _ int64) (io.ReadCloser, error) {
	full := s.fullPath(key)
	parent := path.Dir(full)
	base := path.Base(full)

	pr, pw := io.Pipe()

	go func() {
		var errBuf bytes.Buffer
		cmd := []string{"tar", "cf", "-", "-C", parent, base}
		err := s.execStream(ctx, cmd, nil, pw, &errBuf)
		if err != nil {
			_ = pw.CloseWithError(fmt.Errorf("pvc exec tar reader %s: %w (stderr: %s)", key, err, errBuf.String()))
		} else {
			_ = pw.Close()
		}
	}()

	tr := tar.NewReader(pr)
	if _, err := tr.Next(); err != nil {
		_ = pr.Close()
		return nil, fmt.Errorf("pvc: read archive entry for %s: %w", key, err)
	}

	return &tarEntryReader{tr: tr, underlying: pr}, nil
}

type tarEntryReader struct {
	tr         *tar.Reader
	underlying io.Closer
}

func (r *tarEntryReader) Read(p []byte) (int, error) { return r.tr.Read(p) }
func (r *tarEntryReader) Close() error               { return r.underlying.Close() }

func (s *Session) NewWriter(_ context.Context, key string, _, total int64, _ connector.Object) (connector.Writer, error) {
	tmp, err := os.CreateTemp("", "movexa-pvc-*")
	if err != nil {
		return nil, fmt.Errorf("pvc: create local scratch file for %s: %w", key, err)
	}
	return &Writer{session: s, key: key, tmp: tmp, total: total}, nil
}

func (s *Session) Mkdir(ctx context.Context, key string) error {
	full := s.fullPath(key)
	var stderr bytes.Buffer
	cmd := []string{"mkdir", "-p", full}
	if err := s.execStream(ctx, cmd, nil, nil, &stderr); err != nil {
		return fmt.Errorf("pvc: mkdir %s: %w (stderr: %s)", key, err, stderr.String())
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
	var stderr bytes.Buffer
	cmd := []string{"tar", "xf", "-", "-C", destDir}
	if err := w.session.execStream(ctx, cmd, &tarBuf, nil, &stderr); err != nil {
		return connector.Object{}, fmt.Errorf("pvc: extract archive for %s: %w (stderr: %s)", w.key, err, stderr.String())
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
	var stderr bytes.Buffer
	cmd := []string{"rm", "-rf", full}
	if err := s.execStream(ctx, cmd, nil, nil, &stderr); err != nil {
		return fmt.Errorf("pvc: delete %s: %w (stderr: %s)", key, err, stderr.String())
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

func isNotFoundErr(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "No such file") || strings.Contains(msg, "not found")
}
