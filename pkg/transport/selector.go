package transport

import "github.com/deziss/movexa/pkg/connector"

// Profile describes one planned transfer well enough for Transport.Fit (and
// internal/selector.Select's overlay scoring) to pick a transport. It is
// deliberately built from primitives already available at Plan time rather
// than depending on pkg/movexatypes, so pkg/transport's only dependency
// stays pkg/connector.
type Profile struct {
	SameBackend bool // source and destination are the same connector scheme + comparable enough for a server-side copy.
	Src, Dst    connector.Caps
	Continuous  bool // the job's sync mode is "continuous" (live/ongoing), not a one-shot/mirror/incremental run.
	// Encrypt is true when the job requires client-side encryption
	// (JobSpec.EncryptionEnabled). It is a plain bool rather than an
	// encryption spec because this package may not import internal/crypto (see
	// docs/ARCHITECTURE.md's ownership rules) and because a transport selector
	// only needs the one bit: whether Movexa must be in the byte path.
	//
	// It matters because transports that move bytes WITHOUT reading them
	// (servercopy, and rsync if pinned) have nothing to encrypt -- they would
	// deliver plaintext to a destination the operator asked to hold ciphertext.
	// internal/engine/plan.go refuses such a pin; this field is what stops the
	// AUTOMATIC choice from being wrong, which would otherwise be silent.
	Encrypt bool
	Net     NetworkProfile
	Files   FileProfile
}

// NetClass is a coarse network-distance classification.
type NetClass int

const (
	NetLAN NetClass = iota
	NetWAN
)

// NetworkProfile describes the path between source and destination.
type NetworkProfile struct {
	Class        NetClass
	NATBoth      bool  // both endpoints are behind NAT (favors a relay/PAKE transport like croc).
	BandwidthBps int64 // 0 = unknown.
	LatencyMs    int   // 0 = unknown.
}

// FileProfile summarizes what's being moved, computed during Plan.
type FileProfile struct {
	Count        int64
	TotalBytes   int64
	LargestBytes int64
	MedianBytes  int64
	Compressible bool // heuristic (e.g. by extension/content-type), used to prefer a compressing transport.
}

// Decision is a scored transport pick with its human-readable reason,
// exactly what `movexa plan --explain` prints and what gets persisted to
// runs.decision. internal/selector.Select produces this; pkg/transport only
// defines the shape so both internal/selector and internal/engine can share
// it without a dependency on internal/selector itself.
type Decision struct {
	Transport string
	Score     int
	Reason    string
}
