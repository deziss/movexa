// Package selector picks a transport for a planned transfer: a
// deterministic, scored rule table — not a black box. Every decision is
// returned as a transport.Decision, which the engine persists on
// runs.decision and `movexa plan --explain` prints verbatim. See
// docs/ENGINE.md's "The transport selector" section.
package selector

import (
	"sort"

	"github.com/deziss/movexa/pkg/transport"
)

type candidate struct {
	t      transport.Transport
	score  int
	reason string
}

// Select scores every transport whose precondition matches p and returns the
// highest scorer. Ties break by table order (the loop below adds candidates
// in a fixed sequence and uses a stable sort), so the result is reproducible
// for identical input — a requirement for `movexa plan` to be a meaningful
// dry-run.
//
// Only transports actually registered (see internal/connreg) are ever
// returned: a rule whose named transport isn't compiled in (e.g. "syncthing"
// in Phase 1 — see docs/DEFERRED.md) is silently skipped by add(), not an
// error. "stream" is the floor and must always be registered; Select falls
// back to it if literally nothing else matches your Movexa build.
func Select(p transport.Profile) (transport.Transport, transport.Decision) {
	var cands []candidate
	add := func(name string, score int, reason string) {
		if t := transport.Get(name); t != nil {
			cands = append(cands, candidate{t, score, reason})
		}
	}

	if p.SameBackend && p.Src.ServerCopy && p.Dst.ServerCopy && !p.Encrypt {
		// Generic on purpose (not S3-specific): this is what covers a
		// same-bucket/same-account s3://->s3:// copy once the s3 connector
		// reports ServerCopy:true, exactly the same way it already covers a
		// same-filesystem local->local copy. Finer-grained same-bucket/
		// same-account detection isn't representable at this layer (Profile
		// carries Caps, not endpoint identity) — connectors/s3's CanCopyFrom/
		// CopyFrom is the actual safety net; an incompatible cross-account
		// CopyObject call just fails there and surfaces as a normal transfer
		// error, same as connectors/local's cross-device reflink fallback.
		//
		// The !p.Encrypt guard is load-bearing for correctness, not preference:
		// servercopy never brings bytes through Movexa, so there is no point at
		// which a data key could be applied, and picking it for an encrypting job
		// would put readable plaintext on an encrypted destination. Falling through
		// to "stream" (or "multipart") is exactly right -- those pump
		// task.Src.NewReader, which is where the ciphertext view attaches.
		add("servercopy", 100, "same backend, both sides support server-side copy — no bytes traverse Movexa")
	}
	if p.Dst.Multipart && p.Files.LargestBytes > 5<<20 {
		// 5MiB matches internal/engine/plan.go's multipartThreshold (S3's own
		// multipart minimum part size) and transports/multipart's own
		// fitThreshold — keep these three in sync. Deliberately NOT 256MiB or
		// some other "only huge files" cutoff: S3 has no connector.
		// PartialReader, so "multipart" is the ONLY transport that gives an
		// S3 destination genuine crash-resumability (via
		// connector.MultipartResumer.ListParts — see
		// docs/adr/0002-dest-as-source-of-truth-resume.md). Gating this on a
		// much larger threshold would silently leave every S3 upload between
		// 5MiB and that cutoff with no resume path at all, restarting fully
		// from scratch (through "stream") on any crash.
		add("multipart", 85, "large object and destination supports multipart — per-part checkpoint/resume")
	}
	if p.Continuous {
		add("syncthing", 80, "continuous sync mode — live/ongoing sync transport")
	}
	if p.Net.Class == transport.NetWAN && p.Net.NATBoth {
		add("croc", 75, "WAN transfer with both endpoints behind NAT — PAKE end-to-end relay")
	}
	// "rsync" is deliberately NEVER auto-added here, even though it's
	// registered (transports/rsync) and PreservePerms+NetLAN is exactly the
	// condition under which it would help. Whether a given sftp endpoint can
	// actually use it depends on a per-SESSION runtime fact this scorer has
	// no way to see: real rsync-over-ssh needs key-based auth (see
	// connector.RsyncTarget's doc comment — there's no clean non-interactive
	// path for password auth), which isn't known until the endpoint is
	// actually opened, long after Plan has already locked in a transport
	// choice from nothing but Caps. Auto-picking "rsync" here would silently
	// hard-fail every perfectly-fine password-authenticated sftp job the
	// moment Transfer discovers the mismatch, with no fallback to "stream" —
	// Select commits to exactly one transport per run. rsync is reachable
	// today only via an explicit `transport: rsync` job-spec pin, which is
	// the operator asserting they know their endpoint qualifies.
	add("stream", 10, "generic ranged reader/writer pump — always correct, the floor transport")

	if len(cands) == 0 {
		return nil, transport.Decision{Reason: "no transport registered at all — is internal/connreg imported?"}
	}
	sort.SliceStable(cands, func(i, j int) bool { return cands[i].score > cands[j].score })
	best := cands[0]
	return best.t, transport.Decision{Transport: best.t.Name(), Score: best.score, Reason: best.reason}
}
