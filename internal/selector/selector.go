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

	if p.SameBackend && p.Src.ServerCopy && p.Dst.ServerCopy {
		add("servercopy", 100, "same backend, both sides support server-side copy — no bytes traverse Movexa")
	}
	if p.Dst.Multipart && p.Files.LargestBytes > 256<<20 {
		add("multipart", 85, "large object and destination supports multipart — per-part checkpoint/resume")
	}
	if p.Continuous {
		add("syncthing", 80, "continuous sync mode — live/ongoing sync transport")
	}
	if p.Net.Class == transport.NetWAN && p.Net.NATBoth {
		add("croc", 75, "WAN transfer with both endpoints behind NAT — PAKE end-to-end relay")
	}
	if p.Src.PreservePerms && p.Dst.PreservePerms && p.Net.Class == transport.NetLAN {
		add("rsync", 60, "both endpoints are POSIX filesystems on a LAN — delta transfer + permission preservation")
	}
	add("stream", 10, "generic ranged reader/writer pump — always correct, the floor transport")

	if len(cands) == 0 {
		return nil, transport.Decision{Reason: "no transport registered at all — is internal/connreg imported?"}
	}
	sort.SliceStable(cands, func(i, j int) bool { return cands[i].score > cands[j].score })
	best := cands[0]
	return best.t, transport.Decision{Transport: best.t.Name(), Score: best.score, Reason: best.reason}
}
