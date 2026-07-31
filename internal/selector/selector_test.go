package selector_test

import (
	"context"
	"testing"

	"github.com/deziss/movexa/internal/selector"
	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/transport"
)

type fakeTransport struct{ name string }

func (f *fakeTransport) Name() string              { return f.name }
func (f *fakeTransport) Fit(transport.Profile) int { return 1 }
func (f *fakeTransport) Transfer(context.Context, transport.Task, transport.CheckpointSink, chan<- transport.Progress) (transport.Result, error) {
	return transport.Result{}, nil
}

func registerOnce(name string) {
	if transport.Get(name) == nil {
		transport.Register(&fakeTransport{name: name})
	}
}

func TestSelectFallsBackToStreamWhenNoSpecificRuleMatches(t *testing.T) {
	registerOnce("stream")

	_, dec := selector.Select(transport.Profile{})
	if dec.Transport != "stream" {
		t.Fatalf("Decision.Transport = %q, want stream (the floor) for an empty Profile", dec.Transport)
	}
}

func TestSelectPrefersServerCopyOverStream(t *testing.T) {
	registerOnce("stream")
	registerOnce("servercopy")

	_, dec := selector.Select(transport.Profile{
		SameBackend: true,
		Src:         connector.Caps{ServerCopy: true},
		Dst:         connector.Caps{ServerCopy: true},
	})
	if dec.Transport != "servercopy" {
		t.Fatalf("Decision.Transport = %q, want servercopy when both sides support it", dec.Transport)
	}
	if dec.Score != 100 {
		t.Fatalf("Decision.Score = %d, want 100", dec.Score)
	}
}

func TestSelectDoesNotPickServerCopyWhenOnlyOneSideSupportsIt(t *testing.T) {
	registerOnce("stream")
	registerOnce("servercopy")

	_, dec := selector.Select(transport.Profile{
		SameBackend: true,
		Src:         connector.Caps{ServerCopy: true},
		Dst:         connector.Caps{ServerCopy: false},
	})
	if dec.Transport != "stream" {
		t.Fatalf("Decision.Transport = %q, want stream when the destination can't server-copy", dec.Transport)
	}
}

func TestSelectIsDeterministicAcrossRepeatedCalls(t *testing.T) {
	registerOnce("stream")

	p := transport.Profile{
		Src: connector.Caps{PreservePerms: true},
		Dst: connector.Caps{PreservePerms: true},
		Net: transport.NetworkProfile{Class: transport.NetLAN},
	}
	_, first := selector.Select(p)
	for i := 0; i < 20; i++ {
		_, again := selector.Select(p)
		if again.Transport != first.Transport || again.Score != first.Score {
			t.Fatalf("Select(%+v) is not deterministic: got %+v then %+v", p, first, again)
		}
	}
	if first.Transport != "stream" {
		t.Fatalf("Decision.Transport = %q, want stream", first.Transport)
	}
}

// TestSelectNeverAutoPicksRsyncEvenWhenRegistered locks in the safety fix:
// rsync's real viability depends on a per-session runtime fact (key-based
// ssh auth — see connector.RsyncTarget's doc comment) that the static
// Profile/Caps model this scorer runs on can't see, so auto-selecting it for
// every POSIX-both-ends-on-LAN profile would silently hard-fail any
// password-authenticated sftp job. rsync is reachable only via an explicit
// `transport: rsync` job-spec pin (see internal/engine/plan.go's
// pickTransport, which bypasses this scorer entirely for a pinned name).
func TestSelectNeverAutoPicksRsyncEvenWhenRegistered(t *testing.T) {
	registerOnce("stream")
	registerOnce("rsync")

	_, dec := selector.Select(transport.Profile{
		Src: connector.Caps{PreservePerms: true},
		Dst: connector.Caps{PreservePerms: true},
		Net: transport.NetworkProfile{Class: transport.NetLAN},
	})
	if dec.Transport == "rsync" {
		t.Fatal("Select auto-picked rsync for a POSIX-both-ends-on-LAN profile — this must only ever happen via an explicit job-spec pin")
	}
}

func TestSelectPrefersMultipartOverStreamAboveFiveMiBThreshold(t *testing.T) {
	registerOnce("stream")
	registerOnce("multipart")

	_, dec := selector.Select(transport.Profile{
		Dst:   connector.Caps{Multipart: true},
		Files: transport.FileProfile{LargestBytes: 6 << 20}, // just above the 5MiB threshold.
	})
	if dec.Transport != "multipart" {
		t.Fatalf("Decision.Transport = %q, want multipart for a 6MiB largest file against a multipart-capable destination", dec.Transport)
	}
	if dec.Score != 85 {
		t.Fatalf("Decision.Score = %d, want 85", dec.Score)
	}
}

// TestSelectMultipartThresholdMatchesEnginePlanThreshold guards the
// regression this rule exists to prevent: the threshold here must stay at
// 5MiB (internal/engine/plan.go's multipartThreshold, S3's own multipart
// minimum part size), not some much larger cutoff. S3 has no
// connector.PartialReader, so "multipart" is the only transport that gives
// an S3 destination real crash-resumability (via connector.MultipartResumer.
// ListParts) — gating it behind a large threshold would silently leave
// mid-sized S3 uploads with no resume path at all.
func TestSelectMultipartThresholdMatchesEnginePlanThreshold(t *testing.T) {
	registerOnce("stream")
	registerOnce("multipart")

	_, dec := selector.Select(transport.Profile{
		Dst:   connector.Caps{Multipart: true},
		Files: transport.FileProfile{LargestBytes: 50 << 20}, // well above 5MiB, well below the old 256MiB cutoff.
	})
	if dec.Transport != "multipart" {
		t.Fatalf("Decision.Transport = %q, want multipart for a 50MiB largest file — the threshold must be 5MiB, not 256MiB", dec.Transport)
	}
}

func TestSelectDoesNotPickMultipartBelowThreshold(t *testing.T) {
	registerOnce("stream")
	registerOnce("multipart")

	_, dec := selector.Select(transport.Profile{
		Dst:   connector.Caps{Multipart: true},
		Files: transport.FileProfile{LargestBytes: 1 << 20}, // 1MiB, below the 5MiB threshold.
	})
	if dec.Transport != "stream" {
		t.Fatalf("Decision.Transport = %q, want stream for a 1MiB largest file (below the multipart threshold)", dec.Transport)
	}
}

func TestSelectUnregisteredTransportRuleIsSkipped(t *testing.T) {
	registerOnce("stream")
	// "syncthing" is never registered in Phase 1 (see docs/DEFERRED.md) —
	// Continuous:true must not panic or select a nil Transport, it should
	// just fall through to the next matching rule.
	tr, dec := selector.Select(transport.Profile{Continuous: true})
	if tr == nil {
		t.Fatal("Select returned a nil Transport when the top-scoring rule's transport isn't registered")
	}
	if dec.Transport != "stream" {
		t.Fatalf("Decision.Transport = %q, want stream (syncthing rule should be skipped, not selected)", dec.Transport)
	}
}
