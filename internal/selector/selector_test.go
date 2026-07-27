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
	registerOnce("rsync")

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
	if first.Transport != "rsync" {
		t.Fatalf("Decision.Transport = %q, want rsync for POSIX-both-ends-on-LAN", first.Transport)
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
