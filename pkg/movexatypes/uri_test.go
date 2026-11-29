package movexatypes

import (
	"testing"
)

// The normalization rule decides where a job reads from and writes to, so the
// table below is the specification: every spelling an operator has ever typed,
// and what it means.
func TestNormalizeURI(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		// Already canonical passes through untouched -- NormalizeURI runs on the
		// read path too, so it must be idempotent.
		{"posix triple slash", "file:///srv/data", "file:///srv/data"},
		{"drive triple slash", "file:///C:/data", "file:///C:/data"},
		{"remote untouched", "s3://backups/nightly?path_style=true", "s3://backups/nightly?path_style=true"},
		{"sftp untouched", "sftp://nas.lan/volume1", "sftp://nas.lan/volume1"},
		{"empty", "", ""},

		// Bare paths get a scheme. These are the forms the CLI accepts.
		{"posix absolute bare", "/srv/data", "file:///srv/data"},
		{"drive bare", `C:\data`, `file:///C:\data`},
		{"drive bare forward slash", "C:/data", "file:///C:/data"},
		{"home relative", "~/exports", "file:///~/exports"},
		{"explicit relative", "./out", "file:///./out"},
		{"parent relative", "../out", "file:///../out"},

		// Under-scheme'd: the historical "file://" + path shape, which needs the
		// third slash inserted or net/url reads the first component as a host.
		{"scheme plus posix", "file:///srv/x", "file:///srv/x"},
		{"scheme plus drive backslash", `file://C:\data`, `file:///C:\data`},
		{"scheme plus drive forward", "file://C:/data", "file:///C:/data"},

		// A host-shaped first component is NOT rewritten into a path. Silently
		// resolving "file://backups/nightly" to a local directory would move data
		// somewhere the operator never named.
		{"host-shaped left alone", "file://backups/nightly", "file://backups/nightly"},

		// A relative path with no ./ prefix is refused rather than resolved
		// against an unstated working directory.
		{"bare relative left alone", "data/exports", "data/exports"},

		{"surrounding space trimmed", "  /srv/data  ", "file:///srv/data"},
		{"uppercase scheme", `FILE://C:\data`, `file:///C:\data`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := NormalizeURI(tc.in); got != tc.want {
				t.Errorf("NormalizeURI(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

// Idempotence is what makes it safe to normalize both when a spec is admitted
// and when a stored one is read back.
func TestNormalizeURIIdempotent(t *testing.T) {
	for _, in := range []string{"/srv/data", `C:\data`, `file://C:\data`, "file:///srv/x", "s3://b/k", "file://host/p", ""} {
		once := NormalizeURI(in)
		if twice := NormalizeURI(once); twice != once {
			t.Errorf("NormalizeURI not idempotent for %q: %q then %q", in, once, twice)
		}
	}
}

func TestEndpointSpecNormalizeURI(t *testing.T) {
	e := EndpointSpec{URI: `D:\share`}
	e.NormalizeURI()
	if e.URI != `file:///D:\share` {
		t.Errorf("URI = %q", e.URI)
	}
	if e.Secret != "" {
		t.Error("normalizing the URI must not disturb the secret reference")
	}
}

func TestIsLocalPath(t *testing.T) {
	yes := []string{"/a", "~/a", "~", "./a", "../a", `C:\a`, `c:/a`, `\\nas\share`, `\\nas\share\x`}
	no := []string{"", "a", "a/b", "s3://b/k", `C:a`, "nas\\share", "-x"}
	for _, s := range yes {
		if !isLocalPath(s) {
			t.Errorf("isLocalPath(%q) = false, want true", s)
		}
	}
	for _, s := range no {
		if isLocalPath(s) {
			t.Errorf("isLocalPath(%q) = true, want false", s)
		}
	}
}
