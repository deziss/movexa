package connector

import (
	"context"
	"testing"
)

func TestParseURI(t *testing.T) {
	cases := []struct {
		name       string
		uri        string
		wantScheme string
		wantHost   string
		wantPath   string
		wantParams map[string]string
		wantErr    bool
	}{
		{
			name:       "local file triple slash",
			uri:        "file:///tmp/seed/big.bin",
			wantScheme: "file",
			wantHost:   "",
			wantPath:   "/tmp/seed/big.bin",
		},
		{
			name:       "sftp with user and port",
			uri:        "sftp://backup@nas.lan:22/volume1/photos",
			wantScheme: "sftp",
			wantHost:   "backup@nas.lan:22",
			wantPath:   "/volume1/photos",
		},
		{
			name:       "sftp without user",
			uri:        "sftp://nas.lan:22/volume1/photos",
			wantScheme: "sftp",
			wantHost:   "nas.lan:22",
			wantPath:   "/volume1/photos",
		},
		{
			name:       "s3 with query params",
			uri:        "s3://backups/photos?endpoint=http://minio:9000&path_style=true&region=us-east-1",
			wantScheme: "s3",
			wantHost:   "backups",
			wantPath:   "photos",
			wantParams: map[string]string{"endpoint": "http://minio:9000", "path_style": "true", "region": "us-east-1"},
		},
		{
			name:    "no scheme is an error",
			uri:     "/just/a/path",
			wantErr: true,
		},
		{
			name:    "file with a host is an error",
			uri:     "file://somehost/tmp/x",
			wantErr: true,
		},
		{
			name:    "sftp with an embedded password is an error",
			uri:     "sftp://backup:hunter2@nas.lan:22/path",
			wantErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ep, err := ParseURI(tc.uri)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("ParseURI(%q): expected error, got none (ep=%+v)", tc.uri, ep)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseURI(%q): unexpected error: %v", tc.uri, err)
			}
			if ep.Scheme != tc.wantScheme {
				t.Errorf("Scheme = %q, want %q", ep.Scheme, tc.wantScheme)
			}
			if ep.Host != tc.wantHost {
				t.Errorf("Host = %q, want %q", ep.Host, tc.wantHost)
			}
			if ep.Path != tc.wantPath {
				t.Errorf("Path = %q, want %q", ep.Path, tc.wantPath)
			}
			for k, want := range tc.wantParams {
				if got := ep.Params[k]; got != want {
					t.Errorf("Params[%q] = %q, want %q", k, got, want)
				}
			}
		})
	}
}

func TestEndpointStringNeverLeaksSecret(t *testing.T) {
	ep := Endpoint{Scheme: "s3", Host: "backups", Path: "photos", Secret: "env:SUPER_SECRET_VALUE_MARKER"}
	if got := ep.String(); got != "s3://backups/photos" {
		t.Fatalf("String() = %q, want %q", got, "s3://backups/photos")
	}
}

func TestRegisterAndLookup(t *testing.T) {
	// Isolated scheme name so this test doesn't collide with real connectors
	// registered by other packages under test in the same binary.
	const scheme = "test-registry-scheme"
	fc := &fakeConnector{scheme: scheme}
	Register(fc)

	got, ok := Lookup(scheme)
	if !ok {
		t.Fatalf("Lookup(%q): not found after Register", scheme)
	}
	if got != Connector(fc) {
		t.Fatalf("Lookup(%q) returned a different connector than was registered", scheme)
	}

	found := false
	for _, s := range Schemes() {
		if s == scheme {
			found = true
		}
	}
	if !found {
		t.Fatalf("Schemes() did not include %q", scheme)
	}
}

func TestRegisterDuplicatePanics(t *testing.T) {
	const scheme = "test-dup-scheme"
	Register(&fakeConnector{scheme: scheme})
	defer func() {
		if recover() == nil {
			t.Fatal("expected Register to panic on duplicate scheme")
		}
	}()
	Register(&fakeConnector{scheme: scheme})
}

// fakeConnector is a minimal Connector for registry tests only — it doesn't
// need to actually open a session.
type fakeConnector struct{ scheme string }

func (f *fakeConnector) Scheme() Scheme { return f.scheme }
func (f *fakeConnector) Open(_ context.Context, _ Endpoint) (Session, error) {
	return nil, ErrNotSupported
}
func (f *fakeConnector) Capabilities() Caps { return Caps{} }
