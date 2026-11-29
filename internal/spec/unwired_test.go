package spec

import (
	"strings"
	"testing"
)

// The point of these tests is not the error strings, it is that a job asking
// for an unimplemented option is REFUSED. Every case with wantErr == "" is a
// value the transfer path genuinely honours.
func TestUnwiredOptionsAreRefused(t *testing.T) {
	const head = "name: j\nsource: {uri: \"file:///src\"}\ndest: {uri: \"file:///dst\"}\n"
	for _, tc := range []struct {
		name    string
		yaml    string
		wantErr string // "" means accept
	}{
		{
			name:    "dedup true",
			yaml:    "options: {dedup: true}",
			wantErr: "options.dedup is not implemented",
		},
		{
			name:    "dedup false is the default and fine",
			yaml:    "options: {dedup: false}",
			wantErr: "",
		},
		{
			name:    "dedup with encryption names the conflict too",
			yaml:    "options: {dedup: true}\nencryption: {enabled: true, kek: \"env:K\"}",
			wantErr: "incompatible with encryption",
		},
		{
			name:    "compression gzip",
			yaml:    "options: {compression: gzip}",
			wantErr: "options.compression=\"gzip\" is not implemented",
		},
		{
			name:    "compression auto is not silently none",
			yaml:    "options: {compression: auto}",
			wantErr: "options.compression=\"auto\" is not implemented",
		},
		{
			name:    "compression none is fine",
			yaml:    "options: {compression: none}",
			wantErr: "",
		},
		{
			name:    "compression omitted is fine",
			yaml:    "options: {}",
			wantErr: "",
		},
		{
			name:    "atomic",
			yaml:    "options: {atomic: true}",
			wantErr: "options.atomic is not implemented",
		},
		{
			name:    "all three at once reports all three",
			yaml:    "options: {dedup: true, compression: zstd, atomic: true}",
			wantErr: "", // checked per-fragment below instead
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := Decode([]byte(head + tc.yaml))
			if tc.wantErr == "" && tc.name != "all three at once reports all three" {
				if err != nil {
					t.Fatalf("Decode: %v", err)
				}
				return
			}
			if tc.name == "all three at once reports all three" {
				if err == nil {
					t.Fatal("expected refusal")
				}
				for _, frag := range []string{"options.dedup", "options.compression", "options.atomic"} {
					if !strings.Contains(err.Error(), frag) {
						t.Errorf("error missing %q; got: %v", frag, err)
					}
				}
				return
			}
			if err == nil {
				t.Fatalf("expected error containing %q, got nil (spec accepted: %+v)", tc.wantErr, s)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("error %q does not contain %q", err.Error(), tc.wantErr)
			}
		})
	}
}

// HCL goes through the same validate() as YAML — a user must not be able to
// enable a lying option by choosing a different file format.
func TestUnwiredOptionsRefusedInHCLToo(t *testing.T) {
	const head = "name = \"j\"\nsource {\n  uri = \"file:///src\"\n}\ndest {\n  uri = \"file:///dst\"\n}\n"
	for _, body := range []struct {
		hcl  string
		want string
	}{
		{"options {\n  dedup = true\n}\n", "options.dedup"},
		{"options {\n  compression = \"zstd\"\n}\n", "options.compression"},
		{"options {\n  atomic = true\n}\n", "options.atomic"},
	} {
		_, err := DecodeHCL([]byte(head + body.hcl))
		if err == nil {
			t.Fatalf("HCL %q accepted, want refusal mentioning %q", body.hcl, body.want)
		}
		if !strings.Contains(err.Error(), body.want) {
			t.Errorf("HCL error %q missing %q", err, body.want)
		}
	}
}
