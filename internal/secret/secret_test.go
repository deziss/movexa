package secret

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// canary is the shape every redaction test uses: a value that is present,
// distinctive, and must never appear in an error string.
const canary = "CANARY-s3cr3t-DO-NOT-LEAK"

func TestResolveEnv(t *testing.T) {
	tests := []struct {
		name    string
		ref     string
		setEnv  map[string]string
		want    string
		wantErr error
	}{
		{
			name:   "resolved",
			ref:    "env:MOVEXA_TEST_A",
			setEnv: map[string]string{"MOVEXA_TEST_A": canary},
			want:   canary,
		},
		{
			name:    "unset var",
			ref:     "env:MOVEXA_TEST_DEFINITELY_UNSET",
			wantErr: ErrUnresolved,
		},
		{
			name:    "set but empty is treated as unset",
			ref:     "env:MOVEXA_TEST_EMPTY",
			setEnv:  map[string]string{"MOVEXA_TEST_EMPTY": ""},
			wantErr: ErrUnresolved,
		},
		{
			name:    "no variable named",
			ref:     "env:",
			wantErr: ErrMalformed,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for k, v := range tt.setEnv {
				t.Setenv(k, v)
			}
			got, err := NewResolver().Resolve(context.Background(), tt.ref)
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("Resolve(%q) err = %v, want %v", tt.ref, err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Resolve(%q) = %v", tt.ref, err)
			}
			if got != tt.want {
				t.Fatalf("Resolve(%q) = %q, want %q", tt.ref, got, tt.want)
			}
		})
	}
}

// TestEnvCacheIsPerResolver pins the documented lifetime of the env cache: a
// long-lived process holding one Resolver stops observing environment changes,
// so connectors must build one per Open.
func TestEnvCacheIsPerResolver(t *testing.T) {
	const key = "MOVEXA_TEST_CACHE"
	t.Setenv(key, "first")

	r := NewResolver()
	if v, err := r.Resolve(context.Background(), "env:"+key); err != nil || v != "first" {
		t.Fatalf("first resolve = (%q, %v)", v, err)
	}

	t.Setenv(key, "second")
	if v, _ := r.Resolve(context.Background(), "env:"+key); v != "first" {
		t.Fatalf("cached resolver saw %q, want the cached %q", v, "first")
	}
	if v, err := NewResolver().Resolve(context.Background(), "env:"+key); err != nil || v != "second" {
		t.Fatalf("fresh resolver = (%q, %v), want %q", v, err, "second")
	}
}

func TestResolveFile(t *testing.T) {
	write := func(t *testing.T, name, content string) string {
		t.Helper()
		p := filepath.Join(t.TempDir(), name)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	toRef := func(p string) string { return SchemeFile + filepath.ToSlash(p) }

	tests := []struct {
		name    string
		ref     func(t *testing.T) string
		want    string
		wantErr error
	}{
		{
			name: "trailing LF trimmed",
			ref: func(t *testing.T) string {
				return toRef(write(t, "lf", canary+"\n"))
			},
			want: canary,
		},
		{
			name: "trailing CRLF trimmed",
			ref: func(t *testing.T) string {
				return toRef(write(t, "crlf", canary+"\r\n"))
			},
			want: canary,
		},
		{
			// A value with intentional padding must survive verbatim: trimming it
			// would turn a working credential into a baffling auth failure.
			name: "surrounding spaces preserved",
			ref: func(t *testing.T) string {
				return toRef(write(t, "pad", " "+canary+" "))
			},
			want: " " + canary + " ",
		},
		{
			// Only ONE newline goes away; a genuinely multi-line secret keeps its
			// interior and any but its last terminator.
			name: "only one trailing newline trimmed",
			ref: func(t *testing.T) string {
				return toRef(write(t, "multi", "a\nb\n\n"))
			},
			want: "a\nb\n",
		},
		{
			name:    "empty file",
			ref:     func(t *testing.T) string { return toRef(write(t, "empty", "")) },
			wantErr: ErrUnresolved,
		},
		{
			name:    "newline-only file resolves to empty",
			ref:     func(t *testing.T) string { return toRef(write(t, "nl", "\n")) },
			wantErr: ErrUnresolved,
		},
		{
			name:    "missing file",
			ref:     func(t *testing.T) string { return toRef(filepath.Join(t.TempDir(), "nope")) },
			wantErr: ErrUnresolved,
		},
		{
			name:    "no path named",
			ref:     func(*testing.T) string { return SchemeFile },
			wantErr: ErrMalformed,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := NewResolver().Resolve(context.Background(), tt.ref(t))
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("err = %v, want %v", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Resolve = %v", err)
			}
			if got != tt.want {
				t.Fatalf("Resolve = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestResolveFileAcceptsNativeSeparators pins that a reference written for a
// Linux deployment still works when replayed on Windows (and vice versa) —
// file: names a filesystem path, not a URL.
func TestResolveFileAcceptsNativeSeparators(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "tok")
	if err := os.WriteFile(p, []byte(canary), 0o600); err != nil {
		t.Fatal(err)
	}
	native := SchemeFile + filepath.ToSlash(p)
	if filepath.Separator == '\\' {
		native = SchemeFile + p // backslashes, i.e. what a Windows user writes
	}
	got, err := NewResolver().Resolve(context.Background(), native)
	if err != nil {
		t.Fatalf("Resolve(%q) = %v", native, err)
	}
	if got != canary {
		t.Fatalf("Resolve(%q) = %q", native, got)
	}
}

func TestResolveRefusesLiterals(t *testing.T) {
	tests := []struct {
		name    string
		ref     string
		wantErr error
	}{
		{"explicit literal scheme", SchemeLiteral + canary, ErrLiteral},
		{"bare password", canary, ErrLiteral},
		// A password containing a colon is genuinely ambiguous, so it is refused
		// under the less-precise of the two messages. Both refuse it, and neither
		// can leak it — see schemeOf's comment.
		{"bare password containing a colon", "pass:" + canary, ErrUnsupportedScheme},
		{"empty", "", ErrMalformed},
		{"unknown scheme", "kms:alias/movexa", ErrUnsupportedScheme},
		{"scheme-ish but spaced out", "not a scheme: really", ErrLiteral},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewResolver().Resolve(context.Background(), tt.ref)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Resolve(%q) err = %v, want %v", tt.ref, err, tt.wantErr)
			}
		})
	}
}

// TestErrorsNeverCarryTheValue is the redaction guarantee from the package doc
// comment, asserted the only way it can be asserted: by failing resolution in
// front of values that are present and distinctive, then checking the message.
func TestErrorsNeverCarryTheValue(t *testing.T) {
	dir := t.TempDir()
	secretFile := filepath.Join(dir, "mounted")
	if err := os.WriteFile(secretFile, []byte(canary+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	emptyFile := filepath.Join(dir, "empty")
	if err := os.WriteFile(emptyFile, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	// A Vault server that answers with the secret in its body, so a
	// sloppily-written error path that echoed the response would be caught.
	srv := vaultServer(t, vaultHandlers{
		okBody: `{"data":{"data":{"key":"` + canary + `"}}}`,
		// Wrong key: the body still contains the value, so leaking the body is
		// caught even on the missing-key path.
		notFoundKey: true,
	})

	cases := []struct {
		name string
		ref  string
		opts []Option
	}{
		{"refused literal", SchemeLiteral + canary, nil},
		{"bare literal", canary, nil},
		{"unset env var", "env:MOVEXA_TEST_UNSET_WITH_CANARY", nil},
		{"empty mounted file", SchemeFile + filepath.ToSlash(emptyFile), nil},
		{"vault missing key", "v" + "ault:kv/movexa#absent", []Option{WithVaultAddr(srv.URL), WithVaultToken("t")}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewResolver(tc.opts...).Resolve(context.Background(), tc.ref)
			if err == nil {
				t.Fatalf("Resolve(%q) unexpectedly succeeded", tc.ref)
			}
			if strings.Contains(err.Error(), canary) {
				t.Fatalf("error leaked the secret value: %v", err)
			}
		})
	}
}

func TestIsRef(t *testing.T) {
	tests := []struct {
		ref  string
		want bool
	}{
		{"env:VAR", true},
		{"file:/tmp/x", true},
		{"vault:kv/a#b", true},
		{"env:", false},  // scheme with no body is not resolvable
		{"file:", false}, // and IsRef must agree with Resolve, not with "has a colon"
		{"vault:x", false},
		{"vault:#k", false},
		{"vault:p#", false},
		{"literal:x", false},
		{"hunter2", false},
		{"", false},
		{"kms:alias", false},
	}
	for _, tt := range tests {
		if got := IsRef(tt.ref); got != tt.want {
			t.Errorf("IsRef(%q) = %v, want %v", tt.ref, got, tt.want)
		}
	}
}

// TestIsRefAgreesWithResolve is the property IsRef's doc comment promises: a
// reference reported resolvable is never one Resolve then refuses for having no
// usable scheme, because a false positive makes a caller skip a resolution it owed.
func TestIsRefAgreesWithResolve(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "s")
	if err := os.WriteFile(p, []byte(canary), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MOVEXA_TEST_AGREE", canary)

	resolvable := []string{
		"env:MOVEXA_TEST_AGREE",
		SchemeFile + filepath.ToSlash(p),
		"vault:kv/movexa#key", // well-formed, even though unresolvable here
	}
	notRefs := []string{"file:", "vault:p", "vault:#k", "literal:x", "kms:y", "plain"}

	for _, ref := range resolvable {
		if !IsRef(ref) {
			t.Errorf("IsRef(%q) = false, want true", ref)
		}
		_, err := NewResolver().Resolve(context.Background(), ref)
		if errors.Is(err, ErrLiteral) || errors.Is(err, ErrUnsupportedScheme) {
			t.Errorf("IsRef(%q)=true but Resolve rejected it as a non-reference: %v", ref, err)
		}
	}
	for _, ref := range notRefs {
		if IsRef(ref) {
			t.Errorf("IsRef(%q) = true, want false", ref)
		}
	}
}

func TestResolveRefUsesSecretRefType(t *testing.T) {
	t.Setenv("MOVEXA_TEST_REFTYPE", canary)
	got, err := NewResolver().ResolveRef(context.Background(), secretRef("env:MOVEXA_TEST_REFTYPE"))
	if err != nil {
		t.Fatal(err)
	}
	if got != canary {
		t.Fatalf("got %q", got)
	}
}
