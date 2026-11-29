package spec

import (
	"strings"
	"testing"

	"github.com/deziss/movexa/internal/crypto"
)

func TestEncryptionDefaultsToOff(t *testing.T) {
	s, err := Decode([]byte(`
name: plain
source: {uri: "file:///src"}
dest: {uri: "file:///dst"}
`))
	if err != nil {
		t.Fatal(err)
	}
	if s.EncryptionEnabled() {
		t.Error("encryption is on by default")
	}
	if s.Encryption.Cipher != "" {
		t.Errorf("default cipher = %q, want empty so the crypto package owns the default", s.Encryption.Cipher)
	}
}

func TestEncryptionAdmission(t *testing.T) {
	const validKEK = "env:MOVEXA_KEK"
	for _, tc := range []struct {
		name    string
		yaml    string
		wantErr string // "" means accept
		cipher  crypto.Cipher
	}{
		{
			name: "enabled with kek",
			yaml: "encryption: {enabled: true, kek: \"" + validKEK + "\"}",
		},
		{
			name:   "enabled with explicit cipher",
			yaml:   "encryption: {enabled: true, kek: \"" + validKEK + "\", cipher: chacha20-poly1305}",
			cipher: crypto.CipherChaCha20Poly1305,
		},
		{
			name:    "enabled without kek",
			yaml:    "encryption: {enabled: true}",
			wantErr: "encryption.kek is required",
		},
		{
			name:    "literal key instead of a reference",
			yaml:    "encryption: {enabled: true, kek: \"c2VjcmV0LWtleS1tYXRlcmlhbA==\"}",
			wantErr: "must be a secret reference",
		},
		{
			name:    "unknown cipher",
			yaml:    "encryption: {enabled: true, kek: \"" + validKEK + "\", cipher: aes-128-gcm}",
			wantErr: "encryption.cipher",
		},
		{
			name:    "cipher name is case sensitive",
			yaml:    "encryption: {enabled: true, kek: \"" + validKEK + "\", cipher: AES-256-GCM}",
			wantErr: "encryption.cipher",
		},
		{
			name: "encrypt shorthand enables it",
			yaml: "options: {encrypt: true}\nencryption: {kek: \"" + validKEK + "\"}",
		},
		{
			name:    "encrypt shorthand still needs a kek",
			yaml:    "options: {encrypt: true}",
			wantErr: "encryption.kek is required",
		},
		{
			name:    "bad cipher even when disabled",
			yaml:    "encryption: {cipher: des}",
			wantErr: "encryption.cipher",
		},
		{
			name: "disabled with an unset kek is fine",
			yaml: "encryption: {enabled: false}",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := "name: j\nsource: {uri: \"file:///src\"}\ndest: {uri: \"file:///dst\"}\n" + tc.yaml
			s, err := Decode([]byte(body))
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("Decode: %v", err)
				}
				if tc.cipher != "" {
					got, err := EncryptionCipher(s)
					if err != nil {
						t.Fatal(err)
					}
					if got != tc.cipher {
						t.Errorf("cipher = %q, want %q", got, tc.cipher)
					}
				}
				return
			}
			if err == nil {
				t.Fatalf("Decode accepted an invalid spec; got %+v", s)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("error %q does not mention %q", err, tc.wantErr)
			}
			// An admission error must never quote a value that could be key
			// material, only the field name and the reason.
			if strings.Contains(err.Error(), "c2VjcmV0LWtleS1tYXRlcmlhbA==") {
				t.Errorf("error echoed the literal key: %v", err)
			}
		})
	}
}

func TestEncryptionEnabledAgreesWithBothSpellings(t *testing.T) {
	// The engine branches on EncryptionEnabled, so the shorthand and the block
	// must not disagree about what "on" means.
	cases := []struct {
		yaml string
		want bool
	}{
		{"options: {encrypt: true}\nencryption: {kek: \"env:K\"}", true},
		{"encryption: {enabled: true, kek: \"env:K\"}", true},
		{"encryption: {kek: \"env:K\"}", false},
		{"options: {encrypt: false}\nencryption: {kek: \"env:K\"}", false},
		{"", false},
	}
	for _, c := range cases {
		body := "name: j\nsource: {uri: \"file:///src\"}\ndest: {uri: \"file:///dst\"}\n" + c.yaml
		s, err := Decode([]byte(body))
		if err != nil {
			t.Fatalf("%q: %v", c.yaml, err)
		}
		if got := s.EncryptionEnabled(); got != c.want {
			t.Errorf("%q: EncryptionEnabled() = %v, want %v", c.yaml, got, c.want)
		}
	}
}

func TestEncryptionBlockSurvivesHCLEquivalence(t *testing.T) {
	// The spec's promise is that YAML and HCL converge on identical JobSpec
	// values, including for a block added to both.
	yamlSpec, err := Decode([]byte(`
name: enc
source: {uri: "file:///src"}
dest: {uri: "s3://b/k?endpoint=http://h:9000"}
encryption:
  enabled: true
  cipher: chacha20-poly1305
  kek: "vault:secret/data/movexa#kek"
`))
	if err != nil {
		t.Fatal(err)
	}
	hclSpec, err := DecodeHCL([]byte(`
name = "enc"
source { uri = "file:///src" }
dest   { uri = "s3://b/k?endpoint=http://h:9000" }
encryption {
  enabled = true
  cipher  = "chacha20-poly1305"
  kek     = "vault:secret/data/movexa#kek"
}
`))
	if err != nil {
		t.Fatal(err)
	}
	if yamlSpec.Encryption != hclSpec.Encryption {
		t.Fatalf("YAML %+v != HCL %+v", yamlSpec.Encryption, hclSpec.Encryption)
	}
	if !hclSpec.EncryptionEnabled() {
		t.Error("HCL encryption block did not enable encryption")
	}
	c, err := EncryptionCipher(hclSpec)
	if err != nil {
		t.Fatal(err)
	}
	if c != crypto.CipherChaCha20Poly1305 {
		t.Errorf("cipher = %q", c)
	}
}

func TestEncryptionHCLRejectsLiteralKey(t *testing.T) {
	_, err := DecodeHCL([]byte(`
name = "enc"
source { uri = "file:///src" }
dest   { uri = "file:///dst" }
encryption {
  enabled = true
  kek     = "hunter2"
}
`))
	if err == nil {
		t.Fatal("HCL accepted a literal KEK")
	}
	if !strings.Contains(err.Error(), "secret reference") {
		t.Errorf("error = %v", err)
	}
	if strings.Contains(err.Error(), "hunter2") {
		t.Errorf("error echoed the literal key: %v", err)
	}
}

func TestEncryptionCipherResolvesDefault(t *testing.T) {
	s, err := Decode([]byte(`
name: j
source: {uri: "file:///src"}
dest: {uri: "file:///dst"}
encryption: {enabled: true, kek: "env:K"}
`))
	if err != nil {
		t.Fatal(err)
	}
	c, err := EncryptionCipher(s)
	if err != nil {
		t.Fatal(err)
	}
	if c != crypto.DefaultCipher {
		t.Errorf("cipher = %q, want the crypto package default %q", c, crypto.DefaultCipher)
	}
}
