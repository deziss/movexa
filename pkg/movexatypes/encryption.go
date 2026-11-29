package movexatypes

// EncryptionSpec is a job spec's encryption block.
//
// # What encryption means here
//
// When Enabled, the bytes a job copies are confidential *on the destination*:
// they leave the source encrypted and the destination never holds a key that
// could read them. This is client-side envelope encryption implemented in
// internal/crypto -- a per-run data key encrypts the payload, and the
// operator's KEK encrypts that data key. See that package's doc comment for
// the full construction and its security arguments.
//
// # The KEK is a reference, never a secret
//
// KEK follows the same rule as every other credential in a spec
// (see connector.SecretRef): it names where the key material lives
// ("env:MOVEXA_KEK", "file:///etc/movexa/kek", "vault:...") and is resolved out
// of band at run time. A spec is stored verbatim as JSONB on the jobs row and is
// echoed by the API, so a literal key in it would be a key in the database and
// in every API response.
//
// # Two things a spec author has to accept
//
// The destination's size and digests are of ciphertext, not plaintext, so an
// encrypted item's reported size is larger than the source's by about 0.003%,
// and comparing sizes against a plaintext destination will not match.
//
// The KEK is the only copy of the master key. Losing it makes everything an
// encrypted run wrote permanently unreadable -- there is no recovery path, and
// re-running the job is the only remedy.
type EncryptionSpec struct {
	Enabled bool   `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	Cipher  string `yaml:"cipher,omitempty" json:"cipher,omitempty"` // "" uses internal/crypto's default.
	KEK     string `yaml:"kek,omitempty" json:"kek,omitempty"`       // a secret reference, not a key.
}
