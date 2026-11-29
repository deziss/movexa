package spec

import (
	"fmt"
	"strings"

	"github.com/deziss/movexa/internal/crypto"
	"github.com/deziss/movexa/internal/secret"
	"github.com/deziss/movexa/pkg/movexatypes"
)

// validateEncryption checks a job's encryption configuration. It runs for both
// encodings because it lives in the shared validate path.
//
// Everything here is checked at admission rather than at the first chunk, which
// is the whole point: a job that cannot possibly encrypt correctly should fail
// before it has written a single byte to the destination, not halfway through a
// multi-hour transfer with an unauthenticated error and a partial file.
func validateEncryption(s movexatypes.JobSpec) error {
	if !s.EncryptionEnabled() {
		// A KEK or cipher with encryption off is harmless but almost certainly a
		// mistake -- someone meant to turn encryption on. Refusing is worse than
		// ignoring it, though, if they deliberately left the block behind while
		// testing, so it is reported only when a cipher name is actually invalid.
		if s.Encryption.Cipher != "" {
			if _, err := crypto.ParseCipher(s.Encryption.Cipher); err != nil {
				return fmt.Errorf("encryption.cipher: %w", err)
			}
		}
		return nil
	}

	var errs []string
	if _, err := crypto.ParseCipher(s.Encryption.Cipher); err != nil {
		// ParseCipher's message already lists the valid names.
		errs = append(errs, fmt.Sprintf("encryption.cipher: %v", err))
	}

	// A KEK is mandatory once encryption is on. There is no built-in default:
	// shipping a key in the binary would mean every Movexa installation could
	// decrypt every other one's data, and a silently generated key would be a
	// key nobody can find after a reinstall.
	switch {
	case s.Encryption.KEK == "":
		errs = append(errs, "encryption.kek is required when encryption is enabled "+
			`(give it a secret reference, e.g. "env:MOVEXA_KEK")`)
	case !secret.IsRef(s.Encryption.KEK):
		// The reference must be a reference. Without this check a literal key in
		// a spec would be accepted, stored as JSONB on the jobs row, and returned
		// by the API -- which is precisely the leak SecretRef exists to prevent.
		// IsRef is the same predicate the connectors use for their own secrets,
		// so "what counts as a reference" has one definition repo-wide.
		errs = append(errs, "encryption.kek must be a secret reference (env:, file:, vault:), not a literal key")
	}

	if len(errs) > 0 {
		return fmt.Errorf("encryption: %s", strings.Join(errs, "; "))
	}
	return nil
}

// EncryptionCipher returns the cipher name a job should use, resolving the empty
// string to internal/crypto's default. Callers get a name already validated, so
// they can pass it straight to crypto.NewEnvelope.
func EncryptionCipher(s movexatypes.JobSpec) (crypto.Cipher, error) {
	return crypto.ParseCipher(s.Encryption.Cipher)
}
