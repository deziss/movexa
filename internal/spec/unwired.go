package spec

import (
	"fmt"
	"strings"

	"github.com/deziss/movexa/pkg/movexatypes"
)

// unwiredOptions reports job-spec options that decode successfully but have no
// effect anywhere in internal/engine, internal/worker or the connectors.
//
// Why refuse instead of ignore: an option that is parsed, validated, stored,
// shown in the dashboard and then silently dropped tells an operator their data
// was deduplicated (or compressed, or rolled back) when it was not. That is the
// same failure mode that got the fake Temporal adapter deleted — wrong in a way
// that is invisible from the outside is worse than absent. The fix for each row
// is to wire it, not to accept it; until then this is the error a job gets.
//
// Deliberately NOT in this list:
//   - options.encrypt / the encryption block — implemented (internal/crypto).
//   - options.concurrency, part_size, retries, bw_limit — all consumed by the
//     transfer path.
//   - verify.* and filters.* — consumed by plan/verify.
func unwiredOptions(s movexatypes.JobSpec) []string {
	var errs []string
	if s.Options.Dedup {
		// Dedup is the most dangerous of these, so it gets the most specific
		// message: a user who believes dedup ran will also believe the copy
		// used less bandwidth and less destination capacity than it did.
		msg := "options.dedup is not implemented: no part of the transfer path reads it, " +
			"so enabling it would copy every byte while reporting dedup savings. " +
			"internal/dedup (FastCDC + BLAKE3) and the blocks index exist but nothing calls them; " +
			"see docs/DEFERRED.md's dedup row"
		if s.EncryptionEnabled() {
			// Recorded for whoever wires it: block dedup keys blocks by
			// plaintext content hash, which both defeats the point of
			// encrypting and would let an attacker who can write the index
			// test plaintext guesses against ciphertext jobs. When dedup lands
			// this must stay an error, not become a warning.
			msg += "; it is also incompatible with encryption, which hashes ciphertext"
		}
		errs = append(errs, msg)
	}
	switch c := s.Options.Compression; c {
	case "", "none":
		// The only two honest values: transfer the bytes exactly as they are.
	default:
		errs = append(errs, fmt.Sprintf("options.compression=%q is not implemented: the transfer path "+
			"compresses nothing, so a destination that looked compressed would be a lie. "+
			"Omit the field or use \"none\"", c))
	}
	if s.Options.Atomic {
		errs = append(errs, "options.atomic is not implemented: a fatal failure leaves the partially "+
			"written destination as-is (per-item commits are atomic, whole-job rollback is not) and "+
			"nothing undoes it. Omit the field or use false")
	}
	return errs
}

func joinUnwired(errs []string) error {
	return fmt.Errorf("spec: unsupported options: %s", strings.Join(errs, "; "))
}
