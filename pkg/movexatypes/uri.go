package movexatypes

import (
	"regexp"
	"strings"
)

// NormalizeURI turns whatever a human wrote in a job spec -- a bare path from a
// shell, a Windows path, an under-scheme'd file URI -- into a URI that
// connector.ParseURI can be relied on to read. It runs wherever a spec is
// admitted: when a YAML or HCL file is decoded, and when a stored spec is read
// back, so a job persisted before a rule was added still resolves the same way
// afterwards.
//
// # Why a shared function
//
// This logic used to be copy-pasted in internal/spec's applyDefaults and
// internal/store's DecodeJobSpec. Duplicated normalization rules drift, and this
// one had already drifted from reality: both copies recognised only POSIX
// absolute paths, so a Windows path (a drive path, a UNC share root) fell
// through with no scheme at all and then failed later with an error about a
// missing scheme, which told the operator nothing.
//
// # The trailing-slash question, and why drive letters are special-cased
//
// "file://data/exports" is genuinely ambiguous: the generic URI grammar cannot
// tell a two-component path from a host. RFC 8089's answer, which this follows,
// is that a file URI whose path is not absolute needs a fourth slash, which
// leaves anything still carrying a host to be rejected -- the safe reading, since
// silently reinterpreting "file://backups/nightly" as a local path would write
// data to the wrong place.
//
// A Windows drive letter looks like that ambiguous case and is not one: no share
// is named "C:", so "file://C:/data" is repaired rather than rejected.
func NormalizeURI(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return raw
	}

	scheme, rest, hasScheme := strings.Cut(s, "://")
	if !hasScheme {
		if isLocalPath(s) {
			// One slash comes from the "file:///" prefix; a leading slash on the
			// path itself would otherwise double it into an authority.
			return "file:///" + strings.TrimLeft(s, "/")
		}
		return s
	}
	if !strings.EqualFold(scheme, "file") {
		return s
	}
	switch {
	case rest == "" || strings.HasPrefix(rest, "/"):
		return s // "file:///abs": already canonical.
	case isDrivePrefix(rest), windowsDrivePath.MatchString(rest):
		// "file://C:\data" becomes "file:///C:\data": the empty authority
		// swallowed the slash that belongs to the path.
		return "file:///" + rest
	default:
		// Host-shaped first component. Left as written so ParseURI reports it as
		// the endpoint error it is rather than this function guessing.
		return s
	}
}

// windowsDrivePath matches a drive path: "C:\..." and "C:/...".
var windowsDrivePath = regexp.MustCompile(`^[A-Za-z]:[/\\]`)

// uncPath matches the beginning of a Windows UNC share root: two separators,
// then a non-empty server name, then a separator.
var uncPath = regexp.MustCompile(`^\\\\[^\\/]+[/\\]`)

// isLocalPath reports whether a scheme-less value is obviously a filesystem
// path. A relative path without an explicit "./" or "../" ("data/exports") is
// deliberately not: a spec that moves data should not depend on the working
// directory of whichever process happened to submit it, so that spelling is left
// to fail loudly instead of being guessed at.
func isLocalPath(s string) bool {
	switch {
	case s == "~", strings.HasPrefix(s, "~/"):
		return true
	case strings.HasPrefix(s, "/"):
		return true
	case strings.HasPrefix(s, "./"), strings.HasPrefix(s, "../"):
		return true
	case windowsDrivePath.MatchString(s):
		return true
	case uncPath.MatchString(s):
		return true
	default:
		return false
	}
}

// isDrivePrefix reports whether s begins with a drive letter and colon.
func isDrivePrefix(s string) bool {
	return len(s) >= 2 && s[1] == ':' &&
		((s[0] >= 'A' && s[0] <= 'Z') || (s[0] >= 'a' && s[0] <= 'z'))
}

// NormalizeURI canonicalizes this endpoint's URI in place. EndpointSpec is
// where a human's path enters the system, so this is the method every admission
// point (spec decoding, stored-spec decoding) calls.
func (e *EndpointSpec) NormalizeURI() { e.URI = NormalizeURI(e.URI) }
