package connector

import (
	"errors"
	"net/url"
	"strings"
)

// filePath extracts the local path from a parsed file: URI.
//
// The generic URI grammar net/url implements was designed for hierarchical
// network locators, and a Windows path fits it badly. Three spellings all have
// to work, because all three are what an operator or script actually writes:
//
//	file:///srv/data        the POSIX canonical form
//	file:///C:/data         RFC 8089's drive-letter form
//	file://C:\data          what "file://" + a Windows path produces, which is
//	                        what every --source C:\data invocation hits
//
// The third is the interesting one: url.Parse reads "C:" as a host and then,
// if anything follows it, as an invalid PORT -- so the parse fails before this
// function is reachable. ParseURI therefore pre-normalizes the raw string
// (normalizeFileURI), and filePath's job is to undo the leading slash the empty
// authority forces into u.Path: "/C:/data" is the path "C:/data", not a path
// rooted at a directory called "C:".
func filePath(u *url.URL) (string, error) {
	if u.Host != "" && !isDrivePrefix(u.Host) {
		// "file://somehost/tmp/x" is not meaningful for a local connector, and
		// reading it as a path would be a silent retarget of the transfer.
		return "", errors.New("file:// does not support a host")
	}

	p := u.Path
	// Strip the leading slash the empty authority introduced, for the drive form
	// only. "/srv/data" keeps its slash: that slash IS the filesystem root.
	if len(p) >= 3 && p[0] == '/' && p[2] == ':' && isDriveLetter(p[1]) {
		p = p[1:]
	}
	// Same repair for a UNC root, which pkg/movexatypes normalizes to
	// "file:///\\server\share": dropping the leading slash here yields the path
	// Windows actually wants. filepath.Clean would collapse it anyway, but
	// Endpoint.Path should read as the operator wrote it. A path that merely
	// starts with two forward slashes is left alone -- on POSIX that is a legal
	// (if unusual) local path, not a share.
	if strings.HasPrefix(p, `/\\`) {
		p = p[1:]
	}
	return p, nil
}

// normalizeFileURI rewrites the file: URI spellings net/url cannot parse, so
// that it can. Only file: is touched -- for every other scheme a host is real
// and must not be edited.
//
// The case that actually breaks is "file://C:\data": a backslash is not legal in
// the authority component, so url.Parse reports the whole remainder as a
// malformed port. Inserting the slash that the empty authority would otherwise
// absorb is enough; net/url then hands back the path with the backslashes intact,
// which is what the local connector wants -- filepath.Clean understands both
// separators on Windows, and on the POSIX platforms this function changes
// nothing at all, since a path there never starts with a drive letter.
func normalizeFileURI(raw string) string {
	const sep = "://"
	i := strings.Index(raw, sep)
	if i < 0 || !strings.EqualFold(raw[:i], "file") {
		return raw
	}

	rest := raw[i+len(sep):]
	if rest != "" && !strings.HasPrefix(rest, "/") && isDrivePrefix(rest) {
		return raw[:i+len(sep)] + "/" + rest
	}
	return raw
}

// isDrivePrefix reports whether s begins with "<letter>:".
func isDrivePrefix(s string) bool {
	return len(s) >= 2 && s[1] == ':' && isDriveLetter(s[0])
}

func isDriveLetter(c byte) bool {
	return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')
}
