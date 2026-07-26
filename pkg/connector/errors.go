package connector

import "errors"

// Sentinel errors connectors should wrap (via fmt.Errorf("...: %w", ...)) so
// callers can errors.Is against them regardless of which connector raised it.
var (
	// ErrNotFound means the requested key does not exist.
	ErrNotFound = errors.New("connector: not found")

	// ErrNotSupported means the operation is valid but this connector/session
	// does not implement it (e.g. calling Mkdir on a connector with no
	// directory concept in a context where that matters). Prefer this over
	// silently no-op-ing when the caller needs to know the difference.
	ErrNotSupported = errors.New("connector: not supported")

	// ErrInvalidURI means ParseURI was given a URI it cannot interpret for
	// its scheme (see endpoint.go).
	ErrInvalidURI = errors.New("connector: invalid URI")

	// ErrAlreadyExists means a create-only operation targeted a key that is
	// already present.
	ErrAlreadyExists = errors.New("connector: already exists")
)
