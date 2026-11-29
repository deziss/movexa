//go:build !unix

package local

import "errors"

// errCloneUnsupported is what tryClone returns on platforms with no
// copy-on-write reflink ioctl exposed to Go (Windows, plan9, js/wasm).
// Callers treat any error as "fall back to a plain byte copy".
var errCloneUnsupported = errors.New("local: reflink not supported on this platform")

func tryClone(_, _ uintptr) error { return errCloneUnsupported }
