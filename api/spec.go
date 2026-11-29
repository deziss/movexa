// Package openapi holds the machine-readable contract for Movexa's REST API.
//
// It exists as its own package for one mechanical reason: go:embed cannot
// reference a parent directory, so internal/api cannot embed ../api/openapi.yaml
// directly. This package sits next to the document, embeds it, and hands the
// bytes to whoever serves them.
//
// The document and the router are kept in step by
// internal/api.TestOpenAPICoversEveryRegisteredRoute, which reads the patterns
// actually registered in internal/api/router.go and fails the build if the two
// disagree in either direction. Editing openapi.yaml is therefore part of
// adding a route, not a follow-up chore.
package openapi

import _ "embed"

//go:embed openapi.yaml
var document []byte

// YAML returns the OpenAPI 3.1 document bytes. The slice is the embedded
// constant itself — it is read-only by convention here, so callers that intend
// to modify it (a test, say) must copy first.
func YAML() []byte { return document }
