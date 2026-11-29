package api

import (
	"log"
	"net/http"

	openapi "github.com/deziss/movexa/api"
)

// handleOpenAPISpec serves the API's own contract, embedded at build time from
// api/openapi.yaml.
//
// Serving it rather than only shipping the file is the point: a client can
// fetch the document from the deployment it is about to talk to and codegen
// against that, instead of against a copy of indeterminate age. The embedded
// bytes come from the same build as the handlers, so they cannot describe a
// different version of the API than the one answering.
//
// `application/yaml` rather than `application/x-yaml`: the unregistered form is
// the one tooling actually recognises, and this response is meant to be piped
// into a code generator.
func (s *Server) handleOpenAPISpec(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write(openapi.YAML()); err != nil {
		// Headers are already out; there is nothing honest left to report.
		log.Printf("api: write openapi document: %v", err)
	}
}
