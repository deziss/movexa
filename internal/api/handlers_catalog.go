package api

import (
	"net/http"

	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/transport"
)

func (s *Server) handleListConnectors(w http.ResponseWriter, _ *http.Request) {
	conns := connector.All()
	dtos := make([]ConnectorDTO, len(conns))
	for i, c := range conns {
		dtos[i] = ConnectorDTO{Scheme: c.Scheme(), Capabilities: connectorCapsDTOFrom(c.Capabilities())}
	}
	writeJSON(w, http.StatusOK, dtos)
}

func (s *Server) handleGetConnector(w http.ResponseWriter, r *http.Request) {
	scheme := r.PathValue("scheme")
	c, ok := connector.Lookup(scheme)
	if !ok {
		writeError(w, http.StatusNotFound, "no connector registered for scheme %q", scheme)
		return
	}
	writeJSON(w, http.StatusOK, ConnectorDTO{Scheme: c.Scheme(), Capabilities: connectorCapsDTOFrom(c.Capabilities())})
}

func (s *Server) handleListTransports(w http.ResponseWriter, _ *http.Request) {
	transports := transport.All()
	dtos := make([]TransportDTO, len(transports))
	for i, t := range transports {
		dtos[i] = TransportDTO{Name: t.Name()}
	}
	writeJSON(w, http.StatusOK, dtos)
}
