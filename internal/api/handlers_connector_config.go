package api

import (
	"encoding/json"
	"io"
	"net/http"

	"github.com/deziss/movexa/internal/store/db"
)

// ConnectorConfigDTO mirrors db.ConnectorConfig but never carries
// oauth_token — that's live OAuth credential state (access/refresh token),
// not something a GET response should ever echo back to a caller.
type ConnectorConfigDTO struct {
	Name          string          `json:"name"`
	Scheme        string          `json:"scheme"`
	Config        json.RawMessage `json:"config"`
	SecretRef     string          `json:"secret_ref,omitempty"`
	HasOAuthToken bool            `json:"has_oauth_token"`
}

type createConnectorConfigRequest struct {
	Name      string          `json:"name"`
	Scheme    string          `json:"scheme"`
	Config    json.RawMessage `json:"config"`
	SecretRef string          `json:"secret_ref,omitempty"`
}

// handleCreateConnectorConfig creates a named, reusable connector
// configuration — the REST equivalent of `movexa connectors config add`
// (internal/cli/connector_config.go), over the same
// internal/store.CreateConnectorConfig the CLI calls.
func (s *Server) handleCreateConnectorConfig(w http.ResponseWriter, r *http.Request) {
	// writeScopeFor: connector_config.tenant_id is NOT NULL, so this needs a
	// concrete tenant. Names are unique per (tenant_id, name) now, so two
	// tenants can each own "prod-s3" and a conflict never reveals that
	// somebody else already took the name.
	sc, ok := s.writeScopeFor(w, r)
	if !ok {
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "read body: %v", err)
		return
	}
	var req createConnectorConfigRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body: %v", err)
		return
	}
	if req.Name == "" || req.Scheme == "" {
		writeError(w, http.StatusBadRequest, "name and scheme are required")
		return
	}
	config := req.Config
	if len(config) == 0 {
		config = json.RawMessage("{}")
	}

	created, err := s.store.CreateConnectorConfig(r.Context(), sc, req.Name, req.Scheme, config, req.SecretRef)
	if err != nil {
		writeStoreError(w, http.StatusInternalServerError, err, "create connector config: %v", err)
		return
	}
	s.audit(r.Context(), sc, "connector_config.create", created.Name, map[string]any{"scheme": created.Scheme})
	writeJSON(w, http.StatusCreated, connectorConfigDTOFrom(created))
}

func (s *Server) handleListConnectorConfigs(w http.ResponseWriter, r *http.Request) {
	sc, ok := s.scopeFor(w, r)
	if !ok {
		return
	}
	configs, err := s.store.ListConnectorConfigs(r.Context(), sc)
	if err != nil {
		writeStoreError(w, http.StatusInternalServerError, err, "list connector configs: %v", err)
		return
	}
	dtos := make([]ConnectorConfigDTO, 0, len(configs))
	for _, c := range configs {
		dtos = append(dtos, connectorConfigDTOFrom(c))
	}
	writeJSON(w, http.StatusOK, dtos)
}

func (s *Server) handleGetConnectorConfig(w http.ResponseWriter, r *http.Request) {
	sc, ok := s.scopeFor(w, r)
	if !ok {
		return
	}
	name := r.PathValue("name")
	c, err := s.store.GetConnectorConfigByName(r.Context(), sc, name)
	if err != nil {
		// 404 for a name this tenant does not own, identical to a name nobody
		// owns. A cross-tenant caller naming a config two tenants share gets
		// 409 instead (writeStoreError maps ErrAmbiguousAcrossTenants) rather
		// than an arbitrary one of them.
		writeStoreError(w, http.StatusNotFound, err, "connector config %q: %v", name, err)
		return
	}
	writeJSON(w, http.StatusOK, connectorConfigDTOFrom(c))
}

func (s *Server) handleDeleteConnectorConfig(w http.ResponseWriter, r *http.Request) {
	sc, ok := s.scopeFor(w, r)
	if !ok {
		return
	}
	name := r.PathValue("name")
	deleted, err := s.store.DeleteConnectorConfig(r.Context(), sc, name)
	if err != nil {
		writeStoreError(w, http.StatusInternalServerError, err, "delete connector config: %v", err)
		return
	}
	if !deleted {
		writeError(w, http.StatusNotFound, "no connector config named %q", name)
		return
	}
	s.audit(r.Context(), sc, "connector_config.delete", name, nil)
	w.WriteHeader(http.StatusNoContent)
}

func connectorConfigDTOFrom(c db.ConnectorConfig) ConnectorConfigDTO {
	dto := ConnectorConfigDTO{
		Name:          c.Name,
		Scheme:        c.Scheme,
		Config:        json.RawMessage(c.Config),
		HasOAuthToken: len(c.OauthToken) > 0,
	}
	if c.SecretRef != nil {
		dto.SecretRef = *c.SecretRef
	}
	return dto
}
