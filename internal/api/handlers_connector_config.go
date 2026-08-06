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

	created, err := s.store.CreateConnectorConfig(r.Context(), req.Name, req.Scheme, config, req.SecretRef)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "create connector config: %v", err)
		return
	}
	s.audit(r.Context(), "connector_config.create", created.Name, map[string]any{"scheme": created.Scheme})
	writeJSON(w, http.StatusCreated, connectorConfigDTOFrom(created))
}

func (s *Server) handleListConnectorConfigs(w http.ResponseWriter, r *http.Request) {
	configs, err := s.store.ListConnectorConfigs(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "list connector configs: %v", err)
		return
	}
	dtos := make([]ConnectorConfigDTO, 0, len(configs))
	for _, c := range configs {
		dtos = append(dtos, connectorConfigDTOFrom(c))
	}
	writeJSON(w, http.StatusOK, dtos)
}

func (s *Server) handleGetConnectorConfig(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	c, err := s.store.GetConnectorConfigByName(r.Context(), name)
	if err != nil {
		writeError(w, http.StatusNotFound, "connector config %q: %v", name, err)
		return
	}
	writeJSON(w, http.StatusOK, connectorConfigDTOFrom(c))
}

func (s *Server) handleDeleteConnectorConfig(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	ok, err := s.store.DeleteConnectorConfig(r.Context(), name)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "delete connector config: %v", err)
		return
	}
	if !ok {
		writeError(w, http.StatusNotFound, "no connector config named %q", name)
		return
	}
	s.audit(r.Context(), "connector_config.delete", name, nil)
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
