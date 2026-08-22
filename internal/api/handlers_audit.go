package api

import (
	"net/http"
	"strconv"

	"github.com/deziss/movexa/internal/store/db"
)

type auditLogDTO struct {
	ID        int64          `json:"id"`
	Actor     string         `json:"actor"`
	Action    string         `json:"action"`
	Target    string         `json:"target,omitempty"`
	Meta      map[string]any `json:"meta,omitempty"`
	CreatedAt string         `json:"created_at"`
}

// handleListAuditLogs reads the requesting tenant's audit rows. Tenant
// scoping is the direct audit_log.tenant_id column: without it, any
// authenticated caller of any tenant could read every other tenant's actor
// names, action names and target ids off this route.
func (s *Server) handleListAuditLogs(w http.ResponseWriter, r *http.Request) {
	sc, ok := s.scopeFor(w, r)
	if !ok {
		return
	}
	target := r.URL.Query().Get("target")
	limitStr := r.URL.Query().Get("limit")

	limit := int32(100)
	if limitStr != "" {
		if parsed, err := strconv.ParseInt(limitStr, 10, 32); err == nil && parsed > 0 {
			limit = int32(parsed)
		}
	}

	logs, err := s.store.ListAuditLog(r.Context(), sc, target, limit)
	if err != nil {
		writeStoreError(w, http.StatusInternalServerError, err, "failed to query audit logs: %v", err)
		return
	}

	dtos := make([]auditLogDTO, 0, len(logs))
	for _, l := range logs {
		dtos = append(dtos, toAuditDTO(l))
	}

	writeJSON(w, http.StatusOK, dtos)
}

func toAuditDTO(l db.AuditLog) auditLogDTO {
	target := ""
	if l.Target != nil {
		target = *l.Target
	}

	return auditLogDTO{
		ID:        l.ID,
		Actor:     l.Actor,
		Action:    l.Action,
		Target:    target,
		CreatedAt: l.At.Format("2006-01-02T15:04:05Z07:00"),
	}
}
