package api

import (
	"net/http"

	"github.com/deziss/movexa/pkg/connector"
)

// maxEndpointsLsEntries bounds one response so a huge prefix/tree can't
// materialize an unbounded listing into a single HTTP response — see
// EndpointsLsResponse.Truncated.
const maxEndpointsLsEntries = 5000

func (s *Server) handleEndpointsLs(w http.ResponseWriter, r *http.Request) {
	uri := r.URL.Query().Get("uri")
	if uri == "" {
		writeError(w, http.StatusBadRequest, "missing required query param: uri")
		return
	}

	ep, conn, err := connector.OpenURI(uri, "")
	if err != nil {
		writeError(w, http.StatusBadRequest, "%v", err)
		return
	}
	sess, err := conn.Open(r.Context(), ep)
	if err != nil {
		writeError(w, http.StatusBadGateway, "open %s: %v", ep, err)
		return
	}
	defer sess.Close()

	var objects []EndpointObjectDTO
	truncated := false
	for obj, err := range sess.Discover(r.Context(), connector.DiscoverOpts{Recursive: false}) {
		if err != nil {
			writeError(w, http.StatusBadGateway, "discover %s: %v", ep, err)
			return
		}
		if len(objects) >= maxEndpointsLsEntries {
			truncated = true
			break
		}
		objects = append(objects, endpointObjectDTOFrom(obj))
	}

	writeJSON(w, http.StatusOK, EndpointsLsResponse{
		URI: uri, Objects: objects, Count: len(objects), Truncated: truncated, Limit: maxEndpointsLsEntries,
	})
}
