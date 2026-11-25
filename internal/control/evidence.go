package control

import (
	"net/http"

	"poolballast/internal/wire"
)

func (s *Server) evidence(w http.ResponseWriter, r *http.Request) error {
	value, err := s.audit.Evidence(r.Context(), r.PathValue("pool"), r.PathValue("token"))
	return result(w, 200, value, err)
}

func (s *Server) geometry(w http.ResponseWriter, r *http.Request) error {
	node, err := s.nodes.Get(r.Context(), r.PathValue("pool"))
	if err != nil {
		return err
	}
	value, err := node.Geometry(r.Context())
	if err != nil {
		return err
	}
	if value.Pool != r.PathValue("pool") {
		return wire.Unavailable("unexpected physical geometry")
	}
	return result(w, 200, value, nil)
}
